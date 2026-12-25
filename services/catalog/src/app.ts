import Fastify, { type FastifyInstance } from 'fastify';
import { Redis } from 'ioredis';
import { z } from 'zod';
import {
  CATALOG_CACHE_WRITE_LUA,
  IdempotentConsumer,
  REDIS_KEYS,
  ServiceMetrics,
  TOPICS,
  createLogger,
  createPgPool,
  createServiceTokenPreHandler,
  registerHealthRoutes,
  registerHttpLogging,
  registerHttpMetrics,
  type PgPool,
} from '@blinkut/shared';
import type { CatalogConfig } from './config.js';
import { CatalogMetrics } from './metrics.js';
import {
  STOCK_EVENT_TYPES,
  applyStockEventTx,
  applyStockEventsBatchTx,
  toProductPublicDto,
  type AppliedCatalogUpdate,
  type ProductPublicDto,
  type ProductReadRow,
} from './readModel.js';
import { computeRestockSuggestions, type SalesVelocityRow } from './restock.js';

interface CachedStorePayload {
  fetched_at_ms: number;
  products: ProductPublicDto[];
}

export interface CatalogAppHandle {
  app: FastifyInstance;
  pool: PgPool;
  redis: Redis;
  metrics: CatalogMetrics;
  pauseConsumer: () => Promise<void>;
  resumeConsumer: () => Promise<void>;
  close: () => Promise<void>;
}

/**
 * CQRS Catalog service.
 * NEVER calls inventory synchronously (zero HTTP clients to inventory).
 * Consumes `inventory.events` into its own DB, updates Redis with version-guarded
 * Lua writes on both fresh commits and redelivered duplicates (Fix #2), and serves
 * public store listings with single-flight, stale-while-revalidate, jittered TTL,
 * and automatic DB fallback if Redis fails.
 */
export async function createCatalogApp(config: CatalogConfig): Promise<CatalogAppHandle> {
  const logger = createLogger({ service: 'catalog', level: config.logLevel });
  const metrics = new CatalogMetrics(config.replicaId);
  const serviceMetrics = new ServiceMetrics('catalog', config.replicaId);

  const pool = createPgPool({
    connectionString: config.databaseUrl,
    applicationName: `blinkut-${config.replicaId}`,
    max: config.dbPoolMax,
    connectionTimeoutMs: config.dbConnectTimeoutMs ?? 2_000,
    lockTimeoutMs: config.dbLockTimeoutMs ?? 2_000,
    statementTimeoutMs: config.dbStatementTimeoutMs ?? 5_000,
  });

  const redis = new Redis(config.redisUrl, {
    protocol: 2,
    maxRetriesPerRequest: 1,
    commandTimeout: 500,
    enableOfflineQueue: false,
  });
  redis.on('error', (err) => {
    logger.warn({ err: err.message }, 'catalog_redis_error');
  });

  function jitteredTtlMs(): number {
    return config.cacheTtlBaseMs + Math.floor(Math.random() * (config.cacheTtlJitterMs + 1));
  }

  async function writeProductCache(
    storeId: string,
    productId: string,
    dto: ProductPublicDto,
  ): Promise<void> {
    try {
      const pipe = redis.pipeline();
      pipe.eval(
        CATALOG_CACHE_WRITE_LUA,
        1,
        REDIS_KEYS.catalogProduct(storeId, productId),
        JSON.stringify(dto),
        String(dto.version),
        String(jitteredTtlMs()),
      );
      pipe.del(REDIS_KEYS.catalogStore(storeId));
      await pipe.exec();
    } catch (err) {
      metrics.recordCacheError();
      logger.warn(
        {
          store_id: storeId,
          product_id: productId,
          err: err instanceof Error ? err.message : String(err),
        },
        'catalog_redis_write_failed',
      );
    }
  }

  async function queryStoreProductsFromDb(storeId: string): Promise<ProductPublicDto[]> {
    const res = await pool.query<ProductReadRow>(
      `SELECT store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at
       FROM products_read_model
       WHERE store_id = $1
       ORDER BY product_id ASC`,
      [storeId],
    );
    return res.rows.map(toProductPublicDto);
  }

  const inFlightStoreFetches = new Map<string, Promise<ProductPublicDto[]>>();

  async function refreshStoreCache(storeId: string): Promise<ProductPublicDto[]> {
    const existing = inFlightStoreFetches.get(storeId);
    if (existing) {
      return existing;
    }

    const promise = (async () => {
      const products = await queryStoreProductsFromDb(storeId);
      const cacheValue: CachedStorePayload = {
        fetched_at_ms: Date.now(),
        products,
      };
      try {
        await redis.set(
          REDIS_KEYS.catalogStore(storeId),
          JSON.stringify(cacheValue),
          'PX',
          jitteredTtlMs(),
        );
      } catch (err) {
        metrics.recordCacheError();
        logger.warn(
          { store_id: storeId, err: err instanceof Error ? err.message : String(err) },
          'catalog_store_cache_set_failed',
        );
      }
      return products;
    })().finally(() => {
      inFlightStoreFetches.delete(storeId);
    });

    inFlightStoreFetches.set(storeId, promise);
    return promise;
  }

  async function overlayNewerProductHashes(
    storeId: string,
    products: ProductPublicDto[],
  ): Promise<ProductPublicDto[]> {
    if (products.length === 0) {
      return products;
    }
    try {
      const pipe = redis.pipeline();
      for (const p of products) {
        pipe.hget(REDIS_KEYS.catalogProduct(storeId, p.product_id), 'payload');
      }
      const replies = await pipe.exec();
      if (!replies) {
        return products;
      }
      return products.map((p, idx) => {
        const entry = replies[idx];
        if (!entry || entry[0] || typeof entry[1] !== 'string') {
          return p;
        }
        try {
          const cached = JSON.parse(entry[1]) as ProductPublicDto;
          return cached.version > p.version ? cached : p;
        } catch {
          return p;
        }
      });
    } catch {
      metrics.recordCacheError();
      return products;
    }
  }

  async function getStoreProducts(storeId: string): Promise<ProductPublicDto[]> {
    try {
      const raw = await redis.get(REDIS_KEYS.catalogStore(storeId));
      if (raw) {
        const parsed = JSON.parse(raw) as CachedStorePayload;
        const ageMs = Date.now() - parsed.fetched_at_ms;
        metrics.recordCacheHit();
        if (ageMs > config.staleWhileRevalidateMs) {
          // Stale-while-revalidate: serve stale now and refresh asynchronously.
          void refreshStoreCache(storeId).catch((err: unknown) => {
            logger.warn(
              { store_id: storeId, err: err instanceof Error ? err.message : String(err) },
              'catalog_swr_refresh_failed',
            );
          });
        }
        return overlayNewerProductHashes(storeId, parsed.products);
      }
    } catch (err) {
      metrics.recordCacheError();
      logger.warn(
        { store_id: storeId, err: err instanceof Error ? err.message : String(err) },
        'catalog_store_cache_read_failed_falling_back_to_db',
      );
      return queryStoreProductsFromDb(storeId);
    }

    metrics.recordCacheMiss();
    return refreshStoreCache(storeId);
  }

  async function writeProductCacheBatch(updates: readonly AppliedCatalogUpdate[]): Promise<void> {
    if (updates.length === 0) {
      return;
    }
    try {
      const pipe = redis.pipeline();
      const stores = new Set<string>();
      for (const u of updates) {
        pipe.eval(
          CATALOG_CACHE_WRITE_LUA,
          1,
          REDIS_KEYS.catalogProduct(u.storeId, u.productId),
          JSON.stringify(u.dto),
          String(u.version),
          String(jitteredTtlMs()),
        );
        stores.add(u.storeId);
      }
      for (const storeId of stores) {
        pipe.del(REDIS_KEYS.catalogStore(storeId));
      }
      await pipe.exec();
    } catch (err) {
      metrics.recordCacheError();
      logger.warn(
        {
          count: updates.length,
          err: err instanceof Error ? err.message : String(err),
        },
        'catalog_redis_batch_write_failed',
      );
    }
  }

  const pendingCacheByEvent = new Map<string, AppliedCatalogUpdate>();
  const pendingBatchUpdates = new Map<string, AppliedCatalogUpdate[]>();

  function buildConsumer(): IdempotentConsumer {
    return new IdempotentConsumer({
      groupId: 'catalog-read-model',
      clientId: `${config.replicaId}-consumer`,
      brokers: config.kafkaBrokers,
      topics: [TOPICS.INVENTORY_EVENTS],
      pool,
      logger,
      mode: 'earliest',
      batchSize: 500,
      handler: async ({ client, envelope }) => {
        const applied = await applyStockEventTx(client, envelope);
        if (applied) {
          pendingCacheByEvent.set(envelope.event_id, applied);
        }
      },
      batchHandler: async ({ client, partition, items }) => {
        const updates = await applyStockEventsBatchTx(
          client,
          items.map((i) => i.envelope),
        );
        pendingBatchUpdates.set(String(partition), updates);
      },
      afterCommit: async ({ envelope }) => {
        const applied = pendingCacheByEvent.get(envelope.event_id);
        pendingCacheByEvent.delete(envelope.event_id);
        if (applied) {
          await writeProductCache(applied.storeId, applied.productId, applied.dto);
          const lagSec = (Date.now() - Date.parse(envelope.occurred_at)) / 1_000;
          metrics.recordEventApplied(envelope.type, lagSec);
        }
      },
      afterBatchCommit: async ({ partition, items }) => {
        const updates = pendingBatchUpdates.get(String(partition)) ?? [];
        pendingBatchUpdates.delete(String(partition));
        // Update Redis cache FIRST, then record lag (exact event creation -> cache update).
        await writeProductCacheBatch(updates);
        const nowMs = Date.now();
        for (const item of items) {
          if (STOCK_EVENT_TYPES.has(item.envelope.type)) {
            const lagSec = (nowMs - Date.parse(item.envelope.occurred_at)) / 1_000;
            metrics.recordEventApplied(item.envelope.type, lagSec);
          }
        }
      },
      // Fix #2: On redelivered event already in processed_events, re-run the
      // version-guarded Redis write from the authoritative read-model row BEFORE
      // committing the Kafka offset so a post-DB-commit crash heals the cache.
      onDuplicate: async ({ envelope }) => {
        if (!STOCK_EVENT_TYPES.has(envelope.type)) {
          return;
        }
        const storeId = envelope.data['store_id'];
        const productId = envelope.data['product_id'];
        if (typeof storeId !== 'string' || typeof productId !== 'string') {
          return;
        }
        const res = await pool.query<ProductReadRow>(
          `SELECT store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at
           FROM products_read_model
           WHERE store_id = $1 AND product_id = $2`,
          [storeId, productId],
        );
        const row = res.rows[0];
        if (row) {
          await writeProductCache(row.store_id, row.product_id, toProductPublicDto(row));
        }
      },
      onBatchDuplicates: async ({ items }) => {
        const pairs = new Map<string, { storeId: string; productId: string }>();
        for (const item of items) {
          if (!STOCK_EVENT_TYPES.has(item.envelope.type)) {
            continue;
          }
          const storeId = item.envelope.data['store_id'];
          const productId = item.envelope.data['product_id'];
          if (typeof storeId === 'string' && typeof productId === 'string') {
            pairs.set(`${storeId}:${productId}`, { storeId, productId });
          }
        }
        if (pairs.size === 0) {
          return;
        }
        const list = [...pairs.values()];
        const res = await pool.query<ProductReadRow>(
          `SELECT p.store_id, p.product_id, p.name, p.price_cents, p.available, p.sold_out, p.version, p.epoch, p.updated_at
           FROM products_read_model p
           JOIN UNNEST($1::text[], $2::text[]) AS k(store_id, product_id)
             ON p.store_id = k.store_id AND p.product_id = k.product_id`,
          [list.map((x) => x.storeId), list.map((x) => x.productId)],
        );
        await writeProductCacheBatch(
          res.rows.map((row) => ({
            storeId: row.store_id,
            productId: row.product_id,
            version: Number(row.version),
            dto: toProductPublicDto(row),
          })),
        );
      },
      onDlq: () => {
        metrics.recordDlq();
      },
      onResult: (info) => {
        serviceMetrics.recordConsumerMessage(
          info.topic,
          info.eventType,
          info.outcome,
          info.durationSeconds,
        );
      },
      onLag: (topic, lag) => {
        serviceMetrics.setConsumerLag(topic, lag);
      },
    });
  }

  let consumer: IdempotentConsumer | null = null;
  if (config.startConsumer ?? true) {
    consumer = buildConsumer();
    await consumer.start();
  }

  const app = Fastify({ logger: false });
  registerHttpLogging(app, logger, 'catalog');
  registerHttpMetrics(app, serviceMetrics);

  // Health stays ready on Postgres even if Redis degrades (SPEC 7: fall back to DB).
  registerHealthRoutes(app, {
    service: 'catalog',
    checks: {
      postgres: async () => {
        await pool.query('SELECT 1');
      },
    },
  });

  app.get('/metrics', (_request, reply) =>
    reply
      .type('text/plain; version=0.0.4; charset=utf-8')
      .send(`${metrics.renderPrometheus()}${serviceMetrics.renderPrometheus()}`),
  );

  const serviceAuth = createServiceTokenPreHandler(config.internalServiceToken);

  app.get(
    '/internal/stores/:storeId/products',
    { preHandler: serviceAuth },
    async (request, reply) => {
      const params = z.object({ storeId: z.string().min(1).max(128) }).safeParse(request.params);
      if (!params.success) {
        return reply.code(400).send({ error: 'invalid_request' });
      }
      const products = await getStoreProducts(params.data.storeId);
      return reply.code(200).send({
        store_id: params.data.storeId,
        products,
      });
    },
  );

  app.get(
    '/internal/stores/:storeId/products/:productId',
    { preHandler: serviceAuth },
    async (request, reply) => {
      const params = z
        .object({ storeId: z.string().min(1).max(128), productId: z.string().min(1).max(128) })
        .safeParse(request.params);
      if (!params.success) {
        return reply.code(400).send({ error: 'invalid_request' });
      }
      const res = await pool.query<ProductReadRow>(
        `SELECT store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at
         FROM products_read_model
         WHERE store_id = $1 AND product_id = $2`,
        [params.data.storeId, params.data.productId],
      );
      const row = res.rows[0];
      if (!row) {
        return reply.code(404).send({ error: 'not_found' });
      }
      return reply.code(200).send({
        store_id: row.store_id,
        ...toProductPublicDto(row),
        epoch: Number(row.epoch),
      });
    },
  );

  app.get('/internal/stats', { preHandler: serviceAuth }, (_request, reply) =>
    reply.code(200).send(metrics.snapshot()),
  );

  const RestockQuerySchema = z.object({
    windowMinutes: z.coerce.number().int().min(1).max(1_440).default(60),
    targetMinutes: z.coerce.number().int().min(1).max(1_440).default(60),
    limit: z.coerce.number().int().min(1).max(500).default(100),
  });

  app.get(
    '/internal/ops/restock-suggestions',
    { preHandler: serviceAuth },
    async (request, reply) => {
      const parsed = RestockQuerySchema.safeParse(request.query ?? {});
      if (!parsed.success) {
        return reply.code(400).send({ error: 'invalid_query', details: parsed.error.issues });
      }
      const { windowMinutes, targetMinutes, limit } = parsed.data;
      const res = await pool.query<SalesVelocityRow>(
        `SELECT p.store_id,
                p.product_id,
                p.name,
                p.available,
                COALESCE(SUM(s.qty), 0)::int AS sold_in_window,
                p.version,
                p.updated_at
         FROM stock_sales_events s
         JOIN products_read_model p
           ON p.store_id = s.store_id AND p.product_id = s.product_id
         WHERE s.occurred_at >= now() - ($1::text || ' minutes')::interval
         GROUP BY p.store_id, p.product_id, p.name, p.available, p.version, p.updated_at
         HAVING COALESCE(SUM(s.qty), 0) > 0`,
        [String(windowMinutes)],
      );
      return reply.code(200).send(
        computeRestockSuggestions(res.rows, {
          windowMinutes,
          targetCoverMinutes: targetMinutes,
          limit,
        }),
      );
    },
  );

  await app.ready();

  return {
    app,
    pool,
    redis,
    metrics,
    pauseConsumer: async () => {
      if (consumer) {
        await consumer.stop();
        consumer = null;
      }
    },
    resumeConsumer: async () => {
      if (!consumer && (config.startConsumer ?? true)) {
        consumer = buildConsumer();
        await consumer.start();
      }
    },
    close: async () => {
      await app.close();
      if (consumer) {
        await consumer.stop();
        consumer = null;
      }
      await redis.quit();
      await pool.end();
    },
  };
}
