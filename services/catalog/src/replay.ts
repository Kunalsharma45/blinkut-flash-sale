import { randomUUID } from 'node:crypto';
import { Consumer, stringDeserializers } from '@platformatic/kafka';
import type { Redis } from 'ioredis';
import type { Logger } from 'pino';
import {
  CATALOG_CACHE_WRITE_LUA,
  REDIS_KEYS,
  TOPICS,
  parseEventEnvelope,
  withTransaction,
  type PgPool,
} from '@blinkut/shared';
import { applyStockEventsBatchTx, toProductPublicDto, type ProductReadRow } from './readModel.js';

export interface ReplayCatalogOptions {
  pool: PgPool;
  redis: Redis;
  brokers: string[];
  logger: Logger;
  idleTimeoutMs?: number;
  cacheTtlBaseMs?: number;
  cacheTtlJitterMs?: number;
}

export interface ReplayCatalogResult {
  replayedEvents: number;
  productsCount: number;
  elapsedMs: number;
}

async function clearCatalogRedisKeys(redis: Redis): Promise<void> {
  for (const pattern of ['blinkut:v1:catalog:*', 'blinkut:v1:catalog_store:*']) {
    let cursor = '0';
    do {
      const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', '500');
      cursor = nextCursor;
      if (keys.length > 0) {
        await redis.del(...keys);
      }
    } while (cursor !== '0');
  }
}

/**
 * Fix #3: Clears BOTH `processed_events` AND `products_read_model` in one
 * transaction, wipes catalog Redis keys (never FLUSHALL), and replays
 * `inventory.events` from offset 0 up to the current high-watermarks.
 */
export async function replayCatalogFromOffsetZero(
  options: ReplayCatalogOptions,
): Promise<ReplayCatalogResult> {
  const start = Date.now();
  const idleTimeoutMs = options.idleTimeoutMs ?? 3_000;
  const ttlBase = options.cacheTtlBaseMs ?? 30_000;
  const ttlJitter = options.cacheTtlJitterMs ?? 10_000;

  await withTransaction(options.pool, async (client) => {
    await client.query('TRUNCATE TABLE processed_events, products_read_model, stock_sales_events');
  });

  try {
    await clearCatalogRedisKeys(options.redis);
  } catch (err) {
    options.logger.warn(
      { err: err instanceof Error ? err.message : String(err) },
      'catalog_replay_redis_clear_failed',
    );
  }

  const consumer = new Consumer<string, string, string, string>({
    groupId: `catalog-replay-${randomUUID()}`,
    clientId: `catalog-replay-${randomUUID().slice(0, 8)}`,
    bootstrapBrokers: options.brokers,
    deserializers: stringDeserializers,
    autocommit: false,
  });

  let replayedEvents = 0;

  try {
    const earliestMap = await consumer.listOffsets({
      topics: [TOPICS.INVENTORY_EVENTS],
      timestamp: -2n,
    });
    const latestMap = await consumer.listOffsets({
      topics: [TOPICS.INVENTORY_EVENTS],
      timestamp: -1n,
    });

    const earliest = earliestMap.get(TOPICS.INVENTORY_EVENTS) ?? [];
    const latest = latestMap.get(TOPICS.INVENTORY_EVENTS) ?? [];
    const pendingPartitions = new Map<number, bigint>();

    for (let p = 0; p < latest.length; p += 1) {
      const high = latest[p] ?? 0n;
      const low = earliest[p] ?? 0n;
      if (high > low) {
        pendingPartitions.set(p, high - 1n);
      }
    }

    if (pendingPartitions.size > 0) {
      const stream = await consumer.consume({
        topics: [TOPICS.INVENTORY_EVENTS],
        mode: 'earliest',
        autocommit: false,
      });

      const BATCH_SIZE = 200;
      let batch: Array<{ topic: string; envelope: ReturnType<typeof parseEventEnvelope> }> = [];

      const flushBatch = async () => {
        if (batch.length === 0) {
          return;
        }
        const current = batch;
        batch = [];
        await withTransaction(options.pool, async (client) => {
          const eventIds = current.map((x) => x.envelope.event_id);
          const topics = current.map((x) => x.topic);
          const types = current.map((x) => x.envelope.type);

          const ins = await client.query<{ event_id: string }>(
            `INSERT INTO processed_events (event_id, topic, event_type)
             SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[])
             ON CONFLICT (event_id) DO NOTHING
             RETURNING event_id`,
            [eventIds, topics, types],
          );
          const insertedSet = new Set(ins.rows.map((r) => r.event_id));
          const freshEnvelopes = current
            .filter((item) => insertedSet.has(item.envelope.event_id))
            .map((item) => item.envelope);
          if (freshEnvelopes.length > 0) {
            await applyStockEventsBatchTx(client, freshEnvelopes);
          }
        });
        replayedEvents += current.length;
      };

      let idleTimer: ReturnType<typeof setTimeout> | null = null;
      const resetIdleTimer = () => {
        if (idleTimer) {
          clearTimeout(idleTimer);
        }
        idleTimer = setTimeout(() => {
          void stream.close();
        }, idleTimeoutMs);
        idleTimer.unref?.();
      };

      resetIdleTimer();
      try {
        for await (const msg of stream) {
          resetIdleTimer();
          const target = pendingPartitions.get(msg.partition);
          if (target === undefined || msg.offset > target) {
            continue;
          }

          const rawValue = msg.value ?? '';
          const envelope = parseEventEnvelope(rawValue);
          batch.push({ topic: msg.topic, envelope });
          if (batch.length >= BATCH_SIZE) {
            await flushBatch();
          }

          if (msg.offset >= target) {
            pendingPartitions.delete(msg.partition);
          }
          if (pendingPartitions.size === 0) {
            break;
          }
        }
        await flushBatch();
      } finally {
        if (idleTimer) {
          clearTimeout(idleTimer);
        }
        await stream.close();
      }
    }
  } finally {
    await consumer.close(true);
  }

  // Warm Redis product entries with version-guarded Lua writes (best-effort).
  const allProducts = await options.pool.query<ProductReadRow>(
    `SELECT store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at
     FROM products_read_model`,
  );

  try {
    const CHUNK = 200;
    for (let i = 0; i < allProducts.rows.length; i += CHUNK) {
      const slice = allProducts.rows.slice(i, i + CHUNK);
      const pipe = options.redis.pipeline();
      for (const row of slice) {
        const dto = toProductPublicDto(row);
        const ttlMs = ttlBase + Math.floor(Math.random() * (ttlJitter + 1));
        pipe.eval(
          CATALOG_CACHE_WRITE_LUA,
          1,
          REDIS_KEYS.catalogProduct(row.store_id, row.product_id),
          JSON.stringify(dto),
          String(dto.version),
          String(ttlMs),
        );
      }
      await pipe.exec();
    }
  } catch (err) {
    options.logger.warn(
      { err: err instanceof Error ? err.message : String(err) },
      'catalog_replay_cache_warm_failed',
    );
  }

  const elapsedMs = Date.now() - start;
  options.logger.info(
    { replayed_events: replayedEvents, products_count: allProducts.rows.length, elapsed_ms: elapsedMs },
    'catalog_replay_completed',
  );

  return {
    replayedEvents,
    productsCount: allProducts.rows.length,
    elapsedMs,
  };
}
