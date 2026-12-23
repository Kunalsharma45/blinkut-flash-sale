import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { Admin, Producer, stringSerializers } from '@platformatic/kafka';
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import { RedpandaContainer, type StartedRedpandaContainer } from '@testcontainers/redpanda';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  ALL_DLQ_TOPICS,
  ALL_TOPICS,
  REDIS_KEYS,
  SERVICE_TOKEN_HEADER,
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  createPgPool,
  runMigrations,
  type PgPool,
} from '@blinkut/shared';
import { createCheckoutApp, type CheckoutAppHandle } from '../../../checkout/src/app.js';
import { createGatewayApp } from '../../../gateway/src/app.js';
import { createInventoryApp, type InventoryAppHandle } from '../../../inventory/src/app.js';
import { createNotificationApp, type NotificationAppHandle } from '../../../notification/src/app.js';
import { createPaymentMockApp, type PaymentMockAppHandle } from '../../../payment-mock/src/app.js';
import { createCatalogApp, type CatalogAppHandle } from '../../src/app.js';

const JWT_SECRET = 'throughput-test-jwt-secret-at-least-32-chars';
const SERVICE_TOKEN = 'throughput-test-service-token-at-least-32-ch';
const WEBHOOK_SECRET = `test_only_${randomUUID().replaceAll('-', '')}`;
const ORDER_NAMESPACE = '6ba7b810-9dad-11d1-80b4-00c04fd430c8';

async function waitFor<T>(
  fn: () => Promise<T | undefined | false>,
  timeoutMs: number,
  intervalMs = 150,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val !== undefined && val !== false) {
      return val;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

describe('Phase 4.5 Throughput: 50k stock events, eval backlog, and 2k checkout burst', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let adminPool: PgPool;
  let redis: Redis;
  let broker: string;

  function makeDbUrl(dbName: string): string {
    const u = new URL(pgContainer.getConnectionUri());
    u.pathname = `/${dbName}`;
    return u.toString();
  }

  beforeAll(async () => {
    [pgContainer, redisContainer, redpandaContainer] = await Promise.all([
      new PostgreSqlContainer('postgres:18.7-alpine')
        .withDatabase('postgres')
        .withUsername('blinkut_admin')
        .withPassword('blinkut_test_pw')
        .start(),
      new RedisContainer('redis:8.12.2-trixie').start(),
      new RedpandaContainer('redpandadata/redpanda:v26.3.2').start(),
    ]);

    adminPool = createPgPool({
      connectionString: pgContainer.getConnectionUri(),
      applicationName: 'tp-admin',
      max: 4,
    });
    for (const db of ['inv_tp', 'cat_tp', 'chk_tp', 'pm_tp', 'ntf_tp']) {
      await adminPool.query(`CREATE DATABASE ${db}`);
    }

    const targets = [
      { db: 'inv_tp', dir: resolve(import.meta.dirname, '../../../inventory/migrations'), lock: 'tpi' },
      { db: 'cat_tp', dir: resolve(import.meta.dirname, '../../migrations'), lock: 'tpc' },
      { db: 'chk_tp', dir: resolve(import.meta.dirname, '../../../checkout/migrations'), lock: 'tpchk' },
      { db: 'pm_tp', dir: resolve(import.meta.dirname, '../../../payment-mock/migrations'), lock: 'tppm' },
      { db: 'ntf_tp', dir: resolve(import.meta.dirname, '../../../notification/migrations'), lock: 'tpn' },
    ];
    for (const t of targets) {
      const p = createPgPool({ connectionString: makeDbUrl(t.db), applicationName: `mig-${t.lock}`, max: 2 });
      try {
        await runMigrations({ pool: p, migrationsDir: t.dir, lockName: t.lock });
      } finally {
        await p.end();
      }
    }

    redis = new Redis(redisContainer.getConnectionUrl(), { protocol: 2, maxRetriesPerRequest: 1 });
    broker = redpandaContainer.getBootstrapServers();

    const admin = new Admin({ clientId: 'tp-admin', bootstrapBrokers: [broker] });
    try {
      await admin.createTopics({ topics: [...ALL_TOPICS, ...ALL_DLQ_TOPICS], partitions: 3, replicas: 1 });
    } finally {
      await admin.close();
    }
  });

  afterAll(async () => {
    await redis?.quit();
    await adminPool?.end();
    await Promise.all([pgContainer?.stop(), redisContainer?.stop(), redpandaContainer?.stop()]);
  });

  it('P1: 50,000 stock events (60% on 20 hot keys) at ~2,500 events/s keep event-to-cache lag < 2s p95', async () => {
    const TOTAL_EVENTS = 50_000;
    const WAVE_SIZE = 500;
    const WAVE_INTERVAL_MS = 200; // 500 / 0.2s = 2,500 events/s target spike rate
    const HOT_KEY_COUNT = 20;
    const NORMAL_KEY_COUNT = 480;

    const catalog: CatalogAppHandle = await createCatalogApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'catalog-tp-1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('cat_tp'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      internalServiceToken: SERVICE_TOKEN,
      dbPoolMax: 15,
      cacheTtlBaseMs: 30_000,
      cacheTtlJitterMs: 10_000,
      staleWhileRevalidateMs: 5_000,
      startConsumer: true,
    });
    const catalogUrl = await catalog.app.listen({ port: 0, host: '127.0.0.1' });

    const producer = new Producer<string, string, string, string>({
      clientId: 'tp-stock-producer',
      bootstrapBrokers: [broker],
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
    });

    const versions = new Map<string, number>();
    const expectedAvailable = new Map<string, number>();
    let hotCounter = 0;
    let normalCounter = 0;

    try {
      const tInjectStart = Date.now();
      for (let offset = 0; offset < TOTAL_EVENTS; offset += WAVE_SIZE) {
        const waveStart = Date.now();
        const messages = [];

        for (let j = 0; j < WAVE_SIZE; j += 1) {
          const i = offset + j;
          // 60% of events hit 20 hot keys (1,500 each); 40% spread across 480 normal keys.
          const isHot = i % 10 < 6;
          let storeIdx: number;
          if (isHot) {
            storeIdx = (hotCounter % HOT_KEY_COUNT) + 1;
            hotCounter += 1;
          } else {
            storeIdx = HOT_KEY_COUNT + ((normalCounter % NORMAL_KEY_COUNT) + 1);
            normalCounter += 1;
          }
          const storeId = `tp-store-${String(storeIdx).padStart(3, '0')}`;
          const productId = isHot ? 'hot-prod-01' : 'std-prod-01';
          const key = buildPartitionKey(storeId, productId);
          const nextVer = (versions.get(key) ?? 0) + 1;
          versions.set(key, nextVer);
          const available = Math.max(0, 5_000 - nextVer);
          expectedAvailable.set(key, available);

          const env = createEventEnvelope({
            type: nextVer === 1 ? 'stock.seeded' : 'stock.reserved',
            correlation_id: `tp-${i}`,
            causation_id: null,
            key,
            aggregate_version: nextVer,
            data:
              nextVer === 1
                ? {
                    store_id: storeId,
                    product_id: productId,
                    name: productId,
                    price_cents: 1000,
                    available,
                    held: nextVer,
                    sold: 0,
                    total: 5_000,
                    version: nextVer,
                    epoch: 1,
                  }
                : {
                    store_id: storeId,
                    product_id: productId,
                    available,
                    held: nextVer,
                    sold: 0,
                    total: 5_000,
                    version: nextVer,
                    epoch: 1,
                    reservation_id: randomUUID(),
                    qty: 1,
                  },
          });

          messages.push({
            topic: TOPICS.INVENTORY_EVENTS,
            key,
            value: JSON.stringify(env),
            headers: {
              'x-event-id': env.event_id,
              'x-event-type': env.type,
              'x-correlation-id': env.correlation_id,
            },
          });
        }

        await producer.send({ messages });

        const elapsed = Date.now() - waveStart;
        if (elapsed < WAVE_INTERVAL_MS) {
          await new Promise((r) => setTimeout(r, WAVE_INTERVAL_MS - elapsed));
        }
      }
      const injectDurationMs = Date.now() - tInjectStart;
      const injectedRateEps = Math.round((TOTAL_EVENTS / injectDurationMs) * 1_000);

      // Wait for all 50,000 events to finish BOTH DB commit AND Redis cache update
      // (read_model_lag_samples increments strictly after redis.pipeline().exec()).
      await waitFor(
        async () => {
          const r = await fetch(`${catalogUrl}/internal/stats`, {
            headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
          });
          const s = (await r.json()) as { read_model_lag_samples: number };
          return s.read_model_lag_samples === TOTAL_EVENTS ? true : false;
        },
        45_000,
        250,
      );
      const totalDrainMs = Date.now() - tInjectStart;

      const statsRes = await fetch(`${catalogUrl}/internal/stats`, {
        headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
      });
      const stats = (await statsRes.json()) as {
        read_model_lag_samples: number;
        read_model_lag_p50_seconds: number;
        read_model_lag_p95_seconds: number;
        read_model_lag_max_seconds: number;
        cache_errors: number;
      };

      console.info('THROUGHPUT_50K_RESULT', {
        total_events: TOTAL_EVENTS,
        hot_key_share: '60% across 20 keys (40% across 480 keys)',
        inject_duration_ms: injectDurationMs,
        injected_rate_eps: injectedRateEps,
        total_drain_ms: totalDrainMs,
        effective_drain_eps: Math.round((TOTAL_EVENTS / totalDrainMs) * 1_000),
        read_model_lag_p50_seconds: stats.read_model_lag_p50_seconds,
        read_model_lag_p95_seconds: stats.read_model_lag_p95_seconds,
        read_model_lag_max_seconds: stats.read_model_lag_max_seconds,
        samples: stats.read_model_lag_samples,
      });

      // Verify exact final version & available on hot keys in BOTH Postgres and Redis.
      for (let h = 1; h <= HOT_KEY_COUNT; h += 1) {
        const storeId = `tp-store-${String(h).padStart(3, '0')}`;
        const key = buildPartitionKey(storeId, 'hot-prod-01');
        const expVer = versions.get(key)!;
        const expAvail = expectedAvailable.get(key)!;
        const dbRow = await catalog.pool.query<{ version: string; available: number }>(
          'SELECT version, available FROM products_read_model WHERE store_id = $1 AND product_id = $2',
          [storeId, 'hot-prod-01'],
        );
        expect(Number(dbRow.rows[0]?.version)).toBe(expVer);
        expect(dbRow.rows[0]?.available).toBe(expAvail);

        const cachedVer = await redis.hget(REDIS_KEYS.catalogProduct(storeId, 'hot-prod-01'), 'version');
        expect(Number(cachedVer)).toBe(expVer);
      }

      expect(stats.read_model_lag_p95_seconds).toBeLessThan(2.0);
    } finally {
      await producer.close(true);
      await catalog.close();
    }
  }, 90_000);

  it('P2: eval/setup succeeds through gateway while a 5,000-event backlog exists ahead of it', async () => {
    const catalog = await createCatalogApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'catalog-tp-backlog',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('cat_tp'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      internalServiceToken: SERVICE_TOKEN,
      dbPoolMax: 15,
      cacheTtlBaseMs: 30_000,
      cacheTtlJitterMs: 10_000,
      staleWhileRevalidateMs: 5_000,
      startConsumer: true,
    });
    const catalogUrl = await catalog.app.listen({ port: 0, host: '127.0.0.1' });

    const inventory = await createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inv-tp-backlog',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inv_tp'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 100_000,
      evalMaxUsers: 2_500,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 15,
      maxConcurrentReserves: 600,
      sweeperIntervalMs: 500,
      auditorIntervalMs: 60_000,
      catalogUrl,
      evalCatalogWaitTimeoutMs: 10_000,
      startRelay: true,
      startCommandConsumer: false,
    });
    const invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });

    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      inventoryUrls: [invUrl],
      catalogUrls: [catalogUrl],
    });
    const gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1' });

    try {
      // Queue 5,000 unpublished stock.seeded rows into inventory_db.outbox as a live backlog.
      const backlog = Array.from({ length: 5_000 }, (_, i) => {
        const storeId = `bl-store-${String((i % 250) + 1).padStart(3, '0')}`;
        const productId = `bl-prod-${String((i % 20) + 1).padStart(2, '0')}`;
        return createEventEnvelope({
          type: 'stock.seeded',
          correlation_id: `bl-${i}`,
          causation_id: null,
          key: buildPartitionKey(storeId, productId),
          aggregate_version: 1,
          data: {
            store_id: storeId,
            product_id: productId,
            name: productId,
            price_cents: 500,
            available: 5,
            held: 0,
            sold: 0,
            total: 5,
            version: 1,
            epoch: 1,
          },
        });
      });

      await inventory.pool.query(
        `INSERT INTO outbox (event_id, topic, key, event_type, payload, correlation_id)
         SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[], $5::jsonb[], $6::text[])`,
        [
          backlog.map((e) => e.event_id),
          backlog.map(() => TOPICS.INVENTORY_EVENTS),
          backlog.map((e) => e.key),
          backlog.map((e) => e.type),
          backlog.map((e) => JSON.stringify(e)),
          backlog.map((e) => e.correlation_id),
        ],
      );

      // Immediately call eval/setup through gateway while the 5,000-row backlog is actively draining.
      const tStart = Date.now();
      const setupRes = await fetch(`${gatewayUrl}/api/eval/setup`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ store_id: 'bl-eval-store', product_id: 'bl-eval-prod', stock: 19, users: 1 }),
      });
      const evalElapsedMs = Date.now() - tStart;
      console.info('EVAL_SETUP_UNDER_BACKLOG', { status: setupRes.status, elapsed_ms: evalElapsedMs });
      expect(setupRes.status).toBe(200);

      const prodRes = await fetch(`${gatewayUrl}/api/stores/bl-eval-store/products`);
      expect(prodRes.status).toBe(200);
      const prodBody = (await prodRes.json()) as { products: Array<{ product_id: string; available: number }> };
      expect(prodBody.products[0]).toMatchObject({ product_id: 'bl-eval-prod', available: 19 });
    } finally {
      gateway.server.closeAllConnections();
      await gateway.close();
      await inventory.close();
      await catalog.close();
    }
  }, 60_000);

  it('P3: burst of 2,000 checkouts drives all 2,000 orders to CONFIRMED cleanly', async () => {
    const COUNT = 2_000;
    const inventory: InventoryAppHandle = await createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inv-tp-2k',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inv_tp'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 100_000,
      evalMaxUsers: 3_000,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 20,
      maxConcurrentReserves: 600,
      sweeperIntervalMs: 1_000,
      auditorIntervalMs: 60_000,
      startRelay: true,
      startCommandConsumer: true,
    });
    const invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });

    const checkout: CheckoutAppHandle = await createCheckoutApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('chk_tp'),
      kafkaBrokers: [broker],
      inventoryUrl: invUrl,
      internalServiceToken: SERVICE_TOKEN,
      paymentWebhookSecret: WEBHOOK_SECRET,
      orderIdNamespace: ORDER_NAMESPACE,
      paymentTimeoutSeconds: 120,
      beginPaymentTimeoutMs: 5_000,
      sweeperIntervalMs: 1_000,
      dbPoolMax: 20,
    });
    const checkoutUrl = await checkout.app.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });

    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      inventoryUrls: [invUrl],
      checkoutUrl,
    });
    const gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });

    const paymentMock: PaymentMockAppHandle = await createPaymentMockApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('pm_tp'),
      kafkaBrokers: [broker],
      webhookUrl: `${gatewayUrl}/api/payments/webhook`,
      paymentWebhookSecret: WEBHOOK_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      delayMinMs: 0,
      delayMaxMs: 25,
      failureRate: 0,
      duplicateRate: 0,
      droppedRate: 0,
      autoWebhooksEnabled: true,
      webhookPollIntervalMs: 50,
      dbPoolMax: 15,
    });
    await paymentMock.app.listen({ port: 0, host: '127.0.0.1' });

    const notification: NotificationAppHandle = await createNotificationApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('ntf_tp'),
      kafkaBrokers: [broker],
      dbPoolMax: 15,
    });
    await notification.app.listen({ port: 0, host: '127.0.0.1' });

    try {
      const setupRes = await fetch(`${gatewayUrl}/api/eval/setup`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ store_id: 'burst2k-store', product_id: 'burst2k-prod', stock: 2_500, users: COUNT }),
      });
      expect(setupRes.status).toBe(200);
      const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

      // Reserve 2,000 units in waves of 50 (with Retry-After retry) so the test focuses on
      // measuring the 2,000-checkout -> CONFIRMED saga burst.
      const reservations: Array<{ token: string; reservationId: string }> = [];
      for (let i = 0; i < COUNT; i += 50) {
        const chunk = users.slice(i, i + 50);
        const resChunk = await Promise.all(
          chunk.map(async (u) => {
            for (let attempt = 0; attempt < 20; attempt += 1) {
              const r = await fetch(`${gatewayUrl}/api/cart/reserve`, {
                method: 'POST',
                headers: { 'content-type': 'application/json', authorization: `Bearer ${u.token}` },
                body: JSON.stringify({ store_id: 'burst2k-store', product_id: 'burst2k-prod', qty: 1 }),
              });
              if (r.status === 429) {
                await new Promise((res) => setTimeout(res, 200));
                continue;
              }
              expect(r.status).toBe(200);
              const b = (await r.json()) as { reservation_id: string };
              return { token: u.token, reservationId: b.reservation_id };
            }
            throw new Error('Failed to reserve after 429 retries');
          }),
        );
        reservations.push(...resChunk);
      }

      // Launch 2,000 checkouts in waves of 50 (honoring 503 Retry-After honestly)
      // while 16 parallel payment-mock webhook workers confirm orders concurrently.
      const tCheckoutStart = Date.now();
      let retries503 = 0;
      for (let i = 0; i < COUNT; i += 50) {
        const chunk = reservations.slice(i, i + 50);
        await Promise.all(
          chunk.map(async (item, idx) => {
            for (let attempt = 0; attempt < 10; attempt += 1) {
              const r = await fetch(`${gatewayUrl}/api/checkout`, {
                method: 'POST',
                headers: {
                  'content-type': 'application/json',
                  authorization: `Bearer ${item.token}`,
                  'idempotency-key': `burst2k-${i + idx}`,
                },
                body: JSON.stringify({ reservation_id: item.reservationId }),
              });
              if (r.status === 503) {
                retries503 += 1;
                await new Promise((res) => setTimeout(res, 500));
                continue;
              }
              expect(r.status).toBe(200);
              return;
            }
            throw new Error(`Checkout failed after 503 retries for burst2k-${i + idx}`);
          }),
        );
      }
      const checkoutSubmitMs = Date.now() - tCheckoutStart;

      // Measure time until all 2,000 orders reach CONFIRMED.
      await waitFor(
        async () => {
          const r = await checkout.pool.query<{ cnt: string }>(
            "SELECT COUNT(*)::text AS cnt FROM orders WHERE store_id = 'burst2k-store' AND status = 'CONFIRMED'",
          );
          return Number(r.rows[0]?.cnt ?? 0) === COUNT ? true : false;
        },
        120_000,
        250,
      );
      const timeToConfirmedMs = Date.now() - tCheckoutStart;

      await waitFor(
        async () => {
          const n = await notification.pool.query<{ cnt: string }>(
            "SELECT COUNT(*)::text AS cnt FROM notifications WHERE event_type = 'order.confirmed'",
          );
          return Number(n.rows[0]?.cnt ?? 0) === COUNT ? true : false;
        },
        30_000,
        250,
      );
      const timeToNotifiedMs = Date.now() - tCheckoutStart;

      console.info('CHECKOUT_2K_BURST_RESULT', {
        orders: COUNT,
        retries_503: retries503,
        checkout_submit_ms: checkoutSubmitMs,
        time_to_all_confirmed_ms: timeToConfirmedMs,
        time_to_all_notified_ms: timeToNotifiedMs,
        effective_confirmed_ops_per_sec: Math.round((COUNT / timeToConfirmedMs) * 1_000),
      });

      const stockRes = await inventory.pool.query<{ available: number; held: number; sold: number }>(
        "SELECT available, held, sold FROM stock WHERE store_id = 'burst2k-store' AND product_id = 'burst2k-prod'",
      );
      expect(stockRes.rows[0]).toEqual({ available: 500, held: 0, sold: 2_000 });
    } finally {
      await notification.close();
      await paymentMock.close();
      gateway.server.closeAllConnections();
      await gateway.close();
      await checkout.close();
      await inventory.close();
    }
  }, 180_000);
});
