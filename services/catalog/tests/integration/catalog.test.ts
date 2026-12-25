import { createServer, connect, type Server, type Socket } from 'node:net';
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
  IdempotentConsumer,
  REDIS_KEYS,
  SERVICE_TOKEN_HEADER,
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  createLogger,
  createPgPool,
  listDlqMessages,
  replayDlqMessages,
  runMigrations,
  type PgPool,
} from '@blinkut/shared';
import { createGatewayApp } from '../../../gateway/src/app.js';
import { createInventoryApp, type InventoryAppHandle } from '../../../inventory/src/app.js';
import { seedCatalogStock } from '../../../inventory/src/seed.js';
import { createCatalogApp, type CatalogAppHandle } from '../../src/app.js';
import { replayCatalogFromOffsetZero } from '../../src/replay.js';

const JWT_SECRET = 'catalog-test-jwt-secret-at-least-32-chars';
const SERVICE_TOKEN = 'catalog-test-service-token-at-least-32-ch';

interface TcpProxy {
  port: number;
  closeConnections: () => Promise<void>;
  stopAccepting: () => Promise<void>;
  startAccepting: () => Promise<void>;
  shutdown: () => Promise<void>;
}

async function createTcpProxy(targetHost: string, targetPort: number): Promise<TcpProxy> {
  const sockets = new Set<Socket>();
  let server: Server | null = null;
  let boundPort = 0;

  const start = async () => {
    server = createServer((client) => {
      const upstream = connect({ host: targetHost, port: targetPort });
      sockets.add(client);
      sockets.add(upstream);
      const cleanup = () => {
        sockets.delete(client);
        sockets.delete(upstream);
        client.destroy();
        upstream.destroy();
      };
      client.on('error', cleanup);
      upstream.on('error', cleanup);
      client.on('close', cleanup);
      upstream.on('close', cleanup);
      client.pipe(upstream);
      upstream.pipe(client);
    });
    await new Promise<void>((res, rej) => {
      server!.once('error', rej);
      server!.listen(boundPort, '127.0.0.1', () => {
        const addr = server!.address();
        if (addr && typeof addr !== 'string') {
          boundPort = addr.port;
        }
        res();
      });
    });
  };

  await start();

  const closeConnections = async () => {
    for (const s of [...sockets]) {
      s.destroy();
    }
    sockets.clear();
    await Promise.resolve();
  };

  const stopAccepting = async () => {
    await closeConnections();
    if (server) {
      const s = server;
      server = null;
      await new Promise<void>((res) => s.close(() => res()));
    }
  };

  return {
    port: boundPort,
    closeConnections,
    stopAccepting,
    startAccepting: start,
    shutdown: stopAccepting,
  };
}

async function waitFor<T>(
  fn: () => Promise<T | undefined | false>,
  timeoutMs = 20_000,
  intervalMs = 100,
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

describe('Phase 4 Catalog Read Model, Cache, DLQ & Replay (Tests 7-10)', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let adminPool: PgPool;
  let redis: Redis;
  let broker: string;
  let inventory: InventoryAppHandle;
  let catalog: CatalogAppHandle;
  let invUrl: string;
  let catalogUrl: string;
  let gatewayUrl: string;
  let closeGateway: () => Promise<void>;

  function makeDbUrl(dbName: string): string {
    const u = new URL(pgContainer.getConnectionUri());
    u.pathname = `/${dbName}`;
    return u.toString();
  }

  async function getProductsPublic(storeId: string) {
    const res = await fetch(`${gatewayUrl}/api/stores/${encodeURIComponent(storeId)}/products`);
    const body = (await res.json()) as {
      store_id: string;
      products: Array<{
        product_id: string;
        name: string;
        price_cents: number;
        available: number;
        sold_out: boolean;
        version: number;
        updated_at: string;
      }>;
    };
    return { status: res.status, body };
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
      applicationName: 'catalog-test-admin',
      max: 4,
    });

    for (const db of ['inventory_db', 'catalog_db']) {
      await adminPool.query(`CREATE DATABASE ${db}`);
    }

    const targets = [
      { db: 'inventory_db', dir: resolve(import.meta.dirname, '../../../inventory/migrations'), lock: 'inv' },
      { db: 'catalog_db', dir: resolve(import.meta.dirname, '../../migrations'), lock: 'cat' },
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

    const admin = new Admin({ clientId: 'catalog-test-admin', bootstrapBrokers: [broker] });
    try {
      await admin.createTopics({
        topics: [...ALL_TOPICS, ...ALL_DLQ_TOPICS],
        partitions: 3,
        replicas: 1,
      });
    } finally {
      await admin.close();
    }

    catalog = await createCatalogApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'catalog-1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('catalog_db'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      internalServiceToken: SERVICE_TOKEN,
      dbPoolMax: 15,
      cacheTtlBaseMs: 30_000,
      cacheTtlJitterMs: 10_000,
      staleWhileRevalidateMs: 5_000,
      startConsumer: true,
    });
    catalogUrl = await catalog.app.listen({ port: 0, host: '127.0.0.1' });

    inventory = await createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inventory-1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inventory_db'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 100_000,
      evalMaxUsers: 1_000,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 15,
      maxConcurrentReserves: 300,
      sweeperIntervalMs: 500,
      auditorIntervalMs: 60_000,
      catalogUrl,
      evalCatalogWaitTimeoutMs: 10_000,
      startRelay: true,
      startCommandConsumer: false,
    });
    invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });

    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      inventoryUrls: [invUrl],
      catalogUrls: [catalogUrl],
      openApiPath: resolve(import.meta.dirname, '../../../../docs/openapi.yaml'),
    });
    gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1' });
    closeGateway = () => {
      gateway.server.closeAllConnections();
      return gateway.close();
    };
  });

  afterAll(async () => {
    await closeGateway?.();
    await inventory?.close();
    await catalog?.close();
    await redis?.quit();
    await adminPool?.end();
    await Promise.all([
      pgContainer?.stop(),
      redisContainer?.stop(),
      redpandaContainer?.stop(),
    ]);
  });

  it('eval/setup waits synchronously until catalog read model reflects the seeded version (and times out cleanly if catalog unreachable)', async () => {
    const setupRes = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: 'eval-sync-store', product_id: 'eval-sync-prod', stock: 7, users: 1 }),
    });
    expect(setupRes.status).toBe(200);

    // Immediately after eval/setup returns (NO polling!), public GET products MUST show 7.
    const { status, body } = await getProductsPublic('eval-sync-store');
    expect(status).toBe(200);
    expect(body.store_id).toBe('eval-sync-store');
    expect(body.products).toHaveLength(1);
    expect(body.products[0]).toMatchObject({
      product_id: 'eval-sync-prod',
      available: 7,
      sold_out: false,
    });
    expect(typeof body.products[0]!.updated_at).toBe('string');

    // Timeout check when catalog is unreachable.
    const unreachableInv = await createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inventory-timeout-test',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inventory_db'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 100,
      evalMaxUsers: 10,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 5,
      maxConcurrentReserves: 50,
      sweeperIntervalMs: 60_000,
      auditorIntervalMs: 60_000,
      catalogUrl: 'http://127.0.0.1:1',
      evalCatalogWaitTimeoutMs: 400,
      startRelay: false,
      startCommandConsumer: false,
    });
    const tmpUrl = await unreachableInv.app.listen({ port: 0, host: '127.0.0.1' });
    try {
      const timeoutRes = await fetch(`${tmpUrl}/internal/eval/setup`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN,
        },
        body: JSON.stringify({ store_id: 'timeout-store', product_id: 'timeout-prod', stock: 3, users: 1 }),
      });
      expect(timeoutRes.status).toBe(504);
    } finally {
      await unreachableInv.close();
    }
  });

  it('Test 7: broker stopped -> writes still commit, events flow on recovery', async () => {
    const [brokerHost, brokerPortStr] = broker.split(':');
    const proxy = await createTcpProxy(brokerHost!, Number(brokerPortStr));

    // Separate inventory instance whose OutboxRelay connects through the TCP proxy.
    const proxiedInv = await createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inventory-proxy-t7',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inventory_db'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [`127.0.0.1:${proxy.port}`],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 1000,
      evalMaxUsers: 10,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 5,
      maxConcurrentReserves: 50,
      sweeperIntervalMs: 60_000,
      auditorIntervalMs: 60_000,
      startRelay: true,
      startCommandConsumer: false,
    });
    const proxiedInvUrl = await proxiedInv.app.listen({ port: 0, host: '127.0.0.1' });

    // Pause main inventory's relay? Wait: main inventory shares the same DB/advisory lock,
    // so verify writes commit while proxy blocks proxiedInv AND when proxy recovers using a
    // dedicated isolated DB for Test 7 so main relay doesn't bypass the proxy.
    await proxiedInv.close();
    await proxy.stopAccepting();

    const t7Db = 'inventory_t7_db';
    await adminPool.query(`CREATE DATABASE ${t7Db}`);
    const t7Pool = createPgPool({ connectionString: makeDbUrl(t7Db), applicationName: 'mig-t7', max: 2 });
    await runMigrations({
      pool: t7Pool,
      migrationsDir: resolve(import.meta.dirname, '../../../inventory/migrations'),
      lockName: 't7',
    });
    await t7Pool.end();

    const t7Inv = await createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inventory-t7',
      logLevel: 'silent',
      databaseUrl: makeDbUrl(t7Db),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [`127.0.0.1:${proxy.port}`],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 1000,
      evalMaxUsers: 10,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 5,
      maxConcurrentReserves: 50,
      sweeperIntervalMs: 60_000,
      auditorIntervalMs: 60_000,
      startRelay: true,
      startCommandConsumer: false,
    });
    const t7InvUrl = await t7Inv.app.listen({ port: 0, host: '127.0.0.1' });
    void proxiedInvUrl;

    try {
      // Broker proxy is stopped right now — writes MUST still commit to Postgres.
      const setupRes = await fetch(`${t7InvUrl}/internal/eval/setup`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN,
        },
        body: JSON.stringify({ store_id: 't7-store', product_id: 't7-prod', stock: 9, users: 1 }),
      });
      expect(setupRes.status).toBe(200);
      const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

      const reserveRes = await fetch(`${t7InvUrl}/internal/cart/reserve`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN,
          'x-user-id': users[0]!.id,
        },
        body: JSON.stringify({ store_id: 't7-store', product_id: 't7-prod', qty: 2 }),
      });
      expect(reserveRes.status).toBe(200);

      // Events are durably stored in outbox, unpublished while broker is stopped.
      const unpub = await t7Inv.pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM outbox WHERE published_at IS NULL',
      );
      expect(Number(unpub.rows[0]?.cnt ?? 0)).toBe(2);

      // Restore broker proxy -> outbox relay drains and catalog reflects available = 7.
      await proxy.startAccepting();

      await waitFor(async () => {
        const p = await getProductsPublic('t7-store');
        return p.status === 200 && p.body.products[0]?.available === 7 ? true : false;
      }, 20_000);

      const left = await t7Inv.pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM outbox WHERE published_at IS NULL',
      );
      expect(left.rows[0]?.cnt).toBe('0');
    } finally {
      await t7Inv.close();
      await proxy.shutdown();
    }
  });

  it('Test 8: inventory stopped -> catalog still serves fast (cache hit and DB fallback)', async () => {
    const setupRes = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: 't8-store', product_id: 't8-prod', stock: 12, users: 1 }),
    });
    expect(setupRes.status).toBe(200);

    // Stop inventory behind a separate gateway pointing to dead inventory port.
    const t8Gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: false,
      inventoryUrls: ['http://127.0.0.1:1'],
      catalogUrls: [catalogUrl],
    });
    const t8GatewayUrl = await t8Gateway.listen({ port: 0, host: '127.0.0.1' });

    try {
      const start1 = Date.now();
      const r1 = await fetch(`${t8GatewayUrl}/api/stores/t8-store/products`);
      const elapsed1 = Date.now() - start1;
      expect(r1.status).toBe(200);
      expect(elapsed1).toBeLessThan(500);
      const b1 = (await r1.json()) as { products: Array<{ product_id: string; available: number }> };
      expect(b1.products[0]).toMatchObject({ product_id: 't8-prod', available: 12 });

      // Clear Redis keys -> catalog must still serve from its own DB fallback.
      await redis.del(
        REDIS_KEYS.catalogProduct('t8-store', 't8-prod'),
        REDIS_KEYS.catalogStore('t8-store'),
      );
      const r2 = await fetch(`${t8GatewayUrl}/api/stores/t8-store/products`);
      expect(r2.status).toBe(200);
      const b2 = (await r2.json()) as { products: Array<{ product_id: string; available: number }> };
      expect(b2.products[0]).toMatchObject({ product_id: 't8-prod', available: 12 });
    } finally {
      t8Gateway.server.closeAllConnections();
      await t8Gateway.close();
    }
  });

  it('Fix #2: redelivered duplicate event in processed_events still repairs stale Redis cache', async () => {
    const storeId = 'fix2-store';
    const prodId = 'fix2-prod';
    const key = buildPartitionKey(storeId, prodId);
    const eventId = randomUUID();

    const env = createEventEnvelope({
      event_id: eventId,
      type: 'stock.seeded',
      correlation_id: `corr-${eventId}`,
      causation_id: null,
      key,
      aggregate_version: 1,
      data: {
        store_id: storeId,
        product_id: prodId,
        name: 'Fix 2 Item',
        price_cents: 1000,
        available: 42,
        held: 0,
        sold: 0,
        total: 42,
        version: 1,
        epoch: 1,
      },
    });

    const producer = new Producer<string, string, string, string>({
      clientId: 'catalog-fix2-producer',
      bootstrapBrokers: [broker],
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
    });

    try {
      await producer.send({
        messages: [{ topic: TOPICS.INVENTORY_EVENTS, key, value: JSON.stringify(env) }],
      });

      await waitFor(async () => {
        const cached = await redis.hget(REDIS_KEYS.catalogProduct(storeId, prodId), 'version');
        return cached === '1' ? true : false;
      });

      // Simulate crash between DB commit and Redis write: delete Redis key while processed_events keeps eventId.
      await redis.del(REDIS_KEYS.catalogProduct(storeId, prodId), REDIS_KEYS.catalogStore(storeId));
      expect(await redis.hget(REDIS_KEYS.catalogProduct(storeId, prodId), 'version')).toBeNull();

      // Redeliver exact same event_id -> onDuplicate MUST repair Redis cache.
      await producer.send({
        messages: [{ topic: TOPICS.INVENTORY_EVENTS, key, value: JSON.stringify(env) }],
      });

      await waitFor(async () => {
        const cached = await redis.hget(REDIS_KEYS.catalogProduct(storeId, prodId), 'version');
        return cached === '1' ? true : false;
      }, 10_000);
    } finally {
      await producer.close(true);
    }
  });

  it('Test 9 & seed outbox: seeds 10,000 rows via stock.seeded events, measures p95 lag, and replay rebuilds identical 10,000-row read model', async () => {
    // Exercise live reserve lag first while catalog consumes normally.
    const setupRes = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: 'lag-store', product_id: 'lag-prod', stock: 100, users: 100 }),
    });
    expect(setupRes.status).toBe(200);
    const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

    await Promise.all(
      users.slice(0, 60).map((u) =>
        fetch(`${gatewayUrl}/api/cart/reserve`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${u.token}`,
          },
          body: JSON.stringify({ store_id: 'lag-store', product_id: 'lag-prod', qty: 1 }),
        }),
      ),
    );

    await waitFor(async () => {
      const p = await getProductsPublic('lag-store');
      return p.body.products[0]?.available === 40 ? true : false;
    }, 15_000);

    const lagStatsRes = await fetch(`${catalogUrl}/internal/stats`, {
      headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
    });
    const lagStats = (await lagStatsRes.json()) as {
      read_model_lag_p95_seconds: number;
      read_model_lag_max_seconds: number;
      read_model_lag_samples: number;
    };
    console.info('READ_MODEL_LAG_UNDER_LOAD', lagStats);
    expect(lagStats.read_model_lag_p95_seconds).toBeLessThan(2.0);

    // Seed 500 stores x 20 products = 10,000 rows (50,000 units) and verify stock.seeded outbox events.
    const tSeedStart = Date.now();
    const seedResult = await seedCatalogStock(inventory.pool, { reset: false });
    const seedElapsedMs = Date.now() - tSeedStart;
    expect(seedResult.rowsInsertedOrReset).toBe(10_000);
    expect(seedResult.totalUnits).toBe(50_000);

    const seededEvents = await inventory.pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox WHERE event_type = 'stock.seeded' AND key LIKE 'store-%:prod-%'",
    );
    expect(seededEvents.rows[0]?.cnt).toBe('10000');

    // Wait for catalog to materialize all 10,000 seeded store-product rows.
    const tSyncStart = Date.now();
    await waitFor(async () => {
      const r = await catalog.pool.query<{ cnt: string }>(
        "SELECT COUNT(*)::text AS cnt FROM products_read_model WHERE store_id LIKE 'store-%' AND product_id LIKE 'prod-%'",
      );
      return Number(r.rows[0]?.cnt ?? 0) === 10_000 ? true : false;
    }, 180_000, 500);
    const syncElapsedMs = Date.now() - tSyncStart;

    const beforeRows = await catalog.pool.query<{
      store_id: string;
      product_id: string;
      available: number;
      sold_out: boolean;
      version: string;
    }>(
      `SELECT store_id, product_id, available, sold_out, version
       FROM products_read_model
       ORDER BY store_id, product_id`,
    );
    expect(beforeRows.rows.length).toBeGreaterThanOrEqual(10_000);

    // Pause live catalog consumer during replay, then clear processed_events + read model + cache and replay from offset 0 (Fix #3).
    await catalog.pauseConsumer();
    let replayElapsedMs: number;
    try {
      const replayResult = await replayCatalogFromOffsetZero({
        pool: catalog.pool,
        redis,
        brokers: [broker],
        logger: createLogger({ service: 'catalog-replay-test', level: 'silent' }),
      });
      replayElapsedMs = replayResult.elapsedMs;
      expect(replayResult.replayedEvents).toBeGreaterThanOrEqual(10_000);
    } finally {
      await catalog.resumeConsumer();
    }

    console.info('SEED_AND_REPLAY_TIMING', {
      seed_ms: seedElapsedMs,
      live_catalog_sync_ms: syncElapsedMs,
      replay_ms: replayElapsedMs,
      total_rows: beforeRows.rows.length,
    });

    const afterRows = await catalog.pool.query<{
      store_id: string;
      product_id: string;
      available: number;
      sold_out: boolean;
      version: string;
    }>(
      `SELECT store_id, product_id, available, sold_out, version
       FROM products_read_model
       ORDER BY store_id, product_id`,
    );
    expect(afterRows.rows).toEqual(beforeRows.rows);
    expect(
      afterRows.rows.filter((r) => r.store_id.startsWith('store-') && r.product_id.startsWith('prod-')),
    ).toHaveLength(10_000);
  }, 240_000);

  it('Test 10: failing message retries into DLQ, lists via CLI helper, and replays cleanly', async () => {
    const dlqDb = 'dlq_test_db';
    await adminPool.query(`CREATE DATABASE ${dlqDb}`);
    const dlqPool = createPgPool({ connectionString: makeDbUrl(dlqDb), applicationName: 'dlq-test', max: 4 });
    await runMigrations({
      pool: dlqPool,
      migrationsDir: resolve(import.meta.dirname, '../../migrations'),
      lockName: 'dlq-test',
    });

    const dlqTestTopic = TOPICS.CHECKOUT_EVENTS;
    const dlqName = `${dlqTestTopic}.dlq`;
    const failingEventId = randomUUID();
    const key = 'dlq-store:dlq-prod';
    const env = createEventEnvelope({
      event_id: failingEventId,
      type: 'order.created',
      correlation_id: `corr-${failingEventId}`,
      causation_id: null,
      key,
      aggregate_version: 1,
      data: {
        order_id: randomUUID(),
        user_id: 'u-dlq',
        reservation_id: randomUUID(),
        store_id: 'dlq-store',
        product_id: 'dlq-prod',
        qty: 1,
        status: 'PENDING_PAYMENT',
      },
    });

    let shouldFail = true;
    const processed: string[] = [];

    const consumer = new IdempotentConsumer({
      groupId: `dlq-test-group-${randomUUID().slice(0, 8)}`,
      clientId: 'dlq-test-consumer',
      brokers: [broker],
      topics: [dlqTestTopic],
      pool: dlqPool,
      logger: createLogger({ service: 'dlq-test', level: 'silent' }),
      mode: 'earliest',
      maxAttempts: 2,
      baseBackoffMs: 20,
      maxBackoffMs: 50,
      handler: ({ envelope }) => {
        if (envelope.event_id === failingEventId && shouldFail) {
          throw new Error('simulated transient outage');
        }
        processed.push(envelope.event_id);
        return Promise.resolve();
      },
    });

    const producer = new Producer<string, string, string, string>({
      clientId: 'dlq-test-producer',
      bootstrapBrokers: [broker],
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
    });

    try {
      await consumer.start();
      await producer.send({
        messages: [{ topic: dlqTestTopic, key, value: JSON.stringify(env) }],
      });

      const listed = await waitFor(async () => {
        const items = await listDlqMessages({ brokers: [broker], topic: dlqName, limit: 50 });
        const found = items.find((m) => m.eventId === failingEventId);
        return found ? items : false;
      }, 15_000, 200);

      const entry = listed.find((m) => m.eventId === failingEventId)!;
      expect(entry.headers['x-dlq-reason']).toContain('simulated transient outage');
      expect(processed).not.toContain(failingEventId);

      // Fix handler and replay strictly that event from DLQ.
      shouldFail = false;
      const replayed = await replayDlqMessages({
        brokers: [broker],
        dlqTopic: dlqName,
        eventId: failingEventId,
      });
      expect(replayed.replayed).toBe(1);

      await waitFor(() => Promise.resolve(processed.includes(failingEventId)), 15_000);
    } finally {
      await consumer.stop();
      await producer.close(true);
      await dlqPool.end();
    }
  });

  it('restock suggestions aggregate stock.confirmed velocity and survive offset-0 replay without double counting', async () => {
    const storeId = 'restock-store';
    const prodId = 'restock-prod';
    const key = buildPartitionKey(storeId, prodId);
    const now = new Date().toISOString();
    const seededId = randomUUID();
    const conf1Id = randomUUID();
    const conf2Id = randomUUID();
    const order1 = randomUUID();
    const order2 = randomUUID();
    const res1 = randomUUID();
    const res2 = randomUUID();

    const producer = new Producer<string, string, string, string>({
      clientId: 'catalog-restock-producer',
      bootstrapBrokers: [broker],
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
    });

    try {
      const msgs = [
        createEventEnvelope({
          event_id: seededId,
          type: 'stock.seeded',
          correlation_id: `corr-${seededId}`,
          causation_id: null,
          key,
          aggregate_version: 1,
          occurred_at: now,
          data: {
            store_id: storeId,
            product_id: prodId,
            name: 'Restock Milk',
            price_cents: 4500,
            available: 10,
            held: 0,
            sold: 0,
            total: 10,
            version: 1,
            epoch: 1,
          },
        }),
        createEventEnvelope({
          event_id: conf1Id,
          type: 'stock.confirmed',
          correlation_id: `corr-${conf1Id}`,
          causation_id: null,
          key,
          aggregate_version: 2,
          occurred_at: now,
          data: {
            store_id: storeId,
            product_id: prodId,
            available: 7,
            held: 0,
            sold: 3,
            total: 10,
            version: 2,
            epoch: 1,
            reservation_id: res1,
            order_id: order1,
            qty: 3,
          },
        }),
        createEventEnvelope({
          event_id: conf2Id,
          type: 'stock.confirmed',
          correlation_id: `corr-${conf2Id}`,
          causation_id: null,
          key,
          aggregate_version: 3,
          occurred_at: now,
          data: {
            store_id: storeId,
            product_id: prodId,
            available: 5,
            held: 0,
            sold: 5,
            total: 10,
            version: 3,
            epoch: 1,
            reservation_id: res2,
            order_id: order2,
            qty: 2,
          },
        }),
      ];

      await producer.send({
        messages: msgs.map((m) => ({
          topic: TOPICS.INVENTORY_EVENTS,
          key,
          value: JSON.stringify(m),
        })),
      });

      const unauth = await fetch(`${catalogUrl}/internal/ops/restock-suggestions`);
      expect(unauth.status).toBe(401);

      const expectedRow = await waitFor(async () => {
        const res = await fetch(
          `${catalogUrl}/internal/ops/restock-suggestions?windowMinutes=60&targetMinutes=120`,
          { headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN } },
        );
        if (res.status !== 200) {
          return false;
        }
        const body = (await res.json()) as {
          suggestions: Array<{
            store_id: string;
            product_id: string;
            name: string;
            available: number;
            sold_in_window: number;
            minutes_to_stockout: number;
            suggested_qty: number;
            urgency: string;
          }>;
        };
        return body.suggestions.find((s) => s.store_id === storeId && s.product_id === prodId) ?? false;
      }, 15_000);

      expect(expectedRow).toMatchObject({
        store_id: storeId,
        product_id: prodId,
        name: 'Restock Milk',
        available: 5,
        sold_in_window: 5,
        minutes_to_stockout: 60,
        suggested_qty: 5,
        urgency: 'warning',
      });

      // Replay must truncate stock_sales_events and rebuild exact sold_in_window=5.
      await catalog.pauseConsumer();
      try {
        await replayCatalogFromOffsetZero({
          pool: catalog.pool,
          redis,
          brokers: [broker],
          logger: createLogger({ service: 'catalog-restock-replay', level: 'silent' }),
        });
      } finally {
        await catalog.resumeConsumer();
      }

      const afterRes = await fetch(
        `${catalogUrl}/internal/ops/restock-suggestions?windowMinutes=60&targetMinutes=120`,
        { headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN } },
      );
      expect(afterRes.status).toBe(200);
      const afterBody = (await afterRes.json()) as {
        suggestions: Array<{
          store_id: string;
          product_id: string;
          sold_in_window: number;
          suggested_qty: number;
          available: number;
        }>;
      };
      const afterRow = afterBody.suggestions.find(
        (s) => s.store_id === storeId && s.product_id === prodId,
      );
      expect(afterRow).toMatchObject({
        store_id: storeId,
        product_id: prodId,
        available: 5,
        sold_in_window: 5,
        suggested_qty: 5,
      });
    } finally {
      await producer.close(true);
    }
  }, 60_000);
});
