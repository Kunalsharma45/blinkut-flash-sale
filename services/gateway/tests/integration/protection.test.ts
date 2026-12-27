import { Agent, createServer, request as httpRequest } from 'node:http';
import { createConnection, type Socket } from 'node:net';
import { resolve } from 'node:path';
import { Admin } from '@platformatic/kafka';
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import { RedpandaContainer, type StartedRedpandaContainer } from '@testcontainers/redpanda';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  ALL_DLQ_TOPICS,
  ALL_TOPICS,
  REDIS_KEYS,
  SOLD_OUT_TTL_MS,
  SOLD_OUT_WRITE_LUA,
  createPgPool,
  runMigrations,
  signAccessToken,
  type PgPool,
} from '@blinkut/shared';
import { createCatalogApp, type CatalogAppHandle } from '../../../catalog/src/app.js';
import { createInventoryApp, type InventoryAppHandle } from '../../../inventory/src/app.js';
import { createGatewayApp } from '../../src/app.js';

const JWT_SECRET = 'p5-test-jwt-secret-at-least-32-chars-long';
const SERVICE_TOKEN = 'p5-test-service-token-at-least-32-chars-x';

async function createPrewarmedAgent(
  targetUrl: string,
  count: number,
): Promise<{ agent: Agent; openSockets: number }> {
  const parsed = new URL(targetUrl);
  const port = Number(parsed.port);
  const host = parsed.hostname;
  const pool: Socket[] = [];
  const batchSize = 20;

  for (let i = 0; i < count; i += batchSize) {
    const size = Math.min(batchSize, count - i);
    const batch = await Promise.all(
      Array.from({ length: size }, () =>
        new Promise<Socket>((resolveSocket, rejectSocket) => {
          const sock = createConnection({ host, port });
          sock.setNoDelay(true);
          sock.once('connect', () => {
            sock.removeListener('error', rejectSocket);
            resolveSocket(sock);
          });
          sock.once('error', rejectSocket);
        }),
      ),
    );
    pool.push(...batch);
    await new Promise((r) => setTimeout(r, 2));
  }

  const agent = new Agent({ keepAlive: true, maxSockets: count, maxFreeSockets: count });
  const baseCreate = agent.createConnection.bind(agent);
  agent.createConnection = (options, onCreate) => {
    const pre = pool.pop();
    if (pre && !pre.destroyed) {
      return pre;
    }
    return baseCreate(options, onCreate);
  };

  const origDestroy = agent.destroy.bind(agent);
  agent.destroy = () => {
    while (pool.length > 0) {
      pool.pop()?.destroy();
    }
    origDestroy();
  };

  return { agent, openSockets: pool.length };
}

function postJsonKeepAlive(
  agent: Agent,
  url: string,
  body: Record<string, unknown>,
  headers: Record<string, string>,
): Promise<number> {
  const payload = Buffer.from(JSON.stringify(body), 'utf8');
  const parsed = new URL(url);
  return new Promise((resolvePromise, rejectPromise) => {
    const req = httpRequest(
      {
        hostname: parsed.hostname,
        port: parsed.port,
        path: `${parsed.pathname}${parsed.search}`,
        method: 'POST',
        agent,
        headers: {
          'content-type': 'application/json',
          'content-length': String(payload.length),
          ...headers,
        },
      },
      (res) => {
        res.resume();
        res.on('end', () => resolvePromise(res.statusCode ?? 0));
      },
    );
    req.on('error', rejectPromise);
    req.write(payload);
    req.end();
  });
}

describe('Phase 5 Gateway Spike Protection, Waiting Room & Isolation', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let adminPool: PgPool;
  let redis: Redis;
  let inventory: InventoryAppHandle;
  let catalog: CatalogAppHandle;
  let invUrl: string;
  let catalogUrl: string;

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
      applicationName: 'p5-admin',
      max: 4,
    });
    for (const db of ['inv_p5', 'cat_p5']) {
      await adminPool.query(`CREATE DATABASE ${db}`);
    }

    for (const t of [
      { db: 'inv_p5', dir: resolve(import.meta.dirname, '../../../inventory/migrations'), lock: 'p5i' },
      { db: 'cat_p5', dir: resolve(import.meta.dirname, '../../../catalog/migrations'), lock: 'p5c' },
    ]) {
      const p = createPgPool({ connectionString: makeDbUrl(t.db), applicationName: t.lock, max: 2 });
      try {
        await runMigrations({ pool: p, migrationsDir: t.dir, lockName: t.lock });
      } finally {
        await p.end();
      }
    }

    redis = new Redis(redisContainer.getConnectionUrl(), { protocol: 2, maxRetriesPerRequest: 1 });
    const broker = redpandaContainer.getBootstrapServers();
    const admin = new Admin({ clientId: 'p5-admin', bootstrapBrokers: [broker] });
    try {
      await admin.createTopics({ topics: [...ALL_TOPICS, ...ALL_DLQ_TOPICS], partitions: 3, replicas: 1 });
    } finally {
      await admin.close();
    }

    catalog = await createCatalogApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'catalog-p5',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('cat_p5'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      internalServiceToken: SERVICE_TOKEN,
      dbPoolMax: 10,
      cacheTtlBaseMs: 30_000,
      cacheTtlJitterMs: 5_000,
      staleWhileRevalidateMs: 5_000,
      startConsumer: true,
    });
    catalogUrl = await catalog.app.listen({ port: 0, host: '127.0.0.1' });

    inventory = await createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inventory-p5',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inv_p5'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 10_000,
      evalMaxUsers: 1_000,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 20,
      maxConcurrentReserves: 600,
      sweeperIntervalMs: 500,
      auditorIntervalMs: 60_000,
      catalogUrl,
      evalCatalogWaitTimeoutMs: 10_000,
      startRelay: true,
      startCommandConsumer: false,
    });
    invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });
  });

  afterAll(async () => {
    await inventory?.close();
    await catalog?.close();
    await redis?.quit();
    await adminPool?.end();
    await Promise.all([pgContainer?.stop(), redisContainer?.stop(), redpandaContainer?.stop()]);
  });

  it('enforces reserve check order: auth -> sold-out 409 -> rate limit -> waiting room -> DB, and blocks internal endpoints', async () => {
    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      inventoryUrls: [invUrl],
      catalogUrls: [catalogUrl],
      redisUrl: redisContainer.getConnectionUrl(),
      rateLimitUserCapacity: 3,
      rateLimitUserRefillPerSec: 1,
      rateLimitIpCapacity: 1000,
      rateLimitIpRefillPerSec: 1000,
      waitingRoomCapacity: 1,
      waitingRoomLeaseMs: 10_000,
    });
    const url = await gateway.listen({ port: 0, host: '127.0.0.1' });

    try {
      // Public gateway must NOT expose /metrics, /internal/*, or /admin/*
      for (const path of ['/metrics', '/internal/audit', '/internal/stats', '/admin/config']) {
        const res = await fetch(`${url}${path}`);
        expect(res.status, `expected 404 for ${path}`).toBe(404);
      }

      // 1. Auth checked first -> 401
      const noAuth = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', qty: 1 }),
      });
      expect(noAuth.status).toBe(401);

      const setupRes = await fetch(`${url}/api/eval/setup`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', stock: 10, users: 3 }),
      });
      expect(setupRes.status).toBe(200);
      const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

      // 2. Per-user token bucket (capacity=3) rejects 4th rapid request with 429 + Retry-After
      const statuses: number[] = [];
      for (let i = 0; i < 4; i += 1) {
        const r = await fetch(`${url}/api/cart/reserve`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${users[0]!.token}` },
          body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', qty: 1 }),
        });
        statuses.push(r.status);
        if (i === 3) {
          expect(r.headers.get('retry-after')).toBeTruthy();
        }
      }
      expect(statuses).toEqual([200, 200, 200, 429]);

      // 3. Waiting room (capacity=1): seed 1 active lease for user B, user C gets 429 + queue_position=1
      //    with NO new headers, remembers position on retry, and gets 409 immediately once sold out.
      await redis.zadd(REDIS_KEYS.waitingRoomActive('rl-s', 'rl-p'), Date.now() + 30_000, users[1]!.id);

      const q1 = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${users[2]!.token}` },
        body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', qty: 1 }),
      });
      expect(q1.status).toBe(429);
      expect(q1.headers.get('retry-after')).toBeTruthy();
      const q1Body = (await q1.json()) as { queue_position?: number };
      expect(q1Body.queue_position).toBe(1);

      // Add another user behind user C -> user C keeps position 1 on retry!
      const u4Token = await signAccessToken({ userId: 'u4-wq', role: 'user', secret: JWT_SECRET });
      const q2 = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${u4Token}` },
        body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', qty: 1 }),
      });
      expect(q2.status).toBe(429);
      expect(((await q2.json()) as { queue_position: number }).queue_position).toBe(2);

      const q1Retry = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${users[2]!.token}` },
        body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', qty: 1 }),
      });
      expect(q1Retry.status).toBe(429);
      expect(((await q1Retry.json()) as { queue_position: number }).queue_position).toBe(1);

      // Sold-out check runs BEFORE waiting room -> even queued user gets 409 immediately!
      await redis.eval(SOLD_OUT_WRITE_LUA, 1, REDIS_KEYS.soldOut('rl-s', 'rl-p'), 'sold_out', '999', String(SOLD_OUT_TTL_MS));
      const soldOutQueued = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${users[2]!.token}` },
        body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', qty: 1 }),
      });
      expect(soldOutQueued.status).toBe(409);

      // Clear sold-out + release active lease -> queued user C is admitted on retry!
      await redis.eval(SOLD_OUT_WRITE_LUA, 1, REDIS_KEYS.soldOut('rl-s', 'rl-p'), 'available', '1000', '60000');
      await redis.zrem(REDIS_KEYS.waitingRoomActive('rl-s', 'rl-p'), users[1]!.id);
      const admitted = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${users[2]!.token}` },
        body: JSON.stringify({ store_id: 'rl-s', product_id: 'rl-p', qty: 1 }),
      });
      expect(admitted.status).toBe(200);
    } finally {
      gateway.server.closeAllConnections();
      await gateway.close();
    }
  });

  it('burst of 500 concurrent reserves with protection + waiting room ON and NO retries gets zero 429s', async () => {
    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      inventoryUrls: [invUrl],
      catalogUrls: [catalogUrl],
      redisUrl: redisContainer.getConnectionUrl(),
    });
    gateway.server.keepAliveTimeout = 65_000;
    gateway.server.headersTimeout = 66_000;
    const url = await gateway.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });
    const { agent, openSockets } = await createPrewarmedAgent(url, 500);
    expect(openSockets).toBe(500);

    try {
      const setupRes = await fetch(`${url}/api/eval/setup`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ store_id: 'p5-burst', product_id: 'p5-prod', stock: 100, users: 500 }),
      });
      expect(setupRes.status).toBe(200);
      const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

      let inFlight = 0;
      let peakInFlight = 0;
      const responses = await Promise.all(
        users.map(async (u) => {
          inFlight += 1;
          if (inFlight > peakInFlight) {
            peakInFlight = inFlight;
          }
          try {
            return await postJsonKeepAlive(
              agent,
              `${url}/api/cart/reserve`,
              { store_id: 'p5-burst', product_id: 'p5-prod', qty: 1 },
              { authorization: `Bearer ${u.token}`, connection: 'keep-alive' },
            );
          } finally {
            inFlight -= 1;
          }
        }),
      );

      expect(peakInFlight).toBe(500);
      expect(responses.filter((s) => s === 200)).toHaveLength(100);
      expect(responses.filter((s) => s === 409)).toHaveLength(400);
      expect(responses.filter((s) => s === 429)).toHaveLength(0);
    } finally {
      agent.destroy();
      gateway.server.closeAllConnections();
      await gateway.close();
    }
  });

  it('catalog stays fast when inventory is slow (5s hang) or stopped', async () => {
    const setupRes = await fetch(`${invUrl}/internal/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-service-token': SERVICE_TOKEN },
      body: JSON.stringify({ store_id: 'p5-slow-cat', product_id: 'p5-cat-prod', stock: 8, users: 1 }),
    });
    expect(setupRes.status).toBe(200);

    // Slow inventory server that hangs for 5s per request
    const slowInv = createServer((_req, res) => {
      setTimeout(() => {
        res.statusCode = 503;
        res.end('slow');
      }, 5_000);
    });
    await new Promise<void>((res) => slowInv.listen(0, '127.0.0.1', () => res()));
    const addr = slowInv.address();
    const slowPort = typeof addr === 'object' && addr ? addr.port : 1;

    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: false,
      inventoryUrls: [`http://127.0.0.1:${slowPort}`],
      catalogUrls: [catalogUrl],
      redisUrl: redisContainer.getConnectionUrl(),
    });
    const url = await gateway.listen({ port: 0, host: '127.0.0.1' });

    try {
      const t0 = Date.now();
      const res = await fetch(`${url}/api/stores/p5-slow-cat/products`);
      const elapsed = Date.now() - t0;
      expect(res.status).toBe(200);
      expect(elapsed).toBeLessThan(300);
      const body = (await res.json()) as { products: Array<{ available: number }> };
      expect(body.products[0]?.available).toBe(8);
    } finally {
      gateway.server.closeAllConnections();
      await gateway.close();
      slowInv.closeAllConnections();
      await new Promise<void>((res) => slowInv.close(() => res()));
    }
  });

  it('prunes ghost queued users who never retry so new users are not stuck on 429', async () => {
    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      inventoryUrls: [invUrl],
      catalogUrls: [catalogUrl],
      redisUrl: redisContainer.getConnectionUrl(),
      waitingRoomCapacity: 1,
      waitingRoomLeaseMs: 10_000,
      waitingRoomQueueTtlMs: 60_000,
      waitingRoomQueueMemberTtlMs: 300,
    });
    const url = await gateway.listen({ port: 0, host: '127.0.0.1' });

    try {
      const setupRes = await fetch(`${url}/api/eval/setup`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ store_id: 'wq-ghost-s', product_id: 'wq-ghost-p', stock: 10, users: 3 }),
      });
      expect(setupRes.status).toBe(200);
      const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

      // Fill the single active slot with user 0.
      await redis.zadd(REDIS_KEYS.waitingRoomActive('wq-ghost-s', 'wq-ghost-p'), Date.now() + 30_000, users[0]!.id);

      // User 1 enters the queue (gets 429 queue_position=1) and then abandons (never retries).
      const ghost = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${users[1]!.token}` },
        body: JSON.stringify({ store_id: 'wq-ghost-s', product_id: 'wq-ghost-p', qty: 1 }),
      });
      expect(ghost.status).toBe(429);
      expect(((await ghost.json()) as { queue_position: number }).queue_position).toBe(1);

      // Wait past member TTL (300ms), keeping the queue TTL (60s) alive.
      await new Promise((r) => setTimeout(r, 450));

      // Free the active slot — ghost user 1 must be pruned so user 2 is admitted immediately (200, not 429!).
      await redis.zrem(REDIS_KEYS.waitingRoomActive('wq-ghost-s', 'wq-ghost-p'), users[0]!.id);
      const newcomer = await fetch(`${url}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${users[2]!.token}` },
        body: JSON.stringify({ store_id: 'wq-ghost-s', product_id: 'wq-ghost-p', qty: 1 }),
      });
      expect(newcomer.status).toBe(200);
    } finally {
      gateway.server.closeAllConnections();
      await gateway.close();
    }
  });
});
