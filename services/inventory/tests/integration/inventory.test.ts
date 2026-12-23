import { Agent, request as httpRequest } from 'node:http';
import { createConnection, type Socket } from 'node:net';
import { resolve } from 'node:path';
import { Admin } from '@platformatic/kafka';
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import { RedpandaContainer, type StartedRedpandaContainer } from '@testcontainers/redpanda';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  REDIS_KEYS,
  SERVICE_TOKEN_HEADER,
  SOLD_OUT_TTL_MS,
  SOLD_OUT_WRITE_LUA,
  TOPICS,
  createPgPool,
  dlqTopic,
  runMigrations,
  type PgPool,
} from '@blinkut/shared';
import { createGatewayApp } from '../../../gateway/src/app.js';
import { createInventoryApp, type InventoryAppHandle } from '../../src/app.js';
import { seedCatalogStock } from '../../src/seed.js';

const JWT_SECRET = 'integration-test-jwt-secret-at-least-32-chars';
const SERVICE_TOKEN = 'integration-test-internal-service-token-32ch';
const migrationsDir = resolve(import.meta.dirname, '../../migrations');

interface EvalSetupResponse {
  users: Array<{ id: string; token: string }>;
}

interface StockSnapshot {
  store_id: string;
  product_id: string;
  total: number;
  available: number;
  held: number;
  sold: number;
  version: number;
  epoch: number;
}

interface AuditSnapshot {
  violations: Array<{ store_id: string; product_id: string; issue: string }>;
  oversell_violations_total: number;
}

/**
 * Pre-opens `count` distinct TCP sockets in small batches (avoiding OS SYN
 * backlog drops such as Windows loopback SOMAXCONN) so a subsequent Promise.all
 * can transmit all `count` HTTP requests truly simultaneously.
 */
async function createPrewarmedAgent(
  url: string,
  count: number,
): Promise<{ agent: Agent; openSockets: number }> {
  const parsed = new URL(url);
  const port = Number(parsed.port || 80);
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
): Promise<{ status: number; headers: Record<string, string | undefined>; text: string }> {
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
        const chunks: Buffer[] = [];
        res.on('data', (chunk: Buffer) => chunks.push(chunk));
        res.on('end', () => {
          const respHeaders: Record<string, string | undefined> = {};
          for (const [k, v] of Object.entries(res.headers)) {
            respHeaders[k.toLowerCase()] = Array.isArray(v) ? v[0] : v;
          }
          resolvePromise({
            status: res.statusCode ?? 0,
            headers: respHeaders,
            text: Buffer.concat(chunks).toString('utf8'),
          });
        });
      },
    );
    req.on('error', rejectPromise);
    req.write(payload);
    req.end();
  });
}

async function reserveWithRetry429(params: {
  agent?: Agent;
  gatewayUrl: string;
  token: string;
  storeId: string;
  productId: string;
  qty: number;
  maxRetries?: number;
}): Promise<{
  status: number;
  reservationId?: string;
  retries429: number;
  replicaId?: string;
}> {
  const maxRetries = params.maxRetries ?? 30;
  let retries429 = 0;
  const localAgent = params.agent;

  for (let attempt = 0; attempt <= maxRetries; attempt += 1) {
    const res = localAgent
      ? await postJsonKeepAlive(
          localAgent,
          `${params.gatewayUrl}/api/cart/reserve`,
          {
            store_id: params.storeId,
            product_id: params.productId,
            qty: params.qty,
          },
          { authorization: `Bearer ${params.token}`, connection: 'keep-alive' },
        )
      : await fetch(`${params.gatewayUrl}/api/cart/reserve`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${params.token}`,
          },
          body: JSON.stringify({
            store_id: params.storeId,
            product_id: params.productId,
            qty: params.qty,
          }),
        }).then(async (r) => ({
          status: r.status,
          headers: {
            'x-inventory-replica': r.headers.get('x-inventory-replica') ?? undefined,
            'retry-after': r.headers.get('retry-after') ?? undefined,
          },
          text: await r.text(),
        }));

    const replicaId = res.headers['x-inventory-replica'];

    if (res.status === 429) {
      retries429 += 1;
      // Honor the server's Retry-After header (seconds) with small jitter instead of
      // tight-looping and starving the gateway event loop during bounded-queue shedding.
      const retryAfterSec = Number.parseFloat(res.headers['retry-after'] ?? '0.2');
      const baseMs = Number.isFinite(retryAfterSec) ? Math.min(2_000, Math.max(50, retryAfterSec * 1_000)) : 200;
      const jitterMs = Math.floor(Math.random() * 200);
      await new Promise((r) => setTimeout(r, baseMs + jitterMs));
      continue;
    }

    if (res.status === 200) {
      const body = JSON.parse(res.text) as { reservation_id: string };
      return { status: 200, reservationId: body.reservation_id, retries429, replicaId };
    }

    return { status: res.status, retries429, replicaId };
  }

  return { status: 429, retries429 };
}

describe('Phase 2 Inventory & Minimal Gateway (Testcontainers, 2 replicas)', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let pool: PgPool;
  let redis: Redis;
  let broker: string;
  let inv1: InventoryAppHandle;
  let inv2: InventoryAppHandle;
  let inv1Url: string;
  let inv2Url: string;
  let gatewayUrl: string;
  let closeGateway: () => Promise<void>;

  const internalHeaders = {
    'content-type': 'application/json',
    [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN,
  };

  async function getStock(storeId: string, productId: string): Promise<StockSnapshot> {
    const res = await fetch(
      `${inv1Url}/internal/stock/${encodeURIComponent(storeId)}/${encodeURIComponent(productId)}`,
      { headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN } },
    );
    expect(res.status).toBe(200);
    return (await res.json()) as StockSnapshot;
  }

  async function getAudit(): Promise<AuditSnapshot> {
    const res = await fetch(`${inv1Url}/internal/audit`, {
      headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
    });
    expect(res.status).toBe(200);
    return (await res.json()) as AuditSnapshot;
  }

  function getTotalDeadlocks(): number {
    return inv1.getDeadlocksTotal() + inv2.getDeadlocksTotal();
  }

  async function evalSetup(
    storeId: string,
    productId: string,
    stock: number,
    users: number,
  ): Promise<EvalSetupResponse> {
    const res = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: storeId, product_id: productId, stock, users }),
    });
    expect(res.status).toBe(200);
    return (await res.json()) as EvalSetupResponse;
  }

  beforeAll(async () => {
    [pgContainer, redisContainer, redpandaContainer] = await Promise.all([
      new PostgreSqlContainer('postgres:18.7-alpine')
        .withDatabase('inventory_db')
        .withUsername('inventory_svc')
        .withPassword('inventory_test_pw')
        .start(),
      new RedisContainer('redis:8.12.2-trixie').start(),
      new RedpandaContainer('redpandadata/redpanda:v26.3.2').start(),
    ]);

    const dbUrl = pgContainer.getConnectionUri();
    pool = createPgPool({
      connectionString: dbUrl,
      applicationName: 'blinkut-inv-test-harness',
      max: 10,
    });
    await runMigrations({ pool, migrationsDir, lockName: 'inventory-test' });

    redis = new Redis(redisContainer.getConnectionUrl(), { protocol: 2, maxRetriesPerRequest: 2 });
    broker = redpandaContainer.getBootstrapServers();

    const admin = new Admin({ clientId: 'inv-test-admin', bootstrapBrokers: [broker] });
    try {
      await admin.createTopics({
        topics: [TOPICS.INVENTORY_EVENTS, dlqTopic(TOPICS.INVENTORY_EVENTS)],
        partitions: 3,
        replicas: 1,
      });
    } finally {
      await admin.close();
    }

    const commonConfig = {
      databaseUrl: dbUrl,
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 100_000,
      evalMaxUsers: 2_000,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 15,
      maxConcurrentReserves: 600,
      sweeperIntervalMs: 100,
      auditorIntervalMs: 60_000,
      logLevel: 'silent' as const,
      startRelay: false,
    };

    inv1 = await createInventoryApp({ ...commonConfig, replicaId: 'inventory-1' });
    inv2 = await createInventoryApp({ ...commonConfig, replicaId: 'inventory-2' });

    inv1Url = await inv1.app.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });
    inv2Url = await inv2.app.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });

    const gateway = await createGatewayApp({
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      inventoryUrls: [inv1Url, inv2Url],
      logLevel: 'silent',
    });
    gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1', backlog: 4096 });
    closeGateway = () => {
      gateway.server.closeAllConnections();
      return gateway.close();
    };
  });

  afterAll(async () => {
    await closeGateway?.();
    await inv1?.close();
    await inv2?.close();
    await redis?.quit();
    await pool?.end();
    await Promise.all([
      pgContainer?.stop(),
      redisContainer?.stop(),
      redpandaContainer?.stop(),
    ]);
  });

  it('Test 1: stock 100, 1,000 concurrent reserves of qty 1 via HTTP gateway (2 inventory replicas)', async () => {
    const storeId = 'test1-store';
    const productId = 'test1-product';
    const { agent, openSockets } = await createPrewarmedAgent(gatewayUrl, 1000);
    expect(openSockets).toBe(1000);
    const { users } = await evalSetup(storeId, productId, 100, 1000);
    expect(users).toHaveLength(1000);

    let inFlight = 0;
    let peakInFlight = 0;

    try {
      const results = await Promise.all(
        users.map(async (u) => {
          inFlight += 1;
          if (inFlight > peakInFlight) {
            peakInFlight = inFlight;
          }
          try {
            return await reserveWithRetry429({
              agent,
              gatewayUrl,
              token: u.token,
              storeId,
              productId,
              qty: 1,
            });
          } finally {
            inFlight -= 1;
          }
        }),
      );

      const succeeded = results.filter((r) => r.status === 200);
      const soldOut = results.filter((r) => r.status === 409);
      const unexpected = results.filter((r) => r.status !== 200 && r.status !== 409);
      const replicasHit = new Set(results.map((r) => r.replicaId).filter(Boolean));

      expect(peakInFlight).toBe(1000);
      if (unexpected.length > 0) {
        console.error('TEST1_DIAGNOSTIC', {
          succeeded: succeeded.length,
          soldOut: soldOut.length,
          unexpected: unexpected.length,
          inv1: inv1.metrics.snapshot(),
          inv2: inv2.metrics.snapshot(),
        });
      }
      expect(unexpected).toEqual([]);
      expect(succeeded).toHaveLength(100);
      expect(soldOut).toHaveLength(900);
      expect(replicasHit.size).toBe(2);

      const snap = await getStock(storeId, productId);
      expect(snap.available).toBe(0);
      expect(snap.held).toBe(100);
      expect(snap.sold).toBe(0);
      expect(snap.total).toBe(100);

      const audit = await getAudit();
      expect(audit.oversell_violations_total).toBe(0);
      expect(audit.violations).toEqual([]);
      expect(getTotalDeadlocks()).toBe(0);
    } finally {
      agent.destroy();
    }
  });

  it('Test 1b (SPEC 8): burst of 500 truly concurrent reserves with NO retries sheds zero 429s', async () => {
    const storeId = 'burst500-int-store';
    const productId = 'burst500-int-product';
    const { agent, openSockets } = await createPrewarmedAgent(gatewayUrl, 500);
    expect(openSockets).toBe(500);
    const { users } = await evalSetup(storeId, productId, 100, 500);

    let inFlight = 0;
    let peakInFlight = 0;

    try {
      const results = await Promise.all(
        users.map(async (u) => {
          inFlight += 1;
          if (inFlight > peakInFlight) {
            peakInFlight = inFlight;
          }
          try {
            const res = await postJsonKeepAlive(
              agent,
              `${gatewayUrl}/api/cart/reserve`,
              { store_id: storeId, product_id: productId, qty: 1 },
              { authorization: `Bearer ${u.token}`, connection: 'keep-alive' },
            );
            return {
              status: res.status,
              replicaId: res.headers['x-inventory-replica'],
            };
          } finally {
            inFlight -= 1;
          }
        }),
      );

      const succeeded = results.filter((r) => r.status === 200);
      const soldOut = results.filter((r) => r.status === 409);
      const shed429 = results.filter((r) => r.status === 429);
      const unexpected = results.filter(
        (r) => r.status !== 200 && r.status !== 409 && r.status !== 429,
      );
      const replicasHit = new Set(results.map((r) => r.replicaId).filter(Boolean));

      expect(peakInFlight).toBe(500);
      expect(unexpected).toEqual([]);
      expect(shed429).toHaveLength(0);
      expect(succeeded).toHaveLength(100);
      expect(soldOut).toHaveLength(400);
      expect(replicasHit.size).toBe(2);

      const snap = await getStock(storeId, productId);
      expect(snap.available).toBe(0);
      expect(snap.held).toBe(100);
      expect(snap.sold).toBe(0);
      expect((await getAudit()).oversell_violations_total).toBe(0);
      expect(getTotalDeadlocks()).toBe(0);
    } finally {
      agent.destroy();
    }
  });

  it('enforces partial-qty sold-out rule, 404 unknown product, qty bounds, auth, and eval limits', async () => {
    const storeId = 'rules-store';
    const productId = 'rules-product';
    const { users } = await evalSetup(storeId, productId, 2, 3);

    // Unauthenticated reserve -> 401
    const unauth = await fetch(`${gatewayUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
    });
    expect(unauth.status).toBe(401);

    // Unknown product -> 404
    const unknown = await reserveWithRetry429({
      gatewayUrl,
      token: users[0]!.token,
      storeId,
      productId: 'does-not-exist',
      qty: 1,
    });
    expect(unknown.status).toBe(404);

    // Invalid qty -> 400
    for (const badQty of [0, -1, 11, 1.5]) {
      const bad = await reserveWithRetry429({
        gatewayUrl,
        token: users[0]!.token,
        storeId,
        productId,
        qty: badQty,
      });
      expect(bad.status).toBe(400);
    }

    // Request 5 while 2 remain -> 409 and MUST NOT mark Redis sold out
    const tooMany = await reserveWithRetry429({
      gatewayUrl,
      token: users[0]!.token,
      storeId,
      productId,
      qty: 5,
    });
    expect(tooMany.status).toBe(409);

    const redisState = await redis.hgetall(REDIS_KEYS.soldOut(storeId, productId));
    expect(redisState['state']).not.toBe('sold_out');

    // Reserve remaining 2 -> 200
    const ok = await reserveWithRetry429({
      gatewayUrl,
      token: users[1]!.token,
      storeId,
      productId,
      qty: 2,
    });
    expect(ok.status).toBe(200);

    // Now available is 0, so sold-out flag IS set with 1s TTL
    const afterSoldOut = await redis.hgetall(REDIS_KEYS.soldOut(storeId, productId));
    expect(afterSoldOut['state']).toBe('sold_out');
    const pttl = await redis.pttl(REDIS_KEYS.soldOut(storeId, productId));
    expect(pttl).toBeGreaterThan(0);
    expect(pttl).toBeLessThanOrEqual(SOLD_OUT_TTL_MS);

    // Eval setup rejects upper bound violations
    const overStock = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: 's', product_id: 'p', stock: 100_001, users: 1 }),
    });
    expect(overStock.status).toBe(400);

    const overUsers = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: 's', product_id: 'p', stock: 1, users: 2_001 }),
    });
    expect(overUsers.status).toBe(400);
  });

  it('Fix #4: release writes versioned available sentinel so stale sold_out cannot resurrect', async () => {
    const storeId = 'fix4-store';
    const productId = 'fix4-product';
    const { users } = await evalSetup(storeId, productId, 1, 2);

    const r1 = await reserveWithRetry429({
      gatewayUrl,
      token: users[0]!.token,
      storeId,
      productId,
      qty: 1,
    });
    expect(r1.status).toBe(200);
    const soldOutSnap = await getStock(storeId, productId);
    expect(soldOutSnap.available).toBe(0);

    const key = REDIS_KEYS.soldOut(storeId, productId);
    expect((await redis.hgetall(key))['state']).toBe('sold_out');

    // Release the reservation
    const rel = await fetch(`${inv1Url}/internal/reservations/${r1.reservationId}/release`, {
      method: 'POST',
      headers: internalHeaders,
      body: JSON.stringify({ reason: 'test_release' }),
    });
    expect(rel.status).toBe(200);

    const afterRelease = await redis.hgetall(key);
    expect(afterRelease['state']).toBe('available');
    expect(Number(afterRelease['version'])).toBeGreaterThan(soldOutSnap.version);

    // Simulate a late stale sold_out write carrying the older version
    const staleWrite = await redis.eval(
      SOLD_OUT_WRITE_LUA,
      1,
      key,
      'sold_out',
      String(soldOutSnap.version),
      String(SOLD_OUT_TTL_MS),
    );
    expect(staleWrite).toBe(0);
    expect((await redis.hgetall(key))['state']).toBe('available');

    // Next user can reserve cleanly
    const r2 = await reserveWithRetry429({
      gatewayUrl,
      token: users[1]!.token,
      storeId,
      productId,
      qty: 1,
    });
    expect(r2.status).toBe(200);
  });

  it('Fix #5: confirm and release never mutate stock belonging to a newer epoch', async () => {
    const storeId = 'epoch-store';
    const productId = 'epoch-product';
    const first = await evalSetup(storeId, productId, 10, 2);

    const r1 = await reserveWithRetry429({
      gatewayUrl,
      token: first.users[0]!.token,
      storeId,
      productId,
      qty: 3,
    });
    expect(r1.status).toBe(200);
    const beforeReset = await getStock(storeId, productId);

    // Reset via eval/setup -> epoch increments, version strictly increases
    await evalSetup(storeId, productId, 20, 1);
    const afterReset = await getStock(storeId, productId);
    expect(afterReset.epoch).toBeGreaterThan(beforeReset.epoch);
    expect(afterReset.version).toBeGreaterThan(beforeReset.version);
    expect(afterReset.available).toBe(20);
    expect(afterReset.held).toBe(0);
    expect(afterReset.sold).toBe(0);

    // Old reservation confirm and release must NOT alter epoch 2 stock
    const oldConfirm = await fetch(`${inv1Url}/internal/reservations/${r1.reservationId}/confirm`, {
      method: 'POST',
      headers: internalHeaders,
      body: JSON.stringify({}),
    });
    expect(oldConfirm.status).toBe(409);

    const oldRelease = await fetch(`${inv1Url}/internal/reservations/${r1.reservationId}/release`, {
      method: 'POST',
      headers: internalHeaders,
      body: JSON.stringify({ reason: 'late' }),
    });
    expect([200, 409]).toContain(oldRelease.status);

    const unchanged = await getStock(storeId, productId);
    expect(unchanged.available).toBe(20);
    expect(unchanged.held).toBe(0);
    expect(unchanged.sold).toBe(0);
    expect((await getAudit()).oversell_violations_total).toBe(0);
  });

  it('Test 2a: mixed reserve, release, expiry and confirm under concurrency keeps every invariant', async () => {
    const storeId = 'test2a-store';
    const productId = 'test2a-product';
    const initialStock = 60;
    const { users } = await evalSetup(storeId, productId, initialStock, 250);
    const deadlocksBefore = getTotalDeadlocks();

    const activeIds: string[] = [];
    const { agent: test2aAgent } = await createPrewarmedAgent(gatewayUrl, 250);

    // Run 250 concurrent operations mixing reserve, release, confirm, and forced expiry
    try {
      await Promise.all(
        users.map(async (u, idx) => {
          const res = await reserveWithRetry429({
            agent: test2aAgent,
            gatewayUrl,
            token: u.token,
            storeId,
            productId,
            qty: 1,
          });
        if (res.status !== 200 || !res.reservationId) {
          return;
        }
        const id = res.reservationId;
        const bucket = idx % 4;
        if (bucket === 0) {
          await fetch(`${idx % 2 === 0 ? inv1Url : inv2Url}/internal/reservations/${id}/confirm`, {
            method: 'POST',
            headers: internalHeaders,
            body: JSON.stringify({}),
          });
        } else if (bucket === 1) {
          await fetch(`${idx % 2 === 0 ? inv1Url : inv2Url}/internal/reservations/${id}/release`, {
            method: 'POST',
            headers: internalHeaders,
            body: JSON.stringify({ reason: 'user_cancelled' }),
          });
        } else if (bucket === 2) {
          // Force immediate expiry eligibility for sweeper
          await pool.query(
            "UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = $1",
            [id],
          );
        } else {
          activeIds.push(id);
        }
      }),
    );
    } finally {
      test2aAgent.destroy();
    }

    // Let sweeper process all expired rows
    await new Promise((r) => setTimeout(r, 800));

    const snap = await getStock(storeId, productId);
    expect(snap.available).toBeGreaterThanOrEqual(0);
    expect(snap.held).toBeGreaterThanOrEqual(0);
    expect(snap.sold).toBeGreaterThanOrEqual(0);
    expect(snap.available + snap.held + snap.sold).toBe(initialStock);

    const audit = await getAudit();
    expect(audit.oversell_violations_total).toBe(0);
    expect(audit.violations).toEqual([]);
    expect(getTotalDeadlocks() - deadlocksBefore).toBe(0);
  });

  it('Test 2b (Fix #1): concurrent confirm and expiry under load never deadlock or double-win', async () => {
    const storeId = 'test2b-store';
    const productId = 'test2b-product';
    const count = 200;
    const { users } = await evalSetup(storeId, productId, count, count);
    const deadlocksBefore = getTotalDeadlocks();

    const reserved = await Promise.all(
      users.map((u) =>
        reserveWithRetry429({
          gatewayUrl,
          token: u.token,
          storeId,
          productId,
          qty: 1,
        }),
      ),
    );
    const ids = reserved.map((r) => {
      expect(r.status).toBe(200);
      return r.reservationId!;
    });

    // Put all 200 reservations right on the expiry cliff and fire confirm across both replicas
    // simultaneously with the active 100ms TTL sweeper (and explicit concurrent sweep triggers).
    await pool.query(
      "UPDATE reservations SET expires_at = now() + interval '40 milliseconds' WHERE id = ANY($1::uuid[])",
      [ids],
    );

    const outcomes = await Promise.all([
      ...ids.map(async (id, i) => {
        if (i % 3 === 0) {
          await new Promise((r) => setTimeout(r, 45));
        }
        const target = i % 2 === 0 ? inv1Url : inv2Url;
        const res = await fetch(`${target}/internal/reservations/${id}/confirm`, {
          method: 'POST',
          headers: internalHeaders,
          body: JSON.stringify({}),
        });
        return { id, status: res.status };
      }),
      // Hammer sweeper directly from both replicas simultaneously
      (async () => {
        for (let k = 0; k < 20; k += 1) {
          await Promise.all([inv1.runSweepOnce(), inv2.runSweepOnce()]);
          await new Promise((r) => setTimeout(r, 10));
        }
        return { id: 'sweeper', status: 200 };
      })(),
    ]);

    // Finish any remaining expired rows
    await new Promise((r) => setTimeout(r, 300));
    await inv1.runSweepOnce();

    // Every confirm returned 200 (won before expiry) or 409 (lost to expiry) — never 500 or 429 deadlock
    for (const o of outcomes) {
      expect([200, 409]).toContain(o.status);
    }

    const dbRows = await pool.query<{ status: string; cnt: string }>(
      `SELECT status, COUNT(*)::text AS cnt
       FROM reservations
       WHERE id = ANY($1::uuid[])
       GROUP BY status`,
      [ids],
    );
    const counts = new Map(dbRows.rows.map((r) => [r.status, Number(r.cnt)]));
    const confirmedCount = counts.get('CONFIRMED') ?? 0;
    const expiredCount = counts.get('EXPIRED') ?? 0;
    expect(confirmedCount + expiredCount).toBe(count);

    const snap = await getStock(storeId, productId);
    expect(snap.held).toBe(0);
    expect(snap.sold).toBe(confirmedCount);
    expect(snap.available).toBe(expiredCount);
    expect(snap.available + snap.held + snap.sold).toBe(count);

    const audit = await getAudit();
    expect(audit.oversell_violations_total).toBe(0);
    expect(audit.violations).toEqual([]);
    expect(getTotalDeadlocks() - deadlocksBefore).toBe(0);
  });

  it('seed script creates 500 stores, 20 hot products, and exactly 50,000 units idempotently', async () => {
    await seedCatalogStock(pool, { reset: false });
    await seedCatalogStock(pool, { reset: false });

    const summary = await pool.query<{
      stores: string;
      products: string;
      rows: string;
      total_units: string;
      available_units: string;
    }>(
      `SELECT
         COUNT(DISTINCT store_id)::text AS stores,
         COUNT(DISTINCT product_id)::text AS products,
         COUNT(*)::text AS rows,
         SUM(total)::text AS total_units,
         SUM(available)::text AS available_units
       FROM stock
       WHERE store_id LIKE 'store-%' AND product_id LIKE 'prod-%'`,
    );

    expect(summary.rows[0]).toEqual({
      stores: '500',
      products: '20',
      rows: '10000',
      total_units: '50000',
      available_units: '50000',
    });
  });
});
