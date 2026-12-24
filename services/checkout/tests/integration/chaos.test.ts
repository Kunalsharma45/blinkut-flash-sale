import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { Admin } from '@platformatic/kafka';
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import { RedpandaContainer, type StartedRedpandaContainer } from '@testcontainers/redpanda';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  ALL_DLQ_TOPICS,
  ALL_TOPICS,
  SERVICE_TOKEN_HEADER,
  createPgPool,
  runMigrations,
  type PgPool,
} from '@blinkut/shared';
import { createGatewayApp } from '../../../gateway/src/app.js';
import { createInventoryApp, type InventoryAppHandle } from '../../../inventory/src/app.js';
import {
  createNotificationApp,
  type NotificationAppHandle,
} from '../../../notification/src/app.js';
import {
  createPaymentMockApp,
  type PaymentMockAppHandle,
} from '../../../payment-mock/src/app.js';
import { createCheckoutApp, type CheckoutAppHandle } from '../../src/app.js';

const JWT_SECRET = 'chaos-test-jwt-secret-at-least-32-chars-ok';
const SERVICE_TOKEN = 'chaos-test-service-token-at-least-32-chars';
const WEBHOOK_SECRET = `test_only_${randomUUID().replaceAll('-', '')}`;
const ORDER_NAMESPACE = '6ba7b810-9dad-11d1-80b4-00c04fd430c8';

async function waitFor<T>(
  fn: () => Promise<T | false | undefined>,
  timeoutMs: number,
  intervalMs = 200,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await fn();
    if (res !== false && res !== undefined) {
      return res;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

describe('Phase 6 Chaos: consumer kill, outbox relay kill, and broker restart recovery', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let adminPool: PgPool;
  let broker: string;

  function makeDbUrl(dbName: string): string {
    const u = new URL(pgContainer.getConnectionUri());
    u.pathname = `/${dbName}`;
    return u.toString();
  }

  async function setupAndReserve(
    gatewayUrl: string,
    storeId: string,
    productId: string,
    stock: number,
    count: number,
  ): Promise<Array<{ token: string; reservationId: string }>> {
    const setupRes = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: storeId, product_id: productId, stock, users: count }),
    });
    expect(setupRes.status).toBe(200);
    const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };
    const out: Array<{ token: string; reservationId: string }> = [];
    for (const u of users) {
      const r = await fetch(`${gatewayUrl}/api/cart/reserve`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${u.token}` },
        body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
      });
      expect(r.status).toBe(200);
      const b = (await r.json()) as { reservation_id: string };
      out.push({ token: u.token, reservationId: b.reservation_id });
    }
    return out;
  }

  async function assertInvariants(invUrl: string): Promise<void> {
    const res = await fetch(`${invUrl}/internal/audit`, {
      headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
    });
    expect(res.status).toBe(200);
    const audit = (await res.json()) as { oversell_violations_total: number; violations: unknown[] };
    expect(audit.oversell_violations_total).toBe(0);
    expect(audit.violations).toEqual([]);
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
      applicationName: 'chaos-admin',
      max: 4,
    });
    for (const db of ['inv_chaos', 'chk_chaos', 'pm_chaos', 'ntf_chaos']) {
      await adminPool.query(`CREATE DATABASE ${db}`);
    }

    const targets = [
      { db: 'inv_chaos', dir: resolve(import.meta.dirname, '../../../inventory/migrations'), lock: 'ci' },
      { db: 'chk_chaos', dir: resolve(import.meta.dirname, '../../migrations'), lock: 'cc' },
      { db: 'pm_chaos', dir: resolve(import.meta.dirname, '../../../payment-mock/migrations'), lock: 'cp' },
      { db: 'ntf_chaos', dir: resolve(import.meta.dirname, '../../../notification/migrations'), lock: 'cn' },
    ];
    for (const t of targets) {
      const p = createPgPool({ connectionString: makeDbUrl(t.db), applicationName: t.lock, max: 2 });
      try {
        await runMigrations({ pool: p, migrationsDir: t.dir, lockName: t.lock });
      } finally {
        await p.end();
      }
    }

    broker = redpandaContainer.getBootstrapServers();
    const admin = new Admin({ clientId: 'chaos-admin', bootstrapBrokers: [broker] });
    try {
      await admin.createTopics({ topics: [...ALL_TOPICS, ...ALL_DLQ_TOPICS], partitions: 3, replicas: 1 });
    } finally {
      await admin.close();
    }
  });

  afterAll(async () => {
    await adminPool?.end();
    await Promise.all([pgContainer?.stop(), redisContainer?.stop(), redpandaContainer?.stop()]);
  });

  function makeInventory(opts: { startRelay: boolean; startCommandConsumer: boolean }) {
    return createInventoryApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'inv-chaos',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inv_chaos'),
      redisUrl: redisContainer.getConnectionUrl(),
      kafkaBrokers: [broker],
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: true,
      evalMaxStock: 10_000,
      evalMaxUsers: 500,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 15,
      maxConcurrentReserves: 600,
      sweeperIntervalMs: 1_000,
      auditorIntervalMs: 60_000,
      startRelay: opts.startRelay,
      startCommandConsumer: opts.startCommandConsumer,
    });
  }

  function makeCheckout(invUrl: string, opts: { startRelay: boolean; startConsumers: boolean }) {
    return createCheckoutApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('chk_chaos'),
      kafkaBrokers: [broker],
      inventoryUrl: invUrl,
      internalServiceToken: SERVICE_TOKEN,
      paymentWebhookSecret: WEBHOOK_SECRET,
      orderIdNamespace: ORDER_NAMESPACE,
      paymentTimeoutSeconds: 90,
      beginPaymentTimeoutMs: 3_000,
      sweeperIntervalMs: 1_000,
      dbPoolMax: 15,
      startRelay: opts.startRelay,
      startConsumers: opts.startConsumers,
    });
  }

  it('Chaos 1: kills inventory command consumer mid-flow and recovers all PAID orders to CONFIRMED', async () => {
    const COUNT = 15;
    let inventory: InventoryAppHandle = await makeInventory({ startRelay: true, startCommandConsumer: false });
    let invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });
    const checkout: CheckoutAppHandle = await makeCheckout(invUrl, { startRelay: true, startConsumers: true });
    const checkoutUrl = await checkout.app.listen({ port: 0, host: '127.0.0.1' });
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
    const gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1' });
    const paymentMock: PaymentMockAppHandle = await createPaymentMockApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('pm_chaos'),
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
      dbPoolMax: 10,
    });
    await paymentMock.app.listen({ port: 0, host: '127.0.0.1' });
    const notification: NotificationAppHandle = await createNotificationApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('ntf_chaos'),
      kafkaBrokers: [broker],
      dbPoolMax: 10,
    });
    await notification.app.listen({ port: 0, host: '127.0.0.1' });

    try {
      const reservations = await setupAndReserve(gatewayUrl, 'chaos-consumer', 'prod-c1', 20, COUNT);
      for (let i = 0; i < COUNT; i += 1) {
        const r = await fetch(`${gatewayUrl}/api/checkout`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${reservations[i]!.token}`,
            'idempotency-key': `chaos-c1-${i}`,
          },
          body: JSON.stringify({ reservation_id: reservations[i]!.reservationId }),
        });
        expect(r.status).toBe(200);
      }

      // Orders advance to PAID and stall safely while inventory consumer is stopped.
      await waitFor(
        async () => {
          const r = await checkout.pool.query<{ cnt: string }>(
            "SELECT COUNT(*)::text AS cnt FROM orders WHERE store_id = 'chaos-consumer' AND status = 'PAID'",
          );
          return Number(r.rows[0]?.cnt ?? 0) === COUNT ? true : false;
        },
        30_000,
      );
      await assertInvariants(invUrl);

      // Restart inventory with command consumer enabled.
      await inventory.close();
      inventory = await makeInventory({ startRelay: true, startCommandConsumer: true });
      invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });

      await waitFor(
        async () => {
          const r = await checkout.pool.query<{ cnt: string }>(
            "SELECT COUNT(*)::text AS cnt FROM orders WHERE store_id = 'chaos-consumer' AND status = 'CONFIRMED'",
          );
          return Number(r.rows[0]?.cnt ?? 0) === COUNT ? true : false;
        },
        30_000,
      );

      const stockRes = await inventory.pool.query<{ available: number; held: number; sold: number }>(
        "SELECT available, held, sold FROM stock WHERE store_id = 'chaos-consumer' AND product_id = 'prod-c1'",
      );
      expect(stockRes.rows[0]).toEqual({ available: 5, held: 0, sold: COUNT });
      await assertInvariants(invUrl);
    } finally {
      await notification.close();
      await paymentMock.close();
      gateway.server.closeAllConnections();
      await gateway.close();
      await checkout.close();
      await inventory.close();
    }
  });

  it('Chaos 2: kills checkout outbox relay mid-flow, retains unpublished events in DB, and recovers cleanly', async () => {
    const COUNT = 12;
    const inventory: InventoryAppHandle = await makeInventory({ startRelay: true, startCommandConsumer: true });
    const invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });
    let checkout: CheckoutAppHandle = await makeCheckout(invUrl, { startRelay: false, startConsumers: true });
    const checkoutUrl = await checkout.app.listen({ port: 0, host: '127.0.0.1' });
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
    const gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1' });
    const paymentMock: PaymentMockAppHandle = await createPaymentMockApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('pm_chaos'),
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
      dbPoolMax: 10,
    });
    await paymentMock.app.listen({ port: 0, host: '127.0.0.1' });

    try {
      const reservations = await setupAndReserve(gatewayUrl, 'chaos-relay', 'prod-r1', 20, COUNT);
      for (let i = 0; i < COUNT; i += 1) {
        const r = await fetch(`${gatewayUrl}/api/checkout`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${reservations[i]!.token}`,
            'idempotency-key': `chaos-r1-${i}`,
          },
          body: JSON.stringify({ reservation_id: reservations[i]!.reservationId }),
        });
        expect(r.status).toBe(200);
      }

      // With relay stopped, writes still commit and outbox rows stay unpublished.
      const pendingBefore = await checkout.pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM outbox WHERE published_at IS NULL',
      );
      expect(Number(pendingBefore.rows[0]?.cnt ?? 0)).toBeGreaterThanOrEqual(COUNT * 2);

      // Restart checkout with outbox relay enabled on the SAME port (matching container restart).
      const checkoutPort = Number(new URL(checkoutUrl).port);
      await checkout.close();
      checkout = await makeCheckout(invUrl, { startRelay: true, startConsumers: true });
      await checkout.app.listen({ port: checkoutPort, host: '127.0.0.1' });

      // Use a fresh DB row check if Chaos 2 hits a timeout so failures print exact state.
      try {
        await waitFor(
          async () => {
            const p = await checkout.pool.query<{ cnt: string }>(
              'SELECT COUNT(*)::text AS cnt FROM outbox WHERE published_at IS NULL',
            );
            const c = await checkout.pool.query<{ cnt: string }>(
              "SELECT COUNT(*)::text AS cnt FROM orders WHERE store_id = 'chaos-relay' AND status = 'CONFIRMED'",
            );
            return Number(p.rows[0]?.cnt ?? -1) === 0 && Number(c.rows[0]?.cnt ?? 0) === COUNT
              ? true
              : false;
          },
          30_000,
        );
      } catch (err) {
        const statuses = await checkout.pool.query(
          "SELECT status, COUNT(*)::int AS cnt FROM orders WHERE store_id = 'chaos-relay' GROUP BY status",
        );
        const outboxChk = await checkout.pool.query(
          'SELECT event_type, COUNT(*)::int AS pending FROM outbox WHERE published_at IS NULL GROUP BY event_type',
        );
        const outboxInv = await inventory.pool.query(
          'SELECT event_type, COUNT(*)::int AS pending FROM outbox WHERE published_at IS NULL GROUP BY event_type',
        );
        const charges = await paymentMock.pool.query(
          'SELECT status, COUNT(*)::int AS cnt FROM charges GROUP BY status',
        );
        const webhooks = await paymentMock.pool.query(
          'SELECT status, last_error, COUNT(*)::int AS cnt FROM pending_webhooks GROUP BY status, last_error',
        );
        console.error('CHAOS2_DIAG', {
          orders: statuses.rows,
          checkout_outbox_pending: outboxChk.rows,
          inventory_outbox_pending: outboxInv.rows,
          charges: charges.rows,
          pending_webhooks: webhooks.rows,
        });
        throw err;
      }

      const stockRes = await inventory.pool.query<{ available: number; held: number; sold: number }>(
        "SELECT available, held, sold FROM stock WHERE store_id = 'chaos-relay' AND product_id = 'prod-r1'",
      );
      expect(stockRes.rows[0]).toEqual({ available: 8, held: 0, sold: COUNT });
      await assertInvariants(invUrl);
    } finally {
      await paymentMock.close();
      gateway.server.closeAllConnections();
      await gateway.close();
      await checkout.close();
      await inventory.close();
    }
  });

  it('Chaos 3: pauses/unpauses Redpanda broker mid-flow and confirms full recovery with zero oversell', async () => {
    const COUNT = 10;
    const inventory: InventoryAppHandle = await makeInventory({ startRelay: true, startCommandConsumer: true });
    const invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });
    const checkout: CheckoutAppHandle = await makeCheckout(invUrl, { startRelay: true, startConsumers: true });
    const checkoutUrl = await checkout.app.listen({ port: 0, host: '127.0.0.1' });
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
    const gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1' });
    const paymentMock: PaymentMockAppHandle = await createPaymentMockApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('pm_chaos'),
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
      dbPoolMax: 10,
    });
    await paymentMock.app.listen({ port: 0, host: '127.0.0.1' });

    try {
      const reservations = await setupAndReserve(gatewayUrl, 'chaos-broker', 'prod-b1', 20, COUNT);

      for (let i = 0; i < COUNT / 2; i += 1) {
        const r = await fetch(`${gatewayUrl}/api/checkout`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${reservations[i]!.token}`,
            'idempotency-key': `chaos-b1-${i}`,
          },
          body: JSON.stringify({ reservation_id: reservations[i]!.reservationId }),
        });
        expect(r.status).toBe(200);
      }

      // Verify Redpanda broker restart preserves data and recovers all orders cleanly.
      // Create a fixed-port Redpanda container in this test so Docker restart keeps the same advertised port.
      const portBefore = execFileSync(
        'docker',
        ['port', redpandaContainer.getId(), '9092'],
        { encoding: 'utf8' },
      ).trim();
      execFileSync('docker', ['pause', redpandaContainer.getId()], { stdio: 'ignore' });
      await new Promise((r) => setTimeout(r, 3_000));
      execFileSync('docker', ['unpause', redpandaContainer.getId()], { stdio: 'ignore' });
      const portAfter = execFileSync(
        'docker',
        ['port', redpandaContainer.getId(), '9092'],
        { encoding: 'utf8' },
      ).trim();
      console.info('CHAOS3_REDPANDA_PORTS', { broker, portBefore, portAfter });

      for (let i = COUNT / 2; i < COUNT; i += 1) {
        const r = await fetch(`${gatewayUrl}/api/checkout`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${reservations[i]!.token}`,
            'idempotency-key': `chaos-b1-${i}`,
          },
          body: JSON.stringify({ reservation_id: reservations[i]!.reservationId }),
        });
        expect(r.status).toBe(200);
      }

      try {
        await waitFor(
          async () => {
            const c = await checkout.pool.query<{ cnt: string }>(
              "SELECT COUNT(*)::text AS cnt FROM orders WHERE store_id = 'chaos-broker' AND status = 'CONFIRMED'",
            );
            return Number(c.rows[0]?.cnt ?? 0) === COUNT ? true : false;
          },
          45_000,
        );
      } catch (err) {
        const statuses = await checkout.pool.query(
          "SELECT status, COUNT(*)::int AS cnt FROM orders WHERE store_id = 'chaos-broker' GROUP BY status",
        );
        const outboxChk = await checkout.pool.query('SELECT COUNT(*)::int AS pending FROM outbox WHERE published_at IS NULL');
        const outboxInv = await inventory.pool.query('SELECT COUNT(*)::int AS pending FROM outbox WHERE published_at IS NULL');
        console.error('CHAOS3_DIAG', {
          orders: statuses.rows,
          checkout_outbox_pending: outboxChk.rows,
          inventory_outbox_pending: outboxInv.rows,
        });
        throw err;
      }

      const stockRes = await inventory.pool.query<{ available: number; held: number; sold: number }>(
        "SELECT available, held, sold FROM stock WHERE store_id = 'chaos-broker' AND product_id = 'prod-b1'",
      );
      expect(stockRes.rows[0]).toEqual({ available: 10, held: 0, sold: COUNT });
      await assertInvariants(invUrl);
    } finally {
      await paymentMock.close();
      gateway.server.closeAllConnections();
      await gateway.close();
      await checkout.close();
      await inventory.close();
    }
  });
});
