import { createHmac, randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { Admin, Producer, stringSerializers } from '@platformatic/kafka';
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import { RedpandaContainer, type StartedRedpandaContainer } from '@testcontainers/redpanda';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  ALL_DLQ_TOPICS,
  ALL_TOPICS,
  SERVICE_TOKEN_HEADER,
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  createPgPool,
  runMigrations,
  uuidv5,
  type PgPool,
} from '@blinkut/shared';
import { createGatewayApp } from '../../../gateway/src/app.js';
import { createInventoryApp, type InventoryAppHandle } from '../../../inventory/src/app.js';
import { createNotificationApp, type NotificationAppHandle } from '../../../notification/src/app.js';
import { createPaymentMockApp, type PaymentMockAppHandle } from '../../../payment-mock/src/app.js';
import { createCheckoutApp, type CheckoutAppHandle } from '../../src/app.js';

const JWT_SECRET = 'saga-test-jwt-secret-at-least-32-chars-long';
const SERVICE_TOKEN = 'saga-test-service-token-at-least-32-chars';
const WEBHOOK_SECRET = `test_only_${randomUUID().replaceAll('-', '')}`;
const ORDER_NAMESPACE = '6ba7b810-9dad-11d1-80b4-00c04fd430c8';

function signWebhook(rawBody: string, secret: string, timestampSec = Math.floor(Date.now() / 1000)): string {
  const mac = createHmac('sha256', secret).update(`${timestampSec}.${rawBody}`).digest('hex');
  return `t=${timestampSec},v1=${mac}`;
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

describe('Phase 3 Checkout Saga, Payment Mock & Notification (Tests 3-6)', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let adminPool: PgPool;
  let inventory: InventoryAppHandle;
  let checkout: CheckoutAppHandle;
  let paymentMock: PaymentMockAppHandle;
  let notification: NotificationAppHandle;
  let invUrl: string;
  let checkoutUrl: string;
  let paymentMockUrl: string;
  let gatewayUrl: string;
  let closeGateway: () => Promise<void>;

  const svcHeaders = {
    'content-type': 'application/json',
    [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN,
  };

  function makeDbUrl(dbName: string): string {
    const u = new URL(pgContainer.getConnectionUri());
    u.pathname = `/${dbName}`;
    return u.toString();
  }

  async function setupAndReserve(
    storeId: string,
    productId: string,
    stock: number,
    userCount = 1,
  ): Promise<{ users: Array<{ id: string; token: string }>; reservationId: string }> {
    const setupRes = await fetch(`${gatewayUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ store_id: storeId, product_id: productId, stock, users: userCount }),
    });
    expect(setupRes.status).toBe(200);
    const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

    const reserveRes = await fetch(`${gatewayUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${users[0]!.token}`,
      },
      body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
    });
    expect(reserveRes.status).toBe(200);
    const { reservation_id: reservationId } = (await reserveRes.json()) as { reservation_id: string };
    return { users, reservationId };
  }

  async function getOrder(token: string, orderId: string) {
    const res = await fetch(`${gatewayUrl}/api/orders/${orderId}`, {
      headers: { authorization: `Bearer ${token}` },
    });
    return { status: res.status, body: (await res.json()) as { id?: string; status?: string } };
  }

  async function getStock(storeId: string, productId: string) {
    const res = await fetch(
      `${invUrl}/internal/stock/${encodeURIComponent(storeId)}/${encodeURIComponent(productId)}`,
      { headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN } },
    );
    expect(res.status).toBe(200);
    return (await res.json()) as { available: number; held: number; sold: number; total: number };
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
      applicationName: 'saga-test-admin',
      max: 4,
    });

    const dbs = ['inventory_db', 'checkout_db', 'payment_mock_db', 'notification_db'];
    for (const db of dbs) {
      await adminPool.query(`CREATE DATABASE ${db}`);
    }

    const migrationTargets = [
      { db: 'inventory_db', dir: resolve(import.meta.dirname, '../../../inventory/migrations'), lock: 'inv' },
      { db: 'checkout_db', dir: resolve(import.meta.dirname, '../../migrations'), lock: 'chk' },
      { db: 'payment_mock_db', dir: resolve(import.meta.dirname, '../../../payment-mock/migrations'), lock: 'pm' },
      { db: 'notification_db', dir: resolve(import.meta.dirname, '../../../notification/migrations'), lock: 'ntf' },
    ];
    for (const t of migrationTargets) {
      const p = createPgPool({ connectionString: makeDbUrl(t.db), applicationName: `mig-${t.lock}`, max: 2 });
      try {
        await runMigrations({ pool: p, migrationsDir: t.dir, lockName: t.lock });
      } finally {
        await p.end();
      }
    }

    const broker = redpandaContainer.getBootstrapServers();
    const admin = new Admin({ clientId: 'saga-test-admin', bootstrapBrokers: [broker] });
    try {
      await admin.createTopics({
        topics: [...ALL_TOPICS, ...ALL_DLQ_TOPICS],
        partitions: 3,
        replicas: 1,
      });
    } finally {
      await admin.close();
    }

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
      evalMaxStock: 10_000,
      evalMaxUsers: 100,
      maxReserveQty: 10,
      reservationTtlSeconds: 120,
      safetyDeadlineSeconds: 180,
      dbPoolMax: 10,
      maxConcurrentReserves: 200,
      sweeperIntervalMs: 250,
      auditorIntervalMs: 60_000,
      startRelay: true,
      startCommandConsumer: true,
    });
    invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });

    checkout = await createCheckoutApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('checkout_db'),
      kafkaBrokers: [broker],
      inventoryUrl: invUrl,
      internalServiceToken: SERVICE_TOKEN,
      paymentWebhookSecret: WEBHOOK_SECRET,
      orderIdNamespace: ORDER_NAMESPACE,
      paymentTimeoutSeconds: 60,
      beginPaymentTimeoutMs: 1_000,
      sweeperIntervalMs: 250,
      dbPoolMax: 15,
    });
    checkoutUrl = await checkout.app.listen({ port: 0, host: '127.0.0.1' });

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
    gatewayUrl = await gateway.listen({ port: 0, host: '127.0.0.1' });
    closeGateway = () => {
      gateway.server.closeAllConnections();
      return gateway.close();
    };

    // Start payment-mock with autoWebhooksEnabled toggled OFF during manual webhook tests
    // (we also verify default is ON in its own assertion).
    paymentMock = await createPaymentMockApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('payment_mock_db'),
      kafkaBrokers: [broker],
      webhookUrl: `${gatewayUrl}/api/payments/webhook`,
      paymentWebhookSecret: WEBHOOK_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      delayMinMs: 50,
      delayMaxMs: 100,
      failureRate: 0,
      duplicateRate: 0,
      droppedRate: 0,
      autoWebhooksEnabled: true,
      dbPoolMax: 10,
    });
    paymentMockUrl = await paymentMock.app.listen({ port: 0, host: '127.0.0.1' });

    notification = await createNotificationApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('notification_db'),
      kafkaBrokers: [broker],
      dbPoolMax: 10,
    });
    await notification.app.listen({ port: 0, host: '127.0.0.1' });
  });

  afterAll(async () => {
    await notification?.close();
    await paymentMock?.close();
    await closeGateway?.();
    await checkout?.close();
    await inventory?.close();
    await adminPool?.end();
    await Promise.all([
      pgContainer?.stop(),
      redisContainer?.stop(),
      redpandaContainer?.stop(),
    ]);
  });

  it('payment-mock defaults autoWebhooksEnabled to ON and allows admin toggle', async () => {
    const get1 = await fetch(`${paymentMockUrl}/admin/config`, {
      headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
    });
    expect(get1.status).toBe(200);
    expect(((await get1.json()) as { autoWebhooksEnabled: boolean }).autoWebhooksEnabled).toBe(true);

    const put = await fetch(`${paymentMockUrl}/admin/config`, {
      method: 'PUT',
      headers: svcHeaders,
      body: JSON.stringify({ autoWebhooksEnabled: false }),
    });
    expect(put.status).toBe(200);
    expect(((await put.json()) as { autoWebhooksEnabled: boolean }).autoWebhooksEnabled).toBe(false);
  });

  it('Test 3: 50 concurrent checkouts with one Idempotency-Key create one order and one charge', async () => {
    const { users, reservationId } = await setupAndReserve('t3-store', 't3-prod', 5, 2);
    const token = users[0]!.token;
    const expectedOrderId = uuidv5(reservationId, ORDER_NAMESPACE);
    const key = 'idem-test-3-key';

    // Missing Idempotency-Key -> 400
    const missingKey = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${token}` },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    expect(missingKey.status).toBe(400);

    // Another user cannot check out someone else's reservation -> 403
    const otherUser = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${users[1]!.token}`,
        'idempotency-key': 'other-user-key',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    expect(otherUser.status).toBe(403);

    const responses = await Promise.all(
      Array.from({ length: 50 }, () =>
        fetch(`${gatewayUrl}/api/checkout`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${token}`,
            'idempotency-key': key,
          },
          body: JSON.stringify({ reservation_id: reservationId }),
        }).then(async (r) => ({
          status: r.status,
          body: (await r.json()) as { id: string; status: string },
        })),
      ),
    );

    for (const r of responses) {
      expect(r.status).toBe(200);
      expect(r.body.id).toBe(expectedOrderId);
      expect(r.body.status).toBe('PENDING_PAYMENT');
    }

    // Same key with different body -> 422
    const mismatch = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': key,
      },
      body: JSON.stringify({ reservation_id: randomUUID() }),
    });
    expect(mismatch.status).toBe(422);

    // New key for already-used reservation -> 409
    const reusedRes = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': 'new-key-same-res',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    expect(reusedRes.status).toBe(409);

    // Exactly 1 order in checkout_db and exactly 1 charge in payment_mock_db
    const orderCnt = await checkout.pool.query<{ cnt: string }>(
      'SELECT COUNT(*)::text AS cnt FROM orders WHERE reservation_id = $1',
      [reservationId],
    );
    expect(orderCnt.rows[0]?.cnt).toBe('1');

    await waitFor(async () => {
      const r = await paymentMock.pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM charges WHERE order_id = $1',
        [expectedOrderId],
      );
      return r.rows[0]?.cnt === '1' ? true : false;
    });
  });

  it('Test 4: same signed success webhook 20 times results in exactly one confirm', async () => {
    const { users, reservationId } = await setupAndReserve('t4-store', 't4-prod', 5, 1);
    const token = users[0]!.token;

    const co = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': 't4-key',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    expect(co.status).toBe(200);
    const { id: orderId } = (await co.json()) as { id: string };

    const rawBody = JSON.stringify({
      event_id: `evt-${randomUUID()}`,
      type: 'payment.succeeded',
      order_id: orderId,
      payment_id: `pay-${randomUUID()}`,
      created_at: new Date().toISOString(),
    });
    const sig = signWebhook(rawBody, WEBHOOK_SECRET);

    const results = await Promise.all(
      Array.from({ length: 20 }, () =>
        fetch(`${gatewayUrl}/api/payments/webhook`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', 'x-signature': sig },
          body: rawBody,
        }).then((r) => r.status),
      ),
    );
    expect(results.every((s) => s === 200)).toBe(true);

    await waitFor(async () => {
      const o = await getOrder(token, orderId);
      return o.body.status === 'CONFIRMED' ? true : false;
    });

    const stock = await getStock('t4-store', 't4-prod');
    expect(stock.available).toBe(4);
    expect(stock.held).toBe(0);
    expect(stock.sold).toBe(1);

    const confirmedHistory = await checkout.pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM order_history WHERE order_id = $1 AND to_status = 'CONFIRMED'",
      [orderId],
    );
    expect(confirmedHistory.rows[0]?.cnt).toBe('1');

    // Notification service recorded order.confirmed
    await waitFor(async () => {
      const n = await notification.pool.query<{ cnt: string }>(
        "SELECT COUNT(*)::text AS cnt FROM notifications WHERE order_id = $1 AND event_type = 'order.confirmed'",
        [orderId],
      );
      return Number(n.rows[0]?.cnt ?? 0) >= 1 ? true : false;
    });
  });

  it('Test 5: rejects bad signatures, tampered raw bytes, and stale timestamps (401)', async () => {
    const { users, reservationId } = await setupAndReserve('t5-store', 't5-prod', 3, 1);
    const token = users[0]!.token;

    const co = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': 't5-key',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    const { id: orderId } = (await co.json()) as { id: string };

    const canonical = JSON.stringify({
      event_id: `evt-${randomUUID()}`,
      type: 'payment.succeeded',
      order_id: orderId,
      payment_id: 'pay-t5',
      created_at: new Date().toISOString(),
    });

    // Wrong secret
    const badSig = await fetch(`${gatewayUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhook(canonical, 'wrong-secret') },
      body: canonical,
    });
    expect(badSig.status).toBe(401);

    // Extra whitespace invalidates HMAC over raw bytes
    const tampered = await fetch(`${gatewayUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhook(canonical, WEBHOOK_SECRET) },
      body: ` ${canonical}`,
    });
    expect(tampered.status).toBe(401);

    // Stale timestamp (> 300s old)
    const oldTs = Math.floor(Date.now() / 1000) - 301;
    const stale = await fetch(`${gatewayUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhook(canonical, WEBHOOK_SECRET, oldTs) },
      body: canonical,
    });
    expect(stale.status).toBe(401);

    // Order remains PENDING_PAYMENT
    const order = await getOrder(token, orderId);
    expect(order.body.status).toBe('PENDING_PAYMENT');
  });

  it('Test 6a: payment.failed cancels order and releases stock', async () => {
    const { users, reservationId } = await setupAndReserve('t6a-store', 't6a-prod', 2, 1);
    const token = users[0]!.token;

    const co = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': 't6a-key',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    const { id: orderId } = (await co.json()) as { id: string };

    // Alternate body shape using `status` and `data.order_id`
    const rawBody = JSON.stringify({
      event_id: `evt-${randomUUID()}`,
      status: 'failed',
      payment_id: 'pay-t6a',
      data: { order_id: orderId },
    });
    const wh = await fetch(`${gatewayUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhook(rawBody, WEBHOOK_SECRET) },
      body: rawBody,
    });
    expect(wh.status).toBe(200);

    await waitFor(async () => {
      const o = await getOrder(token, orderId);
      const s = await getStock('t6a-store', 't6a-prod');
      return o.body.status === 'CANCELLED' && s.available === 2 && s.held === 0 ? true : false;
    });
  });

  it('Test 6b & 6c: payment timeout cancels and releases stock; late success refunds via payment.events', async () => {
    const { users, reservationId } = await setupAndReserve('t6bc-store', 't6bc-prod', 2, 1);
    const token = users[0]!.token;

    const co = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': 't6bc-key',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    const { id: orderId } = (await co.json()) as { id: string };

    // Force payment deadline elapsed to exercise timeout sweeper deterministically
    await checkout.pool.query(
      "UPDATE orders SET payment_deadline_at = now() - interval '1 second' WHERE id = $1",
      [orderId],
    );

    await waitFor(async () => {
      const o = await getOrder(token, orderId);
      const s = await getStock('t6bc-store', 't6bc-prod');
      return (o.body.status === 'CANCELLED' || o.body.status === 'REFUNDED') &&
        s.available === 2 &&
        s.held === 0
        ? true
        : false;
    });

    // Now late payment.succeeded arrives -> MUST refund via payment.events, NEVER sell stock
    const rawBody = JSON.stringify({
      event_id: `evt-late-${randomUUID()}`,
      type: 'payment.succeeded',
      order_id: orderId,
      payment_id: 'pay-late-t6c',
      created_at: new Date().toISOString(),
    });
    const wh = await fetch(`${gatewayUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhook(rawBody, WEBHOOK_SECRET) },
      body: rawBody,
    });
    expect(wh.status).toBe(200);

    await waitFor(async () => {
      const o = await getOrder(token, orderId);
      return o.body.status === 'REFUNDED' ? true : false;
    });

    const stock = await getStock('t6bc-store', 't6bc-prod');
    expect(stock.available).toBe(2);
    expect(stock.held).toBe(0);
    expect(stock.sold).toBe(0);

    const refunds = await paymentMock.pool.query<{ cnt: string }>(
      'SELECT COUNT(*)::text AS cnt FROM refunds WHERE order_id = $1',
      [orderId],
    );
    expect(refunds.rows[0]?.cnt).toBe('1');
  });

  it('Test 6d: rejected inventory confirm triggers refund instead of overselling', async () => {
    const { users, reservationId } = await setupAndReserve('t6d-store', 't6d-prod', 1, 1);
    const token = users[0]!.token;

    const co = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': 't6d-key',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    const { id: orderId } = (await co.json()) as { id: string };

    // Simulate broker outage > 180s safety deadline: expire the reservation on inventory.
    // Wait via polling because the 250ms background sweeper may already hold the row lock
    // (FOR UPDATE SKIP LOCKED) when runSweepOnce() runs concurrently.
    await inventory.pool.query(
      "UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = $1",
      [reservationId],
    );
    await waitFor(async () => {
      await inventory.runSweepOnce();
      const s = await getStock('t6d-store', 't6d-prod');
      return s.available === 1 && s.held === 0 ? true : false;
    });

    // Webhook succeeds anyway -> inventory rejects confirm -> checkout refunds
    const rawBody = JSON.stringify({
      event_id: `evt-rej-${randomUUID()}`,
      type: 'payment.succeeded',
      order_id: orderId,
      payment_id: 'pay-t6d',
      created_at: new Date().toISOString(),
    });
    const wh = await fetch(`${gatewayUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhook(rawBody, WEBHOOK_SECRET) },
      body: rawBody,
    });
    expect(wh.status).toBe(200);

    await waitFor(async () => {
      const o = await getOrder(token, orderId);
      return o.body.status === 'REFUNDED' ? true : false;
    });

    const finalStock = await getStock('t6d-store', 't6d-prod');
    expect(finalStock.available).toBe(1);
    expect(finalStock.held).toBe(0);
    expect(finalStock.sold).toBe(0);
  });

  it('Test 3b: inventory unavailable returns 503 with Retry-After and does not poison Idempotency-Key', async () => {
    const { users, reservationId } = await setupAndReserve('t3b-store', 't3b-prod', 2, 1);
    const token = users[0]!.token;
    const key = 't3b-retry-after-503';

    // Point a temporary checkout instance at an unreachable port on the same DB.
    const degradedCheckout = await createCheckoutApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('checkout_db'),
      kafkaBrokers: [redpandaContainer.getBootstrapServers()],
      inventoryUrl: 'http://127.0.0.1:1',
      internalServiceToken: SERVICE_TOKEN,
      paymentWebhookSecret: WEBHOOK_SECRET,
      orderIdNamespace: ORDER_NAMESPACE,
      paymentTimeoutSeconds: 60,
      beginPaymentTimeoutMs: 500,
      sweeperIntervalMs: 60_000,
      dbPoolMax: 5,
      startRelay: false,
      startConsumers: false,
    });
    const degradedUrl = await degradedCheckout.app.listen({ port: 0, host: '127.0.0.1' });

    try {
      const failRes = await fetch(`${degradedUrl}/internal/checkout`, {
        method: 'POST',
        headers: {
          ...svcHeaders,
          'x-user-id': users[0]!.id,
          'idempotency-key': key,
        },
        body: JSON.stringify({ reservation_id: reservationId }),
      });
      expect(failRes.status).toBe(503);
      expect(failRes.headers.get('retry-after')).toBeTruthy();
    } finally {
      await degradedCheckout.close();
    }

    // Retry with the exact same Idempotency-Key against healthy checkout -> 200.
    const okRes = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': key,
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    expect(okRes.status).toBe(200);
    const body = (await okRes.json()) as { id: string; status: string };
    expect(body.id).toBe(uuidv5(reservationId, ORDER_NAMESPACE));
    expect(body.status).toBe('PENDING_PAYMENT');
  });

  it('Test 6e: timeout cancel refunds an already-charged order with lost webhook and late success creates only one refund', async () => {
    const prevCfgRes = await fetch(`${paymentMockUrl}/admin/config`, {
      headers: { [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
    });
    const prevCfg = (await prevCfgRes.json()) as Record<string, unknown>;

    try {
      const cfgRes = await fetch(`${paymentMockUrl}/admin/config`, {
        method: 'PUT',
        headers: svcHeaders,
        body: JSON.stringify({
          autoWebhooksEnabled: true,
          delayMinMs: 60_000,
          delayMaxMs: 60_000,
          failureRate: 0,
          droppedRate: 0,
        }),
      });
      expect(cfgRes.status).toBe(200);

      const { users, reservationId } = await setupAndReserve('t6e-store', 't6e-prod', 2, 1);
      const token = users[0]!.token;

      const co = await fetch(`${gatewayUrl}/api/checkout`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${token}`,
          'idempotency-key': 't6e-key',
        },
        body: JSON.stringify({ reservation_id: reservationId }),
      });
      expect(co.status).toBe(200);
      const { id: orderId } = (await co.json()) as { id: string };

      // Wait until payment-mock committed the SUCCEEDED charge (webhook still pending/undelivered).
      await waitFor(async () => {
        const c = await paymentMock.pool.query<{ status: string }>(
          'SELECT status FROM charges WHERE order_id = $1',
          [orderId],
        );
        return c.rows[0]?.status === 'SUCCEEDED' ? true : false;
      });

      // Trigger timeout cancel while the webhook is still lost/undelivered.
      await checkout.pool.query(
        "UPDATE orders SET payment_deadline_at = now() - interval '1 second' WHERE id = $1",
        [orderId],
      );

      // Timeout cancel must emit void/refund command -> payment-mock refunds -> order becomes REFUNDED.
      await waitFor(async () => {
        const o = await getOrder(token, orderId);
        const s = await getStock('t6e-store', 't6e-prod');
        return o.body.status === 'REFUNDED' && s.available === 2 && s.held === 0 && s.sold === 0
          ? true
          : false;
      });

      // Now a late payment.succeeded webhook arrives -> must NOT create a second refund.
      const rawBody = JSON.stringify({
        event_id: `evt-late-t6e-${randomUUID()}`,
        type: 'payment.succeeded',
        order_id: orderId,
        payment_id: 'pay-late-t6e',
        created_at: new Date().toISOString(),
      });
      const wh = await fetch(`${gatewayUrl}/api/payments/webhook`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-signature': signWebhook(rawBody, WEBHOOK_SECRET) },
        body: rawBody,
      });
      expect(wh.status).toBe(200);

      // Allow consumer turn to run if anything were mistakenly emitted.
      await new Promise((r) => setTimeout(r, 400));

      const refunds = await paymentMock.pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM refunds WHERE order_id = $1',
        [orderId],
      );
      expect(refunds.rows[0]?.cnt).toBe('1');

      const refundedHistory = await checkout.pool.query<{ cnt: string }>(
        "SELECT COUNT(*)::text AS cnt FROM order_history WHERE order_id = $1 AND to_status = 'REFUNDED'",
        [orderId],
      );
      expect(refundedHistory.rows[0]?.cnt).toBe('1');

      const finalOrder = await getOrder(token, orderId);
      expect(finalOrder.body.status).toBe('REFUNDED');
    } finally {
      await fetch(`${paymentMockUrl}/admin/config`, {
        method: 'PUT',
        headers: svcHeaders,
        body: JSON.stringify(prevCfg),
      });
    }
  });

  it('Test 6f: payment-mock refuses to charge later when void arrives before payment.requested', async () => {
    const orderId = randomUUID();
    const reservationId = randomUUID();
    const key = buildPartitionKey('t6f-store', 't6f-prod');

    const producer = new Producer<string, string, string, string>({
      clientId: 'saga-test-void-order',
      bootstrapBrokers: [redpandaContainer.getBootstrapServers()],
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
    });

    try {
      const voidEnv = createEventEnvelope({
        type: 'payment.void.requested',
        correlation_id: `corr-${orderId}`,
        causation_id: null,
        key,
        aggregate_version: 2,
        data: {
          order_id: orderId,
          user_id: 'u-t6f',
          reservation_id: reservationId,
          store_id: 't6f-store',
          product_id: 't6f-prod',
          qty: 1,
          reason: 'payment_timeout',
        },
      });
      await producer.send({
        messages: [{ topic: TOPICS.PAYMENT_COMMANDS, key, value: JSON.stringify(voidEnv) }],
      });

      await waitFor(async () => {
        const c = await paymentMock.pool.query<{ status: string }>(
          'SELECT status FROM charges WHERE order_id = $1',
          [orderId],
        );
        return c.rows[0]?.status === 'VOIDED' ? true : false;
      }, 8_000);

      // Delayed payment.requested arrives after void -> must NOT charge or enqueue webhook.
      const payEnv = createEventEnvelope({
        type: 'payment.requested',
        correlation_id: `corr-${orderId}`,
        causation_id: null,
        key,
        aggregate_version: 1,
        data: {
          order_id: orderId,
          user_id: 'u-t6f',
          reservation_id: reservationId,
          store_id: 't6f-store',
          product_id: 't6f-prod',
          qty: 1,
        },
      });
      await producer.send({
        messages: [{ topic: TOPICS.PAYMENT_COMMANDS, key, value: JSON.stringify(payEnv) }],
      });

      await new Promise((r) => setTimeout(r, 400));

      const charge = await paymentMock.pool.query<{ status: string }>(
        'SELECT status FROM charges WHERE order_id = $1',
        [orderId],
      );
      expect(charge.rows[0]?.status).toBe('VOIDED');

      const refunds = await paymentMock.pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM refunds WHERE order_id = $1',
        [orderId],
      );
      expect(refunds.rows[0]?.cnt).toBe('0');

      const pendingWh = await paymentMock.pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM pending_webhooks WHERE order_id = $1',
        [orderId],
      );
      expect(pendingWh.rows[0]?.cnt).toBe('0');
    } finally {
      await producer.close(true);
    }
  });

  it('Test 6g: pending webhook delivery is persisted in DB and survives payment-mock restart', async () => {
    await fetch(`${paymentMockUrl}/admin/config`, {
      method: 'PUT',
      headers: svcHeaders,
      body: JSON.stringify({
        autoWebhooksEnabled: true,
        delayMinMs: 60_000,
        delayMaxMs: 60_000,
        failureRate: 0,
        droppedRate: 0,
      }),
    });

    const { users, reservationId } = await setupAndReserve('t6g-store', 't6g-prod', 2, 1);
    const token = users[0]!.token;

    const co = await fetch(`${gatewayUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': 't6g-key',
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    expect(co.status).toBe(200);
    const { id: orderId } = (await co.json()) as { id: string };

    // Confirm pending webhook row is durably persisted in payment_mock_db.
    await waitFor(async () => {
      const r = await paymentMock.pool.query<{ status: string }>(
        'SELECT status FROM pending_webhooks WHERE order_id = $1',
        [orderId],
      );
      return r.rows[0]?.status === 'PENDING' ? true : false;
    }, 8_000);

    // Stop payment-mock completely (kills all in-memory timers).
    await paymentMock.close();

    // Restart payment-mock on the same DB with short delay config (simulating fresh process).
    paymentMock = await createPaymentMockApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('payment_mock_db'),
      kafkaBrokers: [redpandaContainer.getBootstrapServers()],
      webhookUrl: `${gatewayUrl}/api/payments/webhook`,
      paymentWebhookSecret: WEBHOOK_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      delayMinMs: 50,
      delayMaxMs: 100,
      failureRate: 0,
      duplicateRate: 0,
      droppedRate: 0,
      autoWebhooksEnabled: true,
      dbPoolMax: 10,
    });
    paymentMockUrl = await paymentMock.app.listen({ port: 0, host: '127.0.0.1' });

    // Advance next_attempt_at so the restarted worker delivers immediately instead of waiting 60s.
    await paymentMock.pool.query(
      "UPDATE pending_webhooks SET next_attempt_at = now() - interval '1 second' WHERE order_id = $1",
      [orderId],
    );

    await waitFor(async () => {
      const o = await getOrder(token, orderId);
      const wh = await paymentMock.pool.query<{ status: string }>(
        'SELECT status FROM pending_webhooks WHERE order_id = $1',
        [orderId],
      );
      return o.body.status === 'CONFIRMED' && wh.rows[0]?.status === 'DELIVERED' ? true : false;
    });
  });
});
