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
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  createPgPool,
  insertOutboxEvent,
  runMigrations,
  withTransaction,
  type PgPool,
} from '@blinkut/shared';
import { createCatalogApp, type CatalogAppHandle } from '../../../catalog/src/app.js';
import { createInventoryApp, type InventoryAppHandle } from '../../../inventory/src/app.js';
import {
  createPaymentMockApp,
  type PaymentMockAppHandle,
} from '../../../payment-mock/src/app.js';
import { createCheckoutApp, type CheckoutAppHandle } from '../../src/app.js';

const JWT_SECRET = 'recovery-test-jwt-secret-at-least-32-chars';
const SERVICE_TOKEN = 'recovery-test-service-token-at-least-32-c';
const WEBHOOK_SECRET = `test_only_${randomUUID().replaceAll('-', '')}`;
const ORDER_NAMESPACE = '6ba7b810-9dad-11d1-80b4-00c04fd430c8';

async function waitFor<T>(
  fn: () => Promise<T | false | undefined>,
  timeoutMs = 20_000,
  intervalMs = 150,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val !== false && val !== undefined) {
      return val;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

describe('Task 1: Stuck PAID and REFUND_PENDING Order Recovery', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let adminPool: PgPool;
  let broker: string;
  let inventory: InventoryAppHandle;
  let catalog: CatalogAppHandle;
  let paymentMock: PaymentMockAppHandle;
  let checkout: CheckoutAppHandle;
  let invUrl: string;
  let catalogUrl: string;

  function makeDbUrl(dbName: string): string {
    const u = new URL(pgContainer.getConnectionUri());
    u.pathname = `/${dbName}`;
    return u.toString();
  }

  async function seedAndReserve(storeId: string, productId: string, stock = 5) {
    const setupRes = await fetch(`${invUrl}/internal/eval/setup`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN,
      },
      body: JSON.stringify({ store_id: storeId, product_id: productId, stock, users: 1 }),
    });
    expect(setupRes.status).toBe(200);
    const { users } = (await setupRes.json()) as { users: Array<{ id: string; token: string }> };

    const res = await fetch(`${invUrl}/internal/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN,
        'x-user-id': users[0]!.id,
      },
      body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
    });
    expect(res.status).toBe(200);
    const { reservation_id: reservationId } = (await res.json()) as { reservation_id: string };
    return { userId: users[0]!.id, reservationId };
  }

  async function insertStuckOrder(params: {
    storeId: string;
    productId: string;
    reservationId: string;
    userId: string;
    status: 'PAID' | 'REFUND_PENDING';
    paymentId?: string;
    ageSeconds?: number;
    recoveryAttempts?: number;
    reason?: string;
  }) {
    const orderId = randomUUID();
    const correlationId = `corr-rec-${orderId.slice(0, 8)}`;
    const ageSec = params.ageSeconds ?? 60;
    const attempts = params.recoveryAttempts ?? 0;

    await withTransaction(checkout.pool, async (client) => {
      await client.query(
        `INSERT INTO orders (
           id, user_id, reservation_id, store_id, product_id, qty,
           status, payment_id, correlation_id, version, payment_deadline_at,
           created_at, updated_at, recovery_attempts, next_recovery_at
         )
         VALUES (
           $1, $2, $3, $4, $5, 1,
           $6, $7, $8, 2, now() + interval '60 seconds',
           now() - ($9::text || ' seconds')::interval,
           now() - ($9::text || ' seconds')::interval,
           $10, NULL
         )`,
        [
          orderId,
          params.userId,
          params.reservationId,
          params.storeId,
          params.productId,
          params.status,
          params.paymentId ?? `pay-${orderId.slice(0, 8)}`,
          correlationId,
          String(ageSec),
          attempts,
        ],
      );
      await client.query(
        `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
         VALUES ($1, 'PENDING_PAYMENT', $2, $3, $4)`,
        [
          orderId,
          params.status,
          params.reason ?? (params.status === 'PAID' ? 'payment_succeeded' : 'confirm_rejected'),
          correlationId,
        ],
      );
    });
    return { orderId, correlationId };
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
      applicationName: 'recovery-admin',
      max: 4,
    });
    for (const db of ['inv_rec', 'chk_rec', 'pm_rec', 'cat_rec']) {
      await adminPool.query(`CREATE DATABASE ${db}`);
    }

    const targets = [
      { db: 'inv_rec', dir: resolve(import.meta.dirname, '../../../inventory/migrations'), lock: 'ri' },
      { db: 'chk_rec', dir: resolve(import.meta.dirname, '../../migrations'), lock: 'rc' },
      { db: 'pm_rec', dir: resolve(import.meta.dirname, '../../../payment-mock/migrations'), lock: 'rp' },
      { db: 'cat_rec', dir: resolve(import.meta.dirname, '../../../catalog/migrations'), lock: 'rk' },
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
    const admin = new Admin({ clientId: 'recovery-admin', bootstrapBrokers: [broker] });
    try {
      await admin.createTopics({ topics: [...ALL_TOPICS, ...ALL_DLQ_TOPICS], partitions: 3, replicas: 1 });
    } finally {
      await admin.close();
    }

    catalog = await createCatalogApp({
      port: 0,
      host: '127.0.0.1',
      replicaId: 'cat-rec',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('cat_rec'),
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
      replicaId: 'inv-rec',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('inv_rec'),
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
      maxConcurrentReserves: 300,
      sweeperIntervalMs: 60_000,
      auditorIntervalMs: 60_000,
      catalogUrl,
      evalCatalogWaitTimeoutMs: 10_000,
      startRelay: true,
      startCommandConsumer: true,
    });
    invUrl = await inventory.app.listen({ port: 0, host: '127.0.0.1' });

    paymentMock = await createPaymentMockApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('pm_rec'),
      kafkaBrokers: [broker],
      webhookUrl: 'http://127.0.0.1:1/unused',
      paymentWebhookSecret: WEBHOOK_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      delayMinMs: 0,
      delayMaxMs: 10,
      failureRate: 0,
      duplicateRate: 0,
      droppedRate: 0,
      autoWebhooksEnabled: false,
      webhookPollIntervalMs: 500,
      dbPoolMax: 10,
    });
    await paymentMock.app.listen({ port: 0, host: '127.0.0.1' });

    checkout = await createCheckoutApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl('chk_rec'),
      kafkaBrokers: [broker],
      inventoryUrl: invUrl,
      internalServiceToken: SERVICE_TOKEN,
      paymentWebhookSecret: WEBHOOK_SECRET,
      orderIdNamespace: ORDER_NAMESPACE,
      paymentTimeoutSeconds: 60,
      beginPaymentTimeoutMs: 2_000,
      sweeperIntervalMs: 60_000,
      dbPoolMax: 15,
      startRelay: true,
      startConsumers: true,
      recoveryAgeMs: 10_000,
      recoveryBaseBackoffMs: 5_000,
      recoveryMaxAttempts: 8,
    });
    await checkout.app.listen({ port: 0, host: '127.0.0.1' });
  });

  afterAll(async () => {
    await checkout?.close();
    await paymentMock?.close();
    await inventory?.close();
    await catalog?.close();
    await adminPool?.end();
    await Promise.all([pgContainer?.stop(), redisContainer?.stop(), redpandaContainer?.stop()]);
  });

  it('recovers lost stock.confirmed via inventory.already_confirmed without double-counting stock or sales, and ignores late stock.confirmed / mismatched IDs', async () => {
    const { userId, reservationId } = await seedAndReserve('rec-lost-sc', 'prod-1', 5);
    const { orderId } = await insertStuckOrder({
      storeId: 'rec-lost-sc',
      productId: 'prod-1',
      reservationId,
      userId,
      status: 'PAID',
      ageSeconds: 60,
    });

    // Confirm reservation directly in inventory (simulates stock.confirmed being lost).
    const cRes = await fetch(`${invUrl}/internal/reservations/${reservationId}/confirm`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
      body: JSON.stringify({ order_id: orderId }),
    });
    expect(cRes.status).toBe(200);

    // Mismatched order_id must NOT emit inventory.already_confirmed.
    const wrongOrderId = randomUUID();
    const mismatchRes = await fetch(`${invUrl}/internal/reservations/${reservationId}/confirm`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', [SERVICE_TOKEN_HEADER]: SERVICE_TOKEN },
      body: JSON.stringify({ order_id: wrongOrderId }),
    });
    expect(mismatchRes.status).toBe(200);
    const wrongOutbox = await inventory.pool.query(
      "SELECT 1 FROM outbox WHERE event_type = 'inventory.already_confirmed' AND payload->'data'->>'order_id' = $1",
      [wrongOrderId],
    );
    expect(wrongOutbox.rowCount).toBe(0);

    // Wait for initial stock.confirmed to reach catalog (exactly 1 sales row).
    await waitFor(async () => {
      const s = await catalog.pool.query<{ cnt: string }>(
        "SELECT COUNT(*)::text AS cnt FROM stock_sales_events WHERE store_id = 'rec-lost-sc'",
      );
      return Number(s.rows[0]?.cnt ?? 0) === 1 ? true : false;
    });

    // Simulate checkout having missed that initial stock.confirmed (reset order back to aged PAID).
    await waitFor(async () => {
      const o = await checkout.pool.query<{ status: string }>('SELECT status FROM orders WHERE id = $1', [orderId]);
      return o.rows[0]?.status === 'CONFIRMED' ? true : false;
    });
    await checkout.pool.query(
      "UPDATE orders SET status = 'PAID', version = 2, updated_at = now() - interval '60 seconds', recovery_attempts = 0, next_recovery_at = NULL WHERE id = $1",
      [orderId],
    );
    await checkout.pool.query(
      "DELETE FROM outbox WHERE event_type = 'order.confirmed' AND payload->'data'->>'order_id' = $1",
      [orderId],
    );

    const beforeUpdated = await checkout.pool.query<{ updated_at: Date }>(
      'SELECT updated_at FROM orders WHERE id = $1',
      [orderId],
    );

    // Run recovery sweeper — must emit inventory.confirm.requested WITHOUT changing updated_at or status.
    expect(await checkout.runRecoverySweepOnce()).toBeGreaterThanOrEqual(1);

    const afterSweepRow = await checkout.pool.query<{
      updated_at: Date;
      recovery_attempts: number;
      next_recovery_at: Date | null;
    }>('SELECT updated_at, recovery_attempts, next_recovery_at FROM orders WHERE id = $1', [orderId]);
    expect(afterSweepRow.rows[0]?.recovery_attempts).toBe(1);
    expect(afterSweepRow.rows[0]?.next_recovery_at).toBeInstanceOf(Date);
    expect(afterSweepRow.rows[0]?.updated_at.toISOString()).toBe(beforeUpdated.rows[0]?.updated_at.toISOString());

    // Wait for inventory.already_confirmed -> checkout moves order to CONFIRMED.
    await waitFor(async () => {
      const o = await checkout.pool.query<{ status: string }>('SELECT status FROM orders WHERE id = $1', [orderId]);
      return o.rows[0]?.status === 'CONFIRMED' ? true : false;
    });

    // Verify inventory emitted inventory.already_confirmed (and only 1 stock.confirmed).
    const alreadyEv = await inventory.pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox WHERE event_type = 'inventory.already_confirmed' AND payload->'data'->>'order_id' = $1",
      [orderId],
    );
    expect(Number(alreadyEv.rows[0]?.cnt ?? 0)).toBe(1);
    const scEv = await inventory.pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox WHERE event_type = 'stock.confirmed' AND payload->'data'->>'order_id' = $1",
      [orderId],
    );
    expect(Number(scEv.rows[0]?.cnt ?? 0)).toBe(1);

    // Stock sold must still be 1 and catalog sales ledger must still be 1.
    const stock = await inventory.pool.query<{ available: number; held: number; sold: number }>(
      "SELECT available, held, sold FROM stock WHERE store_id = 'rec-lost-sc' AND product_id = 'prod-1'",
    );
    expect(stock.rows[0]).toEqual({ available: 4, held: 0, sold: 1 });
    const sales = await catalog.pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM stock_sales_events WHERE store_id = 'rec-lost-sc'",
    );
    expect(Number(sales.rows[0]?.cnt ?? 0)).toBe(1);

    // Late original stock.confirmed arriving after recovery must be ignored (only 1 order.confirmed).
    await withTransaction(inventory.pool, async (client) => {
      await insertOutboxEvent(
        client,
        TOPICS.INVENTORY_EVENTS,
        createEventEnvelope({
          type: 'stock.confirmed',
          correlation_id: 'corr-late-sc',
          key: buildPartitionKey('rec-lost-sc', 'prod-1'),
          aggregate_version: 99,
          data: {
            store_id: 'rec-lost-sc',
            product_id: 'prod-1',
            available: 4,
            held: 0,
            sold: 1,
            total: 5,
            version: 99,
            epoch: 1,
            reservation_id: reservationId,
            order_id: orderId,
            qty: 1,
          },
        }),
      );
    });
    await new Promise((r) => setTimeout(r, 800));
    const ocCnt = await checkout.pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox WHERE event_type = 'order.confirmed' AND payload->'data'->>'order_id' = $1",
      [orderId],
    );
    expect(Number(ocCnt.rows[0]?.cnt ?? 0)).toBe(1);

    // Mismatched reservation_id on inventory.already_confirmed must NOT confirm a PAID order.
    const s2 = await seedAndReserve('rec-mismatch', 'prod-1', 3);
    const o2 = await insertStuckOrder({
      storeId: 'rec-mismatch',
      productId: 'prod-1',
      reservationId: s2.reservationId,
      userId: s2.userId,
      status: 'PAID',
      ageSeconds: 1,
    });
    await withTransaction(inventory.pool, async (client) => {
      await insertOutboxEvent(
        client,
        TOPICS.INVENTORY_EVENTS,
        createEventEnvelope({
          type: 'inventory.already_confirmed',
          correlation_id: o2.correlationId,
          key: buildPartitionKey('rec-mismatch', 'prod-1'),
          aggregate_version: 0,
          data: {
            store_id: 'rec-mismatch',
            product_id: 'prod-1',
            reservation_id: randomUUID(),
            order_id: o2.orderId,
          },
        }),
      );
    });
    await new Promise((r) => setTimeout(r, 800));
    const o2Row = await checkout.pool.query<{ status: string }>('SELECT status FROM orders WHERE id = $1', [o2.orderId]);
    expect(o2Row.rows[0]?.status).toBe('PAID');
  });

  it('recovers lost inventory.confirm.requested command and confirms reservation once', async () => {
    const { userId, reservationId } = await seedAndReserve('rec-lost-cmd', 'prod-1', 5);
    const { orderId } = await insertStuckOrder({
      storeId: 'rec-lost-cmd',
      productId: 'prod-1',
      reservationId,
      userId,
      status: 'PAID',
      ageSeconds: 60,
    });

    expect(await checkout.runRecoverySweepOnce()).toBeGreaterThanOrEqual(1);

    await waitFor(async () => {
      const o = await checkout.pool.query<{ status: string }>('SELECT status FROM orders WHERE id = $1', [orderId]);
      return o.rows[0]?.status === 'CONFIRMED' ? true : false;
    });

    const stock = await inventory.pool.query<{ available: number; held: number; sold: number }>(
      "SELECT available, held, sold FROM stock WHERE store_id = 'rec-lost-cmd' AND product_id = 'prod-1'",
    );
    expect(stock.rows[0]).toEqual({ available: 4, held: 0, sold: 1 });
  });

  it('recovers lost payment.refunded with same refund_id, no second refund, no metric double count, and ignores late reply', async () => {
    const { userId, reservationId } = await seedAndReserve('rec-lost-ref', 'prod-1', 5);
    const paymentId = `pay-ref-${randomUUID().slice(0, 8)}`;
    const existingRefundId = `ref-orig-${randomUUID().slice(0, 8)}`;
    const { orderId, correlationId } = await insertStuckOrder({
      storeId: 'rec-lost-ref',
      productId: 'prod-1',
      reservationId,
      userId,
      status: 'REFUND_PENDING',
      paymentId,
      ageSeconds: 60,
      reason: 'confirm_rejected',
    });

    // Seed existing refund in payment-mock DB (simulates original payment.refunded being lost).
    await paymentMock.pool.query(
      `INSERT INTO refunds (order_id, refund_id, payment_id, correlation_id, reason)
       VALUES ($1, $2, $3, $4, 'confirm_rejected')`,
      [orderId, existingRefundId, paymentId, correlationId],
    );

    const pmMetricsBefore = await paymentMock.app.inject({ method: 'GET', url: '/metrics' });
    const matchBefore = /payment_outcomes_total\{[^}]*outcome="refunded"[^}]*\}\s+(\d+)/.exec(pmMetricsBefore.body);
    const refundedMetricBefore = Number(matchBefore?.[1] ?? 0);

    expect(await checkout.runRecoverySweepOnce()).toBeGreaterThanOrEqual(1);

    await waitFor(async () => {
      const o = await checkout.pool.query<{ status: string }>('SELECT status FROM orders WHERE id = $1', [orderId]);
      return o.rows[0]?.status === 'REFUNDED' ? true : false;
    });

    // Must still have exactly ONE refund row with the ORIGINAL refund_id.
    const refunds = await paymentMock.pool.query<{ refund_id: string }>(
      'SELECT refund_id FROM refunds WHERE order_id = $1',
      [orderId],
    );
    expect(refunds.rows).toEqual([{ refund_id: existingRefundId }]);

    // payment.refunded outbox row carries the SAME refund_id.
    const ev = await paymentMock.pool.query<{ refund_id: string }>(
      "SELECT payload->'data'->>'refund_id' AS refund_id FROM outbox WHERE event_type = 'payment.refunded' AND payload->'data'->>'order_id' = $1",
      [orderId],
    );
    expect(ev.rows[0]?.refund_id).toBe(existingRefundId);

    // Metric MUST NOT have incremented again for the duplicate refund replay.
    const pmMetricsAfter = await paymentMock.app.inject({ method: 'GET', url: '/metrics' });
    const matchAfter = /payment_outcomes_total\{[^}]*outcome="refunded"[^}]*\}\s+(\d+)/.exec(pmMetricsAfter.body);
    expect(Number(matchAfter?.[1] ?? 0)).toBe(refundedMetricBefore);

    // Late original payment.refunded arriving after recovery is ignored (only 1 order.refunded).
    await withTransaction(paymentMock.pool, async (client) => {
      await insertOutboxEvent(
        client,
        TOPICS.PAYMENT_EVENTS,
        createEventEnvelope({
          type: 'payment.refunded',
          correlation_id: correlationId,
          key: buildPartitionKey('rec-lost-ref', 'prod-1'),
          aggregate_version: 2,
          data: {
            order_id: orderId,
            refund_id: existingRefundId,
            payment_id: paymentId,
            store_id: 'rec-lost-ref',
            product_id: 'prod-1',
            reason: 'confirm_rejected',
          },
        }),
      );
    });
    await new Promise((r) => setTimeout(r, 800));
    const orCnt = await checkout.pool.query<{ cnt: string }>(
      "SELECT COUNT(*)::text AS cnt FROM outbox WHERE event_type = 'order.refunded' AND payload->'data'->>'order_id' = $1",
      [orderId],
    );
    expect(Number(orCnt.rows[0]?.cnt ?? 0)).toBe(1);
  });

  it('handles repeated sweeps with backoff, two concurrent sweepers (SKIP LOCKED), and stops at 8 attempts', async () => {
    const db2 = 'chk_rec_sweep2';
    await adminPool.query(`CREATE DATABASE ${db2}`);
    const p2 = createPgPool({ connectionString: makeDbUrl(db2), applicationName: 'rc2', max: 2 });
    try {
      await runMigrations({
        pool: p2,
        migrationsDir: resolve(import.meta.dirname, '../../migrations'),
        lockName: 'rc2',
      });
    } finally {
      await p2.end();
    }

    const opts = {
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      databaseUrl: makeDbUrl(db2),
      kafkaBrokers: [broker],
      inventoryUrl: invUrl,
      internalServiceToken: SERVICE_TOKEN,
      paymentWebhookSecret: WEBHOOK_SECRET,
      orderIdNamespace: ORDER_NAMESPACE,
      paymentTimeoutSeconds: 60,
      beginPaymentTimeoutMs: 2_000,
      sweeperIntervalMs: 60_000,
      dbPoolMax: 5,
      startRelay: false,
      startConsumers: false,
      recoveryAgeMs: 10_000,
      recoveryBaseBackoffMs: 5_000,
      recoveryMaxAttempts: 8,
    };

    const cA = await createCheckoutApp(opts);
    const cB = await createCheckoutApp(opts);

    try {
      const orderId = randomUUID();
      const resId = randomUUID();
      await cA.pool.query(
        `INSERT INTO orders (
           id, user_id, reservation_id, store_id, product_id, qty,
           status, payment_id, correlation_id, version, payment_deadline_at,
           created_at, updated_at, recovery_attempts, next_recovery_at
         )
         VALUES (
           $1, 'u-sweep', $2, 'rec-sweep-ctl', 'prod-1', 1,
           'PAID', 'pay-sweep', 'corr-sweep', 2, now() + interval '60 seconds',
           now() - interval '60 seconds', now() - interval '60 seconds', 0, NULL
         )`,
        [orderId, resId],
      );
      const beforeUpd = (await cA.pool.query<{ updated_at: Date }>('SELECT updated_at FROM orders WHERE id = $1', [orderId])).rows[0]!.updated_at;

      // Two sweepers racing on the exact same order -> exactly 1 picks it up.
      const [r1, r2] = await Promise.all([cA.runRecoverySweepOnce(), cB.runRecoverySweepOnce()]);
      expect(r1 + r2).toBe(1);

      // Immediate repeated sweep respects next_recovery_at backoff -> 0 emitted.
      expect(await cA.runRecoverySweepOnce()).toBe(0);

      // Set order to 7 attempts with due next_recovery_at -> 8th attempt emits once and stops.
      await cA.pool.query(
        "UPDATE orders SET recovery_attempts = 7, next_recovery_at = now() - interval '1 second' WHERE id = $1",
        [orderId],
      );
      expect(await cA.runRecoverySweepOnce()).toBe(1);

      // Even after forcing next_recovery_at to past, 9th attempt must NOT fire.
      await cA.pool.query(
        "UPDATE orders SET next_recovery_at = now() - interval '1 second' WHERE id = $1",
        [orderId],
      );
      expect(await cA.runRecoverySweepOnce()).toBe(0);

      const finalRow = await cA.pool.query<{ recovery_attempts: number; status: string; updated_at: Date }>(
        'SELECT recovery_attempts, status, updated_at FROM orders WHERE id = $1',
        [orderId],
      );
      expect(finalRow.rows[0]?.recovery_attempts).toBe(8);
      expect(finalRow.rows[0]?.status).toBe('PAID');
      expect(finalRow.rows[0]?.updated_at.toISOString()).toBe(beforeUpd.toISOString());

      const outboxCnt = await cA.pool.query<{ cnt: string }>(
        "SELECT COUNT(*)::text AS cnt FROM outbox WHERE event_type = 'inventory.confirm.requested' AND payload->'data'->>'order_id' = $1",
        [orderId],
      );
      expect(Number(outboxCnt.rows[0]?.cnt ?? 0)).toBe(2);
    } finally {
      await cB.close();
      await cA.close();
    }
  });
});
