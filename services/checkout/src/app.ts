import { createHash } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';
import {
  CORRELATION_ID_HEADER,
  IdempotentConsumer,
  OutboxRelay,
  SERVICE_TOKEN_HEADER,
  ServiceMetrics,
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  createLogger,
  createPgPool,
  createServiceTokenPreHandler,
  insertOutboxEvent,
  queryOutboxLagSeconds,
  registerHealthRoutes,
  registerHttpLogging,
  registerHttpMetrics,
  uuidv5,
  withTransaction,
  type PgPool,
} from '@blinkut/shared';
import { CircuitBreaker } from './circuitBreaker.js';
import type { CheckoutConfig } from './config.js';
import { parseWebhookPayload, verifyWebhookSignature } from './webhookAdapter.js';

type OrderStatus =
  | 'PENDING_PAYMENT'
  | 'PAID'
  | 'CONFIRMED'
  | 'CANCELLED'
  | 'REFUND_PENDING'
  | 'REFUNDED';

interface OrderRow {
  id: string;
  user_id: string;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  status: OrderStatus;
  payment_id: string | null;
  correlation_id: string;
  version: string;
  payment_deadline_at: Date;
  created_at: Date;
  updated_at: Date;
  recovery_attempts?: number;
  next_recovery_at?: Date | null;
}

interface IdempotencyRow {
  request_hash: string;
  response_status: number;
  response_body: Record<string, unknown>;
  order_id: string;
}

interface BeginPaymentResponse {
  reservation_id: string;
  order_id: string;
  status: string;
  store_id: string;
  product_id: string;
  qty: number;
}

function sha256Hex(input: string): string {
  return createHash('sha256').update(input, 'utf8').digest('hex');
}

function canonicalCheckoutHash(reservationId: string): string {
  return sha256Hex(JSON.stringify({ reservation_id: reservationId }));
}

function toOrderResponse(row: OrderRow): Record<string, unknown> {
  return {
    id: row.id,
    status: row.status,
    reservation_id: row.reservation_id,
    store_id: row.store_id,
    product_id: row.product_id,
    qty: row.qty,
    payment_id: row.payment_id,
    version: Number(row.version),
    payment_deadline_at: row.payment_deadline_at.toISOString(),
    created_at: row.created_at.toISOString(),
    updated_at: row.updated_at.toISOString(),
  };
}

function getRawBuffer(body: unknown): Buffer {
  if (Buffer.isBuffer(body)) {
    return body;
  }
  if (typeof body === 'string') {
    return Buffer.from(body, 'utf8');
  }
  return Buffer.alloc(0);
}

function isUniqueViolation(err: unknown): boolean {
  return (err as { code?: string })?.code === '23505';
}

export interface CheckoutAppHandle {
  app: FastifyInstance;
  pool: PgPool;
  runTimeoutSweepOnce: () => Promise<number>;
  runRecoverySweepOnce: () => Promise<number>;
  close: () => Promise<void>;
}

export async function createCheckoutApp(config: CheckoutConfig): Promise<CheckoutAppHandle> {
  const logger = createLogger({ service: 'checkout', level: config.logLevel });
  const metrics = new ServiceMetrics('checkout', 'checkout-1');
  metrics.seedHttp('/internal/checkout', 'POST', 503);
  metrics.seedHttp('/internal/checkout', 'POST', 500);
  metrics.seedHttp('/internal/payments/webhook', 'POST', 500);
  for (const outcome of [
    'confirmed',
    'cancelled_timeout',
    'cancelled_payment_failed',
    'refund_pending',
    'refunded',
  ]) {
    metrics.incCustomCounter(
      'checkout_order_outcomes_total',
      'Order saga terminal and compensation outcomes.',
      { outcome },
      0,
    );
  }
  const stuckPendingThresholdSec = Math.max(3, Math.floor(config.paymentTimeoutSeconds / 2));

  const pool = createPgPool({
    connectionString: config.databaseUrl,
    applicationName: 'blinkut-checkout',
    max: config.dbPoolMax,
    connectionTimeoutMs: config.dbConnectTimeoutMs ?? 2_000,
    lockTimeoutMs: config.dbLockTimeoutMs ?? 2_000,
    statementTimeoutMs: config.dbStatementTimeoutMs ?? 5_000,
  });

  const breaker = new CircuitBreaker({
    failureThreshold: config.circuitBreakerThreshold ?? 5,
    openDurationMs: config.circuitBreakerOpenMs ?? 5_000,
  });

  const startRelay = config.startRelay ?? true;
  const startConsumers = config.startConsumers ?? true;

  const relay = startRelay
    ? new OutboxRelay({
        serviceName: 'checkout',
        connectionString: config.databaseUrl,
        pool,
        brokers: config.kafkaBrokers,
        clientId: 'checkout-outbox-relay',
        logger,
      })
    : null;

  async function expireOneTimedOutOrder(): Promise<boolean> {
    const expired = await withTransaction(pool, async (client) => {
      const sel = await client.query<OrderRow>(
        `SELECT id, user_id, reservation_id, store_id, product_id, qty, status, payment_id,
                correlation_id, version, payment_deadline_at, created_at, updated_at
         FROM orders
         WHERE status = 'PENDING_PAYMENT'
           AND payment_deadline_at <= now()
         ORDER BY payment_deadline_at ASC, id ASC
         LIMIT 1
         FOR UPDATE SKIP LOCKED`,
      );
      const order = sel.rows[0];
      if (!order) {
        return null;
      }

      const upd = await client.query<{ version: string }>(
        `UPDATE orders
         SET status = 'CANCELLED',
             version = version + 1,
             updated_at = now()
         WHERE id = $1 AND status = 'PENDING_PAYMENT'
         RETURNING version`,
        [order.id],
      );
      if (upd.rowCount === 0) {
        return null;
      }
      const newVersion = Number(upd.rows[0]!.version);

      await client.query(
        `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
         VALUES ($1, 'PENDING_PAYMENT', 'CANCELLED', 'payment_timeout', $2)`,
        [order.id, order.correlation_id],
      );

      const key = buildPartitionKey(order.store_id, order.product_id);
      const cancelledEnv = createEventEnvelope({
        type: 'order.cancelled',
        correlation_id: order.correlation_id,
        causation_id: null,
        key,
        aggregate_version: newVersion,
        data: {
          order_id: order.id,
          user_id: order.user_id,
          reservation_id: order.reservation_id,
          store_id: order.store_id,
          product_id: order.product_id,
          qty: order.qty,
          reason: 'payment_timeout',
        },
      });
      await insertOutboxEvent(client, TOPICS.CHECKOUT_EVENTS, cancelledEnv);

      const releaseEnv = createEventEnvelope({
        type: 'inventory.release.requested',
        correlation_id: order.correlation_id,
        causation_id: cancelledEnv.event_id,
        key,
        aggregate_version: newVersion,
        data: {
          order_id: order.id,
          reservation_id: order.reservation_id,
          store_id: order.store_id,
          product_id: order.product_id,
          qty: order.qty,
          reason: 'payment_timeout',
        },
      });
      await insertOutboxEvent(client, TOPICS.INVENTORY_COMMANDS, releaseEnv);

      // Void/refund command via outbox: if payment-mock already charged this order
      // (lost webhook), it refunds once; if not charged yet, it tombstones VOIDED
      // so a delayed payment.requested refuses to charge later.
      const voidEnv = createEventEnvelope({
        type: 'payment.void.requested',
        correlation_id: order.correlation_id,
        causation_id: cancelledEnv.event_id,
        key,
        aggregate_version: newVersion,
        data: {
          order_id: order.id,
          user_id: order.user_id,
          reservation_id: order.reservation_id,
          store_id: order.store_id,
          product_id: order.product_id,
          qty: order.qty,
          reason: 'payment_timeout',
        },
      });
      await insertOutboxEvent(client, TOPICS.PAYMENT_COMMANDS, voidEnv);
      return order;
    });

    if (expired) {
      metrics.incCustomCounter(
        'checkout_order_outcomes_total',
        'Order saga terminal and compensation outcomes.',
        { outcome: 'cancelled_timeout' },
      );
      logger.warn(
        {
          order_id: expired.id,
          correlation_id: expired.correlation_id,
          reason: 'payment_timeout',
        },
        'checkout_order_cancelled_timeout',
      );
      relay?.wake();
      return true;
    }
    return false;
  }

  async function runTimeoutSweepOnce(): Promise<number> {
    let count = 0;
    for (let i = 0; i < 50; i += 1) {
      const didExpire = await expireOneTimedOutOrder();
      if (!didExpire) {
        break;
      }
      count += 1;
    }
    return count;
  }

  const recoveryAgeMs = config.recoveryAgeMs ?? 30_000;
  const recoveryBaseBackoffMs = config.recoveryBaseBackoffMs ?? 15_000;
  const recoveryMaxAttempts = config.recoveryMaxAttempts ?? 8;
  const recoveryBatchSize = config.recoveryBatchSize ?? 10;

  async function recoverOneStuckOrder(): Promise<boolean> {
    const recovered = await withTransaction(pool, async (client) => {
      const sel = await client.query<OrderRow & { recovery_attempts: number }>(
        `SELECT id, user_id, reservation_id, store_id, product_id, qty, status, payment_id,
                correlation_id, version, payment_deadline_at, created_at, updated_at,
                recovery_attempts, next_recovery_at
         FROM orders
         WHERE status IN ('PAID', 'REFUND_PENDING')
           AND recovery_attempts < $1
           AND (
             (next_recovery_at IS NULL AND updated_at <= now() - ($2::text || ' milliseconds')::interval)
             OR (next_recovery_at IS NOT NULL AND next_recovery_at <= now())
           )
         ORDER BY COALESCE(next_recovery_at, updated_at) ASC, id ASC
         LIMIT 1
         FOR UPDATE SKIP LOCKED`,
        [recoveryMaxAttempts, String(recoveryAgeMs)],
      );
      const order = sel.rows[0];
      if (!order) {
        return null;
      }

      const key = buildPartitionKey(order.store_id, order.product_id);
      const orderVersion = Number(order.version);

      if (order.status === 'PAID') {
        const confirmEnv = createEventEnvelope({
          type: 'inventory.confirm.requested',
          correlation_id: order.correlation_id,
          causation_id: null,
          key,
          aggregate_version: orderVersion,
          data: {
            order_id: order.id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
          },
        });
        await insertOutboxEvent(client, TOPICS.INVENTORY_COMMANDS, confirmEnv);
      } else {
        const histRes = await client.query<{ reason: string }>(
          `SELECT reason
           FROM order_history
           WHERE order_id = $1 AND to_status = 'REFUND_PENDING'
           ORDER BY id DESC
           LIMIT 1`,
          [order.id],
        );
        const reason = histRes.rows[0]?.reason ?? 'refund_recovery';
        const refundEnv = createEventEnvelope({
          type: 'refund.requested',
          correlation_id: order.correlation_id,
          causation_id: null,
          key,
          aggregate_version: orderVersion,
          data: {
            order_id: order.id,
            payment_id: order.payment_id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            reason,
          },
        });
        await insertOutboxEvent(client, TOPICS.PAYMENT_COMMANDS, refundEnv);
      }

      const nextAttempts = order.recovery_attempts + 1;
      const exhausted = nextAttempts >= recoveryMaxAttempts;
      const backoffMs = Math.min(120_000, recoveryBaseBackoffMs * 2 ** order.recovery_attempts);

      // Deliberately do NOT modify updated_at or status during recovery sweeps.
      await client.query(
        `UPDATE orders
         SET recovery_attempts = $2,
             next_recovery_at = CASE
               WHEN $3::boolean THEN NULL
               ELSE now() + ($4::text || ' milliseconds')::interval
             END
         WHERE id = $1
           AND status = $5
           AND recovery_attempts = $6`,
        [order.id, nextAttempts, exhausted, String(backoffMs), order.status, order.recovery_attempts],
      );

      return {
        orderId: order.id,
        status: order.status,
        correlationId: order.correlation_id,
        attempts: nextAttempts,
        exhausted,
        backoffMs,
      };
    });

    if (!recovered) {
      return false;
    }

    if (recovered.exhausted) {
      logger.error(
        {
          order_id: recovered.orderId,
          status: recovered.status,
          correlation_id: recovered.correlationId,
          recovery_attempts: recovered.attempts,
        },
        'checkout_order_recovery_exhausted',
      );
    } else {
      logger.warn(
        {
          order_id: recovered.orderId,
          status: recovered.status,
          correlation_id: recovered.correlationId,
          recovery_attempts: recovered.attempts,
          next_backoff_ms: recovered.backoffMs,
        },
        'checkout_order_recovery_dispatched',
      );
    }
    relay?.wake();
    return true;
  }

  async function runRecoverySweepOnce(): Promise<number> {
    let count = 0;
    for (let i = 0; i < recoveryBatchSize; i += 1) {
      const didRecover = await recoverOneStuckOrder();
      if (!didRecover) {
        break;
      }
      count += 1;
    }
    return count;
  }

  let sweeperRunning = false;
  let activeSweepPromise: Promise<void> | null = null;
  const sweeperTimer = setInterval(() => {
    if (sweeperRunning) {
      return;
    }
    sweeperRunning = true;
    activeSweepPromise = Promise.all([runTimeoutSweepOnce(), runRecoverySweepOnce()])
      .then(() => undefined)
      .catch((err: unknown) => {
        logger.error(
          { err: err instanceof Error ? err.message : String(err) },
          'checkout_timeout_sweeper_failed',
        );
      })
      .finally(() => {
        sweeperRunning = false;
        activeSweepPromise = null;
      });
  }, config.sweeperIntervalMs);
  sweeperTimer.unref();

  if (relay) {
    await relay.start();
  }

  const inventoryEventsConsumer = startConsumers
    ? new IdempotentConsumer({
        groupId: 'checkout-inventory-events',
        clientId: 'checkout-inventory-events',
        brokers: config.kafkaBrokers,
        topics: [TOPICS.INVENTORY_EVENTS],
        pool,
        logger,
        mode: 'earliest',
        handler: async ({ client, envelope }) => {
          if (
            envelope.type !== 'stock.confirmed' &&
            envelope.type !== 'inventory.already_confirmed' &&
            envelope.type !== 'inventory.confirm_rejected'
          ) {
            return;
          }
          const orderId = envelope.data['order_id'];
          if (typeof orderId !== 'string' || !z.uuid().safeParse(orderId).success) {
            return;
          }

          const orderRes = await client.query<OrderRow>(
            `SELECT id, user_id, reservation_id, store_id, product_id, qty, status, payment_id,
                    correlation_id, version, payment_deadline_at, created_at, updated_at
             FROM orders
             WHERE id = $1
             FOR UPDATE`,
            [orderId],
          );
          const order = orderRes.rows[0];
          if (!order || order.status !== 'PAID') {
            return;
          }

          const key = buildPartitionKey(order.store_id, order.product_id);

          if (
            envelope.type === 'stock.confirmed' ||
            envelope.type === 'inventory.already_confirmed'
          ) {
            if (
              envelope.type === 'inventory.already_confirmed' &&
              envelope.data['reservation_id'] !== order.reservation_id
            ) {
              return;
            }
            const upd = await client.query<{ version: string }>(
              `UPDATE orders
               SET status = 'CONFIRMED',
                   version = version + 1,
                   updated_at = now()
               WHERE id = $1 AND status = 'PAID'
               RETURNING version`,
              [order.id],
            );
            if (upd.rowCount === 0) {
              return;
            }
            const newVersion = Number(upd.rows[0]!.version);

            await client.query(
              `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
               VALUES ($1, 'PAID', 'CONFIRMED', $2, $3)`,
              [
                order.id,
                envelope.type === 'inventory.already_confirmed'
                  ? 'inventory_already_confirmed'
                  : 'stock_confirmed',
                order.correlation_id,
              ],
            );

            const confirmedEnv = createEventEnvelope({
              type: 'order.confirmed',
              correlation_id: order.correlation_id,
              causation_id: envelope.event_id,
              key,
              aggregate_version: newVersion,
              data: {
                order_id: order.id,
                user_id: order.user_id,
                reservation_id: order.reservation_id,
                store_id: order.store_id,
                product_id: order.product_id,
                qty: order.qty,
                payment_id: order.payment_id,
              },
            });
            await insertOutboxEvent(client, TOPICS.CHECKOUT_EVENTS, confirmedEnv);
            metrics.incCustomCounter(
              'checkout_order_outcomes_total',
              'Order saga terminal and compensation outcomes.',
              { outcome: 'confirmed' },
            );
            return;
          }

          // inventory.confirm_rejected -> compensate with refund (SPEC 6.4)
          const rawReason = envelope.data['reason'];
          const reason = typeof rawReason === 'string' && rawReason ? rawReason : 'confirm_rejected';
          const upd = await client.query<{ version: string }>(
            `UPDATE orders
             SET status = 'REFUND_PENDING',
                 version = version + 1,
                 updated_at = now()
             WHERE id = $1 AND status = 'PAID'
             RETURNING version`,
            [order.id],
          );
          if (upd.rowCount === 0) {
            return;
          }
          const newVersion = Number(upd.rows[0]!.version);

          await client.query(
            `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
             VALUES ($1, 'PAID', 'REFUND_PENDING', $2, $3)`,
            [order.id, reason, order.correlation_id],
          );

          const refundEnv = createEventEnvelope({
            type: 'refund.requested',
            correlation_id: order.correlation_id,
            causation_id: envelope.event_id,
            key,
            aggregate_version: newVersion,
            data: {
              order_id: order.id,
              payment_id: order.payment_id,
              reservation_id: order.reservation_id,
              store_id: order.store_id,
              product_id: order.product_id,
              qty: order.qty,
              reason,
            },
          });
          await insertOutboxEvent(client, TOPICS.PAYMENT_COMMANDS, refundEnv);
          metrics.incCustomCounter(
            'checkout_order_outcomes_total',
            'Order saga terminal and compensation outcomes.',
            { outcome: 'refund_pending' },
          );
          logger.warn(
            { order_id: order.id, correlation_id: order.correlation_id, reason },
            'checkout_order_refund_pending',
          );
        },
        afterCommit: () => {
          relay?.wake();
          return Promise.resolve();
        },
        onResult: (info) => {
          metrics.recordConsumerMessage(
            info.topic,
            info.eventType,
            info.outcome,
            info.durationSeconds,
          );
        },
        onLag: (topic, lag) => {
          metrics.setConsumerLag(topic, lag);
        },
      })
    : null;

  const paymentEventsConsumer = startConsumers
    ? new IdempotentConsumer({
        groupId: 'checkout-payment-events',
        clientId: 'checkout-payment-events',
        brokers: config.kafkaBrokers,
        topics: [TOPICS.PAYMENT_EVENTS],
        pool,
        logger,
        mode: 'earliest',
        handler: async ({ client, envelope }) => {
          if (envelope.type !== 'payment.refunded') {
            return;
          }
          const orderId = envelope.data['order_id'];
          if (typeof orderId !== 'string' || !z.uuid().safeParse(orderId).success) {
            return;
          }

          const orderRes = await client.query<OrderRow>(
            `SELECT id, user_id, reservation_id, store_id, product_id, qty, status, payment_id,
                    correlation_id, version, payment_deadline_at, created_at, updated_at
             FROM orders
             WHERE id = $1
             FOR UPDATE`,
            [orderId],
          );
          const order = orderRes.rows[0];
          if (
            !order ||
            (order.status !== 'REFUND_PENDING' && order.status !== 'CANCELLED')
          ) {
            return;
          }

          const fromStatus = order.status;
          const upd = await client.query<{ version: string }>(
            `UPDATE orders
             SET status = 'REFUNDED',
                 payment_id = COALESCE($2, payment_id),
                 version = version + 1,
                 updated_at = now()
             WHERE id = $1 AND status IN ('REFUND_PENDING', 'CANCELLED')
             RETURNING version`,
            [
              order.id,
              typeof envelope.data['payment_id'] === 'string'
                ? envelope.data['payment_id']
                : null,
            ],
          );
          if (upd.rowCount === 0) {
            return;
          }
          const newVersion = Number(upd.rows[0]!.version);

          await client.query(
            `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
             VALUES ($1, $2, 'REFUNDED', 'payment_refunded', $3)`,
            [order.id, fromStatus, order.correlation_id],
          );

          const refundedEnv = createEventEnvelope({
            type: 'order.refunded',
            correlation_id: order.correlation_id,
            causation_id: envelope.event_id,
            key: buildPartitionKey(order.store_id, order.product_id),
            aggregate_version: newVersion,
            data: {
              order_id: order.id,
              user_id: order.user_id,
              reservation_id: order.reservation_id,
              store_id: order.store_id,
              product_id: order.product_id,
              qty: order.qty,
              payment_id: order.payment_id,
              refund_id: envelope.data['refund_id'] ?? null,
            },
          });
          await insertOutboxEvent(client, TOPICS.CHECKOUT_EVENTS, refundedEnv);
          metrics.incCustomCounter(
            'checkout_order_outcomes_total',
            'Order saga terminal and compensation outcomes.',
            { outcome: 'refunded' },
          );
          logger.warn(
            { order_id: order.id, correlation_id: order.correlation_id, from_status: fromStatus },
            'checkout_order_refunded',
          );
        },
        afterCommit: () => {
          relay?.wake();
          return Promise.resolve();
        },
        onResult: (info) => {
          metrics.recordConsumerMessage(
            info.topic,
            info.eventType,
            info.outcome,
            info.durationSeconds,
          );
        },
        onLag: (topic, lag) => {
          metrics.setConsumerLag(topic, lag);
        },
      })
    : null;

  if (inventoryEventsConsumer) {
    await inventoryEventsConsumer.start();
  }
  if (paymentEventsConsumer) {
    await paymentEventsConsumer.start();
  }

  const app = Fastify({ logger: false, bodyLimit: 1_048_576 });
  registerHttpLogging(app, logger, 'checkout');
  registerHttpMetrics(app, metrics);

  // Preserve exact raw bytes across all routes so HMAC webhook verification
  // always inspects the original wire payload without JSON re-serialization.
  app.removeAllContentTypeParsers();
  app.addContentTypeParser('*', { parseAs: 'buffer' }, (_req, body, done) => {
    done(null, body);
  });

  registerHealthRoutes(app, {
    service: 'checkout',
    checks: {
      postgres: async () => {
        await pool.query('SELECT 1');
      },
    },
  });

  app.get('/metrics', async (_request, reply) => {
    try {
      metrics.setOutboxLagSeconds(await queryOutboxLagSeconds(pool));
      const counts = await pool.query<{ pending_count: number; stuck_count: number }>(
        `SELECT COUNT(*) FILTER (WHERE status = 'PENDING_PAYMENT')::int AS pending_count,
                COUNT(*) FILTER (
                  WHERE status = 'PENDING_PAYMENT'
                    AND created_at <= now() - ($1::text || ' seconds')::interval
                )::int AS stuck_count
         FROM orders`,
        [String(stuckPendingThresholdSec)],
      );
      const row = counts.rows[0];
      metrics.setCustomGauge(
        'checkout_orders_pending_payment',
        'Orders currently awaiting payment webhook.',
        {},
        row?.pending_count ?? 0,
      );
      metrics.setCustomGauge(
        'checkout_orders_stuck_pending',
        'Orders stuck in PENDING_PAYMENT past half the payment timeout.',
        {},
        row?.stuck_count ?? 0,
      );
    } catch {
      // Keep last known lag/counts if DB query briefly fails.
    }
    return reply.type('text/plain; version=0.0.4; charset=utf-8').send(metrics.renderPrometheus());
  });

  const serviceAuth = createServiceTokenPreHandler(config.internalServiceToken);
  const CheckoutBodySchema = z.object({ reservation_id: z.uuid() });
  const OrderParamsSchema = z.object({ id: z.uuid() });

  async function lookupIdempotency(
    userId: string,
    key: string,
    requestHash: string,
  ): Promise<{ code: number; body: Record<string, unknown> } | null> {
    const res = await pool.query<IdempotencyRow>(
      `SELECT request_hash, response_status, response_body, order_id
       FROM idempotency_keys
       WHERE user_id = $1 AND key = $2`,
      [userId, key],
    );
    const row = res.rows[0];
    if (!row) {
      return null;
    }
    if (row.request_hash !== requestHash) {
      return { code: 422, body: { error: 'idempotency_key_mismatch' } };
    }
    return { code: row.response_status, body: row.response_body };
  }

  async function lookupReservationOrderConflict(
    userId: string,
    reservationId: string,
  ): Promise<{ code: number; body: Record<string, unknown> } | null> {
    const res = await pool.query<{ user_id: string }>(
      'SELECT user_id FROM orders WHERE reservation_id = $1',
      [reservationId],
    );
    const row = res.rows[0];
    if (!row) {
      return null;
    }
    if (row.user_id !== userId) {
      return { code: 403, body: { error: 'forbidden' } };
    }
    return { code: 409, body: { error: 'reservation_already_used' } };
  }

  app.post('/internal/checkout', { preHandler: serviceAuth }, async (request, reply) => {
    const userIdHeader = request.headers['x-user-id'];
    const userId = Array.isArray(userIdHeader) ? userIdHeader[0] : userIdHeader;
    if (!userId || userId.length === 0) {
      return reply.code(401).send({ error: 'unauthorized' });
    }

    const idemHeader = request.headers['idempotency-key'];
    const idempotencyKey = (Array.isArray(idemHeader) ? idemHeader[0] : idemHeader)?.trim();
    if (!idempotencyKey) {
      return reply.code(400).send({ error: 'missing_idempotency_key' });
    }
    if (idempotencyKey.length > 256) {
      return reply.code(400).send({ error: 'invalid_idempotency_key' });
    }

    let rawJson: unknown;
    try {
      rawJson = JSON.parse(getRawBuffer(request.body).toString('utf8'));
    } catch {
      return reply.code(400).send({ error: 'invalid_json' });
    }

    const parsed = CheckoutBodySchema.safeParse(rawJson);
    if (!parsed.success) {
      return reply.code(400).send({ error: 'invalid_request', details: parsed.error.issues });
    }

    const reservationId = parsed.data.reservation_id;
    const requestHash = canonicalCheckoutHash(reservationId);
    const correlationId =
      (request.headers[CORRELATION_ID_HEADER] as string | undefined) ?? request.correlationId;

    const existingIdem = await lookupIdempotency(userId, idempotencyKey, requestHash);
    if (existingIdem) {
      return reply.code(existingIdem.code).send(existingIdem.body);
    }

    const existingRes = await lookupReservationOrderConflict(userId, reservationId);
    if (existingRes) {
      // Re-check idempotency key after seeing an order row so a concurrent identical
      // checkout that committed between the two reads replays 200 instead of 409.
      const racedIdem = await lookupIdempotency(userId, idempotencyKey, requestHash);
      if (racedIdem) {
        return reply.code(racedIdem.code).send(racedIdem.body);
      }
      return reply.code(existingRes.code).send(existingRes.body);
    }

    const orderId = uuidv5(reservationId, config.orderIdNamespace);

    // Call inventory begin-payment OUTSIDE any DB transaction (Rule 5).
    if (!breaker.tryAcquire()) {
      return reply.header('retry-after', '2').code(503).send({ error: 'inventory_unavailable' });
    }

    let beginData: BeginPaymentResponse;
    try {
      const resp = await fetch(
        `${config.inventoryUrl}/internal/reservations/${encodeURIComponent(reservationId)}/begin-payment`,
        {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            [SERVICE_TOKEN_HEADER]: config.internalServiceToken,
            [CORRELATION_ID_HEADER]: correlationId,
          },
          body: JSON.stringify({ order_id: orderId, user_id: userId }),
          signal: AbortSignal.timeout(config.beginPaymentTimeoutMs),
        },
      );

      if (resp.status >= 500 || resp.status === 429) {
        breaker.recordFailure();
        return reply.header('retry-after', '2').code(503).send({ error: 'inventory_unavailable' });
      }

      breaker.recordSuccess();

      if (resp.status === 403) {
        return reply.code(403).send({ error: 'forbidden' });
      }
      if (resp.status === 404) {
        return reply.code(404).send({ error: 'reservation_not_found' });
      }
      if (resp.status === 409) {
        // Race check: a concurrent identical checkout may have already committed & progressed.
        const replayAfterConflict = await lookupIdempotency(userId, idempotencyKey, requestHash);
        if (replayAfterConflict) {
          return reply.code(replayAfterConflict.code).send(replayAfterConflict.body);
        }
        return reply.code(409).send({ error: 'reservation_unavailable' });
      }
      if (!resp.ok) {
        return reply.header('retry-after', '2').code(503).send({ error: 'inventory_unavailable' });
      }

      beginData = (await resp.json()) as BeginPaymentResponse;
    } catch (err) {
      breaker.recordFailure();
      logger.warn(
        {
          reservation_id: reservationId,
          err: err instanceof Error ? err.message : String(err),
        },
        'checkout_begin_payment_failed',
      );
      return reply.header('retry-after', '2').code(503).send({ error: 'inventory_unavailable' });
    }

    try {
      const responseBody = await withTransaction(pool, async (client) => {
        const insertedRes = await client.query<OrderRow>(
          `INSERT INTO orders (
             id, user_id, reservation_id, store_id, product_id, qty,
             status, correlation_id, version, payment_deadline_at
           )
           VALUES (
             $1, $2, $3, $4, $5, $6,
             'PENDING_PAYMENT', $7, 1, now() + ($8::text || ' seconds')::interval
           )
           RETURNING id, user_id, reservation_id, store_id, product_id, qty, status,
                     payment_id, correlation_id, version, payment_deadline_at, created_at, updated_at`,
          [
            orderId,
            userId,
            reservationId,
            beginData.store_id,
            beginData.product_id,
            beginData.qty,
            correlationId,
            String(config.paymentTimeoutSeconds),
          ],
        );
        const order = insertedRes.rows[0]!;
        const body = toOrderResponse(order);

        await client.query(
          `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
           VALUES ($1, NULL, 'PENDING_PAYMENT', 'checkout_started', $2)`,
          [order.id, correlationId],
        );

        await client.query(
          `INSERT INTO idempotency_keys (
             user_id, key, request_hash, response_status, response_body, order_id
           )
           VALUES ($1, $2, $3, 200, $4::jsonb, $5)`,
          [userId, idempotencyKey, requestHash, JSON.stringify(body), order.id],
        );

        const key = buildPartitionKey(order.store_id, order.product_id);
        const createdEnv = createEventEnvelope({
          type: 'order.created',
          correlation_id: correlationId,
          causation_id: null,
          key,
          aggregate_version: 1,
          data: {
            order_id: order.id,
            user_id: order.user_id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            status: order.status,
          },
        });
        await insertOutboxEvent(client, TOPICS.CHECKOUT_EVENTS, createdEnv);

        const payEnv = createEventEnvelope({
          type: 'payment.requested',
          correlation_id: correlationId,
          causation_id: createdEnv.event_id,
          key,
          aggregate_version: 1,
          data: {
            order_id: order.id,
            user_id: order.user_id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
          },
        });
        await insertOutboxEvent(client, TOPICS.PAYMENT_COMMANDS, payEnv);

        return body;
      });

      relay?.wake();
      return reply.code(200).send(responseBody);
    } catch (err) {
      if (isUniqueViolation(err)) {
        const replayed = await lookupIdempotency(userId, idempotencyKey, requestHash);
        if (replayed) {
          return reply.code(replayed.code).send(replayed.body);
        }
        const conflict = await lookupReservationOrderConflict(userId, reservationId);
        if (conflict) {
          return reply.code(conflict.code).send(conflict.body);
        }
        return reply.code(409).send({ error: 'reservation_already_used' });
      }
      logger.error({ err: err instanceof Error ? err.message : String(err) }, 'checkout_error');
      return reply.code(500).send({ error: 'internal_error' });
    }
  });

  app.get('/internal/orders/:id', { preHandler: serviceAuth }, async (request, reply) => {
    const userIdHeader = request.headers['x-user-id'];
    const userId = Array.isArray(userIdHeader) ? userIdHeader[0] : userIdHeader;
    if (!userId || userId.length === 0) {
      return reply.code(401).send({ error: 'unauthorized' });
    }

    const params = OrderParamsSchema.safeParse(request.params);
    if (!params.success) {
      return reply.code(400).send({ error: 'invalid_request' });
    }

    const res = await pool.query<OrderRow>(
      `SELECT id, user_id, reservation_id, store_id, product_id, qty, status, payment_id,
              correlation_id, version, payment_deadline_at, created_at, updated_at
       FROM orders
       WHERE id = $1`,
      [params.data.id],
    );
    const order = res.rows[0];
    if (!order) {
      return reply.code(404).send({ error: 'order_not_found' });
    }
    if (order.user_id !== userId) {
      return reply.code(403).send({ error: 'forbidden' });
    }
    return reply.code(200).send(toOrderResponse(order));
  });

  app.post('/internal/payments/webhook', { preHandler: serviceAuth }, async (request, reply) => {
    const rawBody = getRawBuffer(request.body);
    const sigCheck = verifyWebhookSignature({
      rawBody,
      signatureHeader: request.headers['x-signature'],
      secret: config.paymentWebhookSecret,
      maxSkewSeconds: config.webhookMaxSkewSeconds ?? 300,
    });
    if (!sigCheck.valid) {
      logger.warn({ reason: sigCheck.reason }, 'webhook_signature_rejected');
      return reply.code(401).send({ error: 'invalid_signature' });
    }

    let webhookEvent;
    try {
      webhookEvent = parseWebhookPayload(rawBody);
    } catch (err) {
      logger.warn(
        { err: err instanceof Error ? err.message : String(err) },
        'webhook_payload_invalid',
      );
      return reply.code(400).send({ error: 'invalid_webhook_payload' });
    }

    const result = await withTransaction(pool, async (client) => {
      const dedup = await client.query<{ event_id: string }>(
        `INSERT INTO processed_webhooks (event_id, order_id, event_type)
         VALUES ($1, $2, $3)
         ON CONFLICT (event_id) DO NOTHING
         RETURNING event_id`,
        [webhookEvent.eventId, webhookEvent.orderId, webhookEvent.type],
      );
      if (dedup.rowCount === 0) {
        return { outcome: 'duplicate' as const, emitted: false };
      }

      const orderRes = await client.query<OrderRow>(
        `SELECT id, user_id, reservation_id, store_id, product_id, qty, status, payment_id,
                correlation_id, version, payment_deadline_at, created_at, updated_at
         FROM orders
         WHERE id = $1
         FOR UPDATE`,
        [webhookEvent.orderId],
      );
      const order = orderRes.rows[0];
      if (!order) {
        return { outcome: 'order_not_found' as const, emitted: false };
      }

      const key = buildPartitionKey(order.store_id, order.product_id);
      const correlationId = order.correlation_id;

      if (webhookEvent.type === 'payment.succeeded') {
        if (order.status === 'PENDING_PAYMENT') {
          const upd = await client.query<{ version: string }>(
            `UPDATE orders
             SET status = 'PAID',
                 payment_id = COALESCE($2, payment_id),
                 version = version + 1,
                 updated_at = now()
             WHERE id = $1 AND status = 'PENDING_PAYMENT'
             RETURNING version`,
            [order.id, webhookEvent.paymentId],
          );
          if (upd.rowCount === 0) {
            return { outcome: 'ignored' as const, emitted: false };
          }
          const newVersion = Number(upd.rows[0]!.version);

          await client.query(
            `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
             VALUES ($1, 'PENDING_PAYMENT', 'PAID', 'payment_succeeded', $2)`,
            [order.id, correlationId],
          );

          const paidEnv = createEventEnvelope({
            type: 'order.paid',
            correlation_id: correlationId,
            causation_id: null,
            key,
            aggregate_version: newVersion,
            data: {
              order_id: order.id,
              user_id: order.user_id,
              reservation_id: order.reservation_id,
              store_id: order.store_id,
              product_id: order.product_id,
              qty: order.qty,
              payment_id: webhookEvent.paymentId ?? order.payment_id,
              webhook_event_id: webhookEvent.eventId,
            },
          });
          await insertOutboxEvent(client, TOPICS.CHECKOUT_EVENTS, paidEnv);

          const confirmEnv = createEventEnvelope({
            type: 'inventory.confirm.requested',
            correlation_id: correlationId,
            causation_id: paidEnv.event_id,
            key,
            aggregate_version: newVersion,
            data: {
              order_id: order.id,
              reservation_id: order.reservation_id,
              store_id: order.store_id,
              product_id: order.product_id,
              qty: order.qty,
            },
          });
          await insertOutboxEvent(client, TOPICS.INVENTORY_COMMANDS, confirmEnv);

          return { outcome: 'paid' as const, emitted: true };
        }

        if (order.status === 'CANCELLED') {
          const upd = await client.query<{ version: string }>(
            `UPDATE orders
             SET status = 'REFUND_PENDING',
                 payment_id = COALESCE($2, payment_id),
                 version = version + 1,
                 updated_at = now()
             WHERE id = $1 AND status = 'CANCELLED'
             RETURNING version`,
            [order.id, webhookEvent.paymentId],
          );
          if (upd.rowCount === 0) {
            return { outcome: 'ignored' as const, emitted: false };
          }
          const newVersion = Number(upd.rows[0]!.version);

          await client.query(
            `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
             VALUES ($1, 'CANCELLED', 'REFUND_PENDING', 'late_payment_succeeded', $2)`,
            [order.id, correlationId],
          );

          const refundEnv = createEventEnvelope({
            type: 'refund.requested',
            correlation_id: correlationId,
            causation_id: null,
            key,
            aggregate_version: newVersion,
            data: {
              order_id: order.id,
              payment_id: webhookEvent.paymentId ?? order.payment_id,
              reservation_id: order.reservation_id,
              store_id: order.store_id,
              product_id: order.product_id,
              qty: order.qty,
              reason: 'late_payment_succeeded',
            },
          });
          await insertOutboxEvent(client, TOPICS.PAYMENT_COMMANDS, refundEnv);
          metrics.incCustomCounter(
            'checkout_order_outcomes_total',
            'Order saga terminal and compensation outcomes.',
            { outcome: 'refund_pending' },
          );
          logger.warn(
            { order_id: order.id, correlation_id: correlationId, reason: 'late_payment_succeeded' },
            'checkout_order_refund_pending',
          );

          return { outcome: 'late_refund_requested' as const, emitted: true };
        }

        return { outcome: 'ignored' as const, emitted: false };
      }

      // payment.failed
      if (order.status === 'PENDING_PAYMENT') {
        const upd = await client.query<{ version: string }>(
          `UPDATE orders
           SET status = 'CANCELLED',
               payment_id = COALESCE($2, payment_id),
               version = version + 1,
               updated_at = now()
           WHERE id = $1 AND status = 'PENDING_PAYMENT'
           RETURNING version`,
          [order.id, webhookEvent.paymentId],
        );
        if (upd.rowCount === 0) {
          return { outcome: 'ignored' as const, emitted: false };
        }
        const newVersion = Number(upd.rows[0]!.version);

        await client.query(
          `INSERT INTO order_history (order_id, from_status, to_status, reason, correlation_id)
           VALUES ($1, 'PENDING_PAYMENT', 'CANCELLED', 'payment_failed', $2)`,
          [order.id, correlationId],
        );

        const cancelledEnv = createEventEnvelope({
          type: 'order.cancelled',
          correlation_id: correlationId,
          causation_id: null,
          key,
          aggregate_version: newVersion,
          data: {
            order_id: order.id,
            user_id: order.user_id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            reason: 'payment_failed',
          },
        });
        await insertOutboxEvent(client, TOPICS.CHECKOUT_EVENTS, cancelledEnv);

        const releaseEnv = createEventEnvelope({
          type: 'inventory.release.requested',
          correlation_id: correlationId,
          causation_id: cancelledEnv.event_id,
          key,
          aggregate_version: newVersion,
          data: {
            order_id: order.id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            reason: 'payment_failed',
          },
        });
        await insertOutboxEvent(client, TOPICS.INVENTORY_COMMANDS, releaseEnv);
        metrics.incCustomCounter(
          'checkout_order_outcomes_total',
          'Order saga terminal and compensation outcomes.',
          { outcome: 'cancelled_payment_failed' },
        );
        logger.warn(
          { order_id: order.id, correlation_id: correlationId, reason: 'payment_failed' },
          'checkout_order_cancelled_payment_failed',
        );

        return { outcome: 'cancelled' as const, emitted: true };
      }

      return { outcome: 'ignored' as const, emitted: false };
    });

    if (result.outcome === 'order_not_found') {
      logger.warn({ order_id: webhookEvent.orderId, event_id: webhookEvent.eventId }, 'webhook_unknown_order');
    }
    if (result.emitted) {
      relay?.wake();
    }
    return reply.code(200).send({ ok: true, outcome: result.outcome });
  });

  await app.ready();

  return {
    app,
    pool,
    runTimeoutSweepOnce,
    runRecoverySweepOnce,
    close: async () => {
      clearInterval(sweeperTimer);
      await app.close();
      if (inventoryEventsConsumer) {
        await inventoryEventsConsumer.stop();
      }
      if (paymentEventsConsumer) {
        await paymentEventsConsumer.stop();
      }
      if (relay) {
        await relay.stop();
      }
      if (activeSweepPromise) {
        await activeSweepPromise;
      }
      await pool.end();
    },
  };
}
