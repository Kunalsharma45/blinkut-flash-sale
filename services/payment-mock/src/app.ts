import { createHmac, randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';
import {
  CORRELATION_ID_HEADER,
  IdempotentConsumer,
  OutboxRelay,
  ServiceMetrics,
  TOPICS,
  createEventEnvelope,
  createLogger,
  createPgPool,
  createServiceTokenPreHandler,
  insertOutboxEvent,
  queryOutboxLagSeconds,
  registerHealthRoutes,
  registerHttpLogging,
  registerHttpMetrics,
  withTransaction,
  type PgPool,
} from '@blinkut/shared';
import type { PaymentMockConfig } from './config.js';

interface RuntimeAdminConfig {
  delayMinMs: number;
  delayMaxMs: number;
  failureRate: number;
  duplicateRate: number;
  droppedRate: number;
  autoWebhooksEnabled: boolean;
}

interface ChargeRecord {
  order_id: string;
  payment_id: string;
  user_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  status: 'SUCCEEDED' | 'FAILED' | 'PENDING' | 'VOIDED';
  outcome_event_id: string;
  correlation_id: string;
  created_at: Date;
}

interface RefundRecord {
  order_id: string;
  refund_id: string;
  payment_id: string | null;
  correlation_id: string;
  reason: string;
  created_at: Date;
}

interface ClaimedWebhookRow {
  id: string;
  order_id: string;
  event_id: string;
  payload: Record<string, unknown>;
  correlation_id: string;
  attempts: number;
  max_attempts: number;
}

function signWebhookBody(rawBody: string, secret: string): string {
  const ts = Math.floor(Date.now() / 1000);
  const mac = createHmac('sha256', secret).update(`${ts}.${rawBody}`).digest('hex');
  return `t=${ts},v1=${mac}`;
}

export interface PaymentMockAppHandle {
  app: FastifyInstance;
  pool: PgPool;
  getRuntimeConfig: () => RuntimeAdminConfig;
  close: () => Promise<void>;
}

export async function createPaymentMockApp(
  config: PaymentMockConfig,
): Promise<PaymentMockAppHandle> {
  const logger = createLogger({ service: 'payment-mock', level: config.logLevel });
  const metrics = new ServiceMetrics('payment-mock', 'payment-mock-1');
  for (const outcome of [
    'succeeded',
    'failed',
    'voided',
    'refunded',
    'webhook_delivered',
    'webhook_failed',
    'webhook_dropped',
  ]) {
    metrics.incCustomCounter(
      'payment_outcomes_total',
      'Payment charge, void, refund, and webhook outcomes.',
      { outcome },
      0,
    );
  }

  const pool = createPgPool({
    connectionString: config.databaseUrl,
    applicationName: 'blinkut-payment-mock',
    max: config.dbPoolMax,
    connectionTimeoutMs: 2_000,
    lockTimeoutMs: 2_000,
    statementTimeoutMs: 5_000,
  });

  const runtimeConfig: RuntimeAdminConfig = {
    delayMinMs: config.delayMinMs,
    delayMaxMs: config.delayMaxMs,
    failureRate: config.failureRate,
    duplicateRate: config.duplicateRate,
    droppedRate: config.droppedRate,
    autoWebhooksEnabled: config.autoWebhooksEnabled,
  };

  let closing = false;
  let workerRunning = false;
  const pollIntervalMs = config.webhookPollIntervalMs ?? 100;

  async function claimOneDueWebhook(): Promise<ClaimedWebhookRow | null> {
    return withTransaction(pool, async (client) => {
      const sel = await client.query<ClaimedWebhookRow>(
        `SELECT id, order_id, event_id, payload, correlation_id, attempts, max_attempts
         FROM pending_webhooks
         WHERE status = 'PENDING'
           AND next_attempt_at <= now()
         ORDER BY next_attempt_at ASC, id ASC
         LIMIT 1
         FOR UPDATE SKIP LOCKED`,
      );
      const row = sel.rows[0];
      if (!row) {
        return null;
      }

      // Lease the row for 10s so a crash mid-HTTP-request allows automatic retry.
      const upd = await client.query<{ attempts: number }>(
        `UPDATE pending_webhooks
         SET attempts = attempts + 1,
             next_attempt_at = now() + interval '10 seconds'
         WHERE id = $1
         RETURNING attempts`,
        [row.id],
      );
      return {
        ...row,
        attempts: upd.rows[0]?.attempts ?? row.attempts + 1,
      };
    });
  }

  async function deliverClaimedWebhook(row: ClaimedWebhookRow): Promise<void> {
    // Sign freshly at send time so retries after restarts never carry stale timestamps.
    const rawBody = JSON.stringify(row.payload);
    const sig = signWebhookBody(rawBody, config.paymentWebhookSecret);

    let lastError: string;
    try {
      const resp = await fetch(config.webhookUrl, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-signature': sig,
          [CORRELATION_ID_HEADER]: row.correlation_id,
        },
        body: rawBody,
        signal: AbortSignal.timeout(3_000),
      });
      if (resp.ok) {
        metrics.incCustomCounter(
          'payment_outcomes_total',
          'Payment charge, void, refund, and webhook outcomes.',
          { outcome: 'webhook_delivered' },
        );
        await pool.query(
          `UPDATE pending_webhooks
           SET status = 'DELIVERED',
               delivered_at = now(),
               last_error = NULL
           WHERE id = $1`,
          [row.id],
        );
        return;
      }
      lastError = `http_${resp.status}`;
      logger.warn(
        {
          order_id: row.order_id,
          event_id: row.event_id,
          status: resp.status,
          attempt: row.attempts,
        },
        'payment_mock_webhook_non_2xx',
      );
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      logger.warn(
        {
          order_id: row.order_id,
          event_id: row.event_id,
          attempt: row.attempts,
          err: lastError,
        },
        'payment_mock_webhook_error',
      );
    }

    if (row.attempts >= row.max_attempts) {
      metrics.incCustomCounter(
        'payment_outcomes_total',
        'Payment charge, void, refund, and webhook outcomes.',
        { outcome: 'webhook_failed' },
      );
      await pool.query(
        `UPDATE pending_webhooks
         SET status = 'FAILED',
             last_error = $2
         WHERE id = $1`,
        [row.id, lastError.slice(0, 512)],
      );
      return;
    }

    const backoffMs = Math.min(5_000, 200 * 2 ** Math.max(0, row.attempts - 1));
    await pool.query(
      `UPDATE pending_webhooks
       SET next_attempt_at = now() + ($2::text || ' milliseconds')::interval,
           last_error = $3
       WHERE id = $1`,
      [row.id, String(backoffMs), lastError.slice(0, 512)],
    );
  }

  let activeWorkerPromise: Promise<void> | null = null;
  const WEBHOOK_WORKER_CONCURRENCY = 16;

  function triggerWebhookWorker(): void {
    if (closing || workerRunning || !runtimeConfig.autoWebhooksEnabled) {
      return;
    }
    workerRunning = true;
    activeWorkerPromise = (async () => {
      try {
        const runSlot = async (): Promise<void> => {
          while (!closing && runtimeConfig.autoWebhooksEnabled) {
            const claimed = await claimOneDueWebhook();
            if (!claimed) {
              break;
            }
            await deliverClaimedWebhook(claimed);
          }
        };
        await Promise.all(
          Array.from({ length: WEBHOOK_WORKER_CONCURRENCY }, () => runSlot()),
        );
      } catch (err) {
        if (!closing) {
          logger.error(
            { err: err instanceof Error ? err.message : String(err) },
            'payment_mock_webhook_worker_error',
          );
        }
      } finally {
        workerRunning = false;
        activeWorkerPromise = null;
      }
    })();
  }

  const webhookTimer = setInterval(() => {
    triggerWebhookWorker();
  }, pollIntervalMs);
  webhookTimer.unref?.();

  const startRelay = config.startRelay ?? true;
  const startConsumer = config.startConsumer ?? true;

  const relay = startRelay
    ? new OutboxRelay({
        serviceName: 'payment-mock',
        connectionString: config.databaseUrl,
        pool,
        brokers: config.kafkaBrokers,
        clientId: 'payment-mock-outbox-relay',
        logger,
      })
    : null;

  if (relay) {
    await relay.start();
  }

  const consumer = startConsumer
    ? new IdempotentConsumer({
        groupId: 'payment-mock-commands',
        clientId: 'payment-mock-commands',
        brokers: config.kafkaBrokers,
        topics: [TOPICS.PAYMENT_COMMANDS],
        pool,
        logger,
        mode: 'earliest',
        handler: async ({ client, envelope }) => {
          if (envelope.type === 'payment.requested') {
            const orderId = envelope.data['order_id'];
            const userId = envelope.data['user_id'];
            const storeId = envelope.data['store_id'];
            const productId = envelope.data['product_id'];
            const qty = envelope.data['qty'];

            if (
              typeof orderId !== 'string' ||
              typeof userId !== 'string' ||
              typeof storeId !== 'string' ||
              typeof productId !== 'string' ||
              typeof qty !== 'number'
            ) {
              throw new Error('payment.requested missing required fields');
            }

            const failed = Math.random() < runtimeConfig.failureRate;
            const status = failed ? 'FAILED' : 'SUCCEEDED';
            const paymentId = `pay-${randomUUID()}`;
            const outcomeEventId = `evt-${randomUUID()}`;

            // If a VOIDED tombstone (or previous charge) already exists for order_id,
            // ON CONFLICT DO NOTHING refuses to charge or schedule a webhook.
            const inserted = await client.query<ChargeRecord>(
              `INSERT INTO charges (
                 order_id, payment_id, user_id, store_id, product_id, qty,
                 status, outcome_event_id, correlation_id
               )
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
               ON CONFLICT (order_id) DO NOTHING
               RETURNING order_id, payment_id, user_id, store_id, product_id, qty,
                         status, outcome_event_id, correlation_id, created_at`,
              [
                orderId,
                paymentId,
                userId,
                storeId,
                productId,
                qty,
                status,
                outcomeEventId,
                envelope.correlation_id,
              ],
            );

            const charge = inserted.rows[0];
            if (!charge) {
              return;
            }
            metrics.incCustomCounter(
              'payment_outcomes_total',
              'Payment charge, void, refund, and webhook outcomes.',
              { outcome: charge.status.toLowerCase() },
            );
            if (charge.status === 'FAILED') {
              logger.warn(
                {
                  order_id: charge.order_id,
                  payment_id: charge.payment_id,
                  correlation_id: charge.correlation_id,
                },
                'payment_mock_charge_failed',
              );
            }
            if (!runtimeConfig.autoWebhooksEnabled) {
              return;
            }

            if (Math.random() < runtimeConfig.droppedRate) {
              metrics.incCustomCounter(
                'payment_outcomes_total',
                'Payment charge, void, refund, and webhook outcomes.',
                { outcome: 'webhook_dropped' },
              );
              logger.warn(
                { order_id: charge.order_id, correlation_id: charge.correlation_id },
                'payment_mock_webhook_dropped',
              );
              return;
            }

            const payload = {
              event_id: charge.outcome_event_id,
              type: charge.status === 'FAILED' ? 'payment.failed' : 'payment.succeeded',
              order_id: charge.order_id,
              payment_id: charge.payment_id,
              created_at: new Date().toISOString(),
            };
            const span = Math.max(0, runtimeConfig.delayMaxMs - runtimeConfig.delayMinMs);
            const delayMs = runtimeConfig.delayMinMs + Math.floor(Math.random() * (span + 1));

            // Persist pending webhook delivery in the SAME DB transaction as the charge
            // so pending webhooks survive process restarts (no dual write).
            await client.query(
              `INSERT INTO pending_webhooks (
                 order_id, event_id, payload, correlation_id, next_attempt_at
               )
               VALUES ($1, $2, $3::jsonb, $4, now() + ($5::text || ' milliseconds')::interval)`,
              [
                charge.order_id,
                charge.outcome_event_id,
                JSON.stringify(payload),
                charge.correlation_id,
                String(delayMs),
              ],
            );

            if (Math.random() < runtimeConfig.duplicateRate) {
              const dupDelayMs = delayMs + 50 + Math.floor(Math.random() * 200);
              await client.query(
                `INSERT INTO pending_webhooks (
                   order_id, event_id, payload, correlation_id, next_attempt_at
                 )
                 VALUES ($1, $2, $3::jsonb, $4, now() + ($5::text || ' milliseconds')::interval)`,
                [
                  charge.order_id,
                  charge.outcome_event_id,
                  JSON.stringify(payload),
                  charge.correlation_id,
                  String(dupDelayMs),
                ],
              );
            }
            return;
          }

          if (envelope.type === 'payment.void.requested') {
            const orderId = envelope.data['order_id'];
            const userId =
              typeof envelope.data['user_id'] === 'string' ? envelope.data['user_id'] : 'unknown';
            const storeId =
              typeof envelope.data['store_id'] === 'string' ? envelope.data['store_id'] : 'unknown';
            const productId =
              typeof envelope.data['product_id'] === 'string'
                ? envelope.data['product_id']
                : 'unknown';
            const qty =
              typeof envelope.data['qty'] === 'number' && envelope.data['qty'] > 0
                ? envelope.data['qty']
                : 1;
            const reason =
              typeof envelope.data['reason'] === 'string' && envelope.data['reason']
                ? envelope.data['reason']
                : 'payment_timeout';

            if (typeof orderId !== 'string') {
              throw new Error('payment.void.requested missing order_id');
            }

            // Atomically insert a VOIDED tombstone if no charge exists yet so a late
            // payment.requested can never charge this order afterwards.
            const tombstone = await client.query<{ status: string }>(
              `INSERT INTO charges (
                 order_id, payment_id, user_id, store_id, product_id, qty,
                 status, outcome_event_id, correlation_id
               )
               VALUES ($1, $2, $3, $4, $5, $6, 'VOIDED', $7, $8)
               ON CONFLICT (order_id) DO NOTHING
               RETURNING status`,
              [
                orderId,
                `void-${orderId}`,
                userId,
                storeId,
                productId,
                qty,
                `evt-void-${orderId}`,
                envelope.correlation_id,
              ],
            );

            if (tombstone.rowCount === 1) {
              metrics.incCustomCounter(
                'payment_outcomes_total',
                'Payment charge, void, refund, and webhook outcomes.',
                { outcome: 'voided' },
              );
              logger.warn(
                { order_id: orderId, correlation_id: envelope.correlation_id, reason },
                'payment_mock_voided',
              );
              return;
            }

            // Already exists: lock and refund strictly once if it was SUCCEEDED.
            const existingRes = await client.query<ChargeRecord>(
              `SELECT order_id, payment_id, user_id, store_id, product_id, qty,
                      status, outcome_event_id, correlation_id, created_at
               FROM charges
               WHERE order_id = $1
               FOR UPDATE`,
              [orderId],
            );
            const existing = existingRes.rows[0];
            if (!existing || existing.status !== 'SUCCEEDED') {
              return;
            }

            const refundId = `ref-${randomUUID()}`;
            const insertedRefund = await client.query<RefundRecord>(
              `INSERT INTO refunds (order_id, refund_id, payment_id, correlation_id, reason)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (order_id) DO NOTHING
               RETURNING order_id, refund_id, payment_id, correlation_id, reason, created_at`,
              [orderId, refundId, existing.payment_id, existing.correlation_id, reason],
            );
            if (insertedRefund.rowCount === 0) {
              return;
            }

            const refundEnv = createEventEnvelope({
              type: 'payment.refunded',
              correlation_id: existing.correlation_id,
              causation_id: envelope.event_id,
              key: envelope.key,
              aggregate_version: 1,
              data: {
                order_id: orderId,
                refund_id: refundId,
                payment_id: existing.payment_id,
                store_id: existing.store_id,
                product_id: existing.product_id,
                reason,
              },
            });
            await insertOutboxEvent(client, TOPICS.PAYMENT_EVENTS, refundEnv);
            metrics.incCustomCounter(
              'payment_outcomes_total',
              'Payment charge, void, refund, and webhook outcomes.',
              { outcome: 'refunded' },
            );
            logger.warn(
              { order_id: orderId, correlation_id: existing.correlation_id, refund_id: refundId, reason },
              'payment_mock_refunded',
            );
            return;
          }

          if (envelope.type === 'refund.requested') {
            const orderId = envelope.data['order_id'];
            const rawPaymentId = envelope.data['payment_id'];
            const rawReason = envelope.data['reason'];

            if (typeof orderId !== 'string') {
              throw new Error('refund.requested missing order_id');
            }

            const refundId = `ref-${randomUUID()}`;
            const paymentId = typeof rawPaymentId === 'string' ? rawPaymentId : null;
            const reason =
              typeof rawReason === 'string' && rawReason ? rawReason : 'refund_requested';

            const inserted = await client.query<RefundRecord>(
              `INSERT INTO refunds (order_id, refund_id, payment_id, correlation_id, reason)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (order_id) DO NOTHING
               RETURNING order_id, refund_id, payment_id, correlation_id, reason, created_at`,
              [orderId, refundId, paymentId, envelope.correlation_id, reason],
            );

            if (inserted.rowCount === 0) {
              // Lost payment.refunded recovery: re-emit using the SAME refund_id without
              // creating a second refund or incrementing payment_outcomes_total again.
              const existingRes = await client.query<RefundRecord>(
                `SELECT order_id, refund_id, payment_id, correlation_id, reason, created_at
                 FROM refunds
                 WHERE order_id = $1`,
                [orderId],
              );
              const existing = existingRes.rows[0];
              if (!existing) {
                return;
              }
              const replayEnv = createEventEnvelope({
                type: 'payment.refunded',
                correlation_id: existing.correlation_id,
                causation_id: envelope.event_id,
                key: envelope.key,
                aggregate_version: 1,
                data: {
                  order_id: orderId,
                  refund_id: existing.refund_id,
                  payment_id: existing.payment_id,
                  store_id: envelope.data['store_id'] ?? null,
                  product_id: envelope.data['product_id'] ?? null,
                  reason: existing.reason,
                },
              });
              await insertOutboxEvent(client, TOPICS.PAYMENT_EVENTS, replayEnv);
              logger.info(
                {
                  order_id: orderId,
                  correlation_id: existing.correlation_id,
                  refund_id: existing.refund_id,
                },
                'payment_mock_refund_reemitted',
              );
              return;
            }

            const refundEnv = createEventEnvelope({
              type: 'payment.refunded',
              correlation_id: envelope.correlation_id,
              causation_id: envelope.event_id,
              key: envelope.key,
              aggregate_version: 1,
              data: {
                order_id: orderId,
                refund_id: refundId,
                payment_id: paymentId,
                store_id: envelope.data['store_id'] ?? null,
                product_id: envelope.data['product_id'] ?? null,
                reason,
              },
            });
            await insertOutboxEvent(client, TOPICS.PAYMENT_EVENTS, refundEnv);
            metrics.incCustomCounter(
              'payment_outcomes_total',
              'Payment charge, void, refund, and webhook outcomes.',
              { outcome: 'refunded' },
            );
            logger.warn(
              { order_id: orderId, correlation_id: envelope.correlation_id, refund_id: refundId, reason },
              'payment_mock_refunded',
            );
          }
        },
        afterCommit: () => {
          triggerWebhookWorker();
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

  if (consumer) {
    await consumer.start();
  }

  // Pick up any durable pending webhooks left in DB before a restart.
  triggerWebhookWorker();

  const app = Fastify({ logger: false });
  registerHttpLogging(app, logger, 'payment-mock');
  registerHttpMetrics(app, metrics);

  registerHealthRoutes(app, {
    service: 'payment-mock',
    checks: {
      postgres: async () => {
        await pool.query('SELECT 1');
      },
    },
  });

  app.get('/metrics', async (_request, reply) => {
    try {
      metrics.setOutboxLagSeconds(await queryOutboxLagSeconds(pool));
    } catch {
      // Keep last known lag if DB query briefly fails.
    }
    return reply.type('text/plain; version=0.0.4; charset=utf-8').send(metrics.renderPrometheus());
  });

  const serviceAuth = createServiceTokenPreHandler(config.internalServiceToken);

  app.get('/admin/config', { preHandler: serviceAuth }, (_request, reply) =>
    reply.code(200).send({ ...runtimeConfig }),
  );

  const AdminConfigPatchSchema = z.object({
    delayMinMs: z.int().nonnegative().max(60_000).optional(),
    delayMaxMs: z.int().nonnegative().max(60_000).optional(),
    failureRate: z.number().min(0).max(1).optional(),
    duplicateRate: z.number().min(0).max(1).optional(),
    droppedRate: z.number().min(0).max(1).optional(),
    autoWebhooksEnabled: z.boolean().optional(),
  });

  app.put('/admin/config', { preHandler: serviceAuth }, (request, reply) => {
    const parsed = AdminConfigPatchSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: 'invalid_request', details: parsed.error.issues });
    }
    const nextMin = parsed.data.delayMinMs ?? runtimeConfig.delayMinMs;
    const nextMax = parsed.data.delayMaxMs ?? runtimeConfig.delayMaxMs;
    if (nextMax < nextMin) {
      return reply.code(400).send({ error: 'delayMaxMs_lt_delayMinMs' });
    }

    runtimeConfig.delayMinMs = nextMin;
    runtimeConfig.delayMaxMs = nextMax;
    if (parsed.data.failureRate !== undefined) {
      runtimeConfig.failureRate = parsed.data.failureRate;
    }
    if (parsed.data.duplicateRate !== undefined) {
      runtimeConfig.duplicateRate = parsed.data.duplicateRate;
    }
    if (parsed.data.droppedRate !== undefined) {
      runtimeConfig.droppedRate = parsed.data.droppedRate;
    }
    if (parsed.data.autoWebhooksEnabled !== undefined) {
      runtimeConfig.autoWebhooksEnabled = parsed.data.autoWebhooksEnabled;
      if (runtimeConfig.autoWebhooksEnabled) {
        triggerWebhookWorker();
      }
    }

    logger.info({ admin_config: runtimeConfig }, 'payment_mock_config_updated');
    return reply.code(200).send({ ...runtimeConfig });
  });

  const OrderIdParamsSchema = z.object({ orderId: z.uuid() });

  app.get('/internal/charges/:orderId', { preHandler: serviceAuth }, async (request, reply) => {
    const params = OrderIdParamsSchema.safeParse(request.params);
    if (!params.success) {
      return reply.code(400).send({ error: 'invalid_request' });
    }
    const res = await pool.query<ChargeRecord>(
      `SELECT order_id, payment_id, user_id, store_id, product_id, qty,
              status, outcome_event_id, correlation_id, created_at
       FROM charges
       WHERE order_id = $1`,
      [params.data.orderId],
    );
    const charge = res.rows[0];
    if (!charge) {
      return reply.code(404).send({ error: 'charge_not_found' });
    }
    return reply.code(200).send({
      ...charge,
      created_at: charge.created_at.toISOString(),
    });
  });

  app.get('/internal/refunds/:orderId', { preHandler: serviceAuth }, async (request, reply) => {
    const params = OrderIdParamsSchema.safeParse(request.params);
    if (!params.success) {
      return reply.code(400).send({ error: 'invalid_request' });
    }
    const res = await pool.query<RefundRecord>(
      `SELECT order_id, refund_id, payment_id, correlation_id, reason, created_at
       FROM refunds
       WHERE order_id = $1`,
      [params.data.orderId],
    );
    const refund = res.rows[0];
    if (!refund) {
      return reply.code(404).send({ error: 'refund_not_found' });
    }
    return reply.code(200).send({
      ...refund,
      created_at: refund.created_at.toISOString(),
    });
  });

  await app.ready();

  return {
    app,
    pool,
    getRuntimeConfig: () => ({ ...runtimeConfig }),
    close: async () => {
      closing = true;
      clearInterval(webhookTimer);
      if (activeWorkerPromise) {
        await activeWorkerPromise;
      }
      await app.close();
      if (consumer) {
        await consumer.stop();
      }
      if (relay) {
        await relay.stop();
      }
      await pool.end();
    },
  };
}
