import { createHmac, randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';
import {
  CORRELATION_ID_HEADER,
  IdempotentConsumer,
  OutboxRelay,
  TOPICS,
  createEventEnvelope,
  createLogger,
  createPgPool,
  createServiceTokenPreHandler,
  insertOutboxEvent,
  registerHealthRoutes,
  registerHttpLogging,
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
  status: 'SUCCEEDED' | 'FAILED' | 'PENDING';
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
  const activeTimers = new Set<ReturnType<typeof setTimeout>>();
  const pendingChargeByEvent = new Map<string, ChargeRecord>();

  function scheduleTimer(delayMs: number, fn: () => void): void {
    if (closing) {
      return;
    }
    const timer = setTimeout(() => {
      activeTimers.delete(timer);
      if (!closing) {
        fn();
      }
    }, delayMs);
    timer.unref?.();
    activeTimers.add(timer);
  }

  async function deliverWebhookWithRetry(charge: ChargeRecord, attempt = 1): Promise<void> {
    if (closing) {
      return;
    }

    const rawBody = JSON.stringify({
      event_id: charge.outcome_event_id,
      type: charge.status === 'FAILED' ? 'payment.failed' : 'payment.succeeded',
      order_id: charge.order_id,
      payment_id: charge.payment_id,
      created_at: new Date().toISOString(),
    });
    const sig = signWebhookBody(rawBody, config.paymentWebhookSecret);

    try {
      const resp = await fetch(config.webhookUrl, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-signature': sig,
          [CORRELATION_ID_HEADER]: charge.correlation_id,
        },
        body: rawBody,
        signal: AbortSignal.timeout(3_000),
      });
      if (resp.ok) {
        return;
      }
      logger.warn(
        {
          order_id: charge.order_id,
          event_id: charge.outcome_event_id,
          status: resp.status,
          attempt,
        },
        'payment_mock_webhook_non_2xx',
      );
    } catch (err) {
      logger.warn(
        {
          order_id: charge.order_id,
          event_id: charge.outcome_event_id,
          attempt,
          err: err instanceof Error ? err.message : String(err),
        },
        'payment_mock_webhook_error',
      );
    }

    const maxAttempts = 5;
    if (attempt < maxAttempts && !closing) {
      const backoffMs = Math.min(5_000, 200 * 2 ** (attempt - 1));
      scheduleTimer(backoffMs, () => {
        void deliverWebhookWithRetry(charge, attempt + 1);
      });
    }
  }

  function scheduleWebhookDelivery(charge: ChargeRecord): void {
    if (!runtimeConfig.autoWebhooksEnabled || closing) {
      return;
    }
    if (Math.random() < runtimeConfig.droppedRate) {
      logger.info(
        { order_id: charge.order_id, correlation_id: charge.correlation_id },
        'payment_mock_webhook_dropped',
      );
      return;
    }

    const span = Math.max(0, runtimeConfig.delayMaxMs - runtimeConfig.delayMinMs);
    const delayMs = runtimeConfig.delayMinMs + Math.floor(Math.random() * (span + 1));

    scheduleTimer(delayMs, () => {
      void deliverWebhookWithRetry(charge);
    });

    if (Math.random() < runtimeConfig.duplicateRate) {
      const dupDelayMs = delayMs + 50 + Math.floor(Math.random() * 200);
      scheduleTimer(dupDelayMs, () => {
        void deliverWebhookWithRetry(charge);
      });
    }
  }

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
            if (charge && runtimeConfig.autoWebhooksEnabled) {
              pendingChargeByEvent.set(envelope.event_id, charge);
            }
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
            const reason = typeof rawReason === 'string' && rawReason ? rawReason : 'refund_requested';

            const inserted = await client.query<RefundRecord>(
              `INSERT INTO refunds (order_id, refund_id, payment_id, correlation_id, reason)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (order_id) DO NOTHING
               RETURNING order_id, refund_id, payment_id, correlation_id, reason, created_at`,
              [orderId, refundId, paymentId, envelope.correlation_id, reason],
            );

            if (inserted.rowCount === 0) {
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
          }
        },
        afterCommit: ({ envelope }) => {
          const charge = pendingChargeByEvent.get(envelope.event_id);
          if (charge) {
            pendingChargeByEvent.delete(envelope.event_id);
            scheduleWebhookDelivery(charge);
          }
          relay?.wake();
          return Promise.resolve();
        },
      })
    : null;

  if (consumer) {
    await consumer.start();
  }

  const app = Fastify({ logger: false });
  registerHttpLogging(app, logger, 'payment-mock');

  registerHealthRoutes(app, {
    service: 'payment-mock',
    checks: {
      postgres: async () => {
        await pool.query('SELECT 1');
      },
    },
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
      for (const timer of activeTimers) {
        clearTimeout(timer);
      }
      activeTimers.clear();
      pendingChargeByEvent.clear();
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
