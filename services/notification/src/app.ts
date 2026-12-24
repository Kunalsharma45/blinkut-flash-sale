import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';
import {
  IdempotentConsumer,
  ServiceMetrics,
  TOPICS,
  createLogger,
  createPgPool,
  registerHealthRoutes,
  registerHttpLogging,
  registerHttpMetrics,
  type PgPool,
} from '@blinkut/shared';
import type { NotificationConfig } from './config.js';

export interface NotificationAppHandle {
  app: FastifyInstance;
  pool: PgPool;
  close: () => Promise<void>;
}

export async function createNotificationApp(
  config: NotificationConfig,
): Promise<NotificationAppHandle> {
  const logger = createLogger({ service: 'notification', level: config.logLevel });
  const metrics = new ServiceMetrics('notification', 'notification-1');

  const pool = createPgPool({
    connectionString: config.databaseUrl,
    applicationName: 'blinkut-notification',
    max: config.dbPoolMax,
    connectionTimeoutMs: 2_000,
    lockTimeoutMs: 2_000,
    statementTimeoutMs: 5_000,
  });

  const startConsumer = config.startConsumer ?? true;

  const consumer = startConsumer
    ? new IdempotentConsumer({
        groupId: 'notification-checkout-events',
        clientId: 'notification-checkout-events',
        brokers: config.kafkaBrokers,
        topics: [TOPICS.CHECKOUT_EVENTS],
        pool,
        logger,
        mode: 'earliest',
        handler: async ({ client, envelope }) => {
          const orderId = envelope.data['order_id'];
          if (typeof orderId !== 'string' || !z.uuid().safeParse(orderId).success) {
            return;
          }

          await client.query(
            `INSERT INTO notifications (event_id, order_id, event_type, correlation_id, payload)
             VALUES ($1, $2, $3, $4, $5::jsonb)
             ON CONFLICT (event_id) DO NOTHING`,
            [
              envelope.event_id,
              orderId,
              envelope.type,
              envelope.correlation_id,
              JSON.stringify(envelope.data),
            ],
          );

          logger.info(
            {
              correlation_id: envelope.correlation_id,
              event_id: envelope.event_id,
              event_type: envelope.type,
              order_id: orderId,
            },
            'notification_recorded',
          );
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

  const app = Fastify({ logger: false });
  registerHttpLogging(app, logger, 'notification');
  registerHttpMetrics(app, metrics);

  registerHealthRoutes(app, {
    service: 'notification',
    checks: {
      postgres: async () => {
        await pool.query('SELECT 1');
      },
    },
  });

  app.get('/metrics', (_request, reply) =>
    reply.type('text/plain; version=0.0.4; charset=utf-8').send(metrics.renderPrometheus()),
  );

  await app.ready();

  return {
    app,
    pool,
    close: async () => {
      await app.close();
      if (consumer) {
        await consumer.stop();
      }
      await pool.end();
    },
  };
}
