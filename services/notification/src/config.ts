import { z } from 'zod';
import { parseEnv, positiveIntFromEnv } from '@blinkut/shared';

const NotificationEnvSchema = z.object({
  PORT: positiveIntFromEnv(3006),
  HOST: z.string().default('0.0.0.0'),
  LOG_LEVEL: z.string().default('info'),
  NOTIFICATION_DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1),
  DB_POOL_MAX: positiveIntFromEnv(10),
});

export interface NotificationConfig {
  port: number;
  host: string;
  logLevel: string;
  databaseUrl: string;
  kafkaBrokers: string[];
  dbPoolMax: number;
  startConsumer?: boolean;
}

export function loadNotificationConfig(
  source: Record<string, string | undefined> = process.env,
): NotificationConfig {
  const env = parseEnv(NotificationEnvSchema, source);
  return {
    port: env.PORT,
    host: env.HOST,
    logLevel: env.LOG_LEVEL,
    databaseUrl: env.NOTIFICATION_DATABASE_URL,
    kafkaBrokers: env.KAFKA_BROKERS.split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    dbPoolMax: env.DB_POOL_MAX,
    startConsumer: true,
  };
}
