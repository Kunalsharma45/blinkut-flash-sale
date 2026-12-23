import { z } from 'zod';
import { booleanFromEnv, nonEmptySecret, parseEnv, positiveIntFromEnv } from '@blinkut/shared';

const nonNegativeIntFromEnv = (defaultValue: number) =>
  z.preprocess(
    (v) => (v === undefined || v === '' ? String(defaultValue) : v),
    z
      .string()
      .regex(/^\d+$/, { error: 'must be a non-negative integer' })
      .transform((v) => Number.parseInt(v, 10))
      .refine((v) => Number.isSafeInteger(v) && v >= 0, {
        error: 'must be a non-negative safe integer',
      }),
  );

const unitRateFromEnv = (defaultValue: number) =>
  z.preprocess(
    (v) => (v === undefined || v === '' ? String(defaultValue) : v),
    z
      .string()
      .transform((v) => Number(v))
      .refine((v) => Number.isFinite(v) && v >= 0 && v <= 1, {
        error: 'must be a number between 0 and 1',
      }),
  );

const PaymentMockEnvSchema = z.object({
  PORT: positiveIntFromEnv(3005),
  HOST: z.string().default('0.0.0.0'),
  LOG_LEVEL: z.string().default('info'),
  PAYMENT_MOCK_DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1),
  WEBHOOK_URL: z.string().min(1),
  PAYMENT_WEBHOOK_SECRET: nonEmptySecret(16),
  INTERNAL_SERVICE_TOKEN: nonEmptySecret(16),
  PAYMENT_MOCK_DELAY_MIN_MS: nonNegativeIntFromEnv(1_000),
  PAYMENT_MOCK_DELAY_MAX_MS: nonNegativeIntFromEnv(5_000),
  PAYMENT_MOCK_FAILURE_RATE: unitRateFromEnv(0.1),
  PAYMENT_MOCK_DUPLICATE_RATE: unitRateFromEnv(0),
  PAYMENT_MOCK_DROPPED_RATE: unitRateFromEnv(0),
  PAYMENT_MOCK_AUTO_WEBHOOKS: booleanFromEnv(true),
  PAYMENT_MOCK_WEBHOOK_POLL_INTERVAL_MS: positiveIntFromEnv(100),
  DB_POOL_MAX: positiveIntFromEnv(10),
});

export interface PaymentMockConfig {
  port: number;
  host: string;
  logLevel: string;
  databaseUrl: string;
  kafkaBrokers: string[];
  webhookUrl: string;
  paymentWebhookSecret: string;
  internalServiceToken: string;
  delayMinMs: number;
  delayMaxMs: number;
  failureRate: number;
  duplicateRate: number;
  droppedRate: number;
  autoWebhooksEnabled: boolean;
  webhookPollIntervalMs?: number;
  dbPoolMax: number;
  startRelay?: boolean;
  startConsumer?: boolean;
}

export function loadPaymentMockConfig(
  source: Record<string, string | undefined> = process.env,
): PaymentMockConfig {
  const env = parseEnv(PaymentMockEnvSchema, source);
  if (env.PAYMENT_MOCK_DELAY_MAX_MS < env.PAYMENT_MOCK_DELAY_MIN_MS) {
    throw new Error(
      'Invalid environment configuration: PAYMENT_MOCK_DELAY_MAX_MS must be >= PAYMENT_MOCK_DELAY_MIN_MS',
    );
  }
  return {
    port: env.PORT,
    host: env.HOST,
    logLevel: env.LOG_LEVEL,
    databaseUrl: env.PAYMENT_MOCK_DATABASE_URL,
    kafkaBrokers: env.KAFKA_BROKERS.split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    webhookUrl: env.WEBHOOK_URL,
    paymentWebhookSecret: env.PAYMENT_WEBHOOK_SECRET,
    internalServiceToken: env.INTERNAL_SERVICE_TOKEN,
    delayMinMs: env.PAYMENT_MOCK_DELAY_MIN_MS,
    delayMaxMs: env.PAYMENT_MOCK_DELAY_MAX_MS,
    failureRate: env.PAYMENT_MOCK_FAILURE_RATE,
    duplicateRate: env.PAYMENT_MOCK_DUPLICATE_RATE,
    droppedRate: env.PAYMENT_MOCK_DROPPED_RATE,
    autoWebhooksEnabled: env.PAYMENT_MOCK_AUTO_WEBHOOKS,
    webhookPollIntervalMs: env.PAYMENT_MOCK_WEBHOOK_POLL_INTERVAL_MS,
    dbPoolMax: env.DB_POOL_MAX,
    startRelay: true,
    startConsumer: true,
  };
}
