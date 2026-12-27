import { z } from 'zod';
import { nonEmptySecret, parseEnv, positiveIntFromEnv } from '@blinkut/shared';

const CheckoutEnvSchema = z.object({
  PORT: positiveIntFromEnv(3004),
  HOST: z.string().default('0.0.0.0'),
  LOG_LEVEL: z.string().default('info'),
  CHECKOUT_DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1),
  INVENTORY_URL: z.string().min(1),
  INTERNAL_SERVICE_TOKEN: nonEmptySecret(16),
  PAYMENT_WEBHOOK_SECRET: nonEmptySecret(16),
  ORDER_ID_NAMESPACE: z.uuid().default('6ba7b810-9dad-11d1-80b4-00c04fd430c8'),
  CHECKOUT_PAYMENT_TIMEOUT_SECONDS: positiveIntFromEnv(60),
  BEGIN_PAYMENT_TIMEOUT_MS: positiveIntFromEnv(1_000),
  SWEEPER_INTERVAL_MS: positiveIntFromEnv(1_000),
  ORDER_RECOVERY_AGE_MS: positiveIntFromEnv(30_000),
  WEBHOOK_MAX_SKEW_SECONDS: positiveIntFromEnv(300),
  CIRCUIT_BREAKER_THRESHOLD: positiveIntFromEnv(5),
  CIRCUIT_BREAKER_OPEN_MS: positiveIntFromEnv(5_000),
  DB_POOL_MAX: positiveIntFromEnv(20),
  DB_LOCK_TIMEOUT_MS: positiveIntFromEnv(2_000),
  DB_STATEMENT_TIMEOUT_MS: positiveIntFromEnv(5_000),
  DB_CONNECT_TIMEOUT_MS: positiveIntFromEnv(2_000),
});

export interface CheckoutConfig {
  port: number;
  host: string;
  logLevel: string;
  databaseUrl: string;
  kafkaBrokers: string[];
  inventoryUrl: string;
  internalServiceToken: string;
  paymentWebhookSecret: string;
  orderIdNamespace: string;
  paymentTimeoutSeconds: number;
  beginPaymentTimeoutMs: number;
  sweeperIntervalMs: number;
  recoveryAgeMs?: number;
  recoveryBaseBackoffMs?: number;
  recoveryMaxAttempts?: number;
  recoveryBatchSize?: number;
  webhookMaxSkewSeconds?: number;
  circuitBreakerThreshold?: number;
  circuitBreakerOpenMs?: number;
  dbPoolMax: number;
  dbLockTimeoutMs?: number;
  dbStatementTimeoutMs?: number;
  dbConnectTimeoutMs?: number;
  startRelay?: boolean;
  startConsumers?: boolean;
}

export function loadCheckoutConfig(
  source: Record<string, string | undefined> = process.env,
): CheckoutConfig {
  const env = parseEnv(CheckoutEnvSchema, source);
  return {
    port: env.PORT,
    host: env.HOST,
    logLevel: env.LOG_LEVEL,
    databaseUrl: env.CHECKOUT_DATABASE_URL,
    kafkaBrokers: env.KAFKA_BROKERS.split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    inventoryUrl: env.INVENTORY_URL.replace(/\/+$/, ''),
    internalServiceToken: env.INTERNAL_SERVICE_TOKEN,
    paymentWebhookSecret: env.PAYMENT_WEBHOOK_SECRET,
    orderIdNamespace: env.ORDER_ID_NAMESPACE,
    paymentTimeoutSeconds: env.CHECKOUT_PAYMENT_TIMEOUT_SECONDS,
    beginPaymentTimeoutMs: env.BEGIN_PAYMENT_TIMEOUT_MS,
    sweeperIntervalMs: env.SWEEPER_INTERVAL_MS,
    recoveryAgeMs: env.ORDER_RECOVERY_AGE_MS,
    webhookMaxSkewSeconds: env.WEBHOOK_MAX_SKEW_SECONDS,
    circuitBreakerThreshold: env.CIRCUIT_BREAKER_THRESHOLD,
    circuitBreakerOpenMs: env.CIRCUIT_BREAKER_OPEN_MS,
    dbPoolMax: env.DB_POOL_MAX,
    dbLockTimeoutMs: env.DB_LOCK_TIMEOUT_MS,
    dbStatementTimeoutMs: env.DB_STATEMENT_TIMEOUT_MS,
    dbConnectTimeoutMs: env.DB_CONNECT_TIMEOUT_MS,
    startRelay: true,
    startConsumers: true,
  };
}
