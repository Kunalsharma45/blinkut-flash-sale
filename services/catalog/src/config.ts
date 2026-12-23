import { z } from 'zod';
import { nonEmptySecret, parseEnv, positiveIntFromEnv } from '@blinkut/shared';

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

const CatalogEnvSchema = z.object({
  PORT: positiveIntFromEnv(3007),
  HOST: z.string().default('0.0.0.0'),
  REPLICA_ID: z.string().min(1).default('catalog-1'),
  LOG_LEVEL: z.string().default('info'),
  CATALOG_DATABASE_URL: z.string().min(1),
  REDIS_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1),
  INTERNAL_SERVICE_TOKEN: nonEmptySecret(16),
  DB_POOL_MAX: positiveIntFromEnv(20),
  DB_LOCK_TIMEOUT_MS: positiveIntFromEnv(2_000),
  DB_STATEMENT_TIMEOUT_MS: positiveIntFromEnv(5_000),
  DB_CONNECT_TIMEOUT_MS: positiveIntFromEnv(2_000),
  CATALOG_CACHE_TTL_BASE_MS: positiveIntFromEnv(30_000),
  CATALOG_CACHE_TTL_JITTER_MS: nonNegativeIntFromEnv(10_000),
  CATALOG_SWR_MS: nonNegativeIntFromEnv(5_000),
});

export interface CatalogConfig {
  port: number;
  host: string;
  replicaId: string;
  logLevel: string;
  databaseUrl: string;
  redisUrl: string;
  kafkaBrokers: string[];
  internalServiceToken: string;
  dbPoolMax: number;
  dbLockTimeoutMs?: number;
  dbStatementTimeoutMs?: number;
  dbConnectTimeoutMs?: number;
  cacheTtlBaseMs: number;
  cacheTtlJitterMs: number;
  staleWhileRevalidateMs: number;
  startConsumer?: boolean;
}

export function loadCatalogConfig(
  source: Record<string, string | undefined> = process.env,
): CatalogConfig {
  const env = parseEnv(CatalogEnvSchema, source);
  return {
    port: env.PORT,
    host: env.HOST,
    replicaId: env.REPLICA_ID,
    logLevel: env.LOG_LEVEL,
    databaseUrl: env.CATALOG_DATABASE_URL,
    redisUrl: env.REDIS_URL,
    kafkaBrokers: env.KAFKA_BROKERS.split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    internalServiceToken: env.INTERNAL_SERVICE_TOKEN,
    dbPoolMax: env.DB_POOL_MAX,
    dbLockTimeoutMs: env.DB_LOCK_TIMEOUT_MS,
    dbStatementTimeoutMs: env.DB_STATEMENT_TIMEOUT_MS,
    dbConnectTimeoutMs: env.DB_CONNECT_TIMEOUT_MS,
    cacheTtlBaseMs: env.CATALOG_CACHE_TTL_BASE_MS,
    cacheTtlJitterMs: env.CATALOG_CACHE_TTL_JITTER_MS,
    staleWhileRevalidateMs: env.CATALOG_SWR_MS,
    startConsumer: true,
  };
}
