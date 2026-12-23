import { z } from 'zod';
import { booleanFromEnv, nonEmptySecret, parseEnv, positiveIntFromEnv } from '@blinkut/shared';

const InventoryEnvSchema = z.object({
  PORT: positiveIntFromEnv(3001),
  HOST: z.string().default('0.0.0.0'),
  REPLICA_ID: z.string().min(1).default('inventory-1'),
  LOG_LEVEL: z.string().default('info'),
  INVENTORY_DATABASE_URL: z.string().min(1),
  REDIS_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1),
  JWT_SECRET: nonEmptySecret(16),
  INTERNAL_SERVICE_TOKEN: nonEmptySecret(16),
  ENABLE_EVAL: booleanFromEnv(false),
  EVAL_MAX_STOCK: positiveIntFromEnv(1_000_000),
  EVAL_MAX_USERS: positiveIntFromEnv(5_000),
  CATALOG_URL: z.string().optional(),
  EVAL_CATALOG_WAIT_TIMEOUT_MS: positiveIntFromEnv(10_000),
  MAX_RESERVE_QTY: positiveIntFromEnv(10),
  RESERVATION_TTL_SECONDS: positiveIntFromEnv(120),
  INVENTORY_SAFETY_DEADLINE_SECONDS: positiveIntFromEnv(180),
  DB_POOL_MAX: positiveIntFromEnv(20),
  DB_LOCK_TIMEOUT_MS: positiveIntFromEnv(2_000),
  DB_STATEMENT_TIMEOUT_MS: positiveIntFromEnv(5_000),
  DB_CONNECT_TIMEOUT_MS: positiveIntFromEnv(2_000),
  MAX_CONCURRENT_RESERVES: positiveIntFromEnv(600),
  SWEEPER_INTERVAL_MS: positiveIntFromEnv(1_000),
  AUDITOR_INTERVAL_MS: positiveIntFromEnv(5_000),
});

export interface InventoryConfig {
  port: number;
  host: string;
  replicaId: string;
  logLevel: string;
  databaseUrl: string;
  redisUrl: string;
  kafkaBrokers: string[];
  jwtSecret: string;
  internalServiceToken: string;
  enableEval: boolean;
  evalMaxStock: number;
  evalMaxUsers: number;
  catalogUrl?: string;
  evalCatalogWaitTimeoutMs?: number;
  maxReserveQty: number;
  reservationTtlSeconds: number;
  safetyDeadlineSeconds: number;
  dbPoolMax: number;
  dbLockTimeoutMs?: number;
  dbStatementTimeoutMs?: number;
  dbConnectTimeoutMs?: number;
  maxConcurrentReserves: number;
  sweeperIntervalMs: number;
  auditorIntervalMs: number;
  startRelay?: boolean;
  startCommandConsumer?: boolean;
}

export function loadInventoryConfig(
  source: Record<string, string | undefined> = process.env,
): InventoryConfig {
  const env = parseEnv(InventoryEnvSchema, source);
  return {
    port: env.PORT,
    host: env.HOST,
    replicaId: env.REPLICA_ID,
    logLevel: env.LOG_LEVEL,
    databaseUrl: env.INVENTORY_DATABASE_URL,
    redisUrl: env.REDIS_URL,
    kafkaBrokers: env.KAFKA_BROKERS.split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    jwtSecret: env.JWT_SECRET,
    internalServiceToken: env.INTERNAL_SERVICE_TOKEN,
    enableEval: env.ENABLE_EVAL,
    evalMaxStock: env.EVAL_MAX_STOCK,
    evalMaxUsers: env.EVAL_MAX_USERS,
    catalogUrl: env.CATALOG_URL ? env.CATALOG_URL.replace(/\/+$/, '') : undefined,
    evalCatalogWaitTimeoutMs: env.EVAL_CATALOG_WAIT_TIMEOUT_MS,
    maxReserveQty: env.MAX_RESERVE_QTY,
    reservationTtlSeconds: env.RESERVATION_TTL_SECONDS,
    safetyDeadlineSeconds: env.INVENTORY_SAFETY_DEADLINE_SECONDS,
    dbPoolMax: env.DB_POOL_MAX,
    dbLockTimeoutMs: env.DB_LOCK_TIMEOUT_MS,
    dbStatementTimeoutMs: env.DB_STATEMENT_TIMEOUT_MS,
    dbConnectTimeoutMs: env.DB_CONNECT_TIMEOUT_MS,
    maxConcurrentReserves: env.MAX_CONCURRENT_RESERVES,
    sweeperIntervalMs: env.SWEEPER_INTERVAL_MS,
    auditorIntervalMs: env.AUDITOR_INTERVAL_MS,
    startRelay: true,
    startCommandConsumer: true,
  };
}
