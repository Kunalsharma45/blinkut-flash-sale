import { z } from 'zod';
import { booleanFromEnv, nonEmptySecret, parseEnv, positiveIntFromEnv } from '@blinkut/shared';

const GatewayEnvSchema = z.object({
  PORT: positiveIntFromEnv(3000),
  HOST: z.string().default('0.0.0.0'),
  REPLICA_ID: z.string().min(1).default('gateway-1'),
  LOG_LEVEL: z.string().default('info'),
  JWT_SECRET: nonEmptySecret(16),
  INTERNAL_SERVICE_TOKEN: nonEmptySecret(16),
  ENABLE_EVAL: booleanFromEnv(false),
  INVENTORY_URLS: z.string().min(1),
  CHECKOUT_URL: z.string().optional(),
  CATALOG_URL: z.string().optional(),
  CATALOG_URLS: z.string().optional(),
  OPENAPI_PATH: z.string().optional(),
  REDIS_URL: z.string().optional(),
  METRICS_PORT: positiveIntFromEnv(9100),
  RATE_LIMIT_USER_CAPACITY: positiveIntFromEnv(50),
  RATE_LIMIT_USER_REFILL_PER_SEC: positiveIntFromEnv(20),
  RATE_LIMIT_IP_CAPACITY: positiveIntFromEnv(5_000),
  RATE_LIMIT_IP_REFILL_PER_SEC: positiveIntFromEnv(2_000),
  WAITING_ROOM_CAPACITY: positiveIntFromEnv(600),
  WAITING_ROOM_LEASE_MS: positiveIntFromEnv(10_000),
  UPSTREAM_TIMEOUT_MS: positiveIntFromEnv(15_000),
  GATEWAY_UPSTREAM_MAX_SOCKETS: positiveIntFromEnv(128),
  GATEWAY_MAX_INFLIGHT_UPSTREAM: positiveIntFromEnv(600),
  GATEWAY_UPSTREAM_QUEUE_TIMEOUT_MS: positiveIntFromEnv(5_000),
  GATEWAY_BROWSE_CACHE_TTL_MS: z.preprocess(
    (v) => (v === undefined || v === '' ? '1000' : v),
    z
      .string()
      .regex(/^\d+$/, { error: 'must be a non-negative integer' })
      .transform((v) => Number.parseInt(v, 10))
      .refine((v) => Number.isSafeInteger(v) && v >= 0 && v <= 1_000, {
        error: 'GATEWAY_BROWSE_CACHE_TTL_MS must be between 0 and 1000 ms',
      }),
  ),
  GATEWAY_BROWSE_CACHE_MAX_ENTRIES: positiveIntFromEnv(2_000),
});

export interface GatewayConfig {
  port: number;
  host: string;
  replicaId?: string;
  logLevel: string;
  jwtSecret: string;
  internalServiceToken: string;
  enableEval: boolean;
  inventoryUrls: string[];
  checkoutUrl?: string;
  catalogUrl?: string;
  catalogUrls?: string[];
  openApiPath?: string;
  redisUrl?: string;
  metricsPort?: number;
  rateLimitUserCapacity?: number;
  rateLimitUserRefillPerSec?: number;
  rateLimitIpCapacity?: number;
  rateLimitIpRefillPerSec?: number;
  waitingRoomCapacity?: number;
  waitingRoomLeaseMs?: number;
  waitingRoomQueueTtlMs?: number;
  waitingRoomQueueMemberTtlMs?: number;
  upstreamTimeoutMs?: number;
  upstreamMaxSockets?: number;
  maxInFlightUpstream?: number;
  upstreamQueueTimeoutMs?: number;
  browseCacheTtlMs?: number;
  browseCacheMaxEntries?: number;
}

export function loadGatewayConfig(
  source: Record<string, string | undefined> = process.env,
): GatewayConfig {
  const env = parseEnv(GatewayEnvSchema, source);
  const inventoryUrls = env.INVENTORY_URLS.split(',')
    .map((u) => u.trim().replace(/\/+$/, ''))
    .filter(Boolean);

  if (inventoryUrls.length === 0) {
    throw new Error('INVENTORY_URLS must contain at least one URL');
  }

  const catalogUrls = (env.CATALOG_URLS ?? env.CATALOG_URL ?? '')
    .split(',')
    .map((u) => u.trim().replace(/\/+$/, ''))
    .filter(Boolean);

  return {
    port: env.PORT,
    host: env.HOST,
    replicaId: env.REPLICA_ID,
    logLevel: env.LOG_LEVEL,
    jwtSecret: env.JWT_SECRET,
    internalServiceToken: env.INTERNAL_SERVICE_TOKEN,
    enableEval: env.ENABLE_EVAL,
    inventoryUrls,
    checkoutUrl: env.CHECKOUT_URL ? env.CHECKOUT_URL.replace(/\/+$/, '') : undefined,
    catalogUrl: catalogUrls[0],
    catalogUrls: catalogUrls.length > 0 ? catalogUrls : undefined,
    openApiPath: env.OPENAPI_PATH,
    redisUrl: env.REDIS_URL || undefined,
    metricsPort: env.METRICS_PORT,
    rateLimitUserCapacity: env.RATE_LIMIT_USER_CAPACITY,
    rateLimitUserRefillPerSec: env.RATE_LIMIT_USER_REFILL_PER_SEC,
    rateLimitIpCapacity: env.RATE_LIMIT_IP_CAPACITY,
    rateLimitIpRefillPerSec: env.RATE_LIMIT_IP_REFILL_PER_SEC,
    waitingRoomCapacity: env.WAITING_ROOM_CAPACITY,
    waitingRoomLeaseMs: env.WAITING_ROOM_LEASE_MS,
    upstreamTimeoutMs: env.UPSTREAM_TIMEOUT_MS,
    upstreamMaxSockets: env.GATEWAY_UPSTREAM_MAX_SOCKETS,
    maxInFlightUpstream: env.GATEWAY_MAX_INFLIGHT_UPSTREAM,
    upstreamQueueTimeoutMs: env.GATEWAY_UPSTREAM_QUEUE_TIMEOUT_MS,
    browseCacheTtlMs: env.GATEWAY_BROWSE_CACHE_TTL_MS,
    browseCacheMaxEntries: env.GATEWAY_BROWSE_CACHE_MAX_ENTRIES,
  };
}
