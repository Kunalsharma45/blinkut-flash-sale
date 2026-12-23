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
  UPSTREAM_TIMEOUT_MS: positiveIntFromEnv(15_000),
  GATEWAY_UPSTREAM_MAX_SOCKETS: positiveIntFromEnv(128),
  GATEWAY_MAX_INFLIGHT_UPSTREAM: positiveIntFromEnv(600),
  GATEWAY_UPSTREAM_QUEUE_TIMEOUT_MS: positiveIntFromEnv(5_000),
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
  upstreamTimeoutMs?: number;
  upstreamMaxSockets?: number;
  maxInFlightUpstream?: number;
  upstreamQueueTimeoutMs?: number;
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
    upstreamTimeoutMs: env.UPSTREAM_TIMEOUT_MS,
    upstreamMaxSockets: env.GATEWAY_UPSTREAM_MAX_SOCKETS,
    maxInFlightUpstream: env.GATEWAY_MAX_INFLIGHT_UPSTREAM,
    upstreamQueueTimeoutMs: env.GATEWAY_UPSTREAM_QUEUE_TIMEOUT_MS,
  };
}
