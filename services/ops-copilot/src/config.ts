import { z } from 'zod';
import { nonEmptySecret, parseEnv, positiveIntFromEnv } from '@blinkut/shared';

const OpsCopilotEnvSchema = z.object({
  PORT: positiveIntFromEnv(3008),
  HOST: z.string().default('0.0.0.0'),
  LOG_LEVEL: z.string().default('info'),
  PROMETHEUS_URL: z.string().min(1).default('http://prometheus:9090'),
  LOKI_URL: z.string().min(1).default('http://loki:3100'),
  INVENTORY_URL: z.string().min(1).default('http://inventory-1:3001'),
  CATALOG_URL: z.string().min(1).default('http://catalog-1:3007'),
  INTERNAL_SERVICE_TOKEN: nonEmptySecret(16),
  KAFKA_BROKERS: z.string().min(1).default('redpanda:9092'),
  OPS_COPILOT_TIMEZONE: z.string().min(1).default('Asia/Kolkata'),
  OPS_COPILOT_USER: z.string().min(1).default('admin'),
  OPS_COPILOT_PASSWORD: nonEmptySecret(8),
  LLM_API_KEY: z.string().optional(),
  LLM_BASE_URL: z.string().optional(),
  LLM_MODEL: z.string().optional(),
});

export interface OpsCopilotConfig {
  port: number;
  host: string;
  logLevel: string;
  prometheusUrl: string;
  lokiUrl: string;
  inventoryUrl: string;
  catalogUrl?: string;
  internalServiceToken: string;
  kafkaBrokers: string[];
  defaultTimezone: string;
  authUser: string;
  authPassword: string;
  llmApiKey?: string;
  llmBaseUrl?: string;
  llmModel?: string;
  fetchImpl?: typeof fetch;
  listDlqImpl?: (topic: string) => Promise<Array<{ eventId: string | null; eventType: string | null; reason: string | null }>>;
}

export function loadOpsCopilotConfig(
  source: Record<string, string | undefined> = process.env,
): OpsCopilotConfig {
  const env = parseEnv(OpsCopilotEnvSchema, source);
  return {
    port: env.PORT,
    host: env.HOST,
    logLevel: env.LOG_LEVEL,
    prometheusUrl: env.PROMETHEUS_URL.replace(/\/+$/, ''),
    lokiUrl: env.LOKI_URL.replace(/\/+$/, ''),
    inventoryUrl: env.INVENTORY_URL.replace(/\/+$/, ''),
    catalogUrl: env.CATALOG_URL.replace(/\/+$/, ''),
    internalServiceToken: env.INTERNAL_SERVICE_TOKEN,
    kafkaBrokers: env.KAFKA_BROKERS.split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    defaultTimezone: env.OPS_COPILOT_TIMEZONE,
    authUser: env.OPS_COPILOT_USER,
    authPassword: env.OPS_COPILOT_PASSWORD,
    llmApiKey: env.LLM_API_KEY || undefined,
    llmBaseUrl: env.LLM_BASE_URL ? env.LLM_BASE_URL.replace(/\/+$/, '') : undefined,
    llmModel: env.LLM_MODEL || undefined,
  };
}
