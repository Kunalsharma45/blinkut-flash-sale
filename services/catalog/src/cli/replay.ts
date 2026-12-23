import { existsSync } from 'node:fs';
import { Redis } from 'ioredis';
import { createLogger, createPgPool } from '@blinkut/shared';
import { replayCatalogFromOffsetZero } from '../replay.js';

async function main(): Promise<void> {
  if (!process.env['CATALOG_DATABASE_URL'] && existsSync('.env')) {
    process.loadEnvFile('.env');
  }

  const databaseUrl = process.env['CATALOG_DATABASE_URL'];
  const redisUrl = process.env['REDIS_URL'];
  const brokersRaw = process.env['KAFKA_BROKERS'];
  if (!databaseUrl || !redisUrl || !brokersRaw) {
    throw new Error('CATALOG_DATABASE_URL, REDIS_URL, and KAFKA_BROKERS are required');
  }

  const brokers = brokersRaw
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);

  const pool = createPgPool({
    connectionString: databaseUrl,
    applicationName: 'blinkut-catalog-replay',
    max: 4,
    statementTimeoutMs: 60_000,
  });
  const redis = new Redis(redisUrl, { protocol: 2, maxRetriesPerRequest: 2 });
  const logger = createLogger({
    service: 'catalog-replay',
    level: process.env['LOG_LEVEL'] ?? 'info',
  });

  try {
    const result = await replayCatalogFromOffsetZero({ pool, redis, brokers, logger });
    process.stdout.write(`${JSON.stringify({ ok: true, ...result })}\n`);
  } finally {
    await redis.quit();
    await pool.end();
  }
}

main().catch((err: unknown) => {
  process.stderr.write(
    `${JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) })}\n`,
  );
  process.exit(1);
});
