import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { createPgPool } from '../db.js';
import { createLogger } from '../logger.js';
import { runMigrations } from '../migrations.js';

interface ServiceMigrationTarget {
  service: string;
  envVar: string;
}

const TARGETS: readonly ServiceMigrationTarget[] = [
  { service: 'inventory', envVar: 'INVENTORY_DATABASE_URL' },
  { service: 'checkout', envVar: 'CHECKOUT_DATABASE_URL' },
  { service: 'catalog', envVar: 'CATALOG_DATABASE_URL' },
  { service: 'payment-mock', envVar: 'PAYMENT_MOCK_DATABASE_URL' },
  { service: 'notification', envVar: 'NOTIFICATION_DATABASE_URL' },
];

async function main(): Promise<void> {
  const logger = createLogger({ service: 'migrator' });
  const servicesRoot =
    process.env['SERVICES_DIR'] ?? resolve(import.meta.dirname, '../../../../services');

  const selected = process.argv[2];
  const targets = selected ? TARGETS.filter((t) => t.service === selected) : TARGETS;

  if (selected && targets.length === 0) {
    throw new Error(`Unknown migration target service: ${selected}`);
  }

  let executed = 0;

  for (const target of targets) {
    const connectionString = process.env[target.envVar];
    if (!connectionString) {
      logger.warn({ target: target.service, envVar: target.envVar }, 'skipping_missing_db_url');
      continue;
    }

    const migrationsDir = resolve(servicesRoot, target.service, 'migrations');
    if (!existsSync(migrationsDir)) {
      logger.info({ target: target.service, migrationsDir }, 'no_migrations_directory');
      continue;
    }

    const pool = createPgPool({
      connectionString,
      applicationName: `blinkut-migrator-${target.service}`,
      max: 2,
      lockTimeoutMs: 10_000,
      statementTimeoutMs: 60_000,
    });

    try {
      const result = await runMigrations({
        pool,
        migrationsDir,
        lockName: target.service,
      });
      logger.info(
        {
          target: target.service,
          applied: result.applied,
          skipped: result.skipped,
        },
        'migrations_complete',
      );
      executed += 1;
    } finally {
      await pool.end();
    }
  }

  if (executed === 0) {
    throw new Error('No database URLs were configured; nothing migrated.');
  }
}

main().catch((err: unknown) => {
  const message = err instanceof Error ? err.message : String(err);
  process.stderr.write(`${JSON.stringify({ level: 'error', service: 'migrator', msg: message })}\n`);
  process.exit(1);
});
