import { existsSync } from 'node:fs';
import { createPgPool } from '../packages/shared/src/index.js';
import { seedCatalogStock } from '../services/inventory/src/seed.js';

async function main(): Promise<void> {
  if (!process.env['INVENTORY_DATABASE_URL'] && existsSync('.env')) {
    process.loadEnvFile('.env');
  }

  const connectionString = process.env['INVENTORY_DATABASE_URL'];
  if (!connectionString) {
    throw new Error('INVENTORY_DATABASE_URL is required (copy .env.example to .env first)');
  }

  const reset = process.argv.includes('--reset');
  const pool = createPgPool({
    connectionString,
    applicationName: 'blinkut-seed',
    max: 4,
    statementTimeoutMs: 60_000,
  });

  try {
    const start = Date.now();
    const result = await seedCatalogStock(pool, { reset });
    const elapsedMs = Date.now() - start;
    process.stdout.write(
      `${JSON.stringify({
        ok: true,
        reset,
        elapsed_ms: elapsedMs,
        stores: result.stores,
        products: result.products,
        rows_inserted_or_reset: result.rowsInsertedOrReset,
        total_units: result.totalUnits,
        available_units: result.availableUnits,
      })}\n`,
    );
  } finally {
    await pool.end();
  }
}

main().catch((err: unknown) => {
  process.stderr.write(`${JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) })}\n`);
  process.exit(1);
});
