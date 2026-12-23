import { createHash } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { deriveAdvisoryLockKey, type PgPool } from './db.js';

export interface RunMigrationsOptions {
  pool: PgPool;
  migrationsDir: string;
  lockName: string;
}

export interface MigrationResult {
  applied: string[];
  skipped: string[];
}

function sha256Lf(content: string): string {
  const normalized = content.replaceAll('\r\n', '\n');
  return createHash('sha256').update(normalized, 'utf8').digest('hex');
}

export async function runMigrations(options: RunMigrationsOptions): Promise<MigrationResult> {
  const lockKey = deriveAdvisoryLockKey(`migrations:${options.lockName}`);
  const files = (await readdir(options.migrationsDir))
    .filter((f) => f.endsWith('.sql'))
    .sort((a, b) => a.localeCompare(b));

  const client = await options.pool.connect();
  let broken = false;
  const applied: string[] = [];
  const skipped: string[] = [];

  try {
    await client.query('SELECT pg_advisory_lock($1)', [lockKey.toString()]);

    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        filename TEXT PRIMARY KEY,
        checksum TEXT NOT NULL,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
      )
    `);

    const existingRows = await client.query<{ filename: string; checksum: string }>(
      'SELECT filename, checksum FROM schema_migrations',
    );
    const existing = new Map(existingRows.rows.map((r) => [r.filename, r.checksum]));

    for (const filename of files) {
      const fullPath = join(options.migrationsDir, filename);
      const rawSql = await readFile(fullPath, 'utf8');
      const sql = rawSql.replaceAll('\r\n', '\n');
      const checksum = sha256Lf(sql);

      const previousChecksum = existing.get(filename);
      if (previousChecksum !== undefined) {
        if (previousChecksum !== checksum) {
          throw new Error(
            `Migration checksum mismatch for ${filename}: expected ${previousChecksum}, got ${checksum}`,
          );
        }
        skipped.push(filename);
        continue;
      }

      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query(
          'INSERT INTO schema_migrations (filename, checksum) VALUES ($1, $2)',
          [filename, checksum],
        );
        await client.query('COMMIT');
        applied.push(filename);
      } catch (err) {
        try {
          await client.query('ROLLBACK');
        } catch {
          broken = true;
        }
        throw err;
      }
    }

    return { applied, skipped };
  } finally {
    if (!broken) {
      try {
        await client.query('SELECT pg_advisory_unlock($1)', [lockKey.toString()]);
      } catch {
        broken = true;
      }
    }
    client.release(broken ? true : undefined);
  }
}
