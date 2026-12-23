import { createHash } from 'node:crypto';
import pg from 'pg';

const { Pool } = pg;

export type PgPool = pg.Pool;
export type PgPoolClient = pg.PoolClient;
export type PgClient = pg.Client;

export interface CreatePgPoolOptions {
  connectionString: string;
  applicationName: string;
  max?: number;
  idleTimeoutMs?: number;
  connectionTimeoutMs?: number;
  lockTimeoutMs?: number;
  statementTimeoutMs?: number;
}

export function createPgPool(options: CreatePgPoolOptions): PgPool {
  const lockTimeoutMs = options.lockTimeoutMs ?? 2_000;
  const statementTimeoutMs = options.statementTimeoutMs ?? 5_000;

  return new Pool({
    connectionString: options.connectionString,
    application_name: options.applicationName,
    max: options.max ?? 20,
    idleTimeoutMillis: options.idleTimeoutMs ?? 30_000,
    connectionTimeoutMillis: options.connectionTimeoutMs ?? 2_000,
    options: `-c lock_timeout=${lockTimeoutMs} -c statement_timeout=${statementTimeoutMs}`,
  });
}

export async function withTransaction<T>(
  pool: PgPool,
  fn: (client: PgPoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  let broken = false;
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      broken = true;
    }
    throw err;
  } finally {
    client.release(broken ? true : undefined);
  }
}

/**
 * Deterministic signed 64-bit advisory lock key derived from a logical name.
 */
export function deriveAdvisoryLockKey(name: string): bigint {
  const digest = createHash('sha256').update(name, 'utf8').digest();
  return digest.readBigInt64BE(0);
}
