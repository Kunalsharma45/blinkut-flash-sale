import { createHash } from 'node:crypto';
import pg from 'pg';

const { Pool } = pg;

export type PgPool = pg.Pool;
export type PgPoolClient = pg.PoolClient;
export type PgClient = pg.Client;

export interface PgPoolErrorInfo {
  applicationName: string;
  code?: string;
  message: string;
}

export interface CreatePgPoolOptions {
  connectionString: string;
  applicationName: string;
  max?: number;
  idleTimeoutMs?: number;
  connectionTimeoutMs?: number;
  lockTimeoutMs?: number;
  statementTimeoutMs?: number;
  onError?: (info: PgPoolErrorInfo) => void;
}

export function createPgPool(options: CreatePgPoolOptions): PgPool {
  const lockTimeoutMs = options.lockTimeoutMs ?? 2_000;
  const statementTimeoutMs = options.statementTimeoutMs ?? 5_000;

  const pool = new Pool({
    connectionString: options.connectionString,
    application_name: options.applicationName,
    max: options.max ?? 20,
    idleTimeoutMillis: options.idleTimeoutMs ?? 30_000,
    connectionTimeoutMillis: options.connectionTimeoutMs ?? 2_000,
    options: `-c lock_timeout=${lockTimeoutMs} -c statement_timeout=${statementTimeoutMs}`,
  });

  // Always attach a pool-level 'error' listener so idle/ending backend disconnects
  // (e.g. Postgres restart or 57P01 during shutdown) do not crash Node with an
  // uncaught exception. Never log the raw error object because pg-pool attaches
  // `err.client`, which contains connectionParameters.password.
  pool.on('error', (err: Error & { code?: string }) => {
    const info: PgPoolErrorInfo = {
      applicationName: options.applicationName,
      ...(typeof err.code === 'string' ? { code: err.code } : {}),
      message: err.message,
    };
    if (options.onError) {
      options.onError(info);
      return;
    }
    process.stderr.write(
      `${JSON.stringify({
        level: 'warn',
        service: 'pg-pool',
        application_name: info.applicationName,
        ...(info.code ? { code: info.code } : {}),
        msg: info.message,
      })}\n`,
    );
  });

  return pool;
}

export async function withTransaction<T>(
  pool: PgPool,
  fn: (client: PgPoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  let broken = false;
  const onClientError = () => {
    broken = true;
  };
  client.on('error', onClientError);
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
    client.removeListener('error', onClientError);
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
