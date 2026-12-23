import { Producer, stringSerializers } from '@platformatic/kafka';
import pg from 'pg';
import type { Logger } from 'pino';
import { deriveAdvisoryLockKey, type PgPool, type PgPoolClient } from './db.js';
import type { EventEnvelope } from './events.js';

const { Client } = pg;

export interface OutboxRow {
  id: string;
  event_id: string;
  topic: string;
  key: string;
  event_type: string;
  payload: EventEnvelope;
  correlation_id: string;
}

/**
 * Inserts an event envelope into the service's outbox table using the caller's
 * active database transaction client. Never opens its own transaction.
 */
export async function insertOutboxEvent(
  client: PgPoolClient,
  topic: string,
  event: EventEnvelope,
): Promise<void> {
  await client.query(
    `INSERT INTO outbox (event_id, topic, key, event_type, payload, correlation_id)
     VALUES ($1, $2, $3, $4, $5::jsonb, $6)`,
    [
      event.event_id,
      topic,
      event.key,
      event.type,
      JSON.stringify(event),
      event.correlation_id,
    ],
  );
}

export async function queryOutboxLagSeconds(pool: PgPool): Promise<number> {
  const result = await pool.query<{ lag_seconds: number | null }>(
    `SELECT EXTRACT(EPOCH FROM (now() - MIN(created_at)))::float8 AS lag_seconds
     FROM outbox
     WHERE published_at IS NULL`,
  );
  const lag = result.rows[0]?.lag_seconds;
  return typeof lag === 'number' && Number.isFinite(lag) && lag > 0 ? lag : 0;
}

export interface OutboxRelayOptions {
  serviceName: string;
  connectionString: string;
  pool: PgPool;
  brokers: string[];
  clientId?: string;
  lockName?: string;
  pollIntervalMs?: number;
  batchSize?: number;
  maxBackoffMs?: number;
  logger: Logger;
  onPublished?: (count: number) => void;
}

/**
 * Single-leader outbox relay guarded by a Postgres session-level advisory lock
 * held on a dedicated persistent Client (never returned to the shared pool).
 *
 * Always selects `WHERE published_at IS NULL ORDER BY id ASC LIMIT $1` — never
 * a last-ID watermark — so out-of-order commits are never skipped.
 */
export class OutboxRelay {
  private readonly serviceName: string;
  private readonly connectionString: string;
  private readonly pool: PgPool;
  private readonly brokers: string[];
  private readonly clientId: string;
  private readonly lockKey: bigint;
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;
  private readonly maxBackoffMs: number;
  private readonly logger: Logger;
  private readonly onPublished?: (count: number) => void;

  private lockClient: pg.Client | null = null;
  private producer: Producer<string, string, string, string> | null = null;
  private hasLock = false;
  private running = false;
  private loopPromise: Promise<void> | null = null;
  private wakeResolver: (() => void) | null = null;

  constructor(options: OutboxRelayOptions) {
    this.serviceName = options.serviceName;
    this.connectionString = options.connectionString;
    this.pool = options.pool;
    this.brokers = options.brokers;
    this.clientId = options.clientId ?? `${options.serviceName}-outbox-relay`;
    this.lockKey = deriveAdvisoryLockKey(`outbox-relay:${options.lockName ?? options.serviceName}`);
    this.pollIntervalMs = options.pollIntervalMs ?? 100;
    this.batchSize = options.batchSize ?? 500;
    this.maxBackoffMs = options.maxBackoffMs ?? 5_000;
    this.logger = options.logger;
    this.onPublished = options.onPublished;
  }

  get isLeader(): boolean {
    return this.hasLock;
  }

  async start(): Promise<void> {
    if (this.running) {
      return;
    }
    this.running = true;
    this.producer = new Producer<string, string, string, string>({
      clientId: this.clientId,
      bootstrapBrokers: this.brokers,
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
      timeout: 3_000,
      retries: 1,
      retryDelay: 250,
    });
    this.loopPromise = this.runLoop();
    await Promise.resolve();
  }

  async stop(): Promise<void> {
    if (!this.running) {
      return;
    }
    this.running = false;
    this.wake();
    if (this.loopPromise) {
      await this.loopPromise;
      this.loopPromise = null;
    }
    await this.releaseLockClient();
    if (this.producer) {
      await this.producer.close(true);
      this.producer = null;
    }
  }

  /**
   * Hints the relay loop to poll immediately (best-effort optimization).
   */
  wake(): void {
    if (this.wakeResolver) {
      const resolve = this.wakeResolver;
      this.wakeResolver = null;
      resolve();
    }
  }

  private async sleep(ms: number): Promise<void> {
    if (!this.running || ms <= 0) {
      return;
    }
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        this.wakeResolver = null;
        resolve();
      }, ms);
      timer.unref?.();
      this.wakeResolver = () => {
        clearTimeout(timer);
        resolve();
      };
    });
  }

  private async ensureLockClient(): Promise<boolean> {
    if (this.hasLock && this.lockClient) {
      return true;
    }

    if (!this.lockClient) {
      const client = new Client({
        connectionString: this.connectionString,
        application_name: `${this.serviceName}-outbox-lock`,
      });

      const onDrop = (err?: Error) => {
        if (this.lockClient === client) {
          this.hasLock = false;
          this.lockClient = null;
          if (this.running) {
            this.logger.warn(
              { err: err?.message ?? 'connection closed' },
              'outbox_relay_lock_connection_lost',
            );
          }
        }
      };

      client.on('error', onDrop);
      client.on('end', () => onDrop());

      try {
        await client.connect();
        this.lockClient = client;
      } catch (err) {
        this.logger.warn(
          { err: err instanceof Error ? err.message : String(err) },
          'outbox_relay_lock_connect_failed',
        );
        try {
          await client.end();
        } catch {
          // Ignore cleanup errors on failed connect.
        }
        return false;
      }
    }

    try {
      const res = await this.lockClient.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock($1) AS locked',
        [this.lockKey.toString()],
      );
      const locked = res.rows[0]?.locked === true;
      if (locked && !this.hasLock) {
        this.logger.info('outbox_relay_acquired_leadership');
      }
      this.hasLock = locked;
      return locked;
    } catch (err) {
      this.logger.warn(
        { err: err instanceof Error ? err.message : String(err) },
        'outbox_relay_try_lock_failed',
      );
      await this.releaseLockClient();
      return false;
    }
  }

  private async releaseLockClient(): Promise<void> {
    const client = this.lockClient;
    const hadLock = this.hasLock;
    this.hasLock = false;
    this.lockClient = null;

    if (!client) {
      return;
    }

    try {
      if (hadLock) {
        await client.query('SELECT pg_advisory_unlock($1)', [this.lockKey.toString()]);
      }
    } catch {
      // Connection may already be broken.
    }

    try {
      await client.end();
    } catch {
      // Ignore cleanup errors.
    }
  }

  private async publishBatch(): Promise<number> {
    if (!this.producer || !this.hasLock) {
      return 0;
    }

    const res = await this.pool.query<OutboxRow>(
      `SELECT id, event_id, topic, key, event_type, payload, correlation_id
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY id ASC
       LIMIT $1`,
      [this.batchSize],
    );

    if (res.rows.length === 0) {
      return 0;
    }

    if (!this.hasLock || !this.running) {
      return 0;
    }

    await this.producer.send({
      messages: res.rows.map((row) => ({
        topic: row.topic,
        key: row.key,
        value: JSON.stringify(row.payload),
        headers: {
          'x-event-id': row.event_id,
          'x-event-type': row.event_type,
          'x-correlation-id': row.correlation_id,
        },
      })),
    });

    const ids = res.rows.map((row) => row.id);
    await this.pool.query(
      `UPDATE outbox
       SET published_at = now()
       WHERE id = ANY($1::bigint[])`,
      [ids],
    );

    this.onPublished?.(res.rows.length);
    return res.rows.length;
  }

  private async runLoop(): Promise<void> {
    let consecutiveFailures = 0;

    while (this.running) {
      try {
        const leader = await this.ensureLockClient();
        if (!leader) {
          consecutiveFailures = 0;
          await this.sleep(Math.max(this.pollIntervalMs, 250));
          continue;
        }

        const published = await this.publishBatch();
        consecutiveFailures = 0;

        if (published < this.batchSize) {
          await this.sleep(this.pollIntervalMs);
        }
      } catch (err) {
        consecutiveFailures += 1;
        const backoffMs = Math.min(
          this.maxBackoffMs,
          this.pollIntervalMs * 2 ** Math.min(consecutiveFailures, 8),
        );
        this.logger.warn(
          {
            err: err instanceof Error ? err.message : String(err),
            consecutive_failures: consecutiveFailures,
            backoff_ms: backoffMs,
          },
          'outbox_relay_publish_error',
        );
        await this.sleep(backoffMs);
      }
    }
  }
}
