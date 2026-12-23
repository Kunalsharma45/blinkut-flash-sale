import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { Admin, Consumer, stringDeserializers } from '@platformatic/kafka';
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import { RedpandaContainer, type StartedRedpandaContainer } from '@testcontainers/redpanda';
import Fastify from 'fastify';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  AVAILABLE_SENTINEL_TTL_MS,
  IdempotentConsumer,
  OutboxRelay,
  REDIS_KEYS,
  SOLD_OUT_TTL_MS,
  SOLD_OUT_WRITE_LUA,
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  createLogger,
  createPgPool,
  dlqTopic,
  insertOutboxEvent,
  registerHealthRoutes,
  runMigrations,
  withTransaction,
  type EventEnvelope,
  type PgPool,
} from '../../src/index.js';

async function waitFor<T>(
  fn: () => Promise<T | undefined | false> | T | undefined | false,
  timeoutMs = 20_000,
  intervalMs = 100,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await fn();
    if (value !== undefined && value !== false) {
      return value;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

describe('Phase 1 shared infrastructure (Testcontainers)', () => {
  let pgContainer: StartedPostgreSqlContainer;
  let redisContainer: StartedRedisContainer;
  let redpandaContainer: StartedRedpandaContainer;
  let pool: PgPool;
  let redis: Redis;
  let broker: string;
  const logger = createLogger({ service: 'infra-test', level: 'silent' });
  const migrationsDir = resolve(import.meta.dirname, '../../../../services/inventory/migrations');

  beforeAll(async () => {
    [pgContainer, redisContainer, redpandaContainer] = await Promise.all([
      new PostgreSqlContainer('postgres:18.7-alpine')
        .withDatabase('blinkut_test')
        .withUsername('blinkut')
        .withPassword('blinkut_test_pw')
        .start(),
      new RedisContainer('redis:8.12.2-trixie').start(),
      new RedpandaContainer('redpandadata/redpanda:v26.3.2').start(),
    ]);

    pool = createPgPool({
      connectionString: pgContainer.getConnectionUri(),
      applicationName: 'blinkut-infra-test',
      max: 10,
      lockTimeoutMs: 2_000,
      statementTimeoutMs: 5_000,
    });

    redis = new Redis(redisContainer.getConnectionUrl(), {
      protocol: 2,
      maxRetriesPerRequest: 2,
    });

    broker = redpandaContainer.getBootstrapServers();

    const admin = new Admin({
      clientId: 'infra-test-admin',
      bootstrapBrokers: [broker],
    });
    try {
      await admin.createTopics({
        topics: [
          TOPICS.INVENTORY_EVENTS,
          dlqTopic(TOPICS.INVENTORY_EVENTS),
          'test.relay.ooo',
          'test.dlq.source',
          dlqTopic('test.dlq.source'),
        ],
        partitions: 3,
        replicas: 1,
      });
    } finally {
      await admin.close();
    }
  });

  afterAll(async () => {
    await redis?.quit();
    await pool?.end();
    await Promise.all([
      pgContainer?.stop(),
      redisContainer?.stop(),
      redpandaContainer?.stop(),
    ]);
  });

  it('applies lock_timeout and statement_timeout on pooled connections', async () => {
    const res = await pool.query<{ lock_timeout: string; statement_timeout: string }>(
      "SELECT current_setting('lock_timeout') AS lock_timeout, current_setting('statement_timeout') AS statement_timeout",
    );
    expect(res.rows[0]?.lock_timeout).toBe('2s');
    expect(res.rows[0]?.statement_timeout).toBe('5s');
  });

  it('runs migrations idempotently and catches checksum drift', async () => {
    const first = await runMigrations({ pool, migrationsDir, lockName: 'test-inv' });
    expect(first.applied).toEqual(['001_outbox_and_processed.sql']);
    expect(first.skipped).toEqual([]);

    const second = await runMigrations({ pool, migrationsDir, lockName: 'test-inv' });
    expect(second.applied).toEqual([]);
    expect(second.skipped).toEqual(['001_outbox_and_processed.sql']);

    const driftDir = await mkdtemp(join(tmpdir(), 'blinkut-mig-drift-'));
    try {
      await writeFile(
        join(driftDir, '001_outbox_and_processed.sql'),
        'SELECT 1; -- drifted content',
      );
      await expect(
        runMigrations({ pool, migrationsDir: driftDir, lockName: 'test-inv' }),
      ).rejects.toThrow(/checksum mismatch/i);
    } finally {
      await rm(driftDir, { recursive: true, force: true });
    }
  });

  it('elects one outbox relay leader and publishes out-of-order commits without skipping', async () => {
    const connUri = pgContainer.getConnectionUri();
    const relayA = new OutboxRelay({
      serviceName: 'test-ooo',
      connectionString: connUri,
      pool,
      brokers: [broker],
      pollIntervalMs: 50,
      logger,
    });
    const relayB = new OutboxRelay({
      serviceName: 'test-ooo',
      connectionString: connUri,
      pool,
      brokers: [broker],
      pollIntervalMs: 50,
      logger,
    });

    await relayA.start();
    await relayB.start();

    try {
      await waitFor(() => (relayA.isLeader !== relayB.isLeader ? true : false));
      expect(Number(relayA.isLeader) + Number(relayB.isLeader)).toBe(1);

      // Simulate out-of-order commits: tx1 gets lower outbox id, tx2 gets higher id and commits FIRST.
      const client1 = await pool.connect();
      const client2 = await pool.connect();
      const ev1 = createEventEnvelope({
        type: 'test.first_id_late_commit',
        correlation_id: 'corr-ooo-1',
        key: buildPartitionKey('s1', 'p1'),
        aggregate_version: 1,
        data: { seq: 1 },
      });
      const ev2 = createEventEnvelope({
        type: 'test.second_id_early_commit',
        correlation_id: 'corr-ooo-2',
        key: buildPartitionKey('s1', 'p2'),
        aggregate_version: 2,
        data: { seq: 2 },
      });

      try {
        await client1.query('BEGIN');
        await insertOutboxEvent(client1, 'test.relay.ooo', ev1);

        await client2.query('BEGIN');
        await insertOutboxEvent(client2, 'test.relay.ooo', ev2);
        await client2.query('COMMIT');

        // Give relay time to publish ev2 BEFORE ev1 commits.
        await waitFor(async () => {
          const r = await pool.query<{ event_id: string }>(
            'SELECT event_id FROM outbox WHERE event_id = $1 AND published_at IS NOT NULL',
            [ev2.event_id],
          );
          return r.rowCount === 1 ? true : false;
        });

        // Now commit ev1 (lower id, committed AFTER ev2 was already published).
        await client1.query('COMMIT');

        // A last-ID watermark relay would miss ev1 forever; WHERE published_at IS NULL catches it.
        await waitFor(async () => {
          const r = await pool.query<{ event_id: string }>(
            'SELECT event_id FROM outbox WHERE event_id = $1 AND published_at IS NOT NULL',
            [ev1.event_id],
          );
          return r.rowCount === 1 ? true : false;
        });
      } finally {
        client1.release();
        client2.release();
      }

      // Stop current leader and verify standby takes over leadership.
      const [leader, standby] = relayA.isLeader ? [relayA, relayB] : [relayB, relayA];
      await leader.stop();
      await waitFor(() => (standby.isLeader ? true : false));
      expect(standby.isLeader).toBe(true);
    } finally {
      await relayA.stop();
      await relayB.stop();
    }
  });

  it('deduplicates events in one tx and still runs onDuplicate hook (Fix #2)', async () => {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS test_consumer_ledger (
        event_id UUID PRIMARY KEY,
        note TEXT NOT NULL
      )
    `);

    const duplicateSeen: string[] = [];
    const afterCommitSeen: string[] = [];
    const event = createEventEnvelope({
      type: 'stock.seeded',
      correlation_id: 'corr-dup-1',
      key: buildPartitionKey('s-dup', 'p-dup'),
      aggregate_version: 1,
      data: { available: 50 },
    });

    const consumer = new IdempotentConsumer({
      groupId: 'test-dup-group',
      brokers: [broker],
      topics: [TOPICS.INVENTORY_EVENTS],
      pool,
      logger,
      mode: 'earliest',
      handler: async ({ client, envelope }) => {
        await client.query(
          'INSERT INTO test_consumer_ledger (event_id, note) VALUES ($1, $2)',
          [envelope.event_id, 'applied'],
        );
      },
      afterCommit: async ({ envelope }) => {
        afterCommitSeen.push(envelope.event_id);
        await Promise.resolve();
      },
      onDuplicate: async ({ envelope }) => {
        duplicateSeen.push(envelope.event_id);
        await Promise.resolve();
      },
    });

    const relay = new OutboxRelay({
      serviceName: 'test-dup-relay',
      connectionString: pgContainer.getConnectionUri(),
      pool,
      brokers: [broker],
      pollIntervalMs: 50,
      logger,
    });

    await consumer.start();
    await relay.start();

    try {
      // Write event once via outbox.
      await withTransaction(pool, async (client) => {
        await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, event);
      });

      await waitFor(() => (afterCommitSeen.includes(event.event_id) ? true : false));

      // Publish the exact same event_id a second time directly by resetting published_at.
      await pool.query('UPDATE outbox SET published_at = NULL WHERE event_id = $1', [
        event.event_id,
      ]);

      await waitFor(() => (duplicateSeen.includes(event.event_id) ? true : false));

      const ledger = await pool.query<{ cnt: string }>(
        'SELECT COUNT(*)::text AS cnt FROM test_consumer_ledger WHERE event_id = $1',
        [event.event_id],
      );
      expect(ledger.rows[0]?.cnt).toBe('1');
    } finally {
      await relay.stop();
      await consumer.stop();
    }
  });

  it('retries failing messages and routes them to <topic>.dlq', async () => {
    const poison: EventEnvelope = createEventEnvelope({
      type: 'poison.event',
      correlation_id: 'corr-dlq-1',
      key: buildPartitionKey('s-dlq', 'p-dlq'),
      aggregate_version: 1,
      data: { bad: true },
    });

    let attempts = 0;
    const consumer = new IdempotentConsumer({
      groupId: 'test-dlq-group',
      brokers: [broker],
      topics: ['test.dlq.source'],
      pool,
      logger,
      mode: 'earliest',
      maxAttempts: 2,
      baseBackoffMs: 25,
      maxBackoffMs: 50,
      handler: () => {
        attempts += 1;
        return Promise.reject(new Error('simulated permanent failure'));
      },
    });

    const relay = new OutboxRelay({
      serviceName: 'test-dlq-relay',
      connectionString: pgContainer.getConnectionUri(),
      pool,
      brokers: [broker],
      pollIntervalMs: 50,
      logger,
    });

    const dlqConsumer = new Consumer<string, string, string, string>({
      groupId: 'test-dlq-reader',
      clientId: 'test-dlq-reader',
      bootstrapBrokers: [broker],
      deserializers: stringDeserializers,
      autocommit: false,
    });

    await consumer.start();
    await relay.start();

    try {
      await withTransaction(pool, async (client) => {
        await insertOutboxEvent(client, 'test.dlq.source', poison);
      });

      const stream = await dlqConsumer.consume({
        topics: [dlqTopic('test.dlq.source')],
        mode: 'earliest',
        autocommit: false,
      });

      let foundHeaders: Map<string, string> | undefined;
      let foundValue: string | undefined;
      try {
        for await (const msg of stream) {
          foundHeaders = msg.headers;
          foundValue = msg.value;
          await msg.commit();
          break;
        }
      } finally {
        await stream.close();
      }

      expect(attempts).toBe(2);
      expect(foundHeaders?.get('x-dlq-reason')).toContain('simulated permanent failure');
      expect(foundHeaders?.get('x-dlq-attempts')).toBe('2');
      expect(foundHeaders?.get('x-dlq-source-topic')).toBe('test.dlq.source');
      expect(foundValue).toContain(poison.event_id);

      // Failed handler rolled back processed_events so event_id is not stuck as processed.
      const processed = await pool.query(
        'SELECT 1 FROM processed_events WHERE event_id = $1',
        [poison.event_id],
      );
      expect(processed.rowCount).toBe(0);
    } finally {
      await dlqConsumer.close(true);
      await relay.stop();
      await consumer.stop();
    }
  });

  it('guards sold-out flag against stale writes with versioned available sentinel (Fix #4)', async () => {
    const key = REDIS_KEYS.soldOut('store-1', 'prod-1');

    // Version 5 sells out (1s TTL).
    const r1 = await redis.eval(SOLD_OUT_WRITE_LUA, 1, key, 'sold_out', '5', String(SOLD_OUT_TTL_MS));
    expect(r1).toBe(1);
    expect(await redis.hgetall(key)).toEqual({ state: 'sold_out', version: '5' });
    const ttlSoldOut = await redis.pttl(key);
    expect(ttlSoldOut).toBeGreaterThan(0);
    expect(ttlSoldOut).toBeLessThanOrEqual(SOLD_OUT_TTL_MS);

    // Version 6 releases stock -> writes explicit 'available' sentinel with version 6 (not DEL).
    const r2 = await redis.eval(
      SOLD_OUT_WRITE_LUA,
      1,
      key,
      'available',
      '6',
      String(AVAILABLE_SENTINEL_TTL_MS),
    );
    expect(r2).toBe(1);
    expect(await redis.hgetall(key)).toEqual({ state: 'available', version: '6' });

    // Stale delayed sold_out write from version 5 must be rejected.
    const r3 = await redis.eval(SOLD_OUT_WRITE_LUA, 1, key, 'sold_out', '5', String(SOLD_OUT_TTL_MS));
    expect(r3).toBe(0);
    expect(await redis.hgetall(key)).toEqual({ state: 'available', version: '6' });

    // Same-version sold_out after available must also be rejected.
    const r4 = await redis.eval(SOLD_OUT_WRITE_LUA, 1, key, 'sold_out', '6', String(SOLD_OUT_TTL_MS));
    expect(r4).toBe(0);
    expect(await redis.hgetall(key)).toEqual({ state: 'available', version: '6' });

    // Newer version 7 real sell-out succeeds with 1s TTL.
    const r5 = await redis.eval(SOLD_OUT_WRITE_LUA, 1, key, 'sold_out', '7', String(SOLD_OUT_TTL_MS));
    expect(r5).toBe(1);
    expect(await redis.hgetall(key)).toEqual({ state: 'sold_out', version: '7' });
  });

  it('serves /health/live and /health/ready accurately', async () => {
    let externalHealthy = true;
    const app = Fastify({ logger: false });
    registerHealthRoutes(app, {
      service: 'test-svc',
      checks: {
        postgres: async () => {
          await pool.query('SELECT 1');
        },
        redis: async () => {
          await redis.ping();
        },
        broker_mock: async () => {
          if (!externalHealthy) {
            throw new Error('broker unreachable');
          }
          await Promise.resolve();
        },
      },
    });

    const live = await app.inject({ method: 'GET', url: '/health/live' });
    expect(live.statusCode).toBe(200);

    const readyOk = await app.inject({ method: 'GET', url: '/health/ready' });
    expect(readyOk.statusCode).toBe(200);

    externalHealthy = false;
    const readyFail = await app.inject({ method: 'GET', url: '/health/ready' });
    expect(readyFail.statusCode).toBe(503);

    await app.close();
  });
});
