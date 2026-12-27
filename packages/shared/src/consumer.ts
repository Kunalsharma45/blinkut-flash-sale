import {
  Consumer,
  Producer,
  stringDeserializers,
  stringSerializers,
  type MessagesBatch,
  type MessagesStream,
} from '@platformatic/kafka';
import type { Logger } from 'pino';
import { runWithCorrelationId } from './correlation.js';
import { withTransaction, type PgPool, type PgPoolClient } from './db.js';
import { dlqTopic, parseEventEnvelope, type EventEnvelope } from './events.js';

export interface ConsumerMessageContext {
  client: PgPoolClient;
  envelope: EventEnvelope;
  topic: string;
  partition: number;
  offset: bigint;
  headers: Record<string, string>;
}

export interface ConsumerPostCommitContext {
  envelope: EventEnvelope;
  topic: string;
  partition: number;
  offset: bigint;
  headers: Record<string, string>;
}

export interface ConsumerBatchContext {
  client: PgPoolClient;
  topic: string;
  partition: number;
  /** Newly inserted (non-duplicate) messages in exact partition offset order. */
  items: Array<{
    envelope: EventEnvelope;
    offset: bigint;
    headers: Record<string, string>;
  }>;
}

export interface ConsumerBatchPostCommitContext {
  topic: string;
  partition: number;
  items: Array<{
    envelope: EventEnvelope;
    offset: bigint;
    headers: Record<string, string>;
  }>;
}

export interface IdempotentConsumerOptions {
  groupId: string;
  clientId?: string;
  brokers: string[];
  topics: string[];
  pool: PgPool;
  logger: Logger;
  mode?: 'earliest' | 'latest' | 'committed';
  /** Maximum messages fetched and committed per partition batch. Defaults to 200. */
  batchSize?: number;
  maxAttempts?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  handler: (ctx: ConsumerMessageContext) => Promise<void>;
  /**
   * Optional high-throughput batch handler called inside the SAME transaction as
   * the bulk `UNNEST` `processed_events` insert. If it throws, the batch rolls
   * back and automatically falls back to per-message retries + DLQ isolation.
   */
  batchHandler?: (ctx: ConsumerBatchContext) => Promise<void>;
  /**
   * Called OUTSIDE the DB transaction after a fresh commit and before committing
   * the Kafka offset (e.g., version-guarded Redis cache update).
   */
  afterCommit?: (ctx: ConsumerPostCommitContext) => Promise<void>;
  /**
   * Optional batched post-commit hook (runs BEFORE `batch.commit()`).
   */
  afterBatchCommit?: (ctx: ConsumerBatchPostCommitContext) => Promise<void>;
  /**
   * Fix #2: Called OUTSIDE the DB transaction when event_id is already in
   * processed_events, BEFORE committing the Kafka offset. Lets Catalog repair
   * stale Redis cache entries after a crash between DB commit and cache update.
   */
  onDuplicate?: (ctx: ConsumerPostCommitContext) => Promise<void>;
  /**
   * Optional batched duplicate hook (runs BEFORE `batch.commit()`).
   */
  onBatchDuplicates?: (ctx: ConsumerBatchPostCommitContext) => Promise<void>;
  onDlq?: (topic: string, reason: string) => void;
  onResult?: (info: {
    topic: string;
    eventType: string;
    outcome: 'ok' | 'duplicate' | 'error' | 'dlq';
    durationSeconds: number;
  }) => void;
  onLag?: (topic: string, lagMessages: number) => void;
  /**
   * Called if `consumeLoop` throws or exits unexpectedly while `running === true`.
   * Overrides the default `exitOnFatal` process exit when supplied.
   */
  onFatal?: (err: Error) => void;
  /**
   * When true (default in `NODE_ENV=production`), calls `process.exit(1)` if
   * `consumeLoop` terminates unexpectedly so Docker restarts the container.
   */
  exitOnFatal?: boolean;
}

function headersMapToRecord(headers: Map<string, string>): Record<string, string> {
  const result: Record<string, string> = {};
  for (const [k, v] of headers.entries()) {
    result[k] = v;
  }
  return result;
}

async function sleep(ms: number): Promise<void> {
  await new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, ms);
    timer.unref?.();
  });
}

/**
 * High-throughput idempotent Kafka consumer with batched consumption per partition,
 * bulk `UNNEST` `processed_events` deduplication, exact per-key offset ordering,
 * commit-after-processing (`autocommit: false`), `onDuplicate` cache repair (Fix #2),
 * and automatic per-message fallback with exponential backoff + `<topic>.dlq`
 * routing if any message in a batch fails.
 */
export class IdempotentConsumer {
  private readonly options: IdempotentConsumerOptions;
  private readonly batchSize: number;
  private readonly maxAttempts: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;

  private consumer: Consumer<string, string, string, string> | null = null;
  private dlqProducer: Producer<string, string, string, string> | null = null;
  private stream: MessagesStream<
    string,
    string,
    string,
    string,
    MessagesBatch<string, string, string, string>
  > | null = null;
  private running = false;
  private loopPromise: Promise<void> | null = null;

  constructor(options: IdempotentConsumerOptions) {
    this.options = options;
    this.batchSize = Math.max(1, options.batchSize ?? 200);
    this.maxAttempts = options.maxAttempts ?? 5;
    this.baseBackoffMs = options.baseBackoffMs ?? 200;
    this.maxBackoffMs = options.maxBackoffMs ?? 5_000;
  }

  async start(): Promise<void> {
    if (this.running) {
      return;
    }
    this.running = true;

    const clientId = this.options.clientId ?? `${this.options.groupId}-consumer`;
    this.consumer = new Consumer<string, string, string, string>({
      groupId: this.options.groupId,
      clientId,
      bootstrapBrokers: this.options.brokers,
      deserializers: stringDeserializers,
      autocommit: false,
      maxWaitTime: 50,
    });

    this.dlqProducer = new Producer<string, string, string, string>({
      clientId: `${clientId}-dlq`,
      bootstrapBrokers: this.options.brokers,
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
      timeout: 3_000,
      retries: 1,
      retryDelay: 250,
    });

    if (this.options.onLag) {
      this.consumer.on('consumer:lag', (lagOffsets) => {
        for (const [topic, partitionLags] of lagOffsets.entries()) {
          let total = 0n;
          for (const partLag of partitionLags) {
            if (partLag > 0n) {
              total += partLag;
            }
          }
          const num = total > BigInt(Number.MAX_SAFE_INTEGER) ? Number.MAX_SAFE_INTEGER : Number(total);
          this.options.onLag?.(topic, num);
        }
      });
      this.consumer.on('consumer:lag:error', (err) => {
        this.options.logger.debug(
          { err: err instanceof Error ? err.message : String(err) },
          'consumer_lag_monitor_error',
        );
      });
    }

    this.stream = await this.consumer.consume({
      topics: this.options.topics,
      mode: this.options.mode ?? 'earliest',
      autocommit: false,
      batch: this.batchSize,
    });

    if (this.options.onLag) {
      this.consumer.startLagMonitoring({ topics: this.options.topics }, 10_000);
    }

    this.loopPromise = this.consumeLoop(this.stream);
  }

  async stop(): Promise<void> {
    if (!this.running) {
      return;
    }
    this.running = false;

    if (this.consumer && this.options.onLag) {
      try {
        this.consumer.stopLagMonitoring();
      } catch {
        // Ignore stop errors during shutdown.
      }
    }
    if (this.stream) {
      await this.stream.close();
      this.stream = null;
    }
    if (this.loopPromise) {
      await this.loopPromise;
      this.loopPromise = null;
    }
    if (this.consumer) {
      await this.consumer.close(true);
      this.consumer = null;
    }
    if (this.dlqProducer) {
      await this.dlqProducer.close(true);
      this.dlqProducer = null;
    }
  }

  private async publishToDlq(params: {
    sourceTopic: string;
    partition: number;
    offset: bigint;
    key: string;
    rawValue: string;
    reason: string;
    attempts: number;
    headers: Record<string, string>;
  }): Promise<void> {
    if (!this.dlqProducer) {
      throw new Error('DLQ producer is not initialized');
    }

    const targetTopic = dlqTopic(params.sourceTopic);
    await this.dlqProducer.send({
      messages: [
        {
          topic: targetTopic,
          key: params.key,
          value: params.rawValue,
          headers: {
            ...params.headers,
            'x-dlq-source-topic': params.sourceTopic,
            'x-dlq-partition': String(params.partition),
            'x-dlq-offset': params.offset.toString(),
            'x-dlq-reason': params.reason.slice(0, 512),
            'x-dlq-attempts': String(params.attempts),
            'x-dlq-failed-at': new Date().toISOString(),
          },
        },
      ],
    });

    this.options.onDlq?.(targetTopic, params.reason);
    let eventType = 'unknown';
    try {
      const parsed = JSON.parse(params.rawValue) as { type?: unknown };
      if (typeof parsed.type === 'string' && parsed.type.length > 0) {
        eventType = parsed.type;
      }
    } catch {
      // Malformed JSON envelope keeps eventType='unknown'.
    }
    this.options.onResult?.({
      topic: params.sourceTopic,
      eventType,
      outcome: 'dlq',
      durationSeconds: 0,
    });
  }

  private async processEnvelope(
    envelope: EventEnvelope,
    topic: string,
    partition: number,
    offset: bigint,
    headers: Record<string, string>,
  ): Promise<void> {
    const startNs = process.hrtime.bigint();
    const duplicate = await withTransaction(this.options.pool, async (client) => {
      const inserted = await client.query<{ event_id: string }>(
        `INSERT INTO processed_events (event_id, topic, event_type)
         VALUES ($1, $2, $3)
         ON CONFLICT (event_id) DO NOTHING
         RETURNING event_id`,
        [envelope.event_id, topic, envelope.type],
      );

      if (inserted.rowCount === 0) {
        return true;
      }

      await this.options.handler({
        client,
        envelope,
        topic,
        partition,
        offset,
        headers,
      });

      return false;
    });

    const postCtx: ConsumerPostCommitContext = {
      envelope,
      topic,
      partition,
      offset,
      headers,
    };

    if (duplicate) {
      if (this.options.onDuplicate) {
        await this.options.onDuplicate(postCtx);
      }
      this.options.onResult?.({
        topic,
        eventType: envelope.type,
        outcome: 'duplicate',
        durationSeconds: 0,
      });
      this.options.logger.info(
        {
          correlation_id: envelope.correlation_id,
          event_id: envelope.event_id,
          event_type: envelope.type,
          topic,
          partition,
          offset: offset.toString(),
        },
        'consumer_duplicate_event',
      );
      return;
    }

    if (this.options.afterCommit) {
      await this.options.afterCommit(postCtx);
    }
    this.options.onResult?.({
      topic,
      eventType: envelope.type,
      outcome: 'ok',
      durationSeconds: Number(process.hrtime.bigint() - startNs) / 1_000_000_000,
    });
  }

  private async processBatchFastPath(
    batch: MessagesBatch<string, string, string, string>,
  ): Promise<{ ok: boolean; attemptedEventIds: Set<string> }> {
    const startNs = process.hrtime.bigint();
    const attemptedEventIds = new Set<string>();
    const parsedItems: Array<{
      envelope: EventEnvelope;
      offset: bigint;
      headers: Record<string, string>;
    }> = [];

    for (const message of batch.messages) {
      const rawValue = message.value ?? '';
      try {
        const envelope = parseEventEnvelope(rawValue);
        parsedItems.push({
          envelope,
          offset: message.offset,
          headers: headersMapToRecord(message.headers),
        });
      } catch {
        // Invalid envelope in batch -> fall back to per-message so only the bad message hits DLQ.
        return { ok: false, attemptedEventIds };
      }
    }

    if (parsedItems.length === 0) {
      return { ok: true, attemptedEventIds };
    }

    // Fast path: 1 Postgres tx for the entire partition batch (keeps offset order).
    let freshItems: typeof parsedItems = [];
    let duplicateItems: typeof parsedItems = [];
    try {
      await withTransaction(this.options.pool, async (client) => {
        const ins = await client.query<{ event_id: string }>(
          `INSERT INTO processed_events (event_id, topic, event_type)
           SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[])
           ON CONFLICT (event_id) DO NOTHING
           RETURNING event_id`,
          [
            parsedItems.map((p) => p.envelope.event_id),
            parsedItems.map(() => batch.topic),
            parsedItems.map((p) => p.envelope.type),
          ],
        );
        const insertedSet = new Set(ins.rows.map((r) => r.event_id));
        const seenInBatch = new Set<string>();
        const localFresh: typeof parsedItems = [];
        const localDups: typeof parsedItems = [];

        for (const item of parsedItems) {
          const id = item.envelope.event_id;
          if (insertedSet.has(id) && !seenInBatch.has(id)) {
            seenInBatch.add(id);
            localFresh.push(item);
          } else {
            localDups.push(item);
          }
        }

        if (localFresh.length > 0) {
          if (this.options.batchHandler) {
            for (const item of localFresh) {
              attemptedEventIds.add(item.envelope.event_id);
            }
            await this.options.batchHandler({
              client,
              topic: batch.topic,
              partition: batch.partition,
              items: localFresh,
            });
          } else {
            for (const item of localFresh) {
              attemptedEventIds.add(item.envelope.event_id);
              await runWithCorrelationId(item.envelope.correlation_id, () =>
                this.options.handler({
                  client,
                  envelope: item.envelope,
                  topic: batch.topic,
                  partition: batch.partition,
                  offset: item.offset,
                  headers: item.headers,
                }),
              );
            }
          }
        }

        freshItems = localFresh;
        duplicateItems = localDups;
      });
    } catch (err) {
      this.options.logger.warn(
        {
          topic: batch.topic,
          partition: batch.partition,
          batch_size: batch.messages.length,
          err: err instanceof Error ? err.message : String(err),
        },
        'consumer_batch_fallback_to_single',
      );
      return { ok: false, attemptedEventIds };
    }

    if (duplicateItems.length > 0) {
      if (this.options.onBatchDuplicates) {
        await this.options.onBatchDuplicates({
          topic: batch.topic,
          partition: batch.partition,
          items: duplicateItems,
        });
      } else if (this.options.onDuplicate) {
        for (const dup of duplicateItems) {
          await this.options.onDuplicate({
            envelope: dup.envelope,
            topic: batch.topic,
            partition: batch.partition,
            offset: dup.offset,
            headers: dup.headers,
          });
        }
      }
      this.options.logger.info(
        {
          topic: batch.topic,
          partition: batch.partition,
          duplicate_count: duplicateItems.length,
        },
        'consumer_duplicate_batch',
      );
    }

    if (freshItems.length > 0) {
      if (this.options.afterBatchCommit) {
        await this.options.afterBatchCommit({
          topic: batch.topic,
          partition: batch.partition,
          items: freshItems,
        });
      } else if (this.options.afterCommit) {
        for (const item of freshItems) {
          await this.options.afterCommit({
            envelope: item.envelope,
            topic: batch.topic,
            partition: batch.partition,
            offset: item.offset,
            headers: item.headers,
          });
        }
      }
    }

    if (this.options.onResult) {
      const totalSec = Number(process.hrtime.bigint() - startNs) / 1_000_000_000;
      const perItemSec = freshItems.length > 0 ? totalSec / freshItems.length : 0;
      for (const dup of duplicateItems) {
        this.options.onResult({
          topic: batch.topic,
          eventType: dup.envelope.type,
          outcome: 'duplicate',
          durationSeconds: 0,
        });
      }
      for (const item of freshItems) {
        this.options.onResult({
          topic: batch.topic,
          eventType: item.envelope.type,
          outcome: 'ok',
          durationSeconds: perItemSec,
        });
      }
    }

    return { ok: true, attemptedEventIds };
  }

  private async processBatchFallbackPerMessage(
    batch: MessagesBatch<string, string, string, string>,
    alreadyAttempted: Set<string>,
  ): Promise<void> {
    for (const message of batch.messages) {
      if (!this.running) {
        break;
      }

      const headers = headersMapToRecord(message.headers);
      const rawValue = message.value ?? '';
      const key = message.key ?? '';
      let envelope: EventEnvelope;

      try {
        envelope = parseEventEnvelope(rawValue);
      } catch (err) {
        const reason = err instanceof Error ? err.message : 'invalid event envelope';
        this.options.logger.error(
          {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset.toString(),
            reason,
          },
          'consumer_invalid_envelope_dlq',
        );
        await this.publishToDlq({
          sourceTopic: message.topic,
          partition: message.partition,
          offset: message.offset,
          key,
          rawValue,
          reason,
          attempts: 1,
          headers,
        });
        await message.commit();
        continue;
      }

      await runWithCorrelationId(envelope.correlation_id, async () => {
        // Count the failed batch fast-path execution as attempt 1 so total handler
        // invocations never exceed `maxAttempts`.
        const startAttempt = alreadyAttempted.has(envelope.event_id) ? 2 : 1;
        let lastError: unknown;
        let succeeded = false;

        if (startAttempt === 2 && this.maxAttempts < 2) {
          lastError = new Error('batch attempt failed');
        } else {
          if (startAttempt === 2 && this.running) {
            const exp = Math.min(this.maxBackoffMs, this.baseBackoffMs);
            const jitter = Math.floor(Math.random() * Math.max(10, Math.floor(exp * 0.2)));
            await sleep(exp + jitter);
          }

          for (let attempt = startAttempt; attempt <= this.maxAttempts; attempt += 1) {
            try {
              await this.processEnvelope(
                envelope,
                message.topic,
                message.partition,
                message.offset,
                headers,
              );
              succeeded = true;
              break;
            } catch (err) {
              lastError = err;
              this.options.onResult?.({
                topic: message.topic,
                eventType: envelope.type,
                outcome: 'error',
                durationSeconds: 0,
              });
              if (attempt < this.maxAttempts && this.running) {
                const exp = Math.min(this.maxBackoffMs, this.baseBackoffMs * 2 ** (attempt - 1));
                const jitter = Math.floor(Math.random() * Math.max(10, Math.floor(exp * 0.2)));
                this.options.logger.warn(
                  {
                    event_id: envelope.event_id,
                    event_type: envelope.type,
                    topic: message.topic,
                    attempt,
                    backoff_ms: exp + jitter,
                    err: err instanceof Error ? err.message : String(err),
                  },
                  'consumer_retry',
                );
                await sleep(exp + jitter);
              }
            }
          }
        }

        if (!succeeded && this.running) {
          const reason = lastError instanceof Error ? lastError.message : String(lastError);
          this.options.logger.error(
            {
              event_id: envelope.event_id,
              event_type: envelope.type,
              topic: message.topic,
              partition: message.partition,
              offset: message.offset.toString(),
              attempts: this.maxAttempts,
              reason,
            },
            'consumer_dlq_routed',
          );
          await this.publishToDlq({
            sourceTopic: message.topic,
            partition: message.partition,
            offset: message.offset,
            key,
            rawValue,
            reason,
            attempts: this.maxAttempts,
            headers,
          });
        }

        if (this.running || succeeded) {
          await message.commit();
        }
      });
    }
  }

  private async consumeLoop(
    stream: MessagesStream<
      string,
      string,
      string,
      string,
      MessagesBatch<string, string, string, string>
    >,
  ): Promise<void> {
    let fatalErr: Error | null = null;
    try {
      for await (const batch of stream) {
        if (!this.running) {
          break;
        }
        if (batch.messages.length === 0) {
          continue;
        }

        const fast = await this.processBatchFastPath(batch);
        if (fast.ok) {
          // Must call commit() directly on the batch instance, never destructured.
          await batch.commit();
        } else {
          await this.processBatchFallbackPerMessage(batch, fast.attemptedEventIds);
        }
      }
    } catch (err) {
      if (this.running) {
        fatalErr = err instanceof Error ? err : new Error(String(err));
        this.options.logger.error(
          { err: fatalErr.message },
          'consumer_stream_error',
        );
      }
    } finally {
      if (this.running) {
        const err = fatalErr ?? new Error('consumer stream ended unexpectedly');
        this.running = false;
        this.options.logger.fatal(
          { group_id: this.options.groupId, err: err.message },
          'consumer_loop_terminated_unexpectedly',
        );
        if (this.options.onFatal) {
          this.options.onFatal(err);
        } else if (this.options.exitOnFatal ?? process.env['NODE_ENV'] === 'production') {
          this.options.logger.flush?.();
          process.exit(1);
        }
      }
    }
  }
}
