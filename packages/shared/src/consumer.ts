import {
  Consumer,
  Producer,
  stringDeserializers,
  stringSerializers,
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

export interface IdempotentConsumerOptions {
  groupId: string;
  clientId?: string;
  brokers: string[];
  topics: string[];
  pool: PgPool;
  logger: Logger;
  mode?: 'earliest' | 'latest' | 'committed';
  maxAttempts?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  handler: (ctx: ConsumerMessageContext) => Promise<void>;
  /**
   * Called OUTSIDE the DB transaction after a fresh commit and before committing
   * the Kafka offset (e.g., version-guarded Redis cache update).
   */
  afterCommit?: (ctx: ConsumerPostCommitContext) => Promise<void>;
  /**
   * Fix #2: Called OUTSIDE the DB transaction when event_id is already in
   * processed_events, BEFORE committing the Kafka offset. Lets Catalog repair
   * stale Redis cache entries after a crash between DB commit and cache update.
   */
  onDuplicate?: (ctx: ConsumerPostCommitContext) => Promise<void>;
  onDlq?: (topic: string, reason: string) => void;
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
 * Idempotent Kafka consumer with manual offset commit, transactional
 * `processed_events` deduplication, `onDuplicate` cache-repair hook (Fix #2),
 * exponential backoff retries, and dead-letter queue (`<topic>.dlq`) routing.
 */
export class IdempotentConsumer {
  private readonly options: IdempotentConsumerOptions;
  private readonly maxAttempts: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;

  private consumer: Consumer<string, string, string, string> | null = null;
  private dlqProducer: Producer<string, string, string, string> | null = null;
  private stream: MessagesStream<string, string, string, string> | null = null;
  private running = false;
  private loopPromise: Promise<void> | null = null;

  constructor(options: IdempotentConsumerOptions) {
    this.options = options;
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
    });

    this.dlqProducer = new Producer<string, string, string, string>({
      clientId: `${clientId}-dlq`,
      bootstrapBrokers: this.options.brokers,
      serializers: stringSerializers,
      autocreateTopics: false,
      acks: -1,
    });

    this.stream = await this.consumer.consume({
      topics: this.options.topics,
      mode: this.options.mode ?? 'earliest',
      autocommit: false,
    });

    this.loopPromise = this.consumeLoop(this.stream);
  }

  async stop(): Promise<void> {
    if (!this.running) {
      return;
    }
    this.running = false;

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
  }

  private async processEnvelope(
    envelope: EventEnvelope,
    topic: string,
    partition: number,
    offset: bigint,
    headers: Record<string, string>,
  ): Promise<void> {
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
  }

  private async consumeLoop(
    stream: MessagesStream<string, string, string, string>,
  ): Promise<void> {
    try {
      for await (const message of stream) {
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
          // Must call commit() directly on the message instance, never destructured.
          await message.commit();
          continue;
        }

        await runWithCorrelationId(envelope.correlation_id, async () => {
          let lastError: unknown;
          let succeeded = false;

          for (let attempt = 1; attempt <= this.maxAttempts; attempt += 1) {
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
    } catch (err) {
      if (this.running) {
        this.options.logger.error(
          { err: err instanceof Error ? err.message : String(err) },
          'consumer_stream_error',
        );
      }
    }
  }
}
