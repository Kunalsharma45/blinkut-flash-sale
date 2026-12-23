import { randomUUID } from 'node:crypto';
import {
  Consumer,
  Producer,
  stringDeserializers,
  stringSerializers,
} from '@platformatic/kafka';

export interface DlqMessageSummary {
  topic: string;
  partition: number;
  offset: string;
  key: string;
  eventId: string | null;
  eventType: string | null;
  headers: Record<string, string>;
  rawValue: string;
}

export interface ListDlqOptions {
  brokers: string[];
  topic: string;
  limit?: number;
  idleTimeoutMs?: number;
}

export interface ReplayDlqOptions {
  brokers: string[];
  dlqTopic: string;
  eventId?: string;
  limit?: number;
  idleTimeoutMs?: number;
}

export interface ReplayDlqResult {
  sourceTopic: string;
  targetTopic: string;
  scanned: number;
  replayed: number;
  eventIds: string[];
}

function headersToRecord(headers: Map<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of headers.entries()) {
    out[k] = v;
  }
  return out;
}

function extractEnvelopeMeta(rawValue: string): { eventId: string | null; eventType: string | null } {
  try {
    const parsed = JSON.parse(rawValue) as { event_id?: unknown; type?: unknown };
    return {
      eventId: typeof parsed.event_id === 'string' ? parsed.event_id : null,
      eventType: typeof parsed.type === 'string' ? parsed.type : null,
    };
  } catch {
    return { eventId: null, eventType: null };
  }
}

/**
 * Lists messages currently sitting in a `<topic>.dlq` topic between earliest and
 * latest high-watermark offsets at invocation time. Exits immediately on empty topics.
 */
export async function listDlqMessages(options: ListDlqOptions): Promise<DlqMessageSummary[]> {
  const limit = options.limit ?? 100;
  const idleTimeoutMs = options.idleTimeoutMs ?? 1_500;

  const consumer = new Consumer<string, string, string, string>({
    groupId: `dlq-inspect-${randomUUID()}`,
    clientId: `dlq-inspect-${randomUUID().slice(0, 8)}`,
    bootstrapBrokers: options.brokers,
    deserializers: stringDeserializers,
    autocommit: false,
  });

  try {
    const earliestMap = await consumer.listOffsets({
      topics: [options.topic],
      timestamp: -2n,
    });
    const latestMap = await consumer.listOffsets({
      topics: [options.topic],
      timestamp: -1n,
    });

    const earliest = earliestMap.get(options.topic) ?? [];
    const latest = latestMap.get(options.topic) ?? [];
    const pendingPartitions = new Map<number, bigint>();

    for (let p = 0; p < latest.length; p += 1) {
      const high = latest[p] ?? 0n;
      const low = earliest[p] ?? 0n;
      if (high > low) {
        pendingPartitions.set(p, high - 1n);
      }
    }

    if (pendingPartitions.size === 0 || limit <= 0) {
      return [];
    }

    const stream = await consumer.consume({
      topics: [options.topic],
      mode: 'earliest',
      autocommit: false,
    });

    const results: DlqMessageSummary[] = [];
    let idleTimer: ReturnType<typeof setTimeout> | null = null;
    const resetIdleTimer = () => {
      if (idleTimer) {
        clearTimeout(idleTimer);
      }
      idleTimer = setTimeout(() => {
        void stream.close();
      }, idleTimeoutMs);
      idleTimer.unref?.();
    };

    resetIdleTimer();
    try {
      for await (const msg of stream) {
        resetIdleTimer();
        const target = pendingPartitions.get(msg.partition);
        if (target === undefined || msg.offset > target) {
          continue;
        }

        const headers = headersToRecord(msg.headers);
        const rawValue = msg.value ?? '';
        const meta = extractEnvelopeMeta(rawValue);
        results.push({
          topic: msg.topic,
          partition: msg.partition,
          offset: msg.offset.toString(),
          key: msg.key ?? '',
          eventId: headers['x-event-id'] ?? meta.eventId,
          eventType: headers['x-event-type'] ?? meta.eventType,
          headers,
          rawValue,
        });

        if (msg.offset >= target) {
          pendingPartitions.delete(msg.partition);
        }
        if (pendingPartitions.size === 0 || results.length >= limit) {
          break;
        }
      }
    } finally {
      if (idleTimer) {
        clearTimeout(idleTimer);
      }
      await stream.close();
    }

    return results;
  } finally {
    await consumer.close(true);
  }
}

/**
 * Replays messages from `<topic>.dlq` back onto `<topic>`, optionally filtered by
 * `eventId` and capped by `limit`.
 */
export async function replayDlqMessages(options: ReplayDlqOptions): Promise<ReplayDlqResult> {
  if (!options.dlqTopic.endsWith('.dlq')) {
    throw new Error(`Expected a .dlq topic name, got: ${options.dlqTopic}`);
  }

  const targetTopic = options.dlqTopic.slice(0, -4);
  const limit = options.limit ?? 100;
  const scannedMessages = await listDlqMessages({
    brokers: options.brokers,
    topic: options.dlqTopic,
    limit: 10_000,
    idleTimeoutMs: options.idleTimeoutMs,
  });

  const matching = scannedMessages
    .filter((m) => (options.eventId ? m.eventId === options.eventId : true))
    .slice(0, limit);

  if (matching.length === 0) {
    return {
      sourceTopic: options.dlqTopic,
      targetTopic,
      scanned: scannedMessages.length,
      replayed: 0,
      eventIds: [],
    };
  }

  const producer = new Producer<string, string, string, string>({
    clientId: `dlq-replay-${randomUUID().slice(0, 8)}`,
    bootstrapBrokers: options.brokers,
    serializers: stringSerializers,
    autocreateTopics: false,
    acks: -1,
  });

  try {
    const replayedAt = new Date().toISOString();
    await producer.send({
      messages: matching.map((m) => ({
        topic: targetTopic,
        key: m.key,
        value: m.rawValue,
        headers: {
          ...m.headers,
          'x-dlq-replayed-at': replayedAt,
          'x-dlq-original-offset': m.offset,
          'x-dlq-original-partition': String(m.partition),
        },
      })),
    });
  } finally {
    await producer.close(true);
  }

  return {
    sourceTopic: options.dlqTopic,
    targetTopic,
    scanned: scannedMessages.length,
    replayed: matching.length,
    eventIds: matching.map((m) => m.eventId).filter((id): id is string => id !== null),
  };
}
