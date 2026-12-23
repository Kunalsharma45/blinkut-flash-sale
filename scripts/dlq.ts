import { existsSync } from 'node:fs';
import {
  ALL_DLQ_TOPICS,
  listDlqMessages,
  replayDlqMessages,
} from '../packages/shared/src/index.js';

function getArgValue(args: string[], flag: string): string | undefined {
  const idx = args.indexOf(flag);
  if (idx >= 0 && idx + 1 < args.length) {
    return args[idx + 1];
  }
  return undefined;
}

async function main(): Promise<void> {
  if (!process.env['KAFKA_BROKERS'] && existsSync('.env')) {
    process.loadEnvFile('.env');
  }

  const brokersRaw = process.env['KAFKA_BROKERS'];
  if (!brokersRaw) {
    throw new Error('KAFKA_BROKERS is required');
  }
  const brokers = brokersRaw
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);

  const [command, topicArg, ...rest] = process.argv.slice(2);
  const limitRaw = getArgValue(rest, '--limit');
  const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 100;

  if (command === 'list') {
    const topics = topicArg ? [topicArg] : [...ALL_DLQ_TOPICS];
    const output: Record<string, unknown> = {};
    for (const topic of topics) {
      const messages = await listDlqMessages({ brokers, topic, limit });
      output[topic] = messages.map((m) => ({
        partition: m.partition,
        offset: m.offset,
        key: m.key,
        event_id: m.eventId,
        event_type: m.eventType,
        reason: m.headers['x-dlq-reason'] ?? null,
        attempts: m.headers['x-dlq-attempts'] ?? null,
        failed_at: m.headers['x-dlq-failed-at'] ?? null,
      }));
    }
    process.stdout.write(`${JSON.stringify({ ok: true, topics: output }, null, 2)}\n`);
    return;
  }

  if (command === 'replay') {
    if (!topicArg) {
      throw new Error('Usage: pnpm dlq replay <topic.dlq> [--event-id <id>] [--limit <n>]');
    }
    const eventId = getArgValue(rest, '--event-id');
    const result = await replayDlqMessages({
      brokers,
      dlqTopic: topicArg,
      eventId,
      limit,
    });
    process.stdout.write(`${JSON.stringify({ ok: true, ...result }, null, 2)}\n`);
    return;
  }

  throw new Error(
    'Usage:\n  pnpm dlq list [topic.dlq] [--limit <n>]\n  pnpm dlq replay <topic.dlq> [--event-id <id>] [--limit <n>]',
  );
}

main().catch((err: unknown) => {
  process.stderr.write(
    `${JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) })}\n`,
  );
  process.exit(1);
});
