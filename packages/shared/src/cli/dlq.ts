import { existsSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import {
  ALL_DLQ_TOPICS,
  listDlqMessages,
  replayDlqMessages,
} from '../index.js';

export type DlqCliArgs =
  | { command: 'list'; topic: string | undefined; limit: number }
  | { command: 'replay'; topic: string; eventId?: string; limit: number };

const USAGE =
  'Usage:\n  dlq list [topic.dlq] [--limit <n>]\n  dlq replay <topic.dlq> [--event-id <id>] [--limit <n>]';

function getArgValue(args: string[], flag: string): string | undefined {
  const idx = args.indexOf(flag);
  if (idx >= 0 && idx + 1 < args.length) {
    return args[idx + 1];
  }
  return undefined;
}

export function parseDlqCliArgs(argv: string[]): DlqCliArgs {
  const [command, topicArg, ...rest] = argv;
  const limitRaw = getArgValue(rest, '--limit');
  const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 100;
  if (!Number.isSafeInteger(limit) || limit <= 0) {
    throw new Error(`Invalid --limit value. ${USAGE}`);
  }

  if (command === 'list') {
    const topic = topicArg && !topicArg.startsWith('--') ? topicArg : undefined;
    const extraLimitRaw = topic ? limitRaw : getArgValue(argv.slice(1), '--limit');
    const resolvedLimit = extraLimitRaw ? Number.parseInt(extraLimitRaw, 10) : limit;
    if (!Number.isSafeInteger(resolvedLimit) || resolvedLimit <= 0) {
      throw new Error(`Invalid --limit value. ${USAGE}`);
    }
    return { command: 'list', topic, limit: resolvedLimit };
  }

  if (command === 'replay') {
    if (!topicArg || topicArg.startsWith('--')) {
      throw new Error(USAGE);
    }
    const eventId = getArgValue(rest, '--event-id');
    return eventId !== undefined
      ? { command: 'replay', topic: topicArg, eventId, limit }
      : { command: 'replay', topic: topicArg, limit };
  }

  throw new Error(USAGE);
}

export async function runDlqCli(argv: string[]): Promise<void> {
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

  const parsed = parseDlqCliArgs(argv);

  if (parsed.command === 'list') {
    const topics = parsed.topic ? [parsed.topic] : [...ALL_DLQ_TOPICS];
    const output: Record<string, unknown> = {};
    for (const topic of topics) {
      const messages = await listDlqMessages({ brokers, topic, limit: parsed.limit });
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

  const result = await replayDlqMessages({
    brokers,
    dlqTopic: parsed.topic,
    eventId: parsed.eventId,
    limit: parsed.limit,
  });
  process.stdout.write(`${JSON.stringify({ ok: true, ...result }, null, 2)}\n`);
}

const isEntrypoint =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;

if (isEntrypoint) {
  runDlqCli(process.argv.slice(2)).catch((err: unknown) => {
    process.stderr.write(
      `${JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) })}\n`,
    );
    process.exit(1);
  });
}
