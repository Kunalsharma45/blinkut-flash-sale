import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';

describe('Containerized DLQ CLI', () => {
  it('parses list and replay arguments cleanly via shared CLI module', async () => {
    const { parseDlqCliArgs } = await import('../../src/cli/dlq.js');
    expect(parseDlqCliArgs(['list'])).toEqual({ command: 'list', topic: undefined, limit: 100 });
    expect(parseDlqCliArgs(['list', 'checkout.events.dlq', '--limit', '25'])).toEqual({
      command: 'list',
      topic: 'checkout.events.dlq',
      limit: 25,
    });
    expect(parseDlqCliArgs(['replay', 'checkout.events.dlq', '--event-id', 'evt-1', '--limit', '5'])).toEqual({
      command: 'replay',
      topic: 'checkout.events.dlq',
      eventId: 'evt-1',
      limit: 5,
    });
    expect(() => parseDlqCliArgs(['replay'])).toThrow(/usage/i);
    expect(() => parseDlqCliArgs(['bogus'])).toThrow(/usage/i);
  });

  it('defines a dlq container target in Dockerfile and tools-profile service in docker-compose.prod.yml', () => {
    const dockerfile = readFileSync(resolve(import.meta.dirname, '../../../../Dockerfile'), 'utf8');
    expect(dockerfile).toMatch(/AS dlq\b/);
    expect(dockerfile).toContain('packages/shared/dist/cli/dlq.js');

    const prodCompose = readFileSync(
      resolve(import.meta.dirname, '../../../../docker-compose.prod.yml'),
      'utf8',
    );
    expect(prodCompose).toMatch(/^\s{2}dlq:/m);
    expect(prodCompose).toContain('KAFKA_BROKERS: redpanda:9092');
    expect(prodCompose).toContain('target: dlq');
  });
});
