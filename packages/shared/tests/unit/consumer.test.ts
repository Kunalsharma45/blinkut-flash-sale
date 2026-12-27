import { describe, expect, it, vi } from 'vitest';
import { createLogger, IdempotentConsumer, type PgPool } from '../../src/index.js';

function makeConsumer(opts: {
  onFatal?: (err: Error) => void;
  exitOnFatal?: boolean;
}) {
  return new IdempotentConsumer({
    groupId: 'test-fatal-group',
    brokers: ['127.0.0.1:1'],
    topics: ['inventory.events'],
    pool: {} as PgPool,
    logger: createLogger({ service: 'consumer-unit-test', level: 'silent' }),
    handler: () => Promise.resolve(),
    onFatal: opts.onFatal,
    exitOnFatal: opts.exitOnFatal,
  });
}

describe('IdempotentConsumer fatal loop handling', () => {
  it('invokes onFatal when consumeLoop throws while running', async () => {
    const fatalErrors: Error[] = [];
    const consumer = makeConsumer({ onFatal: (err) => fatalErrors.push(err) });
    const internal = consumer as unknown as {
      running: boolean;
      consumeLoop: (stream: AsyncIterable<unknown>) => Promise<void>;
    };
    internal.running = true;

    async function* throwingStream() {
      await Promise.resolve();
      throw new Error('broker session lost');
      yield null;
    }

    await internal.consumeLoop(throwingStream());
    expect(fatalErrors).toHaveLength(1);
    expect(fatalErrors[0]?.message).toContain('broker session lost');
  });

  it('invokes onFatal when consumeLoop ends unexpectedly without stop()', async () => {
    const fatalErrors: Error[] = [];
    const consumer = makeConsumer({ onFatal: (err) => fatalErrors.push(err) });
    const internal = consumer as unknown as {
      running: boolean;
      consumeLoop: (stream: AsyncIterable<unknown>) => Promise<void>;
    };
    internal.running = true;

    const endingStream: AsyncIterable<unknown> = {
      [Symbol.asyncIterator]: () => ({
        next: () => Promise.resolve({ done: true, value: undefined }),
      }),
    };

    await internal.consumeLoop(endingStream);
    expect(fatalErrors).toHaveLength(1);
    expect(fatalErrors[0]?.message).toMatch(/ended unexpectedly/i);
  });

  it('does not invoke onFatal during graceful stop()', async () => {
    const fatalErrors: Error[] = [];
    const consumer = makeConsumer({ onFatal: (err) => fatalErrors.push(err) });
    const internal = consumer as unknown as {
      running: boolean;
      consumeLoop: (stream: AsyncIterable<unknown>) => Promise<void>;
    };
    internal.running = false;

    const endingStream: AsyncIterable<unknown> = {
      [Symbol.asyncIterator]: () => ({
        next: () => Promise.resolve({ done: true, value: undefined }),
      }),
    };

    await internal.consumeLoop(endingStream);
    expect(fatalErrors).toHaveLength(0);
  });

  it('exits with code 1 when exitOnFatal is enabled and no onFatal override is supplied', async () => {
    const exitSpy = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never);
    try {
      const consumer = makeConsumer({ exitOnFatal: true });
      const internal = consumer as unknown as {
        running: boolean;
        consumeLoop: (stream: AsyncIterable<unknown>) => Promise<void>;
      };
      internal.running = true;

      async function* throwingStream() {
        await Promise.resolve();
        throw new Error('fatal stream crash');
        yield null;
      }

      await internal.consumeLoop(throwingStream());
      expect(exitSpy).toHaveBeenCalledWith(1);
    } finally {
      exitSpy.mockRestore();
    }
  });
});
