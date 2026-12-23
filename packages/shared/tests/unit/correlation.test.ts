import { describe, expect, it } from 'vitest';
import {
  getCorrelationId,
  resolveCorrelationId,
  runWithCorrelationId,
} from '../../src/correlation.js';

describe('correlation', () => {
  it('keeps a valid incoming correlation ID', () => {
    expect(resolveCorrelationId('req-123_abc:45.6')).toBe('req-123_abc:45.6');
  });

  it('rejects unsafe or empty headers and generates a UUID', () => {
    const injected = resolveCorrelationId('bad\r\nid\nlog-injection');
    expect(injected).toMatch(/^[0-9a-f-]{36}$/);

    const empty = resolveCorrelationId('');
    expect(empty).toMatch(/^[0-9a-f-]{36}$/);
  });

  it('propagates correlation ID across async boundaries via AsyncLocalStorage', async () => {
    const result = await runWithCorrelationId('corr-async-1', async () => {
      await Promise.resolve();
      return getCorrelationId();
    });
    expect(result).toBe('corr-async-1');
    expect(getCorrelationId()).toBeUndefined();
  });
});
