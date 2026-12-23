import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import { booleanFromEnv, nonEmptySecret, parseEnv, positiveIntFromEnv } from '../../src/env.js';

describe('env', () => {
  it('parses valid typed environment variables with defaults', () => {
    const schema = z.object({
      PORT: positiveIntFromEnv(3000),
      ENABLE_EVAL: booleanFromEnv(false),
      SECRET: nonEmptySecret(8),
    });

    expect(parseEnv(schema, { SECRET: '12345678' })).toEqual({
      PORT: 3000,
      ENABLE_EVAL: false,
      SECRET: '12345678',
    });

    expect(parseEnv(schema, { PORT: '8080', ENABLE_EVAL: 'true', SECRET: 'abcdefgh' })).toEqual({
      PORT: 8080,
      ENABLE_EVAL: true,
      SECRET: 'abcdefgh',
    });
  });

  it('throws descriptive error without echoing secret value', () => {
    const schema = z.object({
      SECRET: nonEmptySecret(16),
    });

    expect(() => parseEnv(schema, { SECRET: 'short-val' })).toThrow(/SECRET/);
    expect(() => parseEnv(schema, { SECRET: 'short-val' })).not.toThrow(/short-val/);
  });
});
