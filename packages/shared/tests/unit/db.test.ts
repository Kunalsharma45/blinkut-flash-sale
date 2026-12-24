import { describe, expect, it, vi } from 'vitest';
import { createPgPool, type PgPoolErrorInfo } from '../../src/db.js';

describe('createPgPool error safety', () => {
  it('handles pool error events (e.g. 57P01) without crashing or leaking client passwords', async () => {
    const captured: PgPoolErrorInfo[] = [];
    const pool = createPgPool({
      connectionString: 'postgres://svc:super_secret_pw@127.0.0.1:5432/test_db',
      applicationName: 'unit-test-pool',
      onError: (info) => captured.push(info),
    });

    try {
      const fakeErr = Object.assign(
        new Error('terminating connection due to administrator command'),
        {
          code: '57P01',
          client: { connectionParameters: { password: 'super_secret_pw' } },
        },
      );

      expect(() => pool.emit('error', fakeErr, {})).not.toThrow();
      expect(captured).toEqual([
        {
          applicationName: 'unit-test-pool',
          code: '57P01',
          message: 'terminating connection due to administrator command',
        },
      ]);
      expect(JSON.stringify(captured)).not.toContain('super_secret_pw');
    } finally {
      await pool.end();
    }
  });

  it('writes sanitized JSON to stderr when no custom onError handler is passed', async () => {
    const spy = vi.spyOn(process.stderr, 'write').mockImplementation(() => true);
    const pool = createPgPool({
      connectionString: 'postgres://svc:another_secret_pw@127.0.0.1:5432/test_db',
      applicationName: 'unit-test-default-pool',
    });

    try {
      const fakeErr = Object.assign(
        new Error('terminating connection due to administrator command'),
        {
          code: '57P01',
          client: { password: 'another_secret_pw' },
        },
      );
      pool.emit('error', fakeErr, {});
      expect(spy).toHaveBeenCalledTimes(1);
      const line = String(spy.mock.calls[0]?.[0] ?? '');
      expect(line).toContain('"code":"57P01"');
      expect(line).not.toContain('another_secret_pw');
      expect(line).not.toContain('"client"');
    } finally {
      spy.mockRestore();
      await pool.end();
    }
  });
});
