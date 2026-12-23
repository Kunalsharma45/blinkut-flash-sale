import { describe, expect, it } from 'vitest';
import {
  constantTimeEqual,
  extractBearerToken,
  signAccessToken,
  verifyAccessToken,
  verifyServiceToken,
} from '../../src/auth.js';

describe('auth', () => {
  const secret = 'unit-test-jwt-secret-at-least-32-chars-long';

  it('signs and verifies HS256 JWT access tokens', async () => {
    const token = await signAccessToken({ userId: 'user-42', role: 'user', secret, ttlSeconds: 60 });
    const claims = await verifyAccessToken(token, { secret });
    expect(claims).toEqual({ userId: 'user-42', role: 'user' });
  });

  it('rejects tokens signed with the wrong secret or expired tokens', async () => {
    const token = await signAccessToken({ userId: 'user-42', secret });
    await expect(verifyAccessToken(token, { secret: `${secret}-wrong` })).rejects.toThrow();

    const expired = await signAccessToken({ userId: 'user-42', secret, ttlSeconds: -10 });
    await expect(verifyAccessToken(expired, { secret })).rejects.toThrow();
  });

  it('extracts Bearer tokens and rejects malformed headers', () => {
    expect(extractBearerToken('Bearer abc.def.ghi')).toBe('abc.def.ghi');
    expect(extractBearerToken('bearer abc.def.ghi')).toBe('abc.def.ghi');
    expect(extractBearerToken('Basic abc')).toBeNull();
    expect(extractBearerToken(undefined)).toBeNull();
  });

  it('compares service tokens in constant time', () => {
    expect(constantTimeEqual('alpha', 'alpha')).toBe(true);
    expect(constantTimeEqual('alpha', 'beta')).toBe(false);
    expect(constantTimeEqual('alpha', 'alpha-extra')).toBe(false);

    expect(verifyServiceToken('svc-secret', 'svc-secret')).toBe(true);
    expect(verifyServiceToken('wrong', 'svc-secret')).toBe(false);
    expect(verifyServiceToken(undefined, 'svc-secret')).toBe(false);
    expect(verifyServiceToken('', '')).toBe(false);
  });
});
