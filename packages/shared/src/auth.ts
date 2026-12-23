import { createHash, timingSafeEqual } from 'node:crypto';
import type { FastifyReply, FastifyRequest } from 'fastify';
import { SignJWT, jwtVerify } from 'jose';

export type UserRole = 'user' | 'admin';

export interface AccessTokenClaims {
  userId: string;
  role: UserRole;
}

export interface SignAccessTokenOptions {
  userId: string;
  role?: UserRole;
  secret: string;
  ttlSeconds?: number;
  issuer?: string;
}

export interface VerifyAccessTokenOptions {
  secret: string;
  issuer?: string;
}

export const SERVICE_TOKEN_HEADER = 'x-service-token';

const encoder = new TextEncoder();

export async function signAccessToken(options: SignAccessTokenOptions): Promise<string> {
  const key = encoder.encode(options.secret);
  const ttl = options.ttlSeconds ?? 86_400;
  const issuer = options.issuer ?? 'blinkut';
  const role: UserRole = options.role ?? 'user';

  return new SignJWT({ role })
    .setProtectedHeader({ alg: 'HS256', typ: 'JWT' })
    .setSubject(options.userId)
    .setIssuer(issuer)
    .setIssuedAt()
    .setExpirationTime(`${ttl}s`)
    .sign(key);
}

export async function verifyAccessToken(
  token: string,
  options: VerifyAccessTokenOptions,
): Promise<AccessTokenClaims> {
  const key = encoder.encode(options.secret);
  const { payload } = await jwtVerify(token, key, {
    algorithms: ['HS256'],
    issuer: options.issuer ?? 'blinkut',
  });

  if (typeof payload.sub !== 'string' || payload.sub.length === 0) {
    throw new Error('JWT missing valid subject claim');
  }

  const role = payload['role'];
  if (role !== 'user' && role !== 'admin') {
    throw new Error('JWT missing valid role claim');
  }

  return {
    userId: payload.sub,
    role,
  };
}

export function extractBearerToken(headerValue: string | string[] | undefined): string | null {
  const value = Array.isArray(headerValue) ? headerValue[0] : headerValue;
  if (typeof value !== 'string') {
    return null;
  }
  const match = /^Bearer\s+(\S+)$/i.exec(value.trim());
  return match?.[1] ?? null;
}

export function constantTimeEqual(a: string, b: string): boolean {
  const digestA = createHash('sha256').update(a, 'utf8').digest();
  const digestB = createHash('sha256').update(b, 'utf8').digest();
  return timingSafeEqual(digestA, digestB);
}

export function verifyServiceToken(
  provided: string | string[] | undefined,
  expected: string,
): boolean {
  if (!expected) {
    return false;
  }
  const value = Array.isArray(provided) ? provided[0] : provided;
  if (typeof value !== 'string' || value.length === 0) {
    return false;
  }
  return constantTimeEqual(value, expected);
}

declare module 'fastify' {
  interface FastifyRequest {
    authUser?: AccessTokenClaims;
  }
}

export function createJwtAuthPreHandler(options: VerifyAccessTokenOptions) {
  return async function jwtAuthPreHandler(
    request: FastifyRequest,
    reply: FastifyReply,
  ): Promise<void> {
    const token = extractBearerToken(request.headers.authorization);
    if (!token) {
      await reply.code(401).send({ error: 'unauthorized' });
      return;
    }

    try {
      request.authUser = await verifyAccessToken(token, options);
    } catch {
      await reply.code(401).send({ error: 'unauthorized' });
    }
  };
}

export function createServiceTokenPreHandler(expectedToken: string) {
  return async function serviceTokenPreHandler(
    request: FastifyRequest,
    reply: FastifyReply,
  ): Promise<void> {
    if (!verifyServiceToken(request.headers[SERVICE_TOKEN_HEADER], expectedToken)) {
      await reply.code(401).send({ error: 'unauthorized' });
    }
  };
}
