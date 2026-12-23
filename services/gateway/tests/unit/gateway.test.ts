import Fastify from 'fastify';
import { describe, expect, it } from 'vitest';
import { CORRELATION_ID_HEADER, SERVICE_TOKEN_HEADER, signAccessToken } from '@blinkut/shared';
import { createGatewayApp } from '../../src/app.js';

const JWT_SECRET = 'gateway-unit-jwt-secret-at-least-32-chars';
const SERVICE_TOKEN = 'gateway-unit-service-token-at-least-32ch';

describe('minimal gateway', () => {
  it('verifies JWT on reserve, preserves correlation_id, and round-robins replicas', async () => {
    const seen: Array<{ replica: string; userId?: string; correlationId?: string; svcToken?: string }> = [];

    const makeMockInv = (name: string) => {
      const srv = Fastify({ logger: false });
      srv.post('/internal/cart/reserve', (req, reply) => {
        seen.push({
          replica: name,
          userId: req.headers['x-user-id'] as string | undefined,
          correlationId: req.headers[CORRELATION_ID_HEADER] as string | undefined,
          svcToken: req.headers[SERVICE_TOKEN_HEADER] as string | undefined,
        });
        return reply.code(200).send({ reservation_id: `res-${name}` });
      });
      return srv;
    };

    const inv1 = makeMockInv('r1');
    const inv2 = makeMockInv('r2');
    const url1 = await inv1.listen({ port: 0, host: '127.0.0.1' });
    const url2 = await inv2.listen({ port: 0, host: '127.0.0.1' });

    const gateway = await createGatewayApp({
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: false,
      inventoryUrls: [url1, url2],
      logLevel: 'silent',
    });

    try {
      const noAuth = await gateway.inject({
        method: 'POST',
        url: '/api/cart/reserve',
        payload: { store_id: 's1', product_id: 'p1', qty: 1 },
      });
      expect(noAuth.statusCode).toBe(401);

      const evalDisabled = await gateway.inject({
        method: 'POST',
        url: '/api/eval/setup',
        payload: { store_id: 's1', product_id: 'p1', stock: 10, users: 1 },
      });
      expect(evalDisabled.statusCode).toBe(404);

      const token = await signAccessToken({ userId: 'u-7', secret: JWT_SECRET });
      const rA = await gateway.inject({
        method: 'POST',
        url: '/api/cart/reserve',
        headers: {
          authorization: `Bearer ${token}`,
          [CORRELATION_ID_HEADER]: 'corr-gw-1',
        },
        payload: { store_id: 's1', product_id: 'p1', qty: 1 },
      });
      const rB = await gateway.inject({
        method: 'POST',
        url: '/api/cart/reserve',
        headers: {
          authorization: `Bearer ${token}`,
          [CORRELATION_ID_HEADER]: 'corr-gw-2',
        },
        payload: { store_id: 's1', product_id: 'p1', qty: 1 },
      });

      expect(rA.statusCode).toBe(200);
      expect(rB.statusCode).toBe(200);
      expect(seen.map((s) => s.replica)).toEqual(['r1', 'r2']);
      expect(seen[0]).toMatchObject({
        userId: 'u-7',
        correlationId: 'corr-gw-1',
        svcToken: SERVICE_TOKEN,
      });
      expect(seen[1]).toMatchObject({
        userId: 'u-7',
        correlationId: 'corr-gw-2',
        svcToken: SERVICE_TOKEN,
      });
    } finally {
      await gateway.close();
      await inv1.close();
      await inv2.close();
    }
  });

  it('forwards exact raw request bytes for /api/payments/webhook without re-serializing JSON', async () => {
    let receivedRaw = '';
    let receivedSig = '';
    const checkoutMock = Fastify({ logger: false });
    checkoutMock.addContentTypeParser('application/json', { parseAs: 'buffer' }, (_req, body, done) => {
      done(null, body);
    });
    checkoutMock.post('/internal/payments/webhook', (req, reply) => {
      receivedRaw = (req.body as Buffer).toString('utf8');
      receivedSig = String(req.headers['x-signature'] ?? '');
      return reply.code(200).send({ ok: true });
    });
    const checkoutUrl = await checkoutMock.listen({ port: 0, host: '127.0.0.1' });

    const gateway = await createGatewayApp({
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: false,
      inventoryUrls: ['http://127.0.0.1:65535'],
      checkoutUrl,
      logLevel: 'silent',
    });

    try {
      // Deliberately irregular whitespace and key ordering
      const rawBody = '{  "b": 1,   "a":  "keep-exact"  }';
      const res = await gateway.inject({
        method: 'POST',
        url: '/api/payments/webhook',
        headers: {
          'content-type': 'application/json',
          'x-signature': 't=12345,v1=deadbeef',
        },
        payload: rawBody,
      });

      expect(res.statusCode).toBe(200);
      expect(receivedRaw).toBe(rawBody);
      expect(receivedSig).toBe('t=12345,v1=deadbeef');
    } finally {
      await gateway.close();
      await checkoutMock.close();
    }
  });

  it('bounds the upstream queue and returns 429 with Retry-After on overflow and timeout', async () => {
    const slowInv = Fastify({ logger: false });
    slowInv.post('/internal/cart/reserve', async (_req, reply) => {
      await new Promise((r) => setTimeout(r, 250));
      return reply.code(200).send({ reservation_id: 'res-slow' });
    });
    const slowUrl = await slowInv.listen({ port: 0, host: '127.0.0.1' });

    const gateway = await createGatewayApp({
      jwtSecret: JWT_SECRET,
      internalServiceToken: SERVICE_TOKEN,
      enableEval: false,
      inventoryUrls: [slowUrl],
      upstreamMaxSockets: 1,
      maxInFlightUpstream: 2,
      upstreamQueueTimeoutMs: 60,
      logLevel: 'silent',
    });

    try {
      const token = await signAccessToken({ userId: 'u-q', secret: JWT_SECRET });
      const reqs = Array.from({ length: 3 }, () =>
        gateway.inject({
          method: 'POST',
          url: '/api/cart/reserve',
          headers: { authorization: `Bearer ${token}` },
          payload: { store_id: 's1', product_id: 'p1', qty: 1 },
        }),
      );
      const responses = await Promise.all(reqs);
      const statuses = responses.map((r) => r.statusCode).sort((a, b) => a - b);

      // 1 active completes 200, 1 queued exceeds 60ms timeout -> 429, 1 overflows maxTotalInFlight=2 -> 429
      expect(statuses).toEqual([200, 429, 429]);
      for (const r of responses.filter((x) => x.statusCode === 429)) {
        expect(r.headers['retry-after']).toBe('1');
      }
    } finally {
      await gateway.close();
      await slowInv.close();
    }
  });
});
