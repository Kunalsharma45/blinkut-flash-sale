import { Agent as HttpAgent, request as httpRequest } from 'node:http';
import { Agent as HttpsAgent, request as httpsRequest } from 'node:https';
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import {
  CORRELATION_ID_HEADER,
  SERVICE_TOKEN_HEADER,
  createJwtAuthPreHandler,
  createLogger,
  registerHealthRoutes,
  registerHttpLogging,
} from '@blinkut/shared';
import type { GatewayConfig } from './config.js';

function createRoundRobinPicker(urls: readonly string[]): () => string {
  let index = 0;
  return () => {
    const url = urls[index % urls.length]!;
    index = (index + 1) % urls.length;
    return url;
  };
}

function getRawBufferBody(body: unknown): Buffer {
  if (Buffer.isBuffer(body)) {
    return body;
  }
  if (typeof body === 'string') {
    return Buffer.from(body, 'utf8');
  }
  return Buffer.alloc(0);
}

function sendUpstream(params: {
  url: string;
  method: string;
  headers: Record<string, string>;
  body?: Buffer;
  timeoutMs: number;
  httpAgent: HttpAgent;
  httpsAgent: HttpsAgent;
}): Promise<{ status: number; headers: Record<string, string | undefined>; body: Buffer }> {
  const parsed = new URL(params.url);
  const isHttps = parsed.protocol === 'https:';
  const reqFn = isHttps ? httpsRequest : httpRequest;
  const agent = isHttps ? params.httpsAgent : params.httpAgent;

  const outHeaders: Record<string, string> = { ...params.headers };
  if (params.body && params.body.length > 0) {
    outHeaders['content-length'] = String(params.body.length);
  }

  return new Promise((resolvePromise, rejectPromise) => {
    const req = reqFn(
      {
        hostname: parsed.hostname,
        port: parsed.port || (isHttps ? 443 : 80),
        path: `${parsed.pathname}${parsed.search}`,
        method: params.method,
        headers: outHeaders,
        agent,
        timeout: params.timeoutMs,
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (chunk: Buffer) => chunks.push(chunk));
        res.on('end', () => {
          const respHeaders: Record<string, string | undefined> = {};
          for (const [k, v] of Object.entries(res.headers)) {
            respHeaders[k.toLowerCase()] = Array.isArray(v) ? v[0] : v;
          }
          resolvePromise({
            status: res.statusCode ?? 502,
            headers: respHeaders,
            body: Buffer.concat(chunks),
          });
        });
        res.on('error', rejectPromise);
      },
    );

    req.on('timeout', () => {
      req.destroy(new Error(`upstream timeout after ${params.timeoutMs}ms`));
    });
    req.on('error', rejectPromise);

    if (params.body && params.body.length > 0) {
      req.write(params.body);
    }
    req.end();
  });
}

class UpstreamQueueError extends Error {
  readonly code: 'OVERFLOW' | 'TIMEOUT';
  constructor(code: 'OVERFLOW' | 'TIMEOUT', message: string) {
    super(message);
    this.code = code;
  }
}

/**
 * Bounded per-origin semaphore + total in-flight cap placed directly in front of
 * Node's http.Agent (`maxSockets`) so requests never pile up inside Agent's
 * unbounded internal queue. Overflow or queue timeout rejects with UpstreamQueueError
 * (mapped to HTTP 429 with Retry-After).
 */
function createBoundedUpstreamQueue(options: {
  maxActivePerOrigin: number;
  maxTotalInFlight: number;
  queueTimeoutMs: number;
}) {
  let totalInFlight = 0;
  const origins = new Map<
    string,
    {
      active: number;
      waiters: Array<{
        resolve: () => void;
        reject: (err: UpstreamQueueError) => void;
        timer: ReturnType<typeof setTimeout>;
      }>;
    }
  >();

  return {
    acquire(origin: string): Promise<void> {
      if (totalInFlight >= options.maxTotalInFlight) {
        return Promise.reject(
          new UpstreamQueueError('OVERFLOW', 'gateway upstream queue full'),
        );
      }

      let state = origins.get(origin);
      if (!state) {
        state = { active: 0, waiters: [] };
        origins.set(origin, state);
      }

      totalInFlight += 1;

      if (state.active < options.maxActivePerOrigin) {
        state.active += 1;
        return Promise.resolve();
      }

      const originState = state;
      return new Promise<void>((resolve, reject) => {
        const entry = {
          resolve,
          reject,
          timer: setTimeout(() => {
            const idx = originState.waiters.indexOf(entry);
            if (idx >= 0) {
              originState.waiters.splice(idx, 1);
              totalInFlight = Math.max(0, totalInFlight - 1);
            }
            if (originState.active === 0 && originState.waiters.length === 0) {
              origins.delete(origin);
            }
            reject(
              new UpstreamQueueError(
                'TIMEOUT',
                `gateway upstream queue timeout after ${options.queueTimeoutMs}ms`,
              ),
            );
          }, options.queueTimeoutMs),
        };
        entry.timer.unref?.();
        originState.waiters.push(entry);
      });
    },
    release(origin: string): void {
      totalInFlight = Math.max(0, totalInFlight - 1);
      const state = origins.get(origin);
      if (!state) {
        return;
      }
      const next = state.waiters.shift();
      if (next) {
        clearTimeout(next.timer);
        next.resolve();
        return;
      }
      state.active = Math.max(0, state.active - 1);
      if (state.active === 0 && state.waiters.length === 0) {
        origins.delete(origin);
      }
    },
    clearAll(): void {
      for (const state of origins.values()) {
        for (const waiter of state.waiters.splice(0)) {
          clearTimeout(waiter.timer);
          waiter.reject(new UpstreamQueueError('TIMEOUT', 'gateway shutting down'));
        }
      }
      origins.clear();
      totalInFlight = 0;
    },
  };
}

/**
 * Minimal gateway (Fix #6): routing, JWT auth, exact raw-body preservation
 * (critical for webhook HMAC verification), and correlation_id propagation.
 * Rate limits and waiting room are added in Phase 5.
 */
export async function createGatewayApp(config: GatewayConfig): Promise<FastifyInstance> {
  const logger = createLogger({ service: 'gateway', level: config.logLevel });
  const app = Fastify({ logger: false, bodyLimit: 1_048_576 });

  const maxSockets = config.upstreamMaxSockets ?? 128;
  const maxTotalInFlight = config.maxInFlightUpstream ?? 600;
  const queueTimeoutMs = config.upstreamQueueTimeoutMs ?? 5_000;

  // Bounded keep-alive upstream pools + explicit bounded queue with timeout.
  const httpAgent = new HttpAgent({ keepAlive: true, maxSockets, maxFreeSockets: maxSockets });
  const httpsAgent = new HttpsAgent({ keepAlive: true, maxSockets, maxFreeSockets: maxSockets });
  const upstreamQueue = createBoundedUpstreamQueue({
    maxActivePerOrigin: maxSockets,
    maxTotalInFlight,
    queueTimeoutMs,
  });

  app.addHook('onClose', (_instance, done) => {
    upstreamQueue.clearAll();
    httpAgent.destroy();
    httpsAgent.destroy();
    done();
  });

  registerHttpLogging(app, logger, 'gateway');

  // Preserve exact raw bytes across all routes (never parse & re-serialize JSON).
  app.removeAllContentTypeParsers();
  app.addContentTypeParser('*', { parseAs: 'buffer' }, (_req, body, done) => {
    done(null, body);
  });

  const pickInventory = createRoundRobinPicker(config.inventoryUrls);
  const timeoutMs = config.upstreamTimeoutMs ?? 10_000;
  const jwtAuth = createJwtAuthPreHandler({ secret: config.jwtSecret });

  registerHealthRoutes(app, {
    service: 'gateway',
    checks: {
      inventory: async () => {
        const results = await Promise.all(
          config.inventoryUrls.map(async (url) => {
            const res = await fetch(`${url}/health/live`, {
              signal: AbortSignal.timeout(1_500),
            });
            return res.ok;
          }),
        );
        if (!results.some(Boolean)) {
          throw new Error('no inventory replicas reachable');
        }
      },
    },
  });

  async function proxyRequest(
    request: FastifyRequest,
    reply: FastifyReply,
    targetUrl: string,
    options: { includeAuthUser?: boolean; includeSignature?: boolean; includeIdempotencyKey?: boolean },
  ): Promise<void> {
    const headers: Record<string, string> = {
      [CORRELATION_ID_HEADER]: request.correlationId,
      [SERVICE_TOKEN_HEADER]: config.internalServiceToken,
    };

    const contentType = request.headers['content-type'];
    if (typeof contentType === 'string') {
      headers['content-type'] = contentType;
    }

    if (options.includeAuthUser && request.authUser) {
      headers['x-user-id'] = request.authUser.userId;
      headers['x-user-role'] = request.authUser.role;
    }

    if (options.includeSignature && typeof request.headers['x-signature'] === 'string') {
      headers['x-signature'] = request.headers['x-signature'];
    }

    if (
      options.includeIdempotencyKey &&
      typeof request.headers['idempotency-key'] === 'string'
    ) {
      headers['idempotency-key'] = request.headers['idempotency-key'];
    }

    const isBodyMethod = request.method !== 'GET' && request.method !== 'HEAD';
    const rawBody = isBodyMethod ? getRawBufferBody(request.body) : undefined;

    const origin = new URL(targetUrl).origin;
    try {
      await upstreamQueue.acquire(origin);
    } catch (err) {
      const code = err instanceof UpstreamQueueError ? err.code : 'OVERFLOW';
      logger.warn({ target_url: targetUrl, queue_error: code }, 'gateway_upstream_shed_429');
      await reply.header('retry-after', '1').code(429).send({ error: 'overloaded' });
      return;
    }

    try {
      const upstream = await sendUpstream({
        url: targetUrl,
        method: request.method,
        headers,
        body: rawBody && rawBody.length > 0 ? rawBody : undefined,
        timeoutMs,
        httpAgent,
        httpsAgent,
      });

      const retryAfter = upstream.headers['retry-after'];
      if (retryAfter) {
        reply.header('retry-after', retryAfter);
      }
      const replicaHeader = upstream.headers['x-inventory-replica'];
      if (replicaHeader) {
        reply.header('x-inventory-replica', replicaHeader);
      }
      const respContentType = upstream.headers['content-type'];
      if (respContentType) {
        reply.header('content-type', respContentType);
      }

      await reply.code(upstream.status).send(upstream.body);
    } catch (err) {
      logger.warn(
        {
          target_url: targetUrl,
          err: err instanceof Error ? err.message : String(err),
        },
        'gateway_upstream_error',
      );
      await reply.header('retry-after', '1').code(503).send({ error: 'upstream_unavailable' });
    } finally {
      upstreamQueue.release(origin);
    }
  }

  // Authenticated reserve -> round-robin inventory replicas
  app.post('/api/cart/reserve', { preHandler: jwtAuth }, async (request, reply) => {
    const base = pickInventory();
    await proxyRequest(request, reply, `${base}/internal/cart/reserve`, {
      includeAuthUser: true,
    });
  });

  // Eval setup -> unauthenticated, gated strictly by ENABLE_EVAL=true
  app.post('/api/eval/setup', async (request, reply) => {
    if (!config.enableEval) {
      return reply.code(404).send({ error: 'not_found' });
    }
    const base = pickInventory();
    await proxyRequest(request, reply, `${base}/internal/eval/setup`, {});
  });

  // Webhook -> exact raw bytes forwarded (wired to checkout in Phase 3)
  app.post('/api/payments/webhook', async (request, reply) => {
    if (!config.checkoutUrl) {
      return reply.code(503).send({ error: 'checkout_service_unavailable' });
    }
    await proxyRequest(request, reply, `${config.checkoutUrl}/internal/payments/webhook`, {
      includeSignature: true,
    });
  });

  // Public products route (wired to catalog in Phase 4)
  app.get('/api/stores/:storeId/products', async (request, reply) => {
    if (!config.catalogUrl) {
      return reply.code(503).send({ error: 'catalog_service_unavailable' });
    }
    const { storeId } = request.params as { storeId: string };
    await proxyRequest(
      request,
      reply,
      `${config.catalogUrl}/internal/stores/${encodeURIComponent(storeId)}/products`,
      {},
    );
  });

  // Authenticated checkout & orders routes (wired to checkout in Phase 3)
  app.post('/api/checkout', { preHandler: jwtAuth }, async (request, reply) => {
    if (!config.checkoutUrl) {
      return reply.code(503).send({ error: 'checkout_service_unavailable' });
    }
    await proxyRequest(request, reply, `${config.checkoutUrl}/internal/checkout`, {
      includeAuthUser: true,
      includeIdempotencyKey: true,
    });
  });

  app.get('/api/orders/:id', { preHandler: jwtAuth }, async (request, reply) => {
    if (!config.checkoutUrl) {
      return reply.code(503).send({ error: 'checkout_service_unavailable' });
    }
    const { id } = request.params as { id: string };
    await proxyRequest(
      request,
      reply,
      `${config.checkoutUrl}/internal/orders/${encodeURIComponent(id)}`,
      { includeAuthUser: true },
    );
  });

  await app.ready();
  return app;
}
