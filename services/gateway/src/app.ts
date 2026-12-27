import { readFile } from 'node:fs/promises';
import { Agent as HttpAgent, request as httpRequest } from 'node:http';
import { Agent as HttpsAgent, request as httpsRequest } from 'node:https';
import { resolve } from 'node:path';
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import { Redis } from 'ioredis';
import {
  CORRELATION_ID_HEADER,
  SERVICE_TOKEN_HEADER,
  ServiceMetrics,
  createJwtAuthPreHandler,
  createLogger,
  registerHealthRoutes,
  registerHttpLogging,
  registerHttpMetrics,
} from '@blinkut/shared';
import type { GatewayConfig } from './config.js';
import { ReserveProtection } from './protection.js';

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
 * API Gateway: routing, JWT auth, exact raw-body preservation (critical for
 * webhook HMAC verification), correlation_id propagation, sold-out fast reject,
 * Redis token-bucket rate limiting, and FIFO waiting room per store+product.
 */
export async function createGatewayApp(
  config: GatewayConfig,
  externalMetrics?: ServiceMetrics,
): Promise<FastifyInstance> {
  const logger = createLogger({ service: 'gateway', level: config.logLevel });
  const metrics = externalMetrics ?? new ServiceMetrics('gateway', config.replicaId ?? 'gateway-1');
  metrics.seedHttp('/api/checkout', 'POST', 503);
  metrics.seedHttp('/api/cart/reserve', 'POST', 503);
  metrics.seedHttp('/api/cart/reserve', 'POST', 429);
  const app = Fastify({ logger: false, bodyLimit: 1_048_576, trustProxy: true });

  const maxSockets = config.upstreamMaxSockets ?? 128;
  const maxTotalInFlight = config.maxInFlightUpstream ?? 600;
  const queueTimeoutMs = config.upstreamQueueTimeoutMs ?? 5_000;
  const browseCacheTtlMs = Math.min(1_000, Math.max(0, config.browseCacheTtlMs ?? 1_000));
  const browseCacheMaxEntries = Math.max(1, config.browseCacheMaxEntries ?? 2_000);

  interface BrowseCacheEntry {
    body: Buffer;
    contentType: string;
    expiresAtMs: number;
  }
  interface BrowseFetchResult {
    status: number;
    contentType: string;
    body: Buffer;
    retryAfter?: string;
  }
  const browseCache = new Map<string, BrowseCacheEntry>();
  const browseInFlight = new Map<string, Promise<BrowseFetchResult>>();

  function getBrowseCache(storeId: string): BrowseCacheEntry | undefined {
    const entry = browseCache.get(storeId);
    if (!entry) {
      return undefined;
    }
    if (entry.expiresAtMs <= Date.now()) {
      browseCache.delete(storeId);
      return undefined;
    }
    // Refresh LRU order
    browseCache.delete(storeId);
    browseCache.set(storeId, entry);
    return entry;
  }

  function setBrowseCache(storeId: string, body: Buffer, contentType: string): void {
    if (browseCacheTtlMs <= 0) {
      return;
    }
    if (browseCache.has(storeId)) {
      browseCache.delete(storeId);
    } else if (browseCache.size >= browseCacheMaxEntries) {
      const oldestKey = browseCache.keys().next().value;
      if (oldestKey !== undefined) {
        browseCache.delete(oldestKey);
      }
    }
    browseCache.set(storeId, {
      body,
      contentType,
      expiresAtMs: Date.now() + browseCacheTtlMs,
    });
  }

  const redis = config.redisUrl
    ? new Redis(config.redisUrl, {
        protocol: 2,
        maxRetriesPerRequest: 1,
        commandTimeout: 500,
        enableOfflineQueue: false,
      })
    : null;
  redis?.on('error', (err) => {
    logger.warn({ err: err.message }, 'gateway_redis_error');
  });

  const protection = redis
    ? new ReserveProtection({
        redis,
        logger,
        userCapacity: config.rateLimitUserCapacity ?? 50,
        userRefillPerSec: config.rateLimitUserRefillPerSec ?? 20,
        ipCapacity: config.rateLimitIpCapacity ?? 5_000,
        ipRefillPerSec: config.rateLimitIpRefillPerSec ?? 2_000,
        waitingRoomCapacity: config.waitingRoomCapacity ?? 600,
        waitingRoomLeaseMs: config.waitingRoomLeaseMs ?? 10_000,
        waitingRoomQueueTtlMs: config.waitingRoomQueueTtlMs,
        waitingRoomQueueMemberTtlMs: config.waitingRoomQueueMemberTtlMs,
      })
    : null;

  // Bounded keep-alive upstream pools + explicit bounded queue with timeout.
  const httpAgent = new HttpAgent({ keepAlive: true, maxSockets, maxFreeSockets: maxSockets });
  const httpsAgent = new HttpsAgent({ keepAlive: true, maxSockets, maxFreeSockets: maxSockets });
  const upstreamQueue = createBoundedUpstreamQueue({
    maxActivePerOrigin: maxSockets,
    maxTotalInFlight,
    queueTimeoutMs,
  });

  app.addHook('onClose', (_instance, done) => {
    browseCache.clear();
    browseInFlight.clear();
    upstreamQueue.clearAll();
    httpAgent.destroy();
    httpsAgent.destroy();
    if (redis) {
      redis.quit().then(
        () => done(),
        () => done(),
      );
      return;
    }
    done();
  });

  registerHttpLogging(app, logger, 'gateway');
  registerHttpMetrics(app, metrics);

  // Preserve exact raw bytes across all routes (never parse & re-serialize JSON).
  app.removeAllContentTypeParsers();
  app.addContentTypeParser('*', { parseAs: 'buffer' }, (_req, body, done) => {
    done(null, body);
  });

  const pickInventory = createRoundRobinPicker(config.inventoryUrls);
  const catalogTargets =
    config.catalogUrls && config.catalogUrls.length > 0
      ? config.catalogUrls
      : config.catalogUrl
        ? [config.catalogUrl]
        : [];
  const pickCatalog = catalogTargets.length > 0 ? createRoundRobinPicker(catalogTargets) : null;
  const openApiPath = config.openApiPath ?? resolve(process.cwd(), 'docs/openapi.yaml');
  const timeoutMs = config.upstreamTimeoutMs ?? 15_000;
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
      metrics.incCustomCounter(
        'gateway_upstream_shed_429_total',
        'Requests shed due to bounded upstream queue overflow or timeout.',
        { cause: code.toLowerCase() },
      );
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

  // Reserve check order (SPEC section 8): auth -> sold-out (409) -> rate limit -> waiting room -> database
  app.post('/api/cart/reserve', { preHandler: jwtAuth }, async (request, reply) => {
    let storeId: string | undefined;
    let productId: string | undefined;
    if (protection && request.authUser) {
      try {
        const parsed = JSON.parse(getRawBufferBody(request.body).toString('utf8')) as {
          store_id?: unknown;
          product_id?: unknown;
        };
        if (typeof parsed.store_id === 'string' && typeof parsed.product_id === 'string') {
          storeId = parsed.store_id;
          productId = parsed.product_id;
        }
      } catch {
        // Invalid JSON falls through to inventory for canonical 400.
      }

      // 2. Fast sold-out check (409 even to queued users; never grants stock).
      if (storeId && productId && (await protection.isSoldOut(storeId, productId))) {
        metrics.incCustomCounter(
          'gateway_waiting_room_total',
          'Waiting room and sold-out shortcut decisions.',
          { outcome: 'sold_out' },
        );
        return reply.code(409).send({ error: 'sold_out' });
      }

      // 3. Token bucket rate limits (per user + high configurable per IP).
      const rl = await protection.checkRateLimits(request.authUser.userId, request.ip);
      if (!rl.allowed) {
        metrics.incCustomCounter(
          'gateway_rate_limited_total',
          'Requests rejected by Redis token bucket rate limiter.',
          { scope: rl.scope },
        );
        return reply
          .header('retry-after', String(rl.retryAfterSec))
          .code(429)
          .send({ error: 'rate_limited', scope: rl.scope });
      }

      // 4. Waiting room per (store_id, product_id), engaged only above capacity.
      if (storeId && productId) {
        const wq = await protection.enterWaitingRoom(storeId, productId, request.authUser.userId);
        metrics.setCustomGauge(
          'waiting_room_queue_depth',
          'Current waiting room queue depth.',
          {},
          wq.queueDepth,
        );
        if (!wq.admitted) {
          metrics.incCustomCounter(
            'gateway_waiting_room_total',
            'Waiting room and sold-out shortcut decisions.',
            { outcome: 'queued' },
          );
          return reply
            .header('retry-after', String(wq.retryAfterSec))
            .code(429)
            .send({ error: 'queued', queue_position: wq.queuePosition });
        }
        metrics.incCustomCounter(
          'gateway_waiting_room_total',
          'Waiting room and sold-out shortcut decisions.',
          { outcome: 'admitted' },
        );
      }
    }

    // 5. Forward to round-robin inventory replica; always free active waiting-room slot afterwards.
    try {
      const base = pickInventory();
      await proxyRequest(request, reply, `${base}/internal/cart/reserve`, {
        includeAuthUser: true,
      });
    } finally {
      if (protection && storeId && productId && request.authUser) {
        await protection.leaveWaitingRoom(storeId, productId, request.authUser.userId);
      }
    }
  });

  // Eval setup -> unauthenticated, gated strictly by ENABLE_EVAL=true
  app.post('/api/eval/setup', async (request, reply) => {
    if (!config.enableEval) {
      return reply.code(404).send({ error: 'not_found' });
    }
    let storeIdToInvalidate: string | undefined;
    try {
      const parsed = JSON.parse(getRawBufferBody(request.body).toString('utf8')) as {
        store_id?: unknown;
      };
      if (typeof parsed.store_id === 'string') {
        storeIdToInvalidate = parsed.store_id;
      }
    } catch {
      // Invalid JSON falls through to inventory for canonical 400.
    }
    const base = pickInventory();
    await proxyRequest(request, reply, `${base}/internal/eval/setup`, {});
    if (storeIdToInvalidate && reply.statusCode === 200) {
      browseCache.delete(storeIdToInvalidate);
    }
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

  // Public products route -> bounded <= 1s micro-cache + single-flight coalescing -> catalog replicas
  app.get('/api/stores/:storeId/products', async (request, reply) => {
    if (!pickCatalog) {
      return reply.code(503).send({ error: 'catalog_service_unavailable' });
    }
    const { storeId } = request.params as { storeId: string };

    if (browseCacheTtlMs > 0) {
      const cached = getBrowseCache(storeId);
      if (cached) {
        metrics.incCustomCounter(
          'gateway_browse_cache_total',
          'Gateway browse micro-cache and coalescing outcomes.',
          { outcome: 'hit' },
        );
        return reply.type(cached.contentType).code(200).send(cached.body);
      }

      const inFlight = browseInFlight.get(storeId);
      if (inFlight) {
        metrics.incCustomCounter(
          'gateway_browse_cache_total',
          'Gateway browse micro-cache and coalescing outcomes.',
          { outcome: 'coalesced' },
        );
        const shared = await inFlight;
        if (shared.retryAfter) {
          reply.header('retry-after', shared.retryAfter);
        }
        return reply.type(shared.contentType).code(shared.status).send(shared.body);
      }

      metrics.incCustomCounter(
        'gateway_browse_cache_total',
        'Gateway browse micro-cache and coalescing outcomes.',
        { outcome: 'miss' },
      );

      const targetUrl = `${pickCatalog()}/internal/stores/${encodeURIComponent(storeId)}/products`;
      const origin = new URL(targetUrl).origin;
      const correlationId = request.correlationId;

      const fetchPromise = (async (): Promise<BrowseFetchResult> => {
        try {
          await upstreamQueue.acquire(origin);
        } catch (err) {
          const code = err instanceof UpstreamQueueError ? err.code : 'OVERFLOW';
          metrics.incCustomCounter(
            'gateway_upstream_shed_429_total',
            'Requests shed due to bounded upstream queue overflow or timeout.',
            { cause: code.toLowerCase() },
          );
          logger.warn({ target_url: targetUrl, queue_error: code }, 'gateway_upstream_shed_429');
          return {
            status: 429,
            contentType: 'application/json; charset=utf-8',
            body: Buffer.from('{"error":"overloaded"}'),
            retryAfter: '1',
          };
        }

        try {
          const upstream = await sendUpstream({
            url: targetUrl,
            method: 'GET',
            headers: {
              [CORRELATION_ID_HEADER]: correlationId,
              [SERVICE_TOKEN_HEADER]: config.internalServiceToken,
            },
            timeoutMs,
            httpAgent,
            httpsAgent,
          });
          const respContentType =
            upstream.headers['content-type'] ?? 'application/json; charset=utf-8';
          if (upstream.status === 200) {
            setBrowseCache(storeId, upstream.body, respContentType);
          }
          return {
            status: upstream.status,
            contentType: respContentType,
            body: upstream.body,
            retryAfter: upstream.headers['retry-after'],
          };
        } catch (err) {
          logger.warn(
            {
              target_url: targetUrl,
              err: err instanceof Error ? err.message : String(err),
            },
            'gateway_upstream_error',
          );
          return {
            status: 503,
            contentType: 'application/json; charset=utf-8',
            body: Buffer.from('{"error":"upstream_unavailable"}'),
            retryAfter: '1',
          };
        } finally {
          upstreamQueue.release(origin);
        }
      })().finally(() => {
        browseInFlight.delete(storeId);
      });

      browseInFlight.set(storeId, fetchPromise);
      const result = await fetchPromise;
      if (result.retryAfter) {
        reply.header('retry-after', result.retryAfter);
      }
      return reply.type(result.contentType).code(result.status).send(result.body);
    }

    const base = pickCatalog();
    await proxyRequest(
      request,
      reply,
      `${base}/internal/stores/${encodeURIComponent(storeId)}/products`,
      {},
    );
  });

  // OpenAPI specification and self-contained documentation viewer (zero external CDN deps)
  app.get('/openapi.yaml', async (_request, reply) => {
    try {
      const yamlText = await readFile(openApiPath, 'utf8');
      return reply.type('application/yaml; charset=utf-8').code(200).send(yamlText);
    } catch {
      return reply.code(404).send({ error: 'openapi_not_found' });
    }
  });

  app.get('/docs', (_request, reply) => {
    const html = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Blinkut Flash Sale API Docs</title>
  <style>
    body { font-family: system-ui, sans-serif; margin: 2rem auto; max-width: 960px; padding: 0 1rem; color: #18181b; background: #fafafa; }
    h1 { margin-bottom: 0.25rem; }
    p { color: #52525b; }
    a { color: #2563eb; }
    pre { background: #18181b; color: #e4e4e7; padding: 1rem; border-radius: 8px; overflow-x: auto; font-size: 0.875rem; line-height: 1.5; }
  </style>
</head>
<body>
  <h1>Blinkut Flash Sale API</h1>
  <p>OpenAPI 3.1 contract served from <a href="/openapi.yaml">/openapi.yaml</a>.</p>
  <pre id="spec">Loading /openapi.yaml...</pre>
  <script>
    fetch('/openapi.yaml')
      .then((r) => (r.ok ? r.text() : Promise.reject(new Error('HTTP ' + r.status))))
      .then((t) => { document.getElementById('spec').textContent = t; })
      .catch((e) => { document.getElementById('spec').textContent = 'Failed to load OpenAPI spec: ' + e.message; });
  </script>
</body>
</html>`;
    return reply.type('text/html; charset=utf-8').code(200).send(html);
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
