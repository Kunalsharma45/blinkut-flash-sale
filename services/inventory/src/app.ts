import { randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import { Redis } from 'ioredis';
import { z } from 'zod';
import {
  AVAILABLE_SENTINEL_TTL_MS,
  CORRELATION_ID_HEADER,
  OutboxRelay,
  REDIS_KEYS,
  SOLD_OUT_TTL_MS,
  SOLD_OUT_WRITE_LUA,
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  createLogger,
  createPgPool,
  createServiceTokenPreHandler,
  insertOutboxEvent,
  registerHealthRoutes,
  registerHttpLogging,
  signAccessToken,
  withTransaction,
  type PgPool,
} from '@blinkut/shared';
import { runInvariantAudit } from './auditor.js';
import type { InventoryConfig } from './config.js';
import { InventoryMetrics, type ShedCause } from './metrics.js';
import { runSweepBatch } from './sweeper.js';

interface StockRow {
  store_id: string;
  product_id: string;
  name: string;
  price_cents: number;
  total: number;
  available: number;
  held: number;
  sold: number;
  version: string;
  epoch: string;
}

interface ReservationRow {
  id: string;
  user_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  status: 'HELD' | 'PAYMENT_PENDING' | 'CONFIRMED' | 'RELEASED' | 'EXPIRED';
  expires_at: Date;
  order_id: string | null;
  epoch: string;
}

function createKeyedQueue(waitTimeoutMs: number) {
  const queues = new Map<
    string,
    {
      active: boolean;
      waiters: Array<{
        resolve: (waited: boolean) => void;
        reject: (err: Error) => void;
        timer: ReturnType<typeof setTimeout>;
      }>;
    }
  >();

  return {
    acquire(key: string): Promise<boolean> {
      let state = queues.get(key);
      if (!state) {
        state = { active: true, waiters: [] };
        queues.set(key, state);
        return Promise.resolve(false);
      }
      if (!state.active) {
        state.active = true;
        return Promise.resolve(false);
      }

      const currentState = state;
      return new Promise<boolean>((resolve, reject) => {
        const entry = {
          resolve,
          reject,
          timer: setTimeout(() => {
            const idx = currentState.waiters.indexOf(entry);
            if (idx >= 0) {
              currentState.waiters.splice(idx, 1);
            }
            if (!currentState.active && currentState.waiters.length === 0) {
              queues.delete(key);
            }
            const err = Object.assign(new Error('per-key queue wait timeout'), {
              shedCause: 'per_key_queue_timeout' as const,
            });
            reject(err);
          }, waitTimeoutMs),
        };
        entry.timer.unref?.();
        currentState.waiters.push(entry);
      });
    },
    release(key: string): void {
      const state = queues.get(key);
      if (!state) {
        return;
      }
      const next = state.waiters.shift();
      if (next) {
        clearTimeout(next.timer);
        next.resolve(true);
        return;
      }
      state.active = false;
      queues.delete(key);
    },
  };
}

function createDbSlotQueue(maxSlots: number, waitTimeoutMs: number) {
  let active = 0;
  const waiters: Array<{
    resolve: (waited: boolean) => void;
    reject: (err: Error) => void;
    timer: ReturnType<typeof setTimeout>;
  }> = [];

  return {
    acquire(): Promise<boolean> {
      if (active < maxSlots) {
        active += 1;
        return Promise.resolve(false);
      }

      return new Promise<boolean>((resolve, reject) => {
        const entry = {
          resolve,
          reject,
          timer: setTimeout(() => {
            const idx = waiters.indexOf(entry);
            if (idx >= 0) {
              waiters.splice(idx, 1);
            }
            const err = new Error('timeout exceeded when trying to connect');
            reject(err);
          }, waitTimeoutMs),
        };
        entry.timer.unref?.();
        waiters.push(entry);
      });
    },
    release(): void {
      const next = waiters.shift();
      if (next) {
        clearTimeout(next.timer);
        next.resolve(true);
        return;
      }
      active = Math.max(0, active - 1);
    },
  };
}

function classifyContentionError(err: unknown): ShedCause | null {
  const tagged = (err as { shedCause?: ShedCause })?.shedCause;
  if (tagged) {
    return tagged;
  }
  const code = (err as { code?: string })?.code;
  const msg = err instanceof Error ? err.message : '';
  if (code === '40P01') {
    return 'deadlock';
  }
  if (code === '55P03') {
    return 'lock_timeout';
  }
  if (code === '57014') {
    return 'statement_timeout';
  }
  if (code === '53300') {
    return 'too_many_connections';
  }
  if (msg.includes('timeout exceeded when trying to connect')) {
    return 'pool_connect_timeout';
  }
  return null;
}

export interface InventoryAppHandle {
  app: FastifyInstance;
  pool: PgPool;
  redis: Redis;
  metrics: InventoryMetrics;
  runSweepOnce: () => Promise<number>;
  getDeadlocksTotal: () => number;
  close: () => Promise<void>;
}

export async function createInventoryApp(config: InventoryConfig): Promise<InventoryAppHandle> {
  const logger = createLogger({ service: 'inventory', level: config.logLevel });
  const metrics = new InventoryMetrics(config.replicaId);

  const pool = createPgPool({
    connectionString: config.databaseUrl,
    applicationName: `blinkut-${config.replicaId}`,
    max: config.dbPoolMax,
    connectionTimeoutMs: config.dbConnectTimeoutMs ?? 2_000,
    lockTimeoutMs: config.dbLockTimeoutMs ?? 2_000,
    statementTimeoutMs: config.dbStatementTimeoutMs ?? 5_000,
  });

  // Warm a subset of pooled connections so the first cold burst does not time out
  // waiting on initial TCP/auth handshakes to Postgres.
  const warmupCount = Math.min(config.dbPoolMax, 10);
  try {
    await Promise.all(
      Array.from({ length: warmupCount }, () => pool.query('SELECT 1')),
    );
  } catch (err) {
    logger.warn(
      { err: err instanceof Error ? err.message : String(err) },
      'inventory_pool_warmup_failed',
    );
  }

  // Reserve 2 pool connections as headroom for health checks, confirm, release, and sweeper.
  const reserveDbSlots = Math.max(1, config.dbPoolMax - 2);
  const reserveDbQueue = createDbSlotQueue(
    reserveDbSlots,
    config.dbConnectTimeoutMs ?? 2_000,
  );
  // Serialize hot-key updates within each replica so Postgres never hits an N-way
  // EvalPlanQual lock convoy on a single stock row (other products stay parallel).
  const perKeyQueue = createKeyedQueue(config.dbStatementTimeoutMs ?? 5_000);

  const redis = new Redis(config.redisUrl, {
    protocol: 2,
    maxRetriesPerRequest: 1,
    commandTimeout: 500,
    enableOfflineQueue: false,
  });
  redis.on('error', (err) => {
    logger.warn({ err: err.message }, 'inventory_redis_error');
  });

  const relay = config.startRelay
    ? new OutboxRelay({
        serviceName: 'inventory',
        connectionString: config.databaseUrl,
        pool,
        brokers: config.kafkaBrokers,
        clientId: `${config.replicaId}-outbox-relay`,
        logger,
      })
    : null;

  async function writeSoldOutState(
    storeId: string,
    productId: string,
    state: 'sold_out' | 'available',
    version: number,
  ): Promise<void> {
    const key = REDIS_KEYS.soldOut(storeId, productId);
    const ttlMs = state === 'sold_out' ? SOLD_OUT_TTL_MS : AVAILABLE_SENTINEL_TTL_MS;
    try {
      await redis.eval(SOLD_OUT_WRITE_LUA, 1, key, state, String(version), String(ttlMs));
    } catch (err) {
      // Rule 1: Redis is best-effort fast reject only; never fail a committed DB operation.
      logger.warn(
        {
          store_id: storeId,
          product_id: productId,
          state,
          version,
          err: err instanceof Error ? err.message : String(err),
        },
        'redis_sold_out_write_failed',
      );
    }
  }

  async function isFastSoldOut(storeId: string, productId: string): Promise<boolean> {
    try {
      const state = await redis.hget(REDIS_KEYS.soldOut(storeId, productId), 'state');
      return state === 'sold_out';
    } catch (err) {
      logger.warn(
        {
          store_id: storeId,
          product_id: productId,
          err: err instanceof Error ? err.message : String(err),
        },
        'redis_sold_out_read_failed_falling_back_to_db',
      );
      return false;
    }
  }

  const onStockAvailable = async (u: { storeId: string; productId: string; version: number }) => {
    await writeSoldOutState(u.storeId, u.productId, 'available', u.version);
  };

  let inFlightReserves = 0;
  let sweeperRunning = false;
  let auditorRunning = false;

  const runSweepOnce = async (): Promise<number> => {
    return runSweepBatch(pool, logger, metrics, onStockAvailable);
  };

  const sweeperTimer = setInterval(() => {
    if (sweeperRunning) {
      return;
    }
    sweeperRunning = true;
    runSweepOnce()
      .catch((err: unknown) => {
        logger.error({ err: err instanceof Error ? err.message : String(err) }, 'sweeper_tick_failed');
      })
      .finally(() => {
        sweeperRunning = false;
      });
  }, config.sweeperIntervalMs);
  sweeperTimer.unref();

  const auditorTimer = setInterval(() => {
    if (auditorRunning) {
      return;
    }
    auditorRunning = true;
    runInvariantAudit(pool)
      .then((report) => {
        metrics.recordAuditResult(report.oversell_violations_total);
        if (report.oversell_violations_total > 0) {
          logger.error(
            { violations: report.violations },
            'oversell_invariant_violation_detected',
          );
        }
      })
      .catch((err: unknown) => {
        logger.error({ err: err instanceof Error ? err.message : String(err) }, 'auditor_tick_failed');
      })
      .finally(() => {
        auditorRunning = false;
      });
  }, config.auditorIntervalMs);
  auditorTimer.unref();

  if (relay) {
    await relay.start();
  }

  const app = Fastify({ logger: false });
  registerHttpLogging(app, logger, 'inventory');

  app.addHook('onSend', (_request, reply, payload, done) => {
    reply.header('x-inventory-replica', config.replicaId);
    done(null, payload);
  });

  registerHealthRoutes(app, {
    service: 'inventory',
    checks: {
      postgres: async () => {
        await pool.query('SELECT 1');
      },
      redis: async () => {
        await redis.ping();
      },
    },
  });

  app.get('/metrics', (_request, reply) =>
    reply.type('text/plain; version=0.0.4; charset=utf-8').send(metrics.renderPrometheus()),
  );

  const serviceAuth = createServiceTokenPreHandler(config.internalServiceToken);

  const ReserveBodySchema = z.object({
    store_id: z.string().min(1).max(128),
    product_id: z.string().min(1).max(128),
    qty: z.int().positive().max(config.maxReserveQty),
  });

  app.post('/internal/cart/reserve', { preHandler: serviceAuth }, async (request, reply) => {
    const userIdHeader = request.headers['x-user-id'];
    const userId = Array.isArray(userIdHeader) ? userIdHeader[0] : userIdHeader;
    if (!userId || userId.length === 0) {
      return reply.code(401).send({ error: 'unauthorized' });
    }

    const parsed = ReserveBodySchema.safeParse(request.body);
    if (!parsed.success) {
      metrics.recordReserveResult('invalid');
      return reply.code(400).send({ error: 'invalid_request', details: parsed.error.issues });
    }

    const { store_id: storeId, product_id: productId, qty } = parsed.data;

    // Track true peak incoming reserve concurrency (including requests rejected by gate).
    metrics.enterReserve();
    try {
      // Fast sold-out reject (never grants stock).
      if (await isFastSoldOut(storeId, productId)) {
        metrics.recordReserveResult('sold_out');
        return reply.code(409).send({ error: 'sold_out' });
      }

      if (inFlightReserves >= config.maxConcurrentReserves) {
        metrics.recordShed('concurrency_gate');
        return reply.header('retry-after', '1').code(429).send({ error: 'overloaded' });
      }

      inFlightReserves += 1;
      const correlationId =
        (request.headers[CORRELATION_ID_HEADER] as string | undefined) ?? request.correlationId;

      try {
        const hotKey = buildPartitionKey(storeId, productId);
        const waitedForKey = await perKeyQueue.acquire(hotKey);
        let outcome:
          | { kind: 'not_found' }
          | { kind: 'insufficient'; available: number; version: number }
          | { kind: 'reserved'; reservationId: string; available: number; version: number }
          | { kind: 'fast_sold_out' };

        try {
          // If this request waited behind another reserve for the same key, check Redis
          // sold-out before taking a DB slot so sold-out bursts drain in microseconds.
          if (waitedForKey && (await isFastSoldOut(storeId, productId))) {
            outcome = { kind: 'fast_sold_out' as const };
          } else {
            const waitedForDb = await reserveDbQueue.acquire();
            try {
              if (waitedForDb && (await isFastSoldOut(storeId, productId))) {
                outcome = { kind: 'fast_sold_out' as const };
              } else {
                outcome = await withTransaction(pool, async (client) => {
                  const updatedRes = await client.query<StockRow>(
                    `UPDATE stock
                     SET available = available - $1,
                         held = held + $1,
                         version = version + 1,
                         updated_at = now()
                     WHERE store_id = $2
                       AND product_id = $3
                       AND available >= $1
                     RETURNING store_id, product_id, name, price_cents, total, available, held, sold, version, epoch`,
                    [qty, storeId, productId],
                  );

                  const updated = updatedRes.rows[0];
                  if (!updated) {
                    const existsRes = await client.query<{ available: number; version: string }>(
                      'SELECT available, version FROM stock WHERE store_id = $1 AND product_id = $2',
                      [storeId, productId],
                    );
                    const existing = existsRes.rows[0];
                    if (!existing) {
                      return { kind: 'not_found' as const };
                    }
                    return {
                      kind: 'insufficient' as const,
                      available: existing.available,
                      version: Number(existing.version),
                    };
                  }

                  const reservationId = randomUUID();
                  const newVersion = Number(updated.version);

                  await client.query(
                    `INSERT INTO reservations (id, user_id, store_id, product_id, qty, status, expires_at, epoch)
                     VALUES ($1, $2, $3, $4, $5, 'HELD', now() + ($6::text || ' seconds')::interval, $7)`,
                    [
                      reservationId,
                      userId,
                      storeId,
                      productId,
                      qty,
                      String(config.reservationTtlSeconds),
                      updated.epoch,
                    ],
                  );

                  const env = createEventEnvelope({
                    type: 'stock.reserved',
                    correlation_id: correlationId,
                    causation_id: null,
                    key: hotKey,
                    aggregate_version: newVersion,
                    data: {
                      store_id: storeId,
                      product_id: productId,
                      available: updated.available,
                      held: updated.held,
                      sold: updated.sold,
                      total: updated.total,
                      version: newVersion,
                      epoch: Number(updated.epoch),
                      reservation_id: reservationId,
                      qty,
                    },
                  });

                  await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, env);

                  return {
                    kind: 'reserved' as const,
                    reservationId,
                    available: updated.available,
                    version: newVersion,
                  };
                });
              }
            } finally {
              reserveDbQueue.release();
            }

            // Publish sold-out flag BEFORE releasing the per-key turn so the very next
            // waiter on this replica sees sold_out immediately without hitting Postgres.
            if (
              (outcome.kind === 'reserved' && outcome.available === 0) ||
              (outcome.kind === 'insufficient' && outcome.available === 0)
            ) {
              await writeSoldOutState(storeId, productId, 'sold_out', outcome.version);
            }
          }
        } finally {
          perKeyQueue.release(hotKey);
        }

        if (outcome.kind === 'fast_sold_out') {
          metrics.recordReserveResult('sold_out');
          return reply.code(409).send({ error: 'sold_out' });
        }

        if (outcome.kind === 'not_found') {
          metrics.recordReserveResult('not_found');
          return reply.code(404).send({ error: 'product_not_found' });
        }

        if (outcome.kind === 'insufficient') {
          if (outcome.available === 0) {
            metrics.recordReserveResult('sold_out');
          } else {
            // SPEC section 5: failing qty > remaining (> 0) must NOT mark product sold out.
            metrics.recordReserveResult('insufficient');
          }
          return reply.code(409).send({ error: 'sold_out' });
        }

        relay?.wake();
        metrics.recordReserveResult('ok');
        return reply.code(200).send({ reservation_id: outcome.reservationId });
      } catch (err) {
        const shedCause = classifyContentionError(err);
        if (shedCause) {
          metrics.recordShed(shedCause);
          logger.warn(
            {
              store_id: storeId,
              product_id: productId,
              shed_cause: shedCause,
              pg_code: (err as { code?: string })?.code,
            },
            'reserve_shed_429',
          );
          return reply.header('retry-after', '1').code(429).send({ error: 'overloaded' });
        }
        metrics.recordReserveResult('error');
        logger.error({ err: err instanceof Error ? err.message : String(err) }, 'reserve_error');
        return reply.code(500).send({ error: 'internal_error' });
      } finally {
        inFlightReserves -= 1;
      }
    } finally {
      metrics.leaveReserve();
    }
  });

  const ReservationParamsSchema = z.object({ id: z.uuid() });
  const ConfirmBodySchema = z.object({ order_id: z.uuid().optional() }).optional();
  const BeginPaymentBodySchema = z.object({
    order_id: z.uuid(),
    user_id: z.string().min(1).optional(),
  });
  const ReleaseBodySchema = z.object({ reason: z.string().max(128).optional() }).optional();

  app.post(
    '/internal/reservations/:id/begin-payment',
    { preHandler: serviceAuth },
    async (request, reply) => {
      const params = ReservationParamsSchema.safeParse(request.params);
      const body = BeginPaymentBodySchema.safeParse(request.body);
      if (!params.success || !body.success) {
        return reply.code(400).send({ error: 'invalid_request' });
      }

      const reservationId = params.data.id;
      const { order_id: orderId, user_id: userId } = body.data;

      try {
        const result = await withTransaction(pool, async (client) => {
          const rRes = await client.query<ReservationRow>(
            `SELECT id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch
             FROM reservations
             WHERE id = $1
             FOR UPDATE`,
            [reservationId],
          );
          const reservation = rRes.rows[0];
          if (!reservation) {
            return { code: 404, body: { error: 'reservation_not_found' } };
          }
          if (userId && reservation.user_id !== userId) {
            return { code: 403, body: { error: 'forbidden' } };
          }
          if (reservation.status === 'PAYMENT_PENDING' && reservation.order_id === orderId) {
            return {
              code: 200,
              body: {
                reservation_id: reservation.id,
                order_id: reservation.order_id,
                status: reservation.status,
                store_id: reservation.store_id,
                product_id: reservation.product_id,
                qty: reservation.qty,
              },
            };
          }
          if (reservation.status !== 'HELD') {
            return { code: 409, body: { error: 'invalid_reservation_state', status: reservation.status } };
          }

          const stockRes = await client.query<{ epoch: string }>(
            'SELECT epoch FROM stock WHERE store_id = $1 AND product_id = $2 FOR UPDATE',
            [reservation.store_id, reservation.product_id],
          );
          const stock = stockRes.rows[0];
          if (!stock || stock.epoch !== reservation.epoch) {
            return { code: 409, body: { error: 'stale_epoch' } };
          }

          const updatedRes = await client.query<ReservationRow>(
            `UPDATE reservations
             SET status = 'PAYMENT_PENDING',
                 order_id = $2,
                 expires_at = now() + ($3::text || ' seconds')::interval,
                 updated_at = now()
             WHERE id = $1 AND status = 'HELD' AND expires_at > now()
             RETURNING id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch`,
            [reservationId, orderId, String(config.safetyDeadlineSeconds)],
          );
          const updated = updatedRes.rows[0];
          if (!updated) {
            return { code: 409, body: { error: 'reservation_expired' } };
          }

          return {
            code: 200,
            body: {
              reservation_id: updated.id,
              order_id: updated.order_id,
              status: updated.status,
              store_id: updated.store_id,
              product_id: updated.product_id,
              qty: updated.qty,
            },
          };
        });

        return reply.code(result.code).send(result.body);
      } catch (err) {
        const shedCause = classifyContentionError(err);
        if (shedCause === 'deadlock') {
          metrics.recordDeadlock();
        }
        if (shedCause) {
          return reply.header('retry-after', '1').code(429).send({ error: 'overloaded' });
        }
        logger.error({ err: err instanceof Error ? err.message : String(err) }, 'begin_payment_error');
        return reply.code(500).send({ error: 'internal_error' });
      }
    },
  );

  app.post(
    '/internal/reservations/:id/confirm',
    { preHandler: serviceAuth },
    async (request, reply) => {
      const params = ReservationParamsSchema.safeParse(request.params);
      const body = ConfirmBodySchema.safeParse(request.body ?? {});
      if (!params.success || !body.success) {
        return reply.code(400).send({ error: 'invalid_request' });
      }

      const reservationId = params.data.id;
      const orderId = body.data?.order_id ?? null;
      const correlationId =
        (request.headers[CORRELATION_ID_HEADER] as string | undefined) ?? request.correlationId;

      try {
        const result = await withTransaction(pool, async (client) => {
          // Fix #1 strict lock order: lock reservations FIRST, then stock SECOND.
          const rRes = await client.query<ReservationRow>(
            `SELECT id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch
             FROM reservations
             WHERE id = $1
             FOR UPDATE`,
            [reservationId],
          );
          const reservation = rRes.rows[0];
          if (!reservation) {
            return { code: 404, body: { error: 'reservation_not_found' } };
          }
          if (reservation.status === 'CONFIRMED') {
            return {
              code: 200,
              body: {
                reservation_id: reservation.id,
                order_id: reservation.order_id,
                status: 'CONFIRMED',
              },
            };
          }
          if (reservation.status !== 'HELD' && reservation.status !== 'PAYMENT_PENDING') {
            return {
              code: 409,
              body: { error: 'confirm_rejected', status: reservation.status },
            };
          }

          const stockRes = await client.query<StockRow>(
            `SELECT store_id, product_id, name, price_cents, total, available, held, sold, version, epoch
             FROM stock
             WHERE store_id = $1 AND product_id = $2
             FOR UPDATE`,
            [reservation.store_id, reservation.product_id],
          );
          const stock = stockRes.rows[0];

          // Fix #5: never sell stock from an older epoch.
          if (!stock || stock.epoch !== reservation.epoch) {
            const rejectedEnv = createEventEnvelope({
              type: 'inventory.confirm_rejected',
              correlation_id: correlationId,
              causation_id: null,
              key: buildPartitionKey(reservation.store_id, reservation.product_id),
              aggregate_version: stock ? Number(stock.version) : 0,
              data: {
                store_id: reservation.store_id,
                product_id: reservation.product_id,
                reservation_id: reservation.id,
                order_id: orderId ?? reservation.order_id,
                reason: 'stale_epoch',
              },
            });
            await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, rejectedEnv);
            return { code: 409, body: { error: 'confirm_rejected', reason: 'stale_epoch' } };
          }

          const casRes = await client.query<ReservationRow>(
            `UPDATE reservations
             SET status = 'CONFIRMED',
                 order_id = COALESCE($2, order_id),
                 updated_at = now()
             WHERE id = $1
               AND status IN ('HELD', 'PAYMENT_PENDING')
               AND epoch = $3
               AND expires_at > now()
             RETURNING id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch`,
            [reservation.id, orderId, reservation.epoch],
          );
          const confirmed = casRes.rows[0];
          if (!confirmed) {
            const rejectedEnv = createEventEnvelope({
              type: 'inventory.confirm_rejected',
              correlation_id: correlationId,
              causation_id: null,
              key: buildPartitionKey(reservation.store_id, reservation.product_id),
              aggregate_version: Number(stock.version),
              data: {
                store_id: reservation.store_id,
                product_id: reservation.product_id,
                reservation_id: reservation.id,
                order_id: orderId ?? reservation.order_id,
                reason: 'expired',
              },
            });
            await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, rejectedEnv);
            return { code: 409, body: { error: 'confirm_rejected', reason: 'expired' } };
          }

          const updatedStockRes = await client.query<StockRow>(
            `UPDATE stock
             SET held = held - $1,
                 sold = sold + $1,
                 version = version + 1,
                 updated_at = now()
             WHERE store_id = $2 AND product_id = $3 AND epoch = $4
             RETURNING store_id, product_id, name, price_cents, total, available, held, sold, version, epoch`,
            [confirmed.qty, confirmed.store_id, confirmed.product_id, confirmed.epoch],
          );
          const updatedStock = updatedStockRes.rows[0]!;
          const newVersion = Number(updatedStock.version);

          const env = createEventEnvelope({
            type: 'stock.confirmed',
            correlation_id: correlationId,
            causation_id: null,
            key: buildPartitionKey(updatedStock.store_id, updatedStock.product_id),
            aggregate_version: newVersion,
            data: {
              store_id: updatedStock.store_id,
              product_id: updatedStock.product_id,
              available: updatedStock.available,
              held: updatedStock.held,
              sold: updatedStock.sold,
              total: updatedStock.total,
              version: newVersion,
              epoch: Number(updatedStock.epoch),
              reservation_id: confirmed.id,
              order_id: confirmed.order_id,
              qty: confirmed.qty,
            },
          });
          await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, env);

          return {
            code: 200,
            body: {
              reservation_id: confirmed.id,
              order_id: confirmed.order_id,
              status: 'CONFIRMED',
            },
          };
        });

        relay?.wake();
        return reply.code(result.code).send(result.body);
      } catch (err) {
        const shedCause = classifyContentionError(err);
        if (shedCause === 'deadlock') {
          metrics.recordDeadlock();
        }
        if (shedCause) {
          return reply.header('retry-after', '1').code(429).send({ error: 'overloaded' });
        }
        logger.error({ err: err instanceof Error ? err.message : String(err) }, 'confirm_error');
        return reply.code(500).send({ error: 'internal_error' });
      }
    },
  );

  app.post(
    '/internal/reservations/:id/release',
    { preHandler: serviceAuth },
    async (request, reply) => {
      const params = ReservationParamsSchema.safeParse(request.params);
      const body = ReleaseBodySchema.safeParse(request.body ?? {});
      if (!params.success || !body.success) {
        return reply.code(400).send({ error: 'invalid_request' });
      }

      const reservationId = params.data.id;
      const reason = body.data?.reason ?? 'released';
      const correlationId =
        (request.headers[CORRELATION_ID_HEADER] as string | undefined) ?? request.correlationId;

      try {
        const result = await withTransaction(pool, async (client) => {
          // Fix #1 strict lock order: lock reservations FIRST, then stock SECOND.
          const rRes = await client.query<ReservationRow>(
            `SELECT id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch
             FROM reservations
             WHERE id = $1
             FOR UPDATE`,
            [reservationId],
          );
          const reservation = rRes.rows[0];
          if (!reservation) {
            return { code: 404, body: { error: 'reservation_not_found' }, availableUpdate: null };
          }
          if (reservation.status === 'RELEASED' || reservation.status === 'EXPIRED') {
            return {
              code: 200,
              body: { reservation_id: reservation.id, status: reservation.status },
              availableUpdate: null,
            };
          }
          if (reservation.status === 'CONFIRMED') {
            return {
              code: 409,
              body: { error: 'already_confirmed' },
              availableUpdate: null,
            };
          }

          const stockRes = await client.query<StockRow>(
            `SELECT store_id, product_id, name, price_cents, total, available, held, sold, version, epoch
             FROM stock
             WHERE store_id = $1 AND product_id = $2
             FOR UPDATE`,
            [reservation.store_id, reservation.product_id],
          );
          const stock = stockRes.rows[0];

          // Fix #5: never return stock from an older epoch.
          if (!stock || stock.epoch !== reservation.epoch) {
            return {
              code: 200,
              body: { reservation_id: reservation.id, status: reservation.status, skipped: 'stale_epoch' },
              availableUpdate: null,
            };
          }

          await client.query(
            `UPDATE reservations
             SET status = 'RELEASED', updated_at = now()
             WHERE id = $1 AND status IN ('HELD', 'PAYMENT_PENDING') AND epoch = $2`,
            [reservation.id, reservation.epoch],
          );

          const updatedStockRes = await client.query<StockRow>(
            `UPDATE stock
             SET available = available + $1,
                 held = held - $1,
                 version = version + 1,
                 updated_at = now()
             WHERE store_id = $2 AND product_id = $3 AND epoch = $4
             RETURNING store_id, product_id, name, price_cents, total, available, held, sold, version, epoch`,
            [reservation.qty, reservation.store_id, reservation.product_id, reservation.epoch],
          );
          const updatedStock = updatedStockRes.rows[0]!;
          const newVersion = Number(updatedStock.version);

          const env = createEventEnvelope({
            type: 'stock.released',
            correlation_id: correlationId,
            causation_id: null,
            key: buildPartitionKey(updatedStock.store_id, updatedStock.product_id),
            aggregate_version: newVersion,
            data: {
              store_id: updatedStock.store_id,
              product_id: updatedStock.product_id,
              available: updatedStock.available,
              held: updatedStock.held,
              sold: updatedStock.sold,
              total: updatedStock.total,
              version: newVersion,
              epoch: Number(updatedStock.epoch),
              reservation_id: reservation.id,
              order_id: reservation.order_id,
              qty: reservation.qty,
              reason,
            },
          });
          await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, env);

          return {
            code: 200,
            body: { reservation_id: reservation.id, status: 'RELEASED' },
            availableUpdate: {
              storeId: updatedStock.store_id,
              productId: updatedStock.product_id,
              version: newVersion,
            },
          };
        });

        if (result.availableUpdate) {
          // Fix #4: explicit versioned 'available' sentinel outside DB tx.
          await writeSoldOutState(
            result.availableUpdate.storeId,
            result.availableUpdate.productId,
            'available',
            result.availableUpdate.version,
          );
        }

        relay?.wake();
        return reply.code(result.code).send(result.body);
      } catch (err) {
        const shedCause = classifyContentionError(err);
        if (shedCause === 'deadlock') {
          metrics.recordDeadlock();
        }
        if (shedCause) {
          return reply.header('retry-after', '1').code(429).send({ error: 'overloaded' });
        }
        logger.error({ err: err instanceof Error ? err.message : String(err) }, 'release_error');
        return reply.code(500).send({ error: 'internal_error' });
      }
    },
  );

  const EvalSetupSchema = z.object({
    store_id: z.string().min(1).max(128),
    product_id: z.string().min(1).max(128),
    stock: z.int().min(0).max(config.evalMaxStock),
    users: z.int().min(0).max(config.evalMaxUsers),
  });

  app.post('/internal/eval/setup', { preHandler: serviceAuth }, async (request, reply) => {
    if (!config.enableEval) {
      return reply.code(404).send({ error: 'not_found' });
    }

    const parsed = EvalSetupSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: 'invalid_request', details: parsed.error.issues });
    }

    const { store_id: storeId, product_id: productId, stock: targetStock, users: userCount } =
      parsed.data;
    const correlationId =
      (request.headers[CORRELATION_ID_HEADER] as string | undefined) ?? request.correlationId;

    const seeded = await withTransaction(pool, async (client) => {
      // Fix #1 lock order: lock active reservations in deterministic ID order BEFORE stock.
      await client.query(
        `WITH active AS (
           SELECT id
           FROM reservations
           WHERE store_id = $1
             AND product_id = $2
             AND status IN ('HELD', 'PAYMENT_PENDING')
           ORDER BY id
           FOR UPDATE
         )
         UPDATE reservations r
         SET status = 'EXPIRED', updated_at = now()
         FROM active
         WHERE r.id = active.id`,
        [storeId, productId],
      );

      // Monotonic version & epoch (Fix #5): NEVER reset version or epoch back to 1.
      const upsertRes = await client.query<StockRow>(
        `INSERT INTO stock (store_id, product_id, name, price_cents, total, available, held, sold, version, epoch)
         VALUES ($1, $2, $3, 0, $4, $4, 0, 0, 1, 1)
         ON CONFLICT (store_id, product_id) DO UPDATE
           SET total = EXCLUDED.total,
               available = EXCLUDED.available,
               held = 0,
               sold = 0,
               version = stock.version + 1,
               epoch = stock.epoch + 1,
               updated_at = now()
         RETURNING store_id, product_id, name, price_cents, total, available, held, sold, version, epoch`,
        [storeId, productId, productId, targetStock],
      );

      const row = upsertRes.rows[0]!;
      const version = Number(row.version);
      const epoch = Number(row.epoch);

      const env = createEventEnvelope({
        type: 'stock.seeded',
        correlation_id: correlationId,
        causation_id: null,
        key: buildPartitionKey(storeId, productId),
        aggregate_version: version,
        data: {
          store_id: storeId,
          product_id: productId,
          name: row.name,
          price_cents: row.price_cents,
          available: row.available,
          held: row.held,
          sold: row.sold,
          total: row.total,
          version,
          epoch,
        },
      });
      await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, env);

      return { version, epoch };
    });

    // Outside DB tx: update Redis sold-out flag and clear waiting-room state.
    await writeSoldOutState(
      storeId,
      productId,
      targetStock === 0 ? 'sold_out' : 'available',
      seeded.version,
    );
    try {
      await redis.del(REDIS_KEYS.waitingRoom(storeId, productId));
    } catch (err) {
      logger.warn(
        { err: err instanceof Error ? err.message : String(err) },
        'eval_setup_clear_queue_failed',
      );
    }

    const nonce = randomUUID().slice(0, 8);
    const users = await Promise.all(
      Array.from({ length: userCount }, async (_, idx) => {
        const id = `eval-${nonce}-u${idx + 1}`;
        const token = await signAccessToken({
          userId: id,
          role: 'user',
          secret: config.jwtSecret,
        });
        return { id, token };
      }),
    );

    relay?.wake();

    // NOTE (Phase 2): cannot wait for catalog read model until catalog is built in Phase 4.
    return reply.code(200).send({ users });
  });

  app.get('/internal/stock/:storeId/:productId', { preHandler: serviceAuth }, async (request, reply) => {
    const params = z
      .object({ storeId: z.string().min(1), productId: z.string().min(1) })
      .safeParse(request.params);
    if (!params.success) {
      return reply.code(400).send({ error: 'invalid_request' });
    }
    const res = await pool.query<StockRow>(
      `SELECT store_id, product_id, name, price_cents, total, available, held, sold, version, epoch
       FROM stock
       WHERE store_id = $1 AND product_id = $2`,
      [params.data.storeId, params.data.productId],
    );
    const row = res.rows[0];
    if (!row) {
      return reply.code(404).send({ error: 'not_found' });
    }
    return reply.code(200).send({
      store_id: row.store_id,
      product_id: row.product_id,
      name: row.name,
      price_cents: row.price_cents,
      total: row.total,
      available: row.available,
      held: row.held,
      sold: row.sold,
      version: Number(row.version),
      epoch: Number(row.epoch),
    });
  });

  app.get('/internal/audit', { preHandler: serviceAuth }, async (_request, reply) => {
    const report = await runInvariantAudit(pool);
    metrics.recordAuditResult(report.oversell_violations_total);
    return reply.code(200).send(report);
  });

  app.get('/internal/stats', { preHandler: serviceAuth }, (_request, reply) =>
    reply.code(200).send(metrics.snapshot()),
  );

  await app.ready();

  return {
    app,
    pool,
    redis,
    metrics,
    runSweepOnce,
    getDeadlocksTotal: () => metrics.deadlocks,
    close: async () => {
      clearInterval(sweeperTimer);
      clearInterval(auditorTimer);
      await app.close();
      if (relay) {
        await relay.stop();
      }
      await redis.quit();
      await pool.end();
    },
  };
}
