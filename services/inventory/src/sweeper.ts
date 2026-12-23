import type { Logger } from 'pino';
import {
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  insertOutboxEvent,
  withTransaction,
  type PgPool,
} from '@blinkut/shared';
import type { InventoryMetrics } from './metrics.js';

interface ExpiredReservationRow {
  id: string;
  user_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  epoch: string;
  order_id: string | null;
}

interface StockRow {
  store_id: string;
  product_id: string;
  total: number;
  available: number;
  held: number;
  sold: number;
  version: string;
  epoch: string;
}

export interface ExpiredStockUpdate {
  storeId: string;
  productId: string;
  version: number;
}

export type OnStockAvailableFn = (update: ExpiredStockUpdate) => Promise<void>;

/**
 * Fix #1 strict lock order: expires ONE reservation per transaction by locking
 * the `reservations` row first (`FOR UPDATE SKIP LOCKED`), then locking the
 * `stock` row second.
 * Fix #5: skips mutating `stock` if `reservation.epoch !== stock.epoch`.
 */
export async function expireOneReservation(
  pool: PgPool,
  logger: Logger,
  metrics: InventoryMetrics,
  onStockAvailable: OnStockAvailableFn,
): Promise<boolean> {
  const released = await withTransaction(pool, async (client) => {
    const expiredRes = await client.query<ExpiredReservationRow>(`
      WITH candidate AS (
        SELECT id
        FROM reservations
        WHERE status IN ('HELD', 'PAYMENT_PENDING')
          AND expires_at <= now()
        ORDER BY expires_at ASC, id ASC
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      )
      UPDATE reservations r
      SET status = 'EXPIRED', updated_at = now()
      FROM candidate
      WHERE r.id = candidate.id
      RETURNING r.id, r.user_id, r.store_id, r.product_id, r.qty, r.epoch, r.order_id
    `);

    const reservation = expiredRes.rows[0];
    if (!reservation) {
      return null;
    }

    const stockRes = await client.query<StockRow>(
      `SELECT store_id, product_id, total, available, held, sold, version, epoch
       FROM stock
       WHERE store_id = $1 AND product_id = $2
       FOR UPDATE`,
      [reservation.store_id, reservation.product_id],
    );

    const stock = stockRes.rows[0];
    if (!stock || stock.epoch !== reservation.epoch) {
      logger.warn(
        {
          reservation_id: reservation.id,
          reservation_epoch: reservation.epoch,
          stock_epoch: stock?.epoch ?? null,
        },
        'sweeper_skipped_stale_epoch_stock_return',
      );
      return { expiredOnly: true as const };
    }

    const updatedRes = await client.query<StockRow>(
      `UPDATE stock
       SET available = available + $1,
           held = held - $1,
           version = version + 1,
           updated_at = now()
       WHERE store_id = $2 AND product_id = $3 AND epoch = $4
       RETURNING store_id, product_id, total, available, held, sold, version, epoch`,
      [reservation.qty, reservation.store_id, reservation.product_id, reservation.epoch],
    );

    const updated = updatedRes.rows[0];
    if (!updated) {
      return { expiredOnly: true as const };
    }

    const newVersion = Number(updated.version);
    const envelope = createEventEnvelope({
      type: 'stock.released',
      correlation_id: `sweeper:${reservation.id}`,
      causation_id: null,
      key: buildPartitionKey(updated.store_id, updated.product_id),
      aggregate_version: newVersion,
      data: {
        store_id: updated.store_id,
        product_id: updated.product_id,
        available: updated.available,
        held: updated.held,
        sold: updated.sold,
        total: updated.total,
        version: newVersion,
        epoch: Number(updated.epoch),
        reservation_id: reservation.id,
        order_id: reservation.order_id,
        qty: reservation.qty,
        reason: 'expired',
      },
    });

    await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, envelope);

    return {
      expiredOnly: false as const,
      storeId: updated.store_id,
      productId: updated.product_id,
      version: newVersion,
    };
  });

  if (!released) {
    return false;
  }

  metrics.recordSweeperExpired();

  if (!released.expiredOnly) {
    // Fix #4: update Redis outside the DB transaction with versioned 'available' sentinel.
    await onStockAvailable({
      storeId: released.storeId,
      productId: released.productId,
      version: released.version,
    });
  }

  return true;
}

export async function runSweepBatch(
  pool: PgPool,
  logger: Logger,
  metrics: InventoryMetrics,
  onStockAvailable: OnStockAvailableFn,
  maxPerTick = 500,
): Promise<number> {
  let processed = 0;
  for (let i = 0; i < maxPerTick; i += 1) {
    try {
      const didExpire = await expireOneReservation(pool, logger, metrics, onStockAvailable);
      if (!didExpire) {
        break;
      }
      processed += 1;
    } catch (err) {
      const pgCode = (err as { code?: string }).code;
      if (pgCode === '40P01') {
        metrics.recordDeadlock();
      }
      logger.error(
        { pg_code: pgCode, err: err instanceof Error ? err.message : String(err) },
        'sweeper_error',
      );
      break;
    }
  }
  return processed;
}
