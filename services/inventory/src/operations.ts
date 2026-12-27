import {
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  insertOutboxEvent,
  type PgPoolClient,
} from '@blinkut/shared';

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

export interface ConfirmResult {
  code: number;
  body: Record<string, unknown>;
  emittedEvent: boolean;
}

export interface ReleaseResult {
  code: number;
  body: Record<string, unknown>;
  emittedEvent: boolean;
  availableUpdate: { storeId: string; productId: string; version: number } | null;
}

/**
 * Fix #1 strict lock order: lock `reservations` FIRST, then `stock` SECOND.
 * Fix #5 epoch isolation: never sell stock from an older epoch.
 */
export async function confirmReservationTx(
  client: PgPoolClient,
  params: {
    reservationId: string;
    orderId: string | null;
    correlationId: string;
    causationId: string | null;
  },
): Promise<ConfirmResult> {
  const rRes = await client.query<ReservationRow>(
    `SELECT id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch
     FROM reservations
     WHERE id = $1
     FOR UPDATE`,
    [params.reservationId],
  );
  const reservation = rRes.rows[0];
  if (!reservation) {
    return { code: 404, body: { error: 'reservation_not_found' }, emittedEvent: false };
  }
  if (reservation.status === 'CONFIRMED') {
    if (params.orderId !== null && reservation.order_id === params.orderId) {
      const alreadyEnv = createEventEnvelope({
        type: 'inventory.already_confirmed',
        correlation_id: params.correlationId,
        causation_id: params.causationId,
        key: buildPartitionKey(reservation.store_id, reservation.product_id),
        aggregate_version: 0,
        data: {
          store_id: reservation.store_id,
          product_id: reservation.product_id,
          reservation_id: reservation.id,
          order_id: reservation.order_id,
        },
      });
      await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, alreadyEnv);
      return {
        code: 200,
        body: {
          reservation_id: reservation.id,
          order_id: reservation.order_id,
          status: 'CONFIRMED',
        },
        emittedEvent: true,
      };
    }
    return {
      code: 200,
      body: {
        reservation_id: reservation.id,
        order_id: reservation.order_id,
        status: 'CONFIRMED',
      },
      emittedEvent: false,
    };
  }
  if (reservation.status !== 'HELD' && reservation.status !== 'PAYMENT_PENDING') {
    // Emit inventory.confirm_rejected so checkout refunds paid orders cleanly (SPEC 6.4).
    if (params.orderId ?? reservation.order_id) {
      const rejectedEnv = createEventEnvelope({
        type: 'inventory.confirm_rejected',
        correlation_id: params.correlationId,
        causation_id: params.causationId,
        key: buildPartitionKey(reservation.store_id, reservation.product_id),
        aggregate_version: 0,
        data: {
          store_id: reservation.store_id,
          product_id: reservation.product_id,
          reservation_id: reservation.id,
          order_id: params.orderId ?? reservation.order_id,
          reason: `reservation_${reservation.status.toLowerCase()}`,
        },
      });
      await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, rejectedEnv);
    }
    return {
      code: 409,
      body: { error: 'confirm_rejected', status: reservation.status },
      emittedEvent: true,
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

  if (!stock || stock.epoch !== reservation.epoch) {
    const rejectedEnv = createEventEnvelope({
      type: 'inventory.confirm_rejected',
      correlation_id: params.correlationId,
      causation_id: params.causationId,
      key: buildPartitionKey(reservation.store_id, reservation.product_id),
      aggregate_version: stock ? Number(stock.version) : 0,
      data: {
        store_id: reservation.store_id,
        product_id: reservation.product_id,
        reservation_id: reservation.id,
        order_id: params.orderId ?? reservation.order_id,
        reason: 'stale_epoch',
      },
    });
    await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, rejectedEnv);
    return {
      code: 409,
      body: { error: 'confirm_rejected', reason: 'stale_epoch' },
      emittedEvent: true,
    };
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
    [reservation.id, params.orderId, reservation.epoch],
  );
  const confirmed = casRes.rows[0];
  if (!confirmed) {
    const rejectedEnv = createEventEnvelope({
      type: 'inventory.confirm_rejected',
      correlation_id: params.correlationId,
      causation_id: params.causationId,
      key: buildPartitionKey(reservation.store_id, reservation.product_id),
      aggregate_version: Number(stock.version),
      data: {
        store_id: reservation.store_id,
        product_id: reservation.product_id,
        reservation_id: reservation.id,
        order_id: params.orderId ?? reservation.order_id,
        reason: 'expired',
      },
    });
    await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, rejectedEnv);
    return {
      code: 409,
      body: { error: 'confirm_rejected', reason: 'expired' },
      emittedEvent: true,
    };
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
    correlation_id: params.correlationId,
    causation_id: params.causationId,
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
    emittedEvent: true,
  };
}

/**
 * Fix #1 strict lock order: lock `reservations` FIRST, then `stock` SECOND.
 * Fix #5 epoch isolation: never return stock from an older epoch.
 */
export async function releaseReservationTx(
  client: PgPoolClient,
  params: {
    reservationId: string;
    reason: string;
    correlationId: string;
    causationId: string | null;
  },
): Promise<ReleaseResult> {
  const rRes = await client.query<ReservationRow>(
    `SELECT id, user_id, store_id, product_id, qty, status, expires_at, order_id, epoch
     FROM reservations
     WHERE id = $1
     FOR UPDATE`,
    [params.reservationId],
  );
  const reservation = rRes.rows[0];
  if (!reservation) {
    return {
      code: 404,
      body: { error: 'reservation_not_found' },
      emittedEvent: false,
      availableUpdate: null,
    };
  }
  if (reservation.status === 'RELEASED' || reservation.status === 'EXPIRED') {
    return {
      code: 200,
      body: { reservation_id: reservation.id, status: reservation.status },
      emittedEvent: false,
      availableUpdate: null,
    };
  }
  if (reservation.status === 'CONFIRMED') {
    return {
      code: 409,
      body: { error: 'already_confirmed' },
      emittedEvent: false,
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

  if (!stock || stock.epoch !== reservation.epoch) {
    return {
      code: 200,
      body: { reservation_id: reservation.id, status: reservation.status, skipped: 'stale_epoch' },
      emittedEvent: false,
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
    correlation_id: params.correlationId,
    causation_id: params.causationId,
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
      reason: params.reason,
    },
  });
  await insertOutboxEvent(client, TOPICS.INVENTORY_EVENTS, env);

  return {
    code: 200,
    body: { reservation_id: reservation.id, status: 'RELEASED' },
    emittedEvent: true,
    availableUpdate: {
      storeId: updatedStock.store_id,
      productId: updatedStock.product_id,
      version: newVersion,
    },
  };
}
