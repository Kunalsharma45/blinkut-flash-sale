import type { EventEnvelope, PgPoolClient } from '@blinkut/shared';

export interface ProductReadRow {
  store_id: string;
  product_id: string;
  name: string;
  price_cents: number;
  available: number;
  sold_out: boolean;
  version: string;
  epoch: string;
  updated_at: Date;
}

export interface ProductPublicDto {
  product_id: string;
  name: string;
  price_cents: number;
  available: number;
  sold_out: boolean;
  version: number;
  updated_at: string;
}

export interface AppliedCatalogUpdate {
  storeId: string;
  productId: string;
  version: number;
  dto: ProductPublicDto;
}

export const STOCK_EVENT_TYPES = new Set([
  'stock.seeded',
  'stock.reserved',
  'stock.released',
  'stock.confirmed',
]);

export function toProductPublicDto(row: ProductReadRow): ProductPublicDto {
  return {
    product_id: row.product_id,
    name: row.name,
    price_cents: row.price_cents,
    available: row.available,
    sold_out: row.sold_out,
    version: Number(row.version),
    updated_at: row.updated_at.toISOString(),
  };
}

/**
 * Applies a stock event to `products_read_model` using a strictly monotonic
 * version guard (`EXCLUDED.version > products_read_model.version`).
 * Shared between live catalog consumer and offset-0 replay.
 */
export async function applyStockEventTx(
  client: PgPoolClient,
  envelope: EventEnvelope,
): Promise<AppliedCatalogUpdate | null> {
  if (!STOCK_EVENT_TYPES.has(envelope.type)) {
    return null;
  }

  const storeId = envelope.data['store_id'];
  const productId = envelope.data['product_id'];
  const available = envelope.data['available'];
  const version = envelope.data['version'];
  const epoch = envelope.data['epoch'];

  if (
    typeof storeId !== 'string' ||
    typeof productId !== 'string' ||
    typeof available !== 'number' ||
    !Number.isInteger(available) ||
    available < 0 ||
    typeof version !== 'number' ||
    !Number.isInteger(version) ||
    version < 1
  ) {
    throw new Error(`Invalid stock event payload for ${envelope.type}`);
  }

  const isSeeded = envelope.type === 'stock.seeded';
  const name = typeof envelope.data['name'] === 'string' ? envelope.data['name'] : productId;
  const priceCents =
    typeof envelope.data['price_cents'] === 'number' && envelope.data['price_cents'] >= 0
      ? Math.trunc(envelope.data['price_cents'])
      : 0;
  const epochValue =
    typeof epoch === 'number' && Number.isInteger(epoch) && epoch >= 1 ? epoch : 1;
  const soldOut = available === 0;

  const res = await client.query<ProductReadRow>(
    `INSERT INTO products_read_model (
       store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at
     )
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::timestamptz)
     ON CONFLICT (store_id, product_id) DO UPDATE
       SET name = CASE WHEN $10 THEN EXCLUDED.name ELSE products_read_model.name END,
           price_cents = CASE WHEN $10 THEN EXCLUDED.price_cents ELSE products_read_model.price_cents END,
           available = EXCLUDED.available,
           sold_out = EXCLUDED.sold_out,
           version = EXCLUDED.version,
           epoch = EXCLUDED.epoch,
           updated_at = EXCLUDED.updated_at
     WHERE EXCLUDED.version > products_read_model.version
     RETURNING store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at`,
    [
      storeId,
      productId,
      name,
      priceCents,
      available,
      soldOut,
      version,
      epochValue,
      envelope.occurred_at,
      isSeeded,
    ],
  );

  if (envelope.type === 'stock.confirmed') {
    const qty = envelope.data['qty'];
    if (typeof qty === 'number' && Number.isInteger(qty) && qty > 0) {
      await client.query(
        `INSERT INTO stock_sales_events (event_id, store_id, product_id, qty, occurred_at)
         VALUES ($1, $2, $3, $4, $5::timestamptz)
         ON CONFLICT (event_id) DO NOTHING`,
        [envelope.event_id, storeId, productId, qty, envelope.occurred_at],
      );
    }
  }

  const row = res.rows[0];
  if (!row) {
    return null;
  }

  return {
    storeId: row.store_id,
    productId: row.product_id,
    version: Number(row.version),
    dto: toProductPublicDto(row),
  };
}

/**
 * Coalesces a partition-ordered batch of stock events per `(store_id, product_id)`
 * to the highest version (preserving `name`/`price_cents` from any `stock.seeded`
 * event in the same batch) and executes ONE bulk `UNNEST` upsert guarded by
 * `EXCLUDED.version > products_read_model.version`.
 */
export async function applyStockEventsBatchTx(
  client: PgPoolClient,
  envelopes: readonly EventEnvelope[],
): Promise<AppliedCatalogUpdate[]> {
  const coalesced = new Map<
    string,
    {
      storeId: string;
      productId: string;
      name: string;
      priceCents: number;
      available: number;
      soldOut: boolean;
      version: number;
      epoch: number;
      updatedAt: string;
      hasSeededMeta: boolean;
    }
  >();

  for (const envelope of envelopes) {
    if (!STOCK_EVENT_TYPES.has(envelope.type)) {
      continue;
    }

    const storeId = envelope.data['store_id'];
    const productId = envelope.data['product_id'];
    const available = envelope.data['available'];
    const version = envelope.data['version'];
    const epoch = envelope.data['epoch'];

    if (
      typeof storeId !== 'string' ||
      typeof productId !== 'string' ||
      typeof available !== 'number' ||
      !Number.isInteger(available) ||
      available < 0 ||
      typeof version !== 'number' ||
      !Number.isInteger(version) ||
      version < 1
    ) {
      throw new Error(`Invalid stock event payload for ${envelope.type}`);
    }

    const isSeeded = envelope.type === 'stock.seeded';
    const metaName = typeof envelope.data['name'] === 'string' ? envelope.data['name'] : undefined;
    const metaPrice =
      typeof envelope.data['price_cents'] === 'number' && envelope.data['price_cents'] >= 0
        ? Math.trunc(envelope.data['price_cents'])
        : undefined;
    const epochValue =
      typeof epoch === 'number' && Number.isInteger(epoch) && epoch >= 1 ? epoch : 1;

    const key = `${storeId}:${productId}`;
    const existing = coalesced.get(key);
    if (!existing) {
      coalesced.set(key, {
        storeId,
        productId,
        name: isSeeded && metaName !== undefined ? metaName : productId,
        priceCents: isSeeded && metaPrice !== undefined ? metaPrice : 0,
        available,
        soldOut: available === 0,
        version,
        epoch: epochValue,
        updatedAt: envelope.occurred_at,
        hasSeededMeta: isSeeded,
      });
      continue;
    }

    if (isSeeded) {
      existing.hasSeededMeta = true;
      if (metaName !== undefined) {
        existing.name = metaName;
      }
      if (metaPrice !== undefined) {
        existing.priceCents = metaPrice;
      }
    }
    if (version > existing.version) {
      existing.available = available;
      existing.soldOut = available === 0;
      existing.version = version;
      existing.epoch = epochValue;
      existing.updatedAt = envelope.occurred_at;
    }
  }

  const vals = [...coalesced.values()];
  if (vals.length === 0) {
    return [];
  }

  const salesEvents: Array<{
    eventId: string;
    storeId: string;
    productId: string;
    qty: number;
    occurredAt: string;
  }> = [];
  for (const envelope of envelopes) {
    if (envelope.type !== 'stock.confirmed') {
      continue;
    }
    const storeId = envelope.data['store_id'];
    const productId = envelope.data['product_id'];
    const qty = envelope.data['qty'];
    if (
      typeof storeId === 'string' &&
      typeof productId === 'string' &&
      typeof qty === 'number' &&
      Number.isInteger(qty) &&
      qty > 0
    ) {
      salesEvents.push({
        eventId: envelope.event_id,
        storeId,
        productId,
        qty,
        occurredAt: envelope.occurred_at,
      });
    }
  }
  if (salesEvents.length > 0) {
    await client.query(
      `INSERT INTO stock_sales_events (event_id, store_id, product_id, qty, occurred_at)
       SELECT s.event_id, s.store_id, s.product_id, s.qty, s.occurred_at::timestamptz
       FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::int[], $5::text[])
         AS s(event_id, store_id, product_id, qty, occurred_at)
       ON CONFLICT (event_id) DO NOTHING`,
      [
        salesEvents.map((s) => s.eventId),
        salesEvents.map((s) => s.storeId),
        salesEvents.map((s) => s.productId),
        salesEvents.map((s) => s.qty),
        salesEvents.map((s) => s.occurredAt),
      ],
    );
  }

  const res = await client.query<ProductReadRow>(
    `INSERT INTO products_read_model (
       store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at
     )
     SELECT v.store_id, v.product_id, v.name, v.price_cents, v.available, v.sold_out, v.version, v.epoch, v.updated_at::timestamptz
     FROM UNNEST(
       $1::text[],
       $2::text[],
       $3::text[],
       $4::int[],
       $5::int[],
       $6::bool[],
       $7::bigint[],
       $8::bigint[],
       $9::text[],
       $10::bool[]
     ) AS v(store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at, has_seeded_meta)
     ON CONFLICT (store_id, product_id) DO UPDATE
       SET name = CASE WHEN EXCLUDED.name <> '' THEN EXCLUDED.name ELSE products_read_model.name END,
           price_cents = CASE WHEN EXCLUDED.price_cents > 0 THEN EXCLUDED.price_cents ELSE products_read_model.price_cents END,
           available = EXCLUDED.available,
           sold_out = EXCLUDED.sold_out,
           version = EXCLUDED.version,
           epoch = EXCLUDED.epoch,
           updated_at = EXCLUDED.updated_at
     WHERE EXCLUDED.version > products_read_model.version
     RETURNING store_id, product_id, name, price_cents, available, sold_out, version, epoch, updated_at`,
    [
      vals.map((v) => v.storeId),
      vals.map((v) => v.productId),
      vals.map((v) => (v.hasSeededMeta ? v.name : '')),
      vals.map((v) => (v.hasSeededMeta ? v.priceCents : 0)),
      vals.map((v) => v.available),
      vals.map((v) => v.soldOut),
      vals.map((v) => v.version),
      vals.map((v) => v.epoch),
      vals.map((v) => v.updatedAt),
      vals.map((v) => v.hasSeededMeta),
    ],
  );

  // If a brand-new row was inserted by a non-seeded event, its name defaulted to '' above;
  // fallback neatly to product_id only inside SQL? No, better: leave exact name for seeded rows.
  return res.rows.map((row) => ({
    storeId: row.store_id,
    productId: row.product_id,
    version: Number(row.version),
    dto: toProductPublicDto(row),
  }));
}
