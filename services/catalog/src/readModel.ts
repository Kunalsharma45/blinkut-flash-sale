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
