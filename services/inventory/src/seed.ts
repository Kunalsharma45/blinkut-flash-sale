import { randomUUID } from 'node:crypto';
import {
  TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  withTransaction,
  type PgPool,
} from '@blinkut/shared';

export const SEED_STORE_COUNT = 500;
export const SEED_PRODUCT_COUNT = 20;
export const SEED_UNITS_PER_PAIR = 5; // 500 * 20 * 5 = 50,000 exact total units

const HOT_PRODUCTS: ReadonlyArray<{ product_id: string; name: string; price_cents: number }> = [
  { product_id: 'prod-01', name: 'Festival Dry Fruit Hamper', price_cents: 79900 },
  { product_id: 'prod-02', name: 'Artisan Kaju Katli 500g', price_cents: 49900 },
  { product_id: 'prod-03', name: 'LED Fairy String Lights 10m', price_cents: 24900 },
  { product_id: 'prod-04', name: 'Brass Diya Gift Set (12pc)', price_cents: 34900 },
  { product_id: 'prod-05', name: 'Sparkling Berry Cooler 6-Pack', price_cents: 29900 },
  { product_id: 'prod-06', name: 'Belgian Chocolate Truffle Box', price_cents: 59900 },
  { product_id: 'prod-07', name: 'Aromatic Sandalwood Candles', price_cents: 27900 },
  { product_id: 'prod-08', name: 'Premium Roasted Almonds 400g', price_cents: 44900 },
  { product_id: 'prod-09', name: 'Instant Party Snack Combo', price_cents: 19900 },
  { product_id: 'prod-10', name: 'Saffron Rose Sherbet 750ml', price_cents: 22900 },
  { product_id: 'prod-11', name: 'Designer Rangoli Stencil Kit', price_cents: 15900 },
  { product_id: 'prod-12', name: 'Cashew Pistachio Soan Papdi', price_cents: 31900 },
  { product_id: 'prod-13', name: 'Festive Toran Door Hanging', price_cents: 25900 },
  { product_id: 'prod-14', name: 'Wireless Mini Bluetooth Speaker', price_cents: 129900 },
  { product_id: 'prod-15', name: 'Cold Brew Coffee Cans (4-Pack)', price_cents: 35900 },
  { product_id: 'prod-16', name: 'Gourmet Cheese & Cracker Board', price_cents: 54900 },
  { product_id: 'prod-17', name: 'Eco Bamboo Serving Platter', price_cents: 39900 },
  { product_id: 'prod-18', name: 'Classic Masala Chai Gift Tin', price_cents: 32900 },
  { product_id: 'prod-19', name: 'Silk Gift Wrapping Roll Set', price_cents: 14900 },
  { product_id: 'prod-20', name: 'Assorted Mithai Celebration Box', price_cents: 69900 },
];

export interface SeedResult {
  stores: number;
  products: number;
  rowsInsertedOrReset: number;
  totalUnits: number;
  availableUnits: number;
}

/**
 * Seeds exactly 500 dark stores x 20 hot products x 5 units = 50,000 total units.
 * Idempotent when `reset` is false (inserts only missing rows and emits `stock.seeded`
 * outbox events for newly created rows).
 */
export async function seedCatalogStock(
  pool: PgPool,
  options: { reset?: boolean } = {},
): Promise<SeedResult> {
  const reset = options.reset ?? false;
  const correlationId = `seed-${randomUUID()}`;
  const stores = Array.from({ length: SEED_STORE_COUNT }, (_, i) => `store-${String(i + 1).padStart(3, '0')}`);

  const pairs: Array<{
    store_id: string;
    product_id: string;
    name: string;
    price_cents: number;
    qty: number;
  }> = [];

  for (const storeId of stores) {
    for (const product of HOT_PRODUCTS) {
      pairs.push({
        store_id: storeId,
        product_id: product.product_id,
        name: product.name,
        price_cents: product.price_cents,
        qty: SEED_UNITS_PER_PAIR,
      });
    }
  }

  let rowsAffected = 0;
  const CHUNK_SIZE = 500;

  for (let offset = 0; offset < pairs.length; offset += CHUNK_SIZE) {
    const chunk = pairs.slice(offset, offset + CHUNK_SIZE);
    const storeIds = chunk.map((r) => r.store_id);
    const productIds = chunk.map((r) => r.product_id);
    const names = chunk.map((r) => r.name);
    const prices = chunk.map((r) => r.price_cents);
    const qtys = chunk.map((r) => r.qty);

    rowsAffected += await withTransaction(pool, async (client) => {
      if (reset) {
        // Fix #1 lock order: lock active reservations first in deterministic order.
        await client.query(
          `WITH target AS (
             SELECT r.id
             FROM reservations r
             JOIN UNNEST($1::text[], $2::text[]) AS p(store_id, product_id)
               ON r.store_id = p.store_id AND r.product_id = p.product_id
             WHERE r.status IN ('HELD', 'PAYMENT_PENDING')
             ORDER BY r.id
             FOR UPDATE
           )
           UPDATE reservations r
           SET status = 'EXPIRED', updated_at = now()
           FROM target
           WHERE r.id = target.id`,
          [storeIds, productIds],
        );
      }

      const upsertSql = reset
        ? `INSERT INTO stock (store_id, product_id, name, price_cents, total, available, held, sold, version, epoch)
           SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::int[], $5::int[], $5::int[], $6::int[], $6::int[], $7::bigint[], $7::bigint[])
           ON CONFLICT (store_id, product_id) DO UPDATE
             SET name = EXCLUDED.name,
                 price_cents = EXCLUDED.price_cents,
                 total = EXCLUDED.total,
                 available = EXCLUDED.available,
                 held = 0,
                 sold = 0,
                 version = stock.version + 1,
                 epoch = stock.epoch + 1,
                 updated_at = now()
           RETURNING store_id, product_id, name, price_cents, total, available, held, sold, version, epoch`
        : `INSERT INTO stock (store_id, product_id, name, price_cents, total, available, held, sold, version, epoch)
           SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::int[], $5::int[], $5::int[], $6::int[], $6::int[], $7::bigint[], $7::bigint[])
           ON CONFLICT (store_id, product_id) DO NOTHING
           RETURNING store_id, product_id, name, price_cents, total, available, held, sold, version, epoch`;

      const zeros = chunk.map(() => 0);
      const ones = chunk.map(() => 1);
      const res = await client.query<{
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
      }>(upsertSql, [storeIds, productIds, names, prices, qtys, zeros, ones]);

      if (res.rows.length > 0) {
        const eventIds: string[] = [];
        const topics: string[] = [];
        const keys: string[] = [];
        const types: string[] = [];
        const payloads: string[] = [];
        const corrIds: string[] = [];

        for (const row of res.rows) {
          const version = Number(row.version);
          const env = createEventEnvelope({
            type: 'stock.seeded',
            correlation_id: correlationId,
            causation_id: null,
            key: buildPartitionKey(row.store_id, row.product_id),
            aggregate_version: version,
            data: {
              store_id: row.store_id,
              product_id: row.product_id,
              name: row.name,
              price_cents: row.price_cents,
              available: row.available,
              held: row.held,
              sold: row.sold,
              total: row.total,
              version,
              epoch: Number(row.epoch),
            },
          });
          eventIds.push(env.event_id);
          topics.push(TOPICS.INVENTORY_EVENTS);
          keys.push(env.key);
          types.push(env.type);
          payloads.push(JSON.stringify(env));
          corrIds.push(env.correlation_id);
        }

        await client.query(
          `INSERT INTO outbox (event_id, topic, key, event_type, payload, correlation_id)
           SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[], $5::jsonb[], $6::text[])`,
          [eventIds, topics, keys, types, payloads, corrIds],
        );
      }

      return res.rows.length;
    });
  }

  const totals = await pool.query<{
    stores: string;
    products: string;
    total_units: string;
    available_units: string;
  }>(
    `SELECT
       COUNT(DISTINCT store_id)::text AS stores,
       COUNT(DISTINCT product_id)::text AS products,
       COALESCE(SUM(total), 0)::text AS total_units,
       COALESCE(SUM(available), 0)::text AS available_units
     FROM stock
     WHERE store_id LIKE 'store-%' AND product_id LIKE 'prod-%'`,
  );

  const row = totals.rows[0];
  return {
    stores: Number(row?.stores ?? 0),
    products: Number(row?.products ?? 0),
    rowsInsertedOrReset: rowsAffected,
    totalUnits: Number(row?.total_units ?? 0),
    availableUnits: Number(row?.available_units ?? 0),
  };
}
