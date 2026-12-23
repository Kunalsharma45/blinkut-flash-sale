import type { PgPool } from '@blinkut/shared';

export interface InvariantViolation {
  store_id: string;
  product_id: string;
  issue: string;
}

export interface AuditReport {
  violations: InvariantViolation[];
  oversell_violations_total: number;
  checked_at: string;
}

/**
 * Checks stock table arithmetic invariants AND active-epoch reconciliation
 * between `stock` and `reservations`. Older epochs (superseded by eval/setup)
 * remain intact in `reservations` for audit history and are intentionally
 * excluded from the active-epoch sums (Fix #5).
 */
export async function runInvariantAudit(pool: PgPool): Promise<AuditReport> {
  const res = await pool.query<{
    store_id: string;
    product_id: string;
    issue: string;
  }>(`
    SELECT store_id, product_id, 'stock_arithmetic_invalid' AS issue
    FROM stock
    WHERE available < 0
       OR held < 0
       OR sold < 0
       OR (available + held + sold) <> total

    UNION ALL

    SELECT
      s.store_id,
      s.product_id,
      format(
        'reservation_mismatch: stock(held=%s,sold=%s) vs active_epoch_%s(held=%s,sold=%s)',
        s.held,
        s.sold,
        s.epoch,
        COALESCE(r.active_held, 0),
        COALESCE(r.active_sold, 0)
      ) AS issue
    FROM stock s
    LEFT JOIN (
      SELECT
        store_id,
        product_id,
        epoch,
        SUM(qty) FILTER (WHERE status IN ('HELD', 'PAYMENT_PENDING'))::bigint AS active_held,
        SUM(qty) FILTER (WHERE status = 'CONFIRMED')::bigint AS active_sold
      FROM reservations
      GROUP BY store_id, product_id, epoch
    ) r
      ON r.store_id = s.store_id
     AND r.product_id = s.product_id
     AND r.epoch = s.epoch
    WHERE s.held <> COALESCE(r.active_held, 0)
       OR s.sold <> COALESCE(r.active_sold, 0)
  `);

  return {
    violations: res.rows,
    oversell_violations_total: res.rows.length,
    checked_at: new Date().toISOString(),
  };
}
