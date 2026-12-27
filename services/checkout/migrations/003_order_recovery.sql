-- Recovery scheduling columns for PAID and REFUND_PENDING orders whose
-- downstream command or event was lost.
ALTER TABLE orders
  ADD COLUMN IF NOT EXISTS recovery_attempts INTEGER NOT NULL DEFAULT 0 CHECK (recovery_attempts >= 0),
  ADD COLUMN IF NOT EXISTS next_recovery_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_orders_recoverable
  ON orders (COALESCE(next_recovery_at, updated_at), id)
  WHERE status IN ('PAID', 'REFUND_PENDING') AND recovery_attempts < 8;
