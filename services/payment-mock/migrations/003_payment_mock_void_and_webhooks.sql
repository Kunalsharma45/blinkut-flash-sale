ALTER TABLE charges
  DROP CONSTRAINT IF EXISTS charges_status_check;

ALTER TABLE charges
  ADD CONSTRAINT charges_status_check
  CHECK (status IN ('SUCCEEDED', 'FAILED', 'PENDING', 'VOIDED'));

CREATE TABLE IF NOT EXISTS pending_webhooks (
  id BIGSERIAL PRIMARY KEY,
  order_id UUID NOT NULL REFERENCES charges (order_id),
  event_id TEXT NOT NULL,
  payload JSONB NOT NULL,
  correlation_id TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_attempt_at TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DELIVERED', 'FAILED')),
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  delivered_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_pending_webhooks_due
  ON pending_webhooks (next_attempt_at, id)
  WHERE status = 'PENDING';
