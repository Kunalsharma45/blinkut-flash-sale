CREATE TABLE IF NOT EXISTS charges (
  order_id UUID PRIMARY KEY,
  payment_id TEXT NOT NULL UNIQUE,
  user_id TEXT NOT NULL,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL CHECK (qty > 0),
  status TEXT NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED', 'PENDING')),
  outcome_event_id TEXT NOT NULL,
  correlation_id TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS refunds (
  order_id UUID PRIMARY KEY,
  refund_id TEXT NOT NULL UNIQUE,
  payment_id TEXT,
  correlation_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
