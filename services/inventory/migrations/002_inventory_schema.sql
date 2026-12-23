CREATE TABLE IF NOT EXISTS stock (
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  name TEXT NOT NULL DEFAULT '',
  price_cents INTEGER NOT NULL DEFAULT 0 CHECK (price_cents >= 0),
  total INTEGER NOT NULL CHECK (total >= 0),
  available INTEGER NOT NULL CHECK (available >= 0),
  held INTEGER NOT NULL CHECK (held >= 0),
  sold INTEGER NOT NULL CHECK (sold >= 0),
  version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
  epoch BIGINT NOT NULL DEFAULT 1 CHECK (epoch >= 1),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id),
  CHECK (available + held + sold = total)
);

CREATE TABLE IF NOT EXISTS reservations (
  id UUID PRIMARY KEY,
  user_id TEXT NOT NULL,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL CHECK (qty > 0),
  status TEXT NOT NULL CHECK (status IN ('HELD', 'PAYMENT_PENDING', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
  expires_at TIMESTAMPTZ NOT NULL,
  order_id UUID,
  epoch BIGINT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  FOREIGN KEY (store_id, product_id) REFERENCES stock (store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_reservations_expirable
  ON reservations (expires_at, id)
  WHERE status IN ('HELD', 'PAYMENT_PENDING');

CREATE INDEX IF NOT EXISTS idx_reservations_stock_epoch_status
  ON reservations (store_id, product_id, epoch, status);

CREATE INDEX IF NOT EXISTS idx_reservations_user
  ON reservations (user_id, created_at DESC);
