CREATE TABLE IF NOT EXISTS products_read_model (
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  name TEXT NOT NULL DEFAULT '',
  price_cents INTEGER NOT NULL DEFAULT 0 CHECK (price_cents >= 0),
  available INTEGER NOT NULL CHECK (available >= 0),
  sold_out BOOLEAN NOT NULL,
  version BIGINT NOT NULL CHECK (version >= 1),
  epoch BIGINT NOT NULL DEFAULT 1 CHECK (epoch >= 1),
  updated_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_products_read_model_store
  ON products_read_model (store_id, product_id);
