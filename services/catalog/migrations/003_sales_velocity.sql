-- Confirmed sales ledger in catalog_db for sales velocity & restock suggestions.
-- Derived exclusively from inventory.events (stock.confirmed); never reads another service's DB.
-- Truncated alongside products_read_model and processed_events during offset-0 replay.
CREATE TABLE IF NOT EXISTS stock_sales_events (
  event_id UUID PRIMARY KEY,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL CHECK (qty > 0),
  occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_stock_sales_events_window
  ON stock_sales_events (occurred_at DESC, store_id, product_id);
