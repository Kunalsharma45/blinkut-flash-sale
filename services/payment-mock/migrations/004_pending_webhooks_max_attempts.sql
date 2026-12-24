-- Give pending webhooks a ~26s retry window (200ms..5s exponential backoff)
-- so transient checkout restarts or Kafka consumer rebalances do not permanently
-- fail paid webhook deliveries after only ~3s.
ALTER TABLE pending_webhooks
  ALTER COLUMN max_attempts SET DEFAULT 10;
