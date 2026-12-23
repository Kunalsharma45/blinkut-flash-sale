import { describe, expect, it } from 'vitest';
import {
  ALL_DLQ_TOPICS,
  ALL_TOPICS,
  buildPartitionKey,
  createEventEnvelope,
  dlqTopic,
  parseEventEnvelope,
  TOPICS,
} from '../../src/events.js';

describe('events', () => {
  it('includes payment.events and corresponding DLQ topics', () => {
    expect(ALL_TOPICS).toContain(TOPICS.PAYMENT_EVENTS);
    expect(ALL_DLQ_TOPICS).toContain(dlqTopic(TOPICS.INVENTORY_EVENTS));
    expect(ALL_DLQ_TOPICS).toContain(dlqTopic(TOPICS.PAYMENT_EVENTS));
  });

  it('builds store_id:product_id partition keys', () => {
    expect(buildPartitionKey('store-001', 'prod-07')).toBe('store-001:prod-07');
  });

  it('creates and parses a valid event envelope', () => {
    const env = createEventEnvelope({
      type: 'stock.seeded',
      correlation_id: 'corr-1',
      causation_id: null,
      key: buildPartitionKey('s1', 'p1'),
      aggregate_version: 1,
      data: { store_id: 's1', product_id: 'p1', available: 100, held: 0, sold: 0, version: 1 },
    });

    expect(env.schema_version).toBe(1);
    expect(env.event_id).toMatch(/^[0-9a-f-]{36}$/);

    const roundTrip = parseEventEnvelope(JSON.stringify(env));
    expect(roundTrip).toEqual(env);
  });

  it('rejects envelopes missing required fields', () => {
    expect(() => parseEventEnvelope(JSON.stringify({ type: 'bad' }))).toThrow();
  });
});
