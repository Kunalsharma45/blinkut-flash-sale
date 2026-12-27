import { randomUUID } from 'node:crypto';
import { z } from 'zod';

export const TOPICS = {
  INVENTORY_EVENTS: 'inventory.events',
  INVENTORY_COMMANDS: 'inventory.commands',
  CHECKOUT_EVENTS: 'checkout.events',
  PAYMENT_COMMANDS: 'payment.commands',
  PAYMENT_EVENTS: 'payment.events',
} as const;

export type TopicName = (typeof TOPICS)[keyof typeof TOPICS];

export const ALL_TOPICS: readonly TopicName[] = [
  TOPICS.INVENTORY_EVENTS,
  TOPICS.INVENTORY_COMMANDS,
  TOPICS.CHECKOUT_EVENTS,
  TOPICS.PAYMENT_COMMANDS,
  TOPICS.PAYMENT_EVENTS,
];

export function dlqTopic(topic: string): string {
  return `${topic}.dlq`;
}

export const ALL_DLQ_TOPICS: readonly string[] = ALL_TOPICS.map(dlqTopic);

export const INVENTORY_EVENT_TYPES = [
  'stock.seeded',
  'stock.reserved',
  'stock.released',
  'stock.confirmed',
  'inventory.already_confirmed',
  'inventory.confirm_rejected',
] as const;

export type InventoryEventType = (typeof INVENTORY_EVENT_TYPES)[number];

export function buildPartitionKey(storeId: string, productId: string): string {
  return `${storeId}:${productId}`;
}

export const EventEnvelopeSchema = z.object({
  event_id: z.uuid(),
  type: z.string().min(1),
  schema_version: z.int().positive(),
  occurred_at: z.iso.datetime(),
  correlation_id: z.string().min(1).max(128),
  causation_id: z.string().min(1).max(128).nullable(),
  key: z.string().min(1),
  aggregate_version: z.int().nonnegative(),
  data: z.record(z.string(), z.unknown()),
});

export type EventEnvelope<TData extends Record<string, unknown> = Record<string, unknown>> = Omit<
  z.infer<typeof EventEnvelopeSchema>,
  'data'
> & {
  data: TData;
};

export interface CreateEventEnvelopeInput<TData extends Record<string, unknown>> {
  event_id?: string;
  type: string;
  schema_version?: number;
  occurred_at?: string;
  correlation_id: string;
  causation_id?: string | null;
  key: string;
  aggregate_version: number;
  data: TData;
}

export function createEventEnvelope<TData extends Record<string, unknown>>(
  input: CreateEventEnvelopeInput<TData>,
): EventEnvelope<TData> {
  const envelope = {
    event_id: input.event_id ?? randomUUID(),
    type: input.type,
    schema_version: input.schema_version ?? 1,
    occurred_at: input.occurred_at ?? new Date().toISOString(),
    correlation_id: input.correlation_id,
    causation_id: input.causation_id ?? null,
    key: input.key,
    aggregate_version: input.aggregate_version,
    data: input.data,
  };

  EventEnvelopeSchema.parse(envelope);
  return envelope;
}

export function parseEventEnvelope(raw: string): EventEnvelope {
  const decoded: unknown = JSON.parse(raw);
  return EventEnvelopeSchema.parse(decoded);
}
