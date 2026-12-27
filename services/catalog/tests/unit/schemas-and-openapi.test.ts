import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { Ajv2020 } from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';
import { describe, expect, it } from 'vitest';
import { parse as parseYaml } from 'yaml';
import { createEventEnvelope } from '@blinkut/shared';
import { createGatewayApp } from '../../../gateway/src/app.js';

const ROOT = resolve(import.meta.dirname, '../../../..');
const EVENTS_DIR = resolve(ROOT, 'docs/events');
const OPENAPI_PATH = resolve(ROOT, 'docs/openapi.yaml');

const SAMPLE_EVENTS: ReadonlyArray<{ type: string; data: Record<string, unknown> }> = [
  {
    type: 'stock.seeded',
    data: {
      store_id: 'store-001',
      product_id: 'prod-01',
      name: 'Dry Fruit Hamper',
      price_cents: 79900,
      available: 5,
      held: 0,
      sold: 0,
      total: 5,
      version: 1,
      epoch: 1,
    },
  },
  {
    type: 'stock.reserved',
    data: {
      store_id: 'store-001',
      product_id: 'prod-01',
      available: 4,
      held: 1,
      sold: 0,
      total: 5,
      version: 2,
      epoch: 1,
      reservation_id: randomUUID(),
      qty: 1,
    },
  },
  {
    type: 'stock.released',
    data: {
      store_id: 'store-001',
      product_id: 'prod-01',
      available: 5,
      held: 0,
      sold: 0,
      total: 5,
      version: 3,
      epoch: 1,
      reservation_id: randomUUID(),
      order_id: null,
      qty: 1,
      reason: 'expired',
    },
  },
  {
    type: 'stock.confirmed',
    data: {
      store_id: 'store-001',
      product_id: 'prod-01',
      available: 4,
      held: 0,
      sold: 1,
      total: 5,
      version: 4,
      epoch: 1,
      reservation_id: randomUUID(),
      order_id: randomUUID(),
      qty: 1,
    },
  },
  {
    type: 'inventory.confirm_rejected',
    data: {
      store_id: 'store-001',
      product_id: 'prod-01',
      reservation_id: randomUUID(),
      order_id: randomUUID(),
      reason: 'stale_epoch',
    },
  },
  {
    type: 'inventory.already_confirmed',
    data: {
      store_id: 'store-001',
      product_id: 'prod-01',
      reservation_id: randomUUID(),
      order_id: randomUUID(),
    },
  },
  {
    type: 'inventory.confirm.requested',
    data: {
      order_id: randomUUID(),
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
    },
  },
  {
    type: 'inventory.release.requested',
    data: {
      order_id: randomUUID(),
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      reason: 'payment_timeout',
    },
  },
  {
    type: 'order.created',
    data: {
      order_id: randomUUID(),
      user_id: 'u-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      status: 'PENDING_PAYMENT',
    },
  },
  {
    type: 'order.paid',
    data: {
      order_id: randomUUID(),
      user_id: 'u-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      payment_id: 'pay-1',
      webhook_event_id: 'evt-1',
    },
  },
  {
    type: 'order.confirmed',
    data: {
      order_id: randomUUID(),
      user_id: 'u-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      payment_id: 'pay-1',
    },
  },
  {
    type: 'order.cancelled',
    data: {
      order_id: randomUUID(),
      user_id: 'u-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      reason: 'payment_timeout',
    },
  },
  {
    type: 'order.refunded',
    data: {
      order_id: randomUUID(),
      user_id: 'u-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      payment_id: 'pay-1',
      refund_id: 'ref-1',
    },
  },
  {
    type: 'payment.requested',
    data: {
      order_id: randomUUID(),
      user_id: 'u-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
    },
  },
  {
    type: 'payment.void.requested',
    data: {
      order_id: randomUUID(),
      user_id: 'u-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      reason: 'payment_timeout',
    },
  },
  {
    type: 'refund.requested',
    data: {
      order_id: randomUUID(),
      payment_id: 'pay-1',
      reservation_id: randomUUID(),
      store_id: 'store-001',
      product_id: 'prod-01',
      qty: 1,
      reason: 'late_payment_succeeded',
    },
  },
  {
    type: 'payment.refunded',
    data: {
      order_id: randomUUID(),
      refund_id: 'ref-1',
      payment_id: 'pay-1',
      store_id: 'store-001',
      product_id: 'prod-01',
      reason: 'late_payment_succeeded',
    },
  },
];

describe('Phase 4 Event JSON Schemas & OpenAPI', () => {
  it('validates all 17 event envelopes (including inventory.already_confirmed and payment.void.requested) against docs/events/*.schema.json', () => {
    const ajv = new Ajv2020({ strict: true, allErrors: true });
    addFormats(ajv);

    const envelopeSchema = JSON.parse(
      readFileSync(resolve(EVENTS_DIR, 'envelope.schema.json'), 'utf8'),
    ) as Record<string, unknown>;
    ajv.addSchema(envelopeSchema);

    for (const sample of SAMPLE_EVENTS) {
      const schema = JSON.parse(
        readFileSync(resolve(EVENTS_DIR, `${sample.type}.schema.json`), 'utf8'),
      ) as Record<string, unknown>;
      const validate = ajv.compile(schema);

      const env = createEventEnvelope({
        type: sample.type,
        correlation_id: 'corr-schema-test',
        causation_id: null,
        key: 'store-001:prod-01',
        aggregate_version: 1,
        data: sample.data,
      });

      const ok = validate(env);
      expect(ok, `${sample.type}: ${JSON.stringify(validate.errors)}`).toBe(true);

      // Missing data field should fail validation
      const invalid = { ...env, data: {} };
      expect(validate(invalid), `${sample.type} should reject empty data`).toBe(false);
    }
  });

  it('serves docs/openapi.yaml and HTML docs viewer at /docs via gateway', async () => {
    const raw = readFileSync(OPENAPI_PATH, 'utf8');
    const doc = parseYaml(raw) as { openapi: string; paths: Record<string, unknown> };
    expect(doc.openapi).toMatch(/^3\.1/);
    expect(doc.paths['/api/stores/{storeId}/products']).toBeDefined();
    expect(doc.paths['/api/cart/reserve']).toBeDefined();
    expect(doc.paths['/api/checkout']).toBeDefined();
    expect(doc.paths['/api/orders/{id}']).toBeDefined();
    expect(doc.paths['/api/payments/webhook']).toBeDefined();
    expect(doc.paths['/api/eval/setup']).toBeDefined();

    const gateway = await createGatewayApp({
      port: 0,
      host: '127.0.0.1',
      logLevel: 'silent',
      jwtSecret: 'docs-test-jwt-secret-at-least-32-chars',
      internalServiceToken: 'docs-test-service-token-at-least-32-ch',
      enableEval: false,
      inventoryUrls: ['http://127.0.0.1:1'],
      openApiPath: OPENAPI_PATH,
    });
    const url = await gateway.listen({ port: 0, host: '127.0.0.1' });

    try {
      const yamlRes = await fetch(`${url}/openapi.yaml`);
      expect(yamlRes.status).toBe(200);
      expect(yamlRes.headers.get('content-type')).toContain('yaml');
      expect(await yamlRes.text()).toContain('/api/stores/{storeId}/products');

      const docsRes = await fetch(`${url}/docs`);
      expect(docsRes.status).toBe(200);
      expect(docsRes.headers.get('content-type')).toContain('text/html');
      const html = await docsRes.text();
      expect(html).toContain('/openapi.yaml');
    } finally {
      await gateway.close();
    }
  });
});
