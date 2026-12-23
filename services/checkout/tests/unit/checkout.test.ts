import { createHmac, randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { CircuitBreaker } from '../../src/circuitBreaker.js';
import { parseWebhookPayload, verifyWebhookSignature } from '../../src/webhookAdapter.js';

function sign(raw: string, secret: string, ts: number): string {
  const mac = createHmac('sha256', secret).update(`${ts}.${raw}`).digest('hex');
  return `t=${ts},v1=${mac}`;
}

describe('webhookAdapter', () => {
  const secret = 'unit-test-webhook-secret-value-12345';
  const orderId = randomUUID();
  const canonical = JSON.stringify({
    event_id: 'evt-1',
    type: 'payment.succeeded',
    order_id: orderId,
    payment_id: 'pay-1',
    created_at: '2026-12-23T12:00:00.000Z',
  });

  it('accepts valid HMAC over exact raw bytes within skew window', () => {
    const now = 1_700_000_000;
    const res = verifyWebhookSignature({
      rawBody: Buffer.from(canonical, 'utf8'),
      signatureHeader: sign(canonical, secret, now - 30),
      secret,
      nowSeconds: now,
      maxSkewSeconds: 300,
    });
    expect(res).toEqual({ valid: true, timestamp: now - 30 });
  });

  it('rejects missing header, wrong secret, tampered raw bytes, and stale timestamp', () => {
    const now = 1_700_000_000;
    expect(
      verifyWebhookSignature({
        rawBody: Buffer.from(canonical),
        signatureHeader: undefined,
        secret,
        nowSeconds: now,
      }).reason,
    ).toBe('missing_header');

    expect(
      verifyWebhookSignature({
        rawBody: Buffer.from(canonical),
        signatureHeader: sign(canonical, 'wrong-secret', now),
        secret,
        nowSeconds: now,
      }).reason,
    ).toBe('signature_mismatch');

    expect(
      verifyWebhookSignature({
        rawBody: Buffer.from(`${canonical}\n`),
        signatureHeader: sign(canonical, secret, now),
        secret,
        nowSeconds: now,
      }).reason,
    ).toBe('signature_mismatch');

    expect(
      verifyWebhookSignature({
        rawBody: Buffer.from(canonical),
        signatureHeader: sign(canonical, secret, now - 301),
        secret,
        nowSeconds: now,
        maxSkewSeconds: 300,
      }).reason,
    ).toBe('stale_timestamp');

    expect(
      verifyWebhookSignature({
        rawBody: Buffer.from(canonical),
        signatureHeader: sign(canonical, secret, now + 301),
        secret,
        nowSeconds: now,
        maxSkewSeconds: 300,
      }).reason,
    ).toBe('stale_timestamp');
  });

  it('parses canonical and alternate status/data.order_id shapes', () => {
    const parsedCanonical = parseWebhookPayload(Buffer.from(canonical));
    expect(parsedCanonical.type).toBe('payment.succeeded');
    expect(parsedCanonical.orderId).toBe(orderId);
    expect(parsedCanonical.paymentId).toBe('pay-1');

    const alt = JSON.stringify({
      event_id: 'evt-2',
      status: 'paid',
      data: { order_id: orderId, payment_id: 'pay-2' },
    });
    const parsedAlt = parseWebhookPayload(Buffer.from(alt));
    expect(parsedAlt.type).toBe('payment.succeeded');
    expect(parsedAlt.orderId).toBe(orderId);
    expect(parsedAlt.paymentId).toBe('pay-2');

    const failedAlt = JSON.stringify({
      event_id: 'evt-3',
      status: 'failed',
      data: { order_id: orderId },
    });
    expect(parseWebhookPayload(Buffer.from(failedAlt)).type).toBe('payment.failed');
  });

  it('throws on unsupported types or missing required identifiers', () => {
    expect(() =>
      parseWebhookPayload(
        Buffer.from(JSON.stringify({ event_id: 'e1', type: 'payment.pending', order_id: orderId })),
      ),
    ).toThrow(/unsupported webhook event type/);
    expect(() =>
      parseWebhookPayload(Buffer.from(JSON.stringify({ type: 'payment.succeeded', order_id: orderId }))),
    ).toThrow(/event_id/);
    expect(() => parseWebhookPayload(Buffer.from('{not-json'))).toThrow(/JSON/);
  });
});

describe('CircuitBreaker', () => {
  it('opens after threshold, blocks during cooldown, allows single half-open probe, and closes on success', () => {
    let clock = 1_000;
    const breaker = new CircuitBreaker({
      failureThreshold: 3,
      openDurationMs: 5_000,
      now: () => clock,
    });

    expect(breaker.getState()).toBe('CLOSED');
    expect(breaker.tryAcquire()).toBe(true);
    breaker.recordFailure();
    expect(breaker.tryAcquire()).toBe(true);
    breaker.recordFailure();
    expect(breaker.getState()).toBe('CLOSED');
    expect(breaker.tryAcquire()).toBe(true);
    breaker.recordFailure();

    expect(breaker.getState()).toBe('OPEN');
    expect(breaker.tryAcquire()).toBe(false);

    clock += 5_000;
    expect(breaker.getState()).toBe('HALF_OPEN');
    expect(breaker.tryAcquire()).toBe(true);
    expect(breaker.tryAcquire()).toBe(false);

    breaker.recordFailure();
    expect(breaker.getState()).toBe('OPEN');

    clock += 5_000;
    expect(breaker.tryAcquire()).toBe(true);
    breaker.recordSuccess();
    expect(breaker.getState()).toBe('CLOSED');
    expect(breaker.tryAcquire()).toBe(true);
  });
});
