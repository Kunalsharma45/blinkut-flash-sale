import { createHmac, timingSafeEqual } from 'node:crypto';
import { z } from 'zod';

export type CanonicalWebhookType = 'payment.succeeded' | 'payment.failed';

export interface ParsedWebhookEvent {
  eventId: string;
  type: CanonicalWebhookType;
  orderId: string;
  paymentId: string | null;
  createdAt: string;
}

export interface VerifyWebhookSignatureInput {
  rawBody: Buffer;
  signatureHeader: string | string[] | undefined;
  secret: string;
  nowSeconds?: number;
  maxSkewSeconds?: number;
}

export interface VerifyWebhookSignatureResult {
  valid: boolean;
  reason?: 'missing_header' | 'invalid_format' | 'stale_timestamp' | 'signature_mismatch';
  timestamp?: number;
}

const DIGITS_RE = /^\d+$/;
const HEX64_RE = /^[0-9a-f]{64}$/i;

function parseSignatureHeader(header: string): { t: string; v1: string } | null {
  let t: string | null = null;
  let v1: string | null = null;

  for (const rawPart of header.split(',')) {
    const part = rawPart.trim();
    if (!part) {
      continue;
    }
    const eqIdx = part.indexOf('=');
    if (eqIdx <= 0) {
      continue;
    }
    const key = part.slice(0, eqIdx).trim();
    const val = part.slice(eqIdx + 1).trim();
    if (key === 't' && t === null) {
      t = val;
    } else if (key === 'v1' && v1 === null) {
      v1 = val;
    }
  }

  if (!t || !v1 || !DIGITS_RE.test(t) || !HEX64_RE.test(v1)) {
    return null;
  }

  return { t, v1 };
}

/**
 * Verifies `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
 * over the exact raw request bytes using constant-time comparison and replay-skew check.
 */
export function verifyWebhookSignature(
  input: VerifyWebhookSignatureInput,
): VerifyWebhookSignatureResult {
  if (!input.secret) {
    return { valid: false, reason: 'signature_mismatch' };
  }

  const rawHeader = Array.isArray(input.signatureHeader)
    ? input.signatureHeader[0]
    : input.signatureHeader;
  if (!rawHeader || rawHeader.trim().length === 0) {
    return { valid: false, reason: 'missing_header' };
  }

  const parsed = parseSignatureHeader(rawHeader);
  if (!parsed) {
    return { valid: false, reason: 'invalid_format' };
  }

  const timestamp = Number.parseInt(parsed.t, 10);
  const nowSec = input.nowSeconds ?? Math.floor(Date.now() / 1000);
  const maxSkew = input.maxSkewSeconds ?? 300;
  if (!Number.isSafeInteger(timestamp) || Math.abs(nowSec - timestamp) > maxSkew) {
    return { valid: false, reason: 'stale_timestamp', timestamp };
  }

  const prefix = Buffer.from(`${parsed.t}.`, 'utf8');
  const signedPayload = Buffer.concat([prefix, input.rawBody]);
  const expectedHex = createHmac('sha256', input.secret).update(signedPayload).digest('hex');

  const expectedBuf = Buffer.from(expectedHex, 'hex');
  const providedBuf = Buffer.from(parsed.v1, 'hex');
  if (expectedBuf.length !== providedBuf.length || !timingSafeEqual(expectedBuf, providedBuf)) {
    return { valid: false, reason: 'signature_mismatch', timestamp };
  }

  return { valid: true, timestamp };
}

function normalizeWebhookType(rawTypeOrStatus: string): CanonicalWebhookType | null {
  switch (rawTypeOrStatus.trim().toLowerCase()) {
    case 'payment.succeeded':
    case 'succeeded':
    case 'paid':
    case 'success':
      return 'payment.succeeded';
    case 'payment.failed':
    case 'failed':
    case 'failure':
      return 'payment.failed';
    default:
      return null;
  }
}

const RawWebhookSchema = z.object({
  event_id: z.string().min(1).max(256).optional(),
  type: z.string().min(1).optional(),
  status: z.string().min(1).optional(),
  order_id: z.uuid().optional(),
  payment_id: z.string().min(1).max(256).optional(),
  created_at: z.string().min(1).optional(),
  data: z
    .object({
      event_id: z.string().min(1).max(256).optional(),
      type: z.string().min(1).optional(),
      status: z.string().min(1).optional(),
      order_id: z.uuid().optional(),
      payment_id: z.string().min(1).max(256).optional(),
      created_at: z.string().min(1).optional(),
    })
    .optional(),
});

/**
 * Single webhook body adapter (SPEC section 6).
 * Parses canonical `{"event_id","type":"payment.succeeded|payment.failed","order_id","payment_id","created_at"}`
 * and tolerates alternate provider fields `status` and nested `data.order_id` etc.
 */
export function parseWebhookPayload(rawBody: Buffer): ParsedWebhookEvent {
  let decoded: unknown;
  try {
    decoded = JSON.parse(rawBody.toString('utf8'));
  } catch {
    throw new Error('webhook body is not valid JSON');
  }

  const parsed = RawWebhookSchema.safeParse(decoded);
  if (!parsed.success) {
    throw new Error('webhook payload failed schema validation');
  }

  const body = parsed.data;
  const eventId = body.event_id ?? body.data?.event_id;
  const orderId = body.order_id ?? body.data?.order_id;
  const rawType = body.type ?? body.status ?? body.data?.type ?? body.data?.status;
  const paymentId = body.payment_id ?? body.data?.payment_id ?? null;
  const createdAt = body.created_at ?? body.data?.created_at ?? new Date().toISOString();

  if (!eventId) {
    throw new Error('webhook payload missing event_id');
  }
  if (!orderId) {
    throw new Error('webhook payload missing order_id');
  }
  if (!rawType) {
    throw new Error('webhook payload missing type or status');
  }

  const type = normalizeWebhookType(rawType);
  if (!type) {
    throw new Error(`unsupported webhook event type: ${rawType}`);
  }

  return {
    eventId,
    type,
    orderId,
    paymentId,
    createdAt,
  };
}
