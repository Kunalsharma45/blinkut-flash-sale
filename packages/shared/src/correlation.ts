import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

export const CORRELATION_ID_HEADER = 'x-correlation-id';

const SAFE_CORRELATION_ID_RE = /^[a-zA-Z0-9._:-]{1,128}$/;
const correlationStorage = new AsyncLocalStorage<string>();

export function resolveCorrelationId(raw: string | string[] | undefined): string {
  const candidate = Array.isArray(raw) ? raw[0] : raw;
  if (typeof candidate === 'string' && SAFE_CORRELATION_ID_RE.test(candidate)) {
    return candidate;
  }
  return randomUUID();
}

export function runWithCorrelationId<T>(correlationId: string, fn: () => T): T {
  return correlationStorage.run(correlationId, fn);
}

export function enterCorrelationId(correlationId: string): void {
  correlationStorage.enterWith(correlationId);
}

export function getCorrelationId(): string | undefined {
  return correlationStorage.getStore();
}
