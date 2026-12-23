import { describe, expect, it } from 'vitest';
import { uuidv5 } from '../../src/uuid.js';

describe('uuidv5', () => {
  const DNS_NAMESPACE = '6ba7b810-9dad-11d1-80b4-00c04fd430c8';

  it('matches known RFC 9562 DNS test vector', () => {
    expect(uuidv5('www.example.com', DNS_NAMESPACE)).toBe(
      '2ed6657d-e927-568b-95e1-2665a8aea6a2',
    );
  });

  it('is deterministic and produces distinct IDs for different inputs', () => {
    const a1 = uuidv5('res-1', DNS_NAMESPACE);
    const a2 = uuidv5('res-1', DNS_NAMESPACE);
    const b = uuidv5('res-2', DNS_NAMESPACE);
    expect(a1).toBe(a2);
    expect(a1).not.toBe(b);
  });

  it('rejects invalid namespace UUIDs', () => {
    expect(() => uuidv5('res-1', 'not-a-uuid')).toThrow(/Invalid UUID namespace/);
  });
});
