import { createHash } from 'node:crypto';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function uuidToBytes(uuid: string): Uint8Array {
  if (!UUID_RE.test(uuid)) {
    throw new Error(`Invalid UUID namespace: ${uuid}`);
  }
  const hex = uuid.replaceAll('-', '');
  return Buffer.from(hex, 'hex');
}

function bytesToUuid(bytes: Uint8Array): string {
  const hex = Buffer.from(bytes.subarray(0, 16)).toString('hex');
  return [
    hex.slice(0, 8),
    hex.slice(8, 12),
    hex.slice(12, 16),
    hex.slice(16, 20),
    hex.slice(20, 32),
  ].join('-');
}

/**
 * Deterministic RFC 9562 UUIDv5 (SHA-1) without external dependencies.
 */
export function uuidv5(name: string, namespace: string): string {
  const nsBytes = uuidToBytes(namespace);
  const nameBytes = Buffer.from(name, 'utf8');
  const hash = createHash('sha1').update(nsBytes).update(nameBytes).digest();

  // Set version 5 (0101xxxx) in byte 6
  hash[6] = ((hash[6] ?? 0) & 0x0f) | 0x50;
  // Set RFC variant (10xxxxxx) in byte 8
  hash[8] = ((hash[8] ?? 0) & 0x3f) | 0x80;

  return bytesToUuid(hash);
}
