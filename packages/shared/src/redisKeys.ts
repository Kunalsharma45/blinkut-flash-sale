export type SoldOutState = 'sold_out' | 'available';

export const REDIS_KEYS = {
  soldOut: (storeId: string, productId: string): string =>
    `blinkut:v1:soldout:${storeId}:${productId}`,
  catalogProduct: (storeId: string, productId: string): string =>
    `blinkut:v1:catalog:${storeId}:${productId}`,
  catalogStore: (storeId: string): string => `blinkut:v1:catalog_store:${storeId}`,
  rateLimitUser: (userId: string): string => `blinkut:v1:rl:user:${userId}`,
  rateLimitIp: (ip: string): string => `blinkut:v1:rl:ip:${ip}`,
  waitingRoom: (storeId: string, productId: string): string =>
    `blinkut:v1:wq:${storeId}:${productId}`,
} as const;

export const SOLD_OUT_TTL_MS = 1_000;
export const AVAILABLE_SENTINEL_TTL_MS = 60_000;

/**
 * Fix #4: Version-guarded sold-out state writer.
 * KEYS[1] = sold-out hash key ({ state: 'sold_out' | 'available', version: '<int>' })
 * ARGV[1] = incoming state ('sold_out' | 'available')
 * ARGV[2] = incoming stock version (integer)
 * ARGV[3] = TTL in milliseconds (1000ms for sold_out; e.g. 60000ms for available sentinel)
 *
 * Returns 1 if written, 0 if rejected as stale.
 */
export const SOLD_OUT_WRITE_LUA = `
local curVerRaw = redis.call('HGET', KEYS[1], 'version')
local curState = redis.call('HGET', KEYS[1], 'state')
local incomingState = ARGV[1]
local incomingVer = tonumber(ARGV[2])
local ttlMs = tonumber(ARGV[3])

if curVerRaw ~= false then
  local curVer = tonumber(curVerRaw)
  if incomingVer < curVer then
    return 0
  end
  if incomingVer == curVer and curState == 'available' and incomingState == 'sold_out' then
    return 0
  end
end

redis.call('HSET', KEYS[1], 'state', incomingState, 'version', tostring(incomingVer))
redis.call('PEXPIRE', KEYS[1], ttlMs)
return 1
`;

/**
 * Version-guarded catalog product cache writer.
 * KEYS[1] = catalog hash key ({ payload: '<json>', version: '<int>' })
 * ARGV[1] = incoming JSON payload
 * ARGV[2] = incoming stock version (integer)
 * ARGV[3] = TTL in milliseconds (with jitter supplied by caller)
 *
 * Returns 1 if written, 0 if existing cached version is strictly newer (or equal).
 */
export const CATALOG_CACHE_WRITE_LUA = `
local curVerRaw = redis.call('HGET', KEYS[1], 'version')
local incomingVer = tonumber(ARGV[2])
local ttlMs = tonumber(ARGV[3])

if curVerRaw ~= false then
  local curVer = tonumber(curVerRaw)
  if incomingVer <= curVer then
    return 0
  end
end

redis.call('HSET', KEYS[1], 'payload', ARGV[1], 'version', tostring(incomingVer))
redis.call('PEXPIRE', KEYS[1], ttlMs)
return 1
`;
