export type SoldOutState = 'sold_out' | 'available';

export const REDIS_KEYS = {
  soldOut: (storeId: string, productId: string): string =>
    `blinkut:v1:soldout:${storeId}:${productId}`,
  catalogProduct: (storeId: string, productId: string): string =>
    `blinkut:v1:catalog:${storeId}:${productId}`,
  catalogStore: (storeId: string): string => `blinkut:v1:catalog_store_json:${storeId}`,
  catalogStoreVersion: (storeId: string): string => `blinkut:v1:catalog_store_ver:${storeId}`,
  rateLimitUser: (userId: string): string => `blinkut:v1:rl:user:${userId}`,
  rateLimitIp: (ip: string): string => `blinkut:v1:rl:ip:${ip}`,
  waitingRoom: (storeId: string, productId: string): string =>
    `blinkut:v1:wq:${storeId}:${productId}`,
  waitingRoomActive: (storeId: string, productId: string): string =>
    `blinkut:v1:wq:${storeId}:${productId}:active`,
  waitingRoomQueue: (storeId: string, productId: string): string =>
    `blinkut:v1:wq:${storeId}:${productId}:queue`,
  waitingRoomQueueSeen: (storeId: string, productId: string): string =>
    `blinkut:v1:wq:${storeId}:${productId}:queue_seen`,
  waitingRoomSeq: (storeId: string, productId: string): string =>
    `blinkut:v1:wq:${storeId}:${productId}:seq`,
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

/**
 * Race-free store JSON cache setter.
 * KEYS[1] = catalog store JSON key
 * KEYS[2] = monotonic per-store invalidation version key
 * ARGV[1] = version string observed before querying Postgres ('0' if absent)
 * ARGV[2] = pre-serialized JSON response body
 * ARGV[3] = TTL in milliseconds
 *
 * Returns 1 if written, 0 if a stock event bumped the store version mid-query.
 */
export const CATALOG_STORE_CACHE_SET_LUA = `
local cur = redis.call('GET', KEYS[2])
if not cur then
  cur = '0'
end
if cur ~= ARGV[1] then
  return 0
end
redis.call('SET', KEYS[1], ARGV[2], 'PX', tonumber(ARGV[3]))
return 1
`;

/**
 * Atomic Redis token bucket rate limiter.
 * KEYS[1] = bucket hash ({ tokens: '<float>', ts: '<ms>' })
 * ARGV[1] = capacity (tokens)
 * ARGV[2] = refill rate (tokens per second)
 * ARGV[3] = current time (ms)
 * ARGV[4] = cost (tokens, typically 1)
 *
 * Returns { allowed (1|0), retryAfterSec (integer >= 1 if rejected, 0 if allowed) }.
 */
export const TOKEN_BUCKET_LUA = `
local capacity = tonumber(ARGV[1])
local refillPerSec = tonumber(ARGV[2])
local nowMs = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local tokensRaw = redis.call('HGET', KEYS[1], 'tokens')
local tsRaw = redis.call('HGET', KEYS[1], 'ts')
local tokens = capacity
local lastMs = nowMs

if tokensRaw ~= false and tsRaw ~= false then
  tokens = tonumber(tokensRaw)
  lastMs = tonumber(tsRaw)
  local elapsedSec = math.max(0, (nowMs - lastMs) / 1000.0)
  tokens = math.min(capacity, tokens + elapsedSec * refillPerSec)
end

local ttlMs = math.max(5000, math.ceil((capacity / math.max(0.001, refillPerSec)) * 2000))

if tokens >= cost then
  tokens = tokens - cost
  redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(nowMs))
  redis.call('PEXPIRE', KEYS[1], ttlMs)
  return {1, 0}
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(nowMs))
redis.call('PEXPIRE', KEYS[1], ttlMs)
local needed = cost - tokens
local retryAfter = math.max(1, math.ceil(needed / math.max(0.001, refillPerSec)))
return {0, retryAfter}
`;

/**
 * Atomic FIFO waiting room gate per (store_id, product_id).
 * No extra client header is needed: identity is the authenticated user_id.
 *
 * KEYS[1] = active leases zset (member=user_id, score=leaseExpiryMs)
 * KEYS[2] = waiting queue zset (member=user_id, score=seq)
 * KEYS[3] = sequence counter key
 * KEYS[4] = queue heartbeat zset (member=user_id, score=expiresAtMs)
 * ARGV[1] = user_id
 * ARGV[2] = capacity (max concurrent active users)
 * ARGV[3] = nowMs
 * ARGV[4] = leaseMs
 * ARGV[5] = queueTtlMs
 * ARGV[6] = queueMemberTtlMs (ghost users who stop retrying are pruned)
 *
 * Returns { admitted (1|0), queuePosition (0 if admitted, 1-based if queued), activeCount, queueDepth }.
 */
export const WAITING_ROOM_ENTER_LUA = `
local userId = ARGV[1]
local capacity = tonumber(ARGV[2])
local nowMs = tonumber(ARGV[3])
local leaseMs = tonumber(ARGV[4])
local queueTtlMs = tonumber(ARGV[5])
local memberTtlMs = tonumber(ARGV[6]) or 15000

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', nowMs)

local expired = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', nowMs, 'LIMIT', 0, 500)
if #expired > 0 then
  for i = 1, #expired do
    redis.call('ZREM', KEYS[2], expired[i])
    redis.call('ZREM', KEYS[4], expired[i])
  end
end

local activeScore = redis.call('ZSCORE', KEYS[1], userId)
local activeCount = redis.call('ZCARD', KEYS[1])
local queueLen = redis.call('ZCARD', KEYS[2])

if activeScore ~= false then
  redis.call('ZADD', KEYS[1], nowMs + leaseMs, userId)
  redis.call('PEXPIRE', KEYS[1], math.max(queueTtlMs, leaseMs * 2))
  return {1, 0, activeCount, queueLen}
end

local availableSlots = capacity - activeCount
if availableSlots > 0 then
  if queueLen == 0 then
    redis.call('ZADD', KEYS[1], nowMs + leaseMs, userId)
    redis.call('PEXPIRE', KEYS[1], math.max(queueTtlMs, leaseMs * 2))
    return {1, 0, activeCount + 1, 0}
  end
  local rank = redis.call('ZRANK', KEYS[2], userId)
  if rank ~= false and rank < availableSlots then
    redis.call('ZREM', KEYS[2], userId)
    redis.call('ZREM', KEYS[4], userId)
    redis.call('ZADD', KEYS[1], nowMs + leaseMs, userId)
    redis.call('PEXPIRE', KEYS[1], math.max(queueTtlMs, leaseMs * 2))
    return {1, 0, activeCount + 1, math.max(0, queueLen - 1)}
  end
end

local existingScore = redis.call('ZSCORE', KEYS[2], userId)
if existingScore == false then
  local seq = redis.call('INCR', KEYS[3])
  redis.call('PEXPIRE', KEYS[3], queueTtlMs)
  redis.call('ZADD', KEYS[2], seq, userId)
end
redis.call('ZADD', KEYS[4], nowMs + memberTtlMs, userId)
redis.call('PEXPIRE', KEYS[2], queueTtlMs)
redis.call('PEXPIRE', KEYS[4], math.max(queueTtlMs, memberTtlMs * 2))

local pos = redis.call('ZRANK', KEYS[2], userId)
local finalQueueLen = redis.call('ZCARD', KEYS[2])
return {0, (pos or 0) + 1, activeCount, finalQueueLen}
`;
