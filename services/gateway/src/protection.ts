import type { Redis } from 'ioredis';
import type { Logger } from 'pino';
import {
  REDIS_KEYS,
  TOKEN_BUCKET_LUA,
  WAITING_ROOM_ENTER_LUA,
} from '@blinkut/shared';

export interface ReserveProtectionConfig {
  redis: Redis;
  logger: Logger;
  userCapacity: number;
  userRefillPerSec: number;
  ipCapacity: number;
  ipRefillPerSec: number;
  waitingRoomCapacity: number;
  waitingRoomLeaseMs: number;
  waitingRoomQueueTtlMs?: number;
  waitingRoomQueueMemberTtlMs?: number;
}

export type WaitingRoomResult =
  | { admitted: true; activeCount: number; queueDepth: number }
  | { admitted: false; queuePosition: number; retryAfterSec: number; activeCount: number; queueDepth: number };

export class ReserveProtection {
  private readonly cfg: ReserveProtectionConfig;
  private readonly queueTtlMs: number;
  private readonly queueMemberTtlMs: number;
  private lastQueueDepth = 0;

  constructor(cfg: ReserveProtectionConfig) {
    this.cfg = cfg;
    this.queueTtlMs = cfg.waitingRoomQueueTtlMs ?? 60_000;
    this.queueMemberTtlMs = cfg.waitingRoomQueueMemberTtlMs ?? 15_000;
  }

  get queueDepth(): number {
    return this.lastQueueDepth;
  }

  async isSoldOut(storeId: string, productId: string): Promise<boolean> {
    try {
      const state = await this.cfg.redis.hget(REDIS_KEYS.soldOut(storeId, productId), 'state');
      return state === 'sold_out';
    } catch (err) {
      this.cfg.logger.warn(
        { store_id: storeId, product_id: productId, err: err instanceof Error ? err.message : String(err) },
        'gateway_sold_out_check_failed_open',
      );
      return false;
    }
  }

  async checkTokenBucket(
    key: string,
    capacity: number,
    refillPerSec: number,
  ): Promise<{ allowed: boolean; retryAfterSec: number }> {
    try {
      const res = (await this.cfg.redis.eval(
        TOKEN_BUCKET_LUA,
        1,
        key,
        String(capacity),
        String(refillPerSec),
        String(Date.now()),
        '1',
      )) as [number, number];
      return {
        allowed: Number(res[0]) === 1,
        retryAfterSec: Math.max(1, Number(res[1] ?? 1)),
      };
    } catch (err) {
      this.cfg.logger.warn(
        { err: err instanceof Error ? err.message : String(err) },
        'gateway_rate_limit_failed_open',
      );
      return { allowed: true, retryAfterSec: 0 };
    }
  }

  async checkRateLimits(
    userId: string,
    clientIp: string,
  ): Promise<{ allowed: true } | { allowed: false; scope: 'user' | 'ip'; retryAfterSec: number }> {
    const userRes = await this.checkTokenBucket(
      REDIS_KEYS.rateLimitUser(userId),
      this.cfg.userCapacity,
      this.cfg.userRefillPerSec,
    );
    if (!userRes.allowed) {
      return { allowed: false, scope: 'user', retryAfterSec: userRes.retryAfterSec };
    }

    const ipRes = await this.checkTokenBucket(
      REDIS_KEYS.rateLimitIp(clientIp),
      this.cfg.ipCapacity,
      this.cfg.ipRefillPerSec,
    );
    if (!ipRes.allowed) {
      return { allowed: false, scope: 'ip', retryAfterSec: ipRes.retryAfterSec };
    }

    return { allowed: true };
  }

  async enterWaitingRoom(
    storeId: string,
    productId: string,
    userId: string,
  ): Promise<WaitingRoomResult> {
    try {
      const res = (await this.cfg.redis.eval(
        WAITING_ROOM_ENTER_LUA,
        4,
        REDIS_KEYS.waitingRoomActive(storeId, productId),
        REDIS_KEYS.waitingRoomQueue(storeId, productId),
        REDIS_KEYS.waitingRoomSeq(storeId, productId),
        REDIS_KEYS.waitingRoomQueueSeen(storeId, productId),
        userId,
        String(this.cfg.waitingRoomCapacity),
        String(Date.now()),
        String(this.cfg.waitingRoomLeaseMs),
        String(this.queueTtlMs),
        String(this.queueMemberTtlMs),
      )) as [number, number, number, number];

      const admitted = Number(res[0]) === 1;
      const queuePosition = Number(res[1] ?? 1);
      const activeCount = Number(res[2] ?? 0);
      const queueDepth = Number(res[3] ?? 0);
      this.lastQueueDepth = queueDepth;

      if (admitted) {
        return { admitted: true, activeCount, queueDepth };
      }

      const retryAfterSec = Math.max(1, Math.min(5, Math.ceil(queuePosition / Math.max(1, this.cfg.waitingRoomCapacity))));
      return { admitted: false, queuePosition, retryAfterSec, activeCount, queueDepth };
    } catch (err) {
      this.cfg.logger.warn(
        { store_id: storeId, product_id: productId, err: err instanceof Error ? err.message : String(err) },
        'gateway_waiting_room_failed_open',
      );
      return { admitted: true, activeCount: 0, queueDepth: 0 };
    }
  }

  async leaveWaitingRoom(storeId: string, productId: string, userId: string): Promise<void> {
    try {
      await this.cfg.redis.zrem(REDIS_KEYS.waitingRoomActive(storeId, productId), userId);
    } catch {
      // Lease expiry cleans up automatically if Redis blips.
    }
  }
}
