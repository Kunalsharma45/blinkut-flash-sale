export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export interface CircuitBreakerOptions {
  failureThreshold: number;
  openDurationMs: number;
  now?: () => number;
}

/**
 * Simple circuit breaker guarding checkout -> inventory `begin-payment` calls.
 * Trips only on transport/timeout/5xx failures, never on 4xx domain responses.
 */
export class CircuitBreaker {
  private readonly failureThreshold: number;
  private readonly openDurationMs: number;
  private readonly now: () => number;

  private state: CircuitState = 'CLOSED';
  private consecutiveFailures = 0;
  private openedAtMs = 0;
  private halfOpenProbeInFlight = false;

  constructor(options: CircuitBreakerOptions) {
    this.failureThreshold = options.failureThreshold;
    this.openDurationMs = options.openDurationMs;
    this.now = options.now ?? (() => Date.now());
  }

  getState(): CircuitState {
    if (this.state === 'OPEN' && this.now() - this.openedAtMs >= this.openDurationMs) {
      return 'HALF_OPEN';
    }
    return this.state;
  }

  tryAcquire(): boolean {
    const current = this.getState();
    if (current === 'CLOSED') {
      return true;
    }
    if (current === 'OPEN') {
      return false;
    }
    // HALF_OPEN: allow exactly one probe call at a time.
    if (this.halfOpenProbeInFlight) {
      return false;
    }
    this.state = 'HALF_OPEN';
    this.halfOpenProbeInFlight = true;
    return true;
  }

  recordSuccess(): void {
    this.consecutiveFailures = 0;
    this.state = 'CLOSED';
    this.halfOpenProbeInFlight = false;
  }

  recordFailure(): void {
    this.halfOpenProbeInFlight = false;
    if (this.state === 'HALF_OPEN') {
      this.state = 'OPEN';
      this.openedAtMs = this.now();
      return;
    }
    this.consecutiveFailures += 1;
    if (this.consecutiveFailures >= this.failureThreshold) {
      this.state = 'OPEN';
      this.openedAtMs = this.now();
    }
  }
}
