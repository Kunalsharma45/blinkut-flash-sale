export type ReserveOutcome =
  | 'ok'
  | 'sold_out'
  | 'insufficient'
  | 'not_found'
  | 'shed_429'
  | 'invalid'
  | 'error';

export type ShedCause =
  | 'concurrency_gate'
  | 'per_key_queue_timeout'
  | 'pool_connect_timeout'
  | 'lock_timeout'
  | 'statement_timeout'
  | 'deadlock'
  | 'too_many_connections';

export class InventoryMetrics {
  readonly replicaId: string;
  private oversellViolationsCurrent = 0;
  private oversellViolationsTotal = 0;
  private deadlocksTotal = 0;
  private sweeperExpiredTotal = 0;
  private inFlightCurrent = 0;
  private inFlightPeak = 0;
  private readonly reserveResults = new Map<string, number>();
  private readonly shedCauses = new Map<ShedCause, number>();

  constructor(replicaId: string) {
    this.replicaId = replicaId;
  }

  enterReserve(): void {
    this.inFlightCurrent += 1;
    if (this.inFlightCurrent > this.inFlightPeak) {
      this.inFlightPeak = this.inFlightCurrent;
    }
  }

  leaveReserve(): void {
    this.inFlightCurrent = Math.max(0, this.inFlightCurrent - 1);
  }

  recordReserveResult(outcome: ReserveOutcome): void {
    this.reserveResults.set(outcome, (this.reserveResults.get(outcome) ?? 0) + 1);
  }

  recordShed(cause: ShedCause): void {
    this.recordReserveResult('shed_429');
    this.shedCauses.set(cause, (this.shedCauses.get(cause) ?? 0) + 1);
    if (cause === 'deadlock') {
      this.deadlocksTotal += 1;
    }
  }

  recordDeadlock(): void {
    this.deadlocksTotal += 1;
  }

  recordSweeperExpired(): void {
    this.sweeperExpiredTotal += 1;
  }

  recordAuditResult(violationsCount: number): void {
    this.oversellViolationsCurrent = violationsCount;
    if (violationsCount > 0) {
      this.oversellViolationsTotal += violationsCount;
    }
  }

  get deadlocks(): number {
    return this.deadlocksTotal;
  }

  get oversellViolations(): number {
    return this.oversellViolationsCurrent;
  }

  snapshot() {
    return {
      replica: this.replicaId,
      in_flight_current: this.inFlightCurrent,
      in_flight_peak: this.inFlightPeak,
      deadlocks_total: this.deadlocksTotal,
      oversell_violations_current: this.oversellViolationsCurrent,
      oversell_violations_total: this.oversellViolationsTotal,
      reserve_results: Object.fromEntries(this.reserveResults.entries()),
      shed_causes: Object.fromEntries(this.shedCauses.entries()),
    };
  }

  renderPrometheus(): string {
    const lines: string[] = [
      '# HELP oversell_violations_total Cumulative invariant violations detected by inventory auditor.',
      '# TYPE oversell_violations_total counter',
      `oversell_violations_total{service="inventory",replica="${this.replicaId}"} ${this.oversellViolationsTotal}`,
      '# HELP oversell_violations_current Invariant violations observed in the latest audit run.',
      '# TYPE oversell_violations_current gauge',
      `oversell_violations_current{service="inventory",replica="${this.replicaId}"} ${this.oversellViolationsCurrent}`,
      '# HELP inventory_deadlocks_total PostgreSQL 40P01 deadlock errors observed.',
      '# TYPE inventory_deadlocks_total counter',
      `inventory_deadlocks_total{service="inventory",replica="${this.replicaId}"} ${this.deadlocksTotal}`,
      '# HELP inventory_sweeper_expired_total Reservations expired by the TTL sweeper.',
      '# TYPE inventory_sweeper_expired_total counter',
      `inventory_sweeper_expired_total{service="inventory",replica="${this.replicaId}"} ${this.sweeperExpiredTotal}`,
      '# HELP inventory_in_flight_reserves_current Current in-flight reserve requests.',
      '# TYPE inventory_in_flight_reserves_current gauge',
      `inventory_in_flight_reserves_current{service="inventory",replica="${this.replicaId}"} ${this.inFlightCurrent}`,
      '# HELP inventory_in_flight_reserves_peak Peak concurrent in-flight reserve requests.',
      '# TYPE inventory_in_flight_reserves_peak gauge',
      `inventory_in_flight_reserves_peak{service="inventory",replica="${this.replicaId}"} ${this.inFlightPeak}`,
      '# HELP inventory_reserve_results_total Reserve outcomes grouped by result.',
      '# TYPE inventory_reserve_results_total counter',
    ];

    for (const [outcome, count] of this.reserveResults.entries()) {
      lines.push(
        `inventory_reserve_results_total{service="inventory",replica="${this.replicaId}",outcome="${outcome}"} ${count}`,
      );
    }

    lines.push(
      '# HELP inventory_shed_429_total HTTP 429 shedding responses grouped by cause.',
      '# TYPE inventory_shed_429_total counter',
    );
    for (const [cause, count] of this.shedCauses.entries()) {
      lines.push(
        `inventory_shed_429_total{service="inventory",replica="${this.replicaId}",cause="${cause}"} ${count}`,
      );
    }

    return `${lines.join('\n')}\n`;
  }
}
