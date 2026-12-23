export class InventoryMetrics {
  readonly replicaId: string;
  private oversellViolationsCurrent = 0;
  private oversellViolationsTotal = 0;
  private deadlocksTotal = 0;
  private sweeperExpiredTotal = 0;
  private readonly reserveResults = new Map<string, number>();

  constructor(replicaId: string) {
    this.replicaId = replicaId;
  }

  recordReserveResult(outcome: 'ok' | 'sold_out' | 'insufficient' | 'not_found' | 'shed_429' | 'invalid' | 'error'): void {
    this.reserveResults.set(outcome, (this.reserveResults.get(outcome) ?? 0) + 1);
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
      '# HELP inventory_reserve_results_total Reserve outcomes grouped by result.',
      '# TYPE inventory_reserve_results_total counter',
    ];

    for (const [outcome, count] of this.reserveResults.entries()) {
      lines.push(
        `inventory_reserve_results_total{service="inventory",replica="${this.replicaId}",outcome="${outcome}"} ${count}`,
      );
    }

    return `${lines.join('\n')}\n`;
  }
}
