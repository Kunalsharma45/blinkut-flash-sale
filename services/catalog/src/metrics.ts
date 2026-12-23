const LAG_BUCKETS = [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10] as const;
const MAX_LAG_SAMPLES = 50_000;

export class CatalogMetrics {
  readonly replicaId: string;
  private readonly eventsApplied = new Map<string, number>();
  private readonly lagSamples: number[] = [];
  private readonly lagBucketCounts = new Array<number>(LAG_BUCKETS.length + 1).fill(0);
  private lagSum = 0;
  private lagCount = 0;
  private lagMax = 0;
  private cacheHits = 0;
  private cacheMisses = 0;
  private cacheErrors = 0;
  private dlqTotal = 0;

  constructor(replicaId: string) {
    this.replicaId = replicaId;
  }

  recordEventApplied(eventType: string, lagSeconds: number): void {
    this.eventsApplied.set(eventType, (this.eventsApplied.get(eventType) ?? 0) + 1);
    const clamped = Number.isFinite(lagSeconds) && lagSeconds > 0 ? lagSeconds : 0;
    this.lagSum += clamped;
    this.lagCount += 1;
    if (clamped > this.lagMax) {
      this.lagMax = clamped;
    }
    this.lagSamples.push(clamped);
    if (this.lagSamples.length > MAX_LAG_SAMPLES) {
      this.lagSamples.shift();
    }
    let bucketIdx: number = LAG_BUCKETS.length;
    for (let i = 0; i < LAG_BUCKETS.length; i += 1) {
      if (clamped <= LAG_BUCKETS[i]!) {
        bucketIdx = i;
        break;
      }
    }
    this.lagBucketCounts[bucketIdx] = (this.lagBucketCounts[bucketIdx] ?? 0) + 1;
  }

  recordCacheHit(): void {
    this.cacheHits += 1;
  }

  recordCacheMiss(): void {
    this.cacheMisses += 1;
  }

  recordCacheError(): void {
    this.cacheErrors += 1;
  }

  recordDlq(): void {
    this.dlqTotal += 1;
  }

  private percentile(p: number): number {
    if (this.lagSamples.length === 0) {
      return 0;
    }
    const sorted = [...this.lagSamples].sort((a, b) => a - b);
    const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
    return sorted[idx] ?? 0;
  }

  snapshot() {
    const applied: Record<string, number> = {};
    for (const [k, v] of this.eventsApplied.entries()) {
      applied[k] = v;
    }
    return {
      replica: this.replicaId,
      events_applied: applied,
      read_model_lag_samples: this.lagCount,
      read_model_lag_p50_seconds: Number(this.percentile(50).toFixed(4)),
      read_model_lag_p95_seconds: Number(this.percentile(95).toFixed(4)),
      read_model_lag_max_seconds: Number(this.lagMax.toFixed(4)),
      cache_hits: this.cacheHits,
      cache_misses: this.cacheMisses,
      cache_errors: this.cacheErrors,
      dlq_total: this.dlqTotal,
    };
  }

  renderPrometheus(): string {
    const lines: string[] = [
      '# HELP read_model_lag_seconds End-to-end lag from inventory event occurred_at to catalog apply.',
      '# TYPE read_model_lag_seconds histogram',
    ];
    let cumulative = 0;
    for (let i = 0; i < LAG_BUCKETS.length; i += 1) {
      cumulative += this.lagBucketCounts[i] ?? 0;
      lines.push(
        `read_model_lag_seconds_bucket{replica="${this.replicaId}",le="${LAG_BUCKETS[i]}"} ${cumulative}`,
      );
    }
    cumulative += this.lagBucketCounts[LAG_BUCKETS.length] ?? 0;
    lines.push(`read_model_lag_seconds_bucket{replica="${this.replicaId}",le="+Inf"} ${cumulative}`);
    lines.push(`read_model_lag_seconds_sum{replica="${this.replicaId}"} ${this.lagSum.toFixed(6)}`);
    lines.push(`read_model_lag_seconds_count{replica="${this.replicaId}"} ${this.lagCount}`);

    lines.push('# HELP catalog_events_applied_total Events applied to catalog read model.');
    lines.push('# TYPE catalog_events_applied_total counter');
    for (const [eventType, count] of this.eventsApplied.entries()) {
      lines.push(
        `catalog_events_applied_total{replica="${this.replicaId}",event_type="${eventType}"} ${count}`,
      );
    }

    lines.push('# HELP catalog_cache_hits_total Catalog cache hits.');
    lines.push('# TYPE catalog_cache_hits_total counter');
    lines.push(`catalog_cache_hits_total{replica="${this.replicaId}"} ${this.cacheHits}`);

    lines.push('# HELP catalog_cache_misses_total Catalog cache misses.');
    lines.push('# TYPE catalog_cache_misses_total counter');
    lines.push(`catalog_cache_misses_total{replica="${this.replicaId}"} ${this.cacheMisses}`);

    lines.push('# HELP catalog_cache_errors_total Catalog Redis errors (fell back to DB).');
    lines.push('# TYPE catalog_cache_errors_total counter');
    lines.push(`catalog_cache_errors_total{replica="${this.replicaId}"} ${this.cacheErrors}`);

    lines.push('# HELP catalog_dlq_total Events routed to DLQ by catalog.');
    lines.push('# TYPE catalog_dlq_total counter');
    lines.push(`catalog_dlq_total{replica="${this.replicaId}"} ${this.dlqTotal}`);

    return `${lines.join('\n')}\n`;
  }
}
