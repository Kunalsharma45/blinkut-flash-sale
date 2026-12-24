import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';

const HTTP_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10] as const;

function sanitizeLabel(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll('"', '\\"').replaceAll('\n', ' ');
}

function serializeLabels(labels: Record<string, string>): string {
  const entries = Object.entries(labels);
  if (entries.length === 0) {
    return '';
  }
  return `{${entries.map(([k, v]) => `${k}="${sanitizeLabel(v)}"`).join(',')}}`;
}

interface HistogramState {
  buckets: number[];
  sum: number;
  count: number;
}

/**
 * Lightweight zero-dependency Prometheus RED + lag + DLQ + queue metrics registry.
 * Strictly forbids high-cardinality labels such as `user_id` or `order_id`.
 */
export class ServiceMetrics {
  readonly service: string;
  readonly replica: string;

  private readonly httpRequests = new Map<string, { labels: Record<string, string>; value: number }>();
  private readonly httpDuration = new Map<string, { labels: Record<string, string>; state: HistogramState }>();
  private readonly consumerMessages = new Map<string, { labels: Record<string, string>; value: number }>();
  private readonly consumerDuration = new Map<string, { labels: Record<string, string>; state: HistogramState }>();
  private readonly consumerLag = new Map<string, { labels: Record<string, string>; value: number }>();
  private readonly dlqTotal = new Map<string, { labels: Record<string, string>; value: number }>();
  private readonly customCounters = new Map<string, { help: string; entries: Map<string, { labels: Record<string, string>; value: number }> }>();
  private readonly customGauges = new Map<string, { help: string; entries: Map<string, { labels: Record<string, string>; value: number }> }>();

  private outboxLagSeconds = 0;

  constructor(service: string, replica: string) {
    this.service = service;
    this.replica = replica;
  }

  private incCounter(
    map: Map<string, { labels: Record<string, string>; value: number }>,
    labels: Record<string, string>,
    delta = 1,
  ): void {
    const key = serializeLabels(labels);
    const existing = map.get(key);
    if (existing) {
      existing.value += delta;
    } else {
      map.set(key, { labels, value: delta });
    }
  }

  private observeHistogram(
    map: Map<string, { labels: Record<string, string>; state: HistogramState }>,
    labels: Record<string, string>,
    seconds: number,
  ): void {
    const clamped = Number.isFinite(seconds) && seconds >= 0 ? seconds : 0;
    const key = serializeLabels(labels);
    let entry = map.get(key);
    if (!entry) {
      entry = {
        labels,
        state: {
          buckets: new Array<number>(HTTP_BUCKETS.length + 1).fill(0),
          sum: 0,
          count: 0,
        },
      };
      map.set(key, entry);
    }
    entry.state.sum += clamped;
    entry.state.count += 1;
    let idx: number = HTTP_BUCKETS.length;
    for (let i = 0; i < HTTP_BUCKETS.length; i += 1) {
      if (clamped <= HTTP_BUCKETS[i]!) {
        idx = i;
        break;
      }
    }
    entry.state.buckets[idx] = (entry.state.buckets[idx] ?? 0) + 1;
  }

  seedHttp(route: string, method: string, status: number): void {
    this.incCounter(
      this.httpRequests,
      {
        service: this.service,
        replica: this.replica,
        route: route || 'unmatched',
        method,
        status: String(status),
      },
      0,
    );
  }

  recordHttp(route: string, method: string, status: number, durationSeconds: number): void {
    const normalizedRoute = route || 'unmatched';
    this.incCounter(this.httpRequests, {
      service: this.service,
      replica: this.replica,
      route: normalizedRoute,
      method,
      status: String(status),
    });
    this.observeHistogram(
      this.httpDuration,
      {
        service: this.service,
        replica: this.replica,
        route: normalizedRoute,
        method,
      },
      durationSeconds,
    );
  }

  recordConsumerMessage(
    topic: string,
    eventType: string,
    outcome: 'ok' | 'duplicate' | 'error' | 'dlq',
    durationSeconds: number,
  ): void {
    this.incCounter(this.consumerMessages, {
      service: this.service,
      replica: this.replica,
      topic,
      event_type: eventType,
      outcome,
    });
    if (outcome === 'ok') {
      this.observeHistogram(
        this.consumerDuration,
        { service: this.service, replica: this.replica, topic },
        durationSeconds,
      );
    }
    if (outcome === 'dlq') {
      this.incCounter(this.dlqTotal, {
        service: this.service,
        replica: this.replica,
        topic,
      });
    }
  }

  setConsumerLag(topic: string, lagMessages: number): void {
    const labels = { service: this.service, replica: this.replica, topic };
    this.consumerLag.set(serializeLabels(labels), {
      labels,
      value: Math.max(0, lagMessages),
    });
  }

  setOutboxLagSeconds(lagSeconds: number): void {
    this.outboxLagSeconds = Number.isFinite(lagSeconds) && lagSeconds > 0 ? lagSeconds : 0;
  }

  incCustomCounter(name: string, help: string, labels: Record<string, string>, delta = 1): void {
    let group = this.customCounters.get(name);
    if (!group) {
      group = { help, entries: new Map() };
      this.customCounters.set(name, group);
    }
    this.incCounter(
      group.entries,
      { service: this.service, replica: this.replica, ...labels },
      delta,
    );
  }

  setCustomGauge(name: string, help: string, labels: Record<string, string>, value: number): void {
    let group = this.customGauges.get(name);
    if (!group) {
      group = { help, entries: new Map() };
      this.customGauges.set(name, group);
    }
    const fullLabels = { service: this.service, replica: this.replica, ...labels };
    group.entries.set(serializeLabels(fullLabels), { labels: fullLabels, value });
  }

  renderPrometheus(): string {
    const lines: string[] = [];

    lines.push('# HELP http_requests_total Total HTTP requests handled.');
    lines.push('# TYPE http_requests_total counter');
    for (const entry of this.httpRequests.values()) {
      lines.push(`http_requests_total${serializeLabels(entry.labels)} ${entry.value}`);
    }

    lines.push('# HELP http_request_duration_seconds HTTP request latency histogram.');
    lines.push('# TYPE http_request_duration_seconds histogram');
    for (const entry of this.httpDuration.values()) {
      let cumulative = 0;
      for (let i = 0; i < HTTP_BUCKETS.length; i += 1) {
        cumulative += entry.state.buckets[i] ?? 0;
        lines.push(
          `http_request_duration_seconds_bucket${serializeLabels({ ...entry.labels, le: String(HTTP_BUCKETS[i]) })} ${cumulative}`,
        );
      }
      cumulative += entry.state.buckets[HTTP_BUCKETS.length] ?? 0;
      lines.push(
        `http_request_duration_seconds_bucket${serializeLabels({ ...entry.labels, le: '+Inf' })} ${cumulative}`,
      );
      lines.push(
        `http_request_duration_seconds_sum${serializeLabels(entry.labels)} ${entry.state.sum.toFixed(6)}`,
      );
      lines.push(
        `http_request_duration_seconds_count${serializeLabels(entry.labels)} ${entry.state.count}`,
      );
    }

    if (this.consumerMessages.size > 0) {
      lines.push('# HELP consumer_messages_total Total Kafka consumer messages processed.');
      lines.push('# TYPE consumer_messages_total counter');
      for (const entry of this.consumerMessages.values()) {
        lines.push(`consumer_messages_total${serializeLabels(entry.labels)} ${entry.value}`);
      }
    }

    if (this.consumerDuration.size > 0) {
      lines.push('# HELP consumer_duration_seconds Kafka consumer batch processing duration.');
      lines.push('# TYPE consumer_duration_seconds histogram');
      for (const entry of this.consumerDuration.values()) {
        let cumulative = 0;
        for (let i = 0; i < HTTP_BUCKETS.length; i += 1) {
          cumulative += entry.state.buckets[i] ?? 0;
          lines.push(
            `consumer_duration_seconds_bucket${serializeLabels({ ...entry.labels, le: String(HTTP_BUCKETS[i]) })} ${cumulative}`,
          );
        }
        cumulative += entry.state.buckets[HTTP_BUCKETS.length] ?? 0;
        lines.push(
          `consumer_duration_seconds_bucket${serializeLabels({ ...entry.labels, le: '+Inf' })} ${cumulative}`,
        );
        lines.push(
          `consumer_duration_seconds_sum${serializeLabels(entry.labels)} ${entry.state.sum.toFixed(6)}`,
        );
        lines.push(
          `consumer_duration_seconds_count${serializeLabels(entry.labels)} ${entry.state.count}`,
        );
      }
    }

    lines.push('# HELP consumer_lag_messages Consumer lag in messages per topic.');
    lines.push('# TYPE consumer_lag_messages gauge');
    for (const entry of this.consumerLag.values()) {
      lines.push(`consumer_lag_messages${serializeLabels(entry.labels)} ${entry.value}`);
    }

    lines.push('# HELP dlq_messages_total Messages routed to DLQ.');
    lines.push('# TYPE dlq_messages_total counter');
    for (const entry of this.dlqTotal.values()) {
      lines.push(`dlq_messages_total${serializeLabels(entry.labels)} ${entry.value}`);
    }

    lines.push('# HELP outbox_lag_seconds Age in seconds of oldest unpublished outbox row.');
    lines.push('# TYPE outbox_lag_seconds gauge');
    lines.push(
      `outbox_lag_seconds${serializeLabels({ service: this.service, replica: this.replica })} ${this.outboxLagSeconds.toFixed(6)}`,
    );

    for (const [name, group] of this.customCounters.entries()) {
      lines.push(`# HELP ${name} ${group.help}`);
      lines.push(`# TYPE ${name} counter`);
      for (const entry of group.entries.values()) {
        lines.push(`${name}${serializeLabels(entry.labels)} ${entry.value}`);
      }
    }

    for (const [name, group] of this.customGauges.entries()) {
      lines.push(`# HELP ${name} ${group.help}`);
      lines.push(`# TYPE ${name} gauge`);
      for (const entry of group.entries.values()) {
        lines.push(`${name}${serializeLabels(entry.labels)} ${entry.value}`);
      }
    }

    return `${lines.join('\n')}\n`;
  }
}

export function registerHttpMetrics(app: FastifyInstance, metrics: ServiceMetrics): void {
  app.addHook('onResponse', async (request: FastifyRequest, reply: FastifyReply) => {
    const startNs = request.requestStartNs;
    const durationSec = startNs > 0n ? Number(process.hrtime.bigint() - startNs) / 1_000_000_000 : 0;
    const route = request.routeOptions?.url ?? 'unmatched';
    // Skip noisy scrape endpoint from skewing request latency histograms.
    if (route === '/metrics' || route === '/health/live' || route === '/health/ready') {
      return;
    }
    metrics.recordHttp(route, request.method, reply.statusCode, durationSec);
  });
}
