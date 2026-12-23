import type { FastifyInstance } from 'fastify';

export type DependencyCheck = () => Promise<void>;

export interface HealthPluginOptions {
  service: string;
  checks: Record<string, DependencyCheck>;
  timeoutMs?: number;
}

export interface HealthCheckStatus {
  ok: boolean;
  latency_ms: number;
  error?: string;
}

async function runCheckWithTimeout(
  check: DependencyCheck,
  timeoutMs: number,
): Promise<HealthCheckStatus> {
  const start = process.hrtime.bigint();
  let timer: ReturnType<typeof setTimeout> | undefined;

  try {
    await Promise.race([
      check(),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`health check timed out after ${timeoutMs}ms`));
        }, timeoutMs);
        timer.unref?.();
      }),
    ]);

    const latencyMs = Number(process.hrtime.bigint() - start) / 1_000_000;
    return {
      ok: true,
      latency_ms: Math.round(latencyMs * 100) / 100,
    };
  } catch (err) {
    const latencyMs = Number(process.hrtime.bigint() - start) / 1_000_000;
    return {
      ok: false,
      latency_ms: Math.round(latencyMs * 100) / 100,
      error: err instanceof Error ? err.message : 'unknown error',
    };
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

export function registerHealthRoutes(
  app: FastifyInstance,
  options: HealthPluginOptions,
): void {
  const timeoutMs = options.timeoutMs ?? 2_000;

  app.get('/health/live', (_request, reply) =>
    reply.send({
      status: 'ok',
      service: options.service,
    }),
  );

  app.get('/health/ready', async (_request, reply) => {
    const entries = await Promise.all(
      Object.entries(options.checks).map(
        async ([name, check]) => [name, await runCheckWithTimeout(check, timeoutMs)] as const,
      ),
    );

    const results = Object.fromEntries(entries);
    const allOk = entries.every(([, status]) => status.ok);

    return reply.code(allOk ? 200 : 503).send({
      status: allOk ? 'ready' : 'not_ready',
      service: options.service,
      checks: results,
    });
  });
}
