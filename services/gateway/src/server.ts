import { createServer } from 'node:http';
import { ServiceMetrics } from '@blinkut/shared';
import { createGatewayApp } from './app.js';
import { loadGatewayConfig } from './config.js';

async function main(): Promise<void> {
  const config = loadGatewayConfig();
  const metrics = new ServiceMetrics('gateway', config.replicaId ?? 'gateway-1');
  const app = await createGatewayApp(config, metrics);

  // Serve /metrics on a dedicated internal-only port so public Caddy proxying
  // port 3000 can NEVER expose metrics externally.
  const metricsPort = config.metricsPort ?? 9100;
  const metricsServer = createServer((req, res) => {
    if (req.url === '/metrics') {
      res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4; charset=utf-8' });
      res.end(metrics.renderPrometheus());
      return;
    }
    res.writeHead(404);
    res.end();
  });

  const shutdown = async (signal: string) => {
    process.stdout.write(
      `${JSON.stringify({ level: 'info', service: 'gateway', replica: config.replicaId, signal, msg: 'shutting_down' })}\n`,
    );
    await new Promise<void>((resolveClose) => metricsServer.close(() => resolveClose()));
    await app.close();
    process.exit(0);
  };

  process.once('SIGTERM', () => {
    void shutdown('SIGTERM');
  });
  process.once('SIGINT', () => {
    void shutdown('SIGINT');
  });

  await new Promise<void>((resolveListen) =>
    metricsServer.listen(metricsPort, config.host, () => resolveListen()),
  );

  // Keep idle keep-alive sockets open longer than upstream/proxy defaults (5s) to prevent reset races.
  app.server.keepAliveTimeout = 65_000;
  app.server.headersTimeout = 66_000;
  await app.listen({ port: config.port, host: config.host, backlog: 4096 });
}

main().catch((err: unknown) => {
  const message = err instanceof Error ? err.message : String(err);
  process.stderr.write(`${JSON.stringify({ level: 'error', service: 'gateway', msg: message })}\n`);
  process.exit(1);
});
