import { createGatewayApp } from './app.js';
import { loadGatewayConfig } from './config.js';

async function main(): Promise<void> {
  const config = loadGatewayConfig();
  const app = await createGatewayApp(config);

  const shutdown = async (signal: string) => {
    process.stdout.write(
      `${JSON.stringify({ level: 'info', service: 'gateway', replica: config.replicaId, signal, msg: 'shutting_down' })}\n`,
    );
    await app.close();
    process.exit(0);
  };

  process.once('SIGTERM', () => {
    void shutdown('SIGTERM');
  });
  process.once('SIGINT', () => {
    void shutdown('SIGINT');
  });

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
