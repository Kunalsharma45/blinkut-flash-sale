import { createCheckoutApp } from './app.js';
import { loadCheckoutConfig } from './config.js';

async function main(): Promise<void> {
  const config = loadCheckoutConfig();
  const handle = await createCheckoutApp(config);

  const shutdown = async (signal: string) => {
    process.stdout.write(
      `${JSON.stringify({ level: 'info', service: 'checkout', signal, msg: 'shutting_down' })}\n`,
    );
    await handle.close();
    process.exit(0);
  };

  process.once('SIGTERM', () => {
    void shutdown('SIGTERM');
  });
  process.once('SIGINT', () => {
    void shutdown('SIGINT');
  });

  handle.app.server.keepAliveTimeout = 65_000;
  handle.app.server.headersTimeout = 66_000;
  await handle.app.listen({ port: config.port, host: config.host, backlog: 4096 });
}

main().catch((err: unknown) => {
  const message = err instanceof Error ? err.message : String(err);
  process.stderr.write(`${JSON.stringify({ level: 'error', service: 'checkout', msg: message })}\n`);
  process.exit(1);
});
