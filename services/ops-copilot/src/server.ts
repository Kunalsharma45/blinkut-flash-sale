import { createOpsCopilotApp } from './app.js';
import { loadOpsCopilotConfig } from './config.js';

async function main(): Promise<void> {
  const config = loadOpsCopilotConfig();
  const app = await createOpsCopilotApp(config);

  const shutdown = async (signal: string) => {
    process.stdout.write(
      `${JSON.stringify({ level: 'info', service: 'ops-copilot', signal, msg: 'shutting_down' })}\n`,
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

  await app.listen({ port: config.port, host: config.host });
}

main().catch((err: unknown) => {
  const message = err instanceof Error ? err.message : String(err);
  process.stderr.write(`${JSON.stringify({ level: 'error', service: 'ops-copilot', msg: message })}\n`);
  process.exit(1);
});
