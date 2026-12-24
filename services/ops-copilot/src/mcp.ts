import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { loadOpsCopilotConfig } from './config.js';
import { createOpsMcpServer } from './tools.js';

async function main(): Promise<void> {
  const config = loadOpsCopilotConfig();
  const { server } = createOpsMcpServer(config);
  const transport = new StdioServerTransport();
  await server.connect(transport);
}

main().catch((err: unknown) => {
  const message = err instanceof Error ? err.message : String(err);
  process.stderr.write(`${JSON.stringify({ level: 'error', service: 'ops-copilot-mcp', msg: message })}\n`);
  process.exit(1);
});
