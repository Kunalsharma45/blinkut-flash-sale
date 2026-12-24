import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import { z } from 'zod';
import {
  constantTimeEqual,
  createLogger,
  registerHealthRoutes,
  registerHttpLogging,
} from '@blinkut/shared';
import type { OpsCopilotConfig } from './config.js';
import {
  createOpsMcpServer,
  explainErrorSpikeTool,
} from './tools.js';

function createBasicAuthPreHandler(expectedUser: string, expectedPassword: string) {
  return async function basicAuth(request: FastifyRequest, reply: FastifyReply): Promise<void> {
    const auth = request.headers.authorization;
    if (!auth || !auth.startsWith('Basic ')) {
      await reply
        .header('www-authenticate', 'Basic realm="Blinkut Ops Copilot"')
        .code(401)
        .send({ error: 'unauthorized' });
      return;
    }
    const decoded = Buffer.from(auth.slice(6), 'base64').toString('utf8');
    const sep = decoded.indexOf(':');
    if (sep < 0) {
      await reply
        .header('www-authenticate', 'Basic realm="Blinkut Ops Copilot"')
        .code(401)
        .send({ error: 'unauthorized' });
      return;
    }
    const user = decoded.slice(0, sep);
    const pass = decoded.slice(sep + 1);
    if (!constantTimeEqual(user, expectedUser) || !constantTimeEqual(pass, expectedPassword)) {
      await reply
        .header('www-authenticate', 'Basic realm="Blinkut Ops Copilot"')
        .code(401)
        .send({ error: 'unauthorized' });
    }
  };
}

const CHAT_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Blinkut Ops Copilot</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 880px; margin: 2rem auto; padding: 0 1rem; background: #0f172a; color: #e2e8f0; }
    h1 { margin-bottom: 0.25rem; }
    p.sub { color: #94a3b8; margin-top: 0; }
    form { display: flex; gap: 0.5rem; margin: 1.5rem 0; }
    input { flex: 1; padding: 0.7rem 0.9rem; border-radius: 8px; border: 1px solid #334155; background: #1e293b; color: #f8fafc; font-size: 1rem; }
    button { padding: 0.7rem 1.2rem; border-radius: 8px; border: none; background: #2563eb; color: #fff; font-weight: 600; cursor: pointer; }
    button:disabled { opacity: 0.6; }
    pre { background: #1e293b; border: 1px solid #334155; padding: 1rem; border-radius: 8px; overflow-x: auto; white-space: pre-wrap; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 1rem; margin-top: 1rem; }
    .badge { display: inline-block; padding: 0.15rem 0.5rem; border-radius: 999px; font-size: 0.8rem; background: #334155; }
  </style>
</head>
<body>
  <h1>Blinkut Ops Copilot</h1>
  <p class="sub">Read-only incident assistant over Prometheus, Loki, inventory audit, and DLQs (default timezone: Asia/Kolkata).</p>
  <form id="f">
    <input id="q" value="why did checkout errors spike at 20:03?" placeholder="Ask about a spike or correlation ID..." />
    <button id="btn" type="submit">Ask</button>
  </form>
  <div id="out"></div>
  <script>
    const form = document.getElementById('f');
    const q = document.getElementById('q');
    const btn = document.getElementById('btn');
    const out = document.getElementById('out');
    function el(tag, text, cls) {
      const node = document.createElement(tag);
      if (cls) node.className = cls;
      if (text !== undefined) node.textContent = text;
      return node;
    }
    form.addEventListener('submit', async (e) => {
      e.preventDefault();
      btn.disabled = true;
      out.innerHTML = '';
      out.appendChild(el('p', 'Querying Prometheus, Loki, invariants, and DLQs...'));
      try {
        const res = await fetch('api/chat', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ question: q.value, timezone: 'Asia/Kolkata' }),
        });
        const data = await res.json();
        out.innerHTML = '';
        if (!res.ok) { out.appendChild(el('pre', JSON.stringify(data, null, 2))); return; }
        const card = el('div', undefined, 'card');
        card.appendChild(el('div', 'Window: ' + data.target_time_label + '  |  Confidence: ' + data.confidence + '  |  Analyzer: ' + data.analyzer, 'badge'));
        card.appendChild(el('h3', 'What happened'));
        card.appendChild(el('p', data.what_happened));
        card.appendChild(el('h3', 'Likely cause'));
        card.appendChild(el('p', data.likely_cause));
        card.appendChild(el('h3', 'Next step'));
        card.appendChild(el('p', data.next_step));
        card.appendChild(el('h3', 'Evidence (untrusted log data)'));
        card.appendChild(el('pre', JSON.stringify(data.evidence, null, 2)));
        out.appendChild(card);
      } catch (err) {
        out.innerHTML = '';
        out.appendChild(el('pre', String(err)));
      } finally {
        btn.disabled = false;
      }
    });
  </script>
</body>
</html>`;

export async function createOpsCopilotApp(config: OpsCopilotConfig): Promise<FastifyInstance> {
  const logger = createLogger({ service: 'ops-copilot', level: config.logLevel });
  const app = Fastify({ logger: false });
  registerHttpLogging(app, logger, 'ops-copilot');

  registerHealthRoutes(app, { service: 'ops-copilot', checks: {} });

  const auth = createBasicAuthPreHandler(config.authUser, config.authPassword);
  const { toolNames } = createOpsMcpServer(config);

  app.get('/', { preHandler: auth }, (_request, reply) =>
    reply.type('text/html; charset=utf-8').code(200).send(CHAT_HTML),
  );

  app.get('/api/tools', { preHandler: auth }, (_request, reply) =>
    reply.code(200).send({ read_only: true, tools: toolNames }),
  );

  const ChatSchema = z.object({
    question: z.string().min(1).max(500),
    timezone: z.string().min(1).max(64).optional(),
    service: z.string().min(1).max(64).optional(),
  });

  app.post('/api/chat', { preHandler: auth }, async (request, reply) => {
    const parsed = ChatSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: 'invalid_request', details: parsed.error.issues });
    }
    const report = await explainErrorSpikeTool(config, parsed.data);
    return reply.code(200).send(report);
  });

  await app.ready();
  return app;
}
