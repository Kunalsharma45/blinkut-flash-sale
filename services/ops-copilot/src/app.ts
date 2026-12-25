import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from 'fastify';
import { z } from 'zod';
import {
  SERVICE_TOKEN_HEADER,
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
    body { font-family: system-ui, sans-serif; max-width: 920px; margin: 2rem auto; padding: 0 1rem; background: #0f172a; color: #e2e8f0; }
    h1 { margin-bottom: 0.25rem; }
    h3 { margin: 1.1rem 0 0.4rem; font-size: 0.95rem; text-transform: uppercase; letter-spacing: 0.04em; color: #94a3b8; }
    p.sub { color: #94a3b8; margin-top: 0; }
    form { display: flex; gap: 0.5rem; margin: 1.5rem 0; }
    input { flex: 1; padding: 0.7rem 0.9rem; border-radius: 8px; border: 1px solid #334155; background: #1e293b; color: #f8fafc; font-size: 1rem; }
    button { padding: 0.7rem 1.2rem; border-radius: 8px; border: none; background: #2563eb; color: #fff; font-weight: 600; cursor: pointer; }
    button:disabled { opacity: 0.6; }
    pre { background: #0b1220; border: 1px solid #334155; padding: 0.9rem; border-radius: 8px; overflow-x: auto; white-space: pre-wrap; font-size: 0.85rem; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 1.2rem; margin-top: 1rem; }
    .badge { display: inline-block; padding: 0.2rem 0.6rem; border-radius: 999px; font-size: 0.8rem; background: #334155; margin-right: 0.4rem; }
    .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(180px, 1fr)); gap: 0.5rem; margin-top: 0.4rem; }
    .metric { background: #0f172a; border: 1px solid #334155; border-radius: 8px; padding: 0.55rem 0.75rem; }
    .metric .label { font-size: 0.75rem; color: #94a3b8; }
    .metric .val { font-size: 1.15rem; font-weight: 600; margin-top: 0.15rem; }
    ul.clean { margin: 0.3rem 0; padding-left: 1.2rem; }
    ul.clean li { margin-bottom: 0.35rem; font-size: 0.9rem; }
    details { margin-top: 1rem; }
    summary { cursor: pointer; color: #94a3b8; font-size: 0.9rem; }
    code { background: #0f172a; padding: 0.1rem 0.35rem; border-radius: 4px; font-size: 0.85rem; }
    .panel { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 1.2rem; margin-top: 1.8rem; }
    .panel-head { display: flex; justify-content: space-between; align-items: center; gap: 0.75rem; flex-wrap: wrap; }
    .controls { display: flex; gap: 0.5rem; align-items: center; }
    select { padding: 0.45rem 0.6rem; border-radius: 6px; border: 1px solid #334155; background: #0f172a; color: #f8fafc; }
    table { width: 100%; border-collapse: collapse; margin-top: 0.9rem; font-size: 0.9rem; }
    th, td { text-align: left; padding: 0.5rem 0.6rem; border-bottom: 1px solid #334155; }
    th { color: #94a3b8; font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; }
    .urg-stockout { color: #f87171; font-weight: 600; }
    .urg-critical { color: #fb923c; font-weight: 600; }
    .urg-warning { color: #facc15; }
    .urg-healthy { color: #4ade80; }
  </style>
</head>
<body>
  <h1>Blinkut Ops Copilot</h1>
  <p class="sub">Read-only incident assistant over Prometheus, Loki, inventory audit, and DLQs (window: 2m before to 5m after, Asia/Kolkata).</p>
  <form id="f">
    <input id="q" value="why did checkout errors spike at 16:49?" placeholder="Ask about a spike or payment outage..." />
    <button id="btn" type="submit">Ask</button>
  </form>
  <div id="out"></div>
  <section class="panel">
    <div class="panel-head">
      <div>
        <h2 style="margin:0;font-size:1.15rem;">Restock Suggestions</h2>
        <p class="sub" style="margin:0.15rem 0 0;font-size:0.85rem;">Sales velocity from confirmed orders (<code>stock.confirmed</code>) with 60-minute target cover.</p>
      </div>
      <div class="controls">
        <select id="win">
          <option value="15">Last 15 min</option>
          <option value="60" selected>Last 60 min</option>
          <option value="360">Last 6 hours</option>
        </select>
        <button id="refresh" type="button">Refresh</button>
      </div>
    </div>
    <div id="restock-out"><p class="sub">Loading restock suggestions...</p></div>
  </section>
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
        const badges = el('div');
        badges.appendChild(el('span', 'Window: ' + data.target_time_label, 'badge'));
        badges.appendChild(el('span', 'Type: ' + data.incident_type, 'badge'));
        badges.appendChild(el('span', 'Confidence: ' + data.confidence, 'badge'));
        badges.appendChild(el('span', 'Analyzer: ' + data.analyzer, 'badge'));
        card.appendChild(badges);

        card.appendChild(el('h3', 'Cause'));
        card.appendChild(el('p', data.likely_cause));
        card.appendChild(el('p', data.what_happened));

        card.appendChild(el('h3', 'Numbers'));
        const grid = el('div', undefined, 'grid');
        const n = data.numbers || {};
        const rows = [
          ['HTTP 5xx', n.http_5xx === 0 ? 'None (0)' : String(n.http_5xx ?? 0)],
          ['HTTP 429', n.http_429 === 0 ? 'None (0)' : String(n.http_429 ?? 0)],
          ['Failed charges', String(n.payment_failed ?? 0)],
          ['Dropped webhooks', String(n.webhook_dropped ?? 0)],
          ['Failed webhooks', String(n.webhook_failed ?? 0)],
          ['Timeout cancels', String(n.cancelled_timeout ?? 0)],
          ['Payment-failed cancels', String(n.cancelled_payment_failed ?? 0)],
          ['Stuck pending (peak)', String(n.orders_stuck_pending ?? 0)],
          ['Voided charges', String(n.payment_voided ?? 0)],
          ['Refunds', String(Math.max(n.refunded ?? 0, n.payment_refunded ?? 0))],
          ['DLQ messages', String(n.dlq_total ?? 0)],
        ];
        for (const [label, val] of rows) {
          const box = el('div', undefined, 'metric');
          box.appendChild(el('div', label, 'label'));
          box.appendChild(el('div', val, 'val'));
          grid.appendChild(box);
        }
        card.appendChild(grid);

        card.appendChild(el('h3', 'Key log lines'));
        const logList = el('ul', undefined, 'clean');
        const lines = data.key_log_lines || [];
        if (lines.length === 0) {
          logList.appendChild(el('li', 'No warning or error log lines in this window (health checks, metrics, and 200s excluded).'));
        } else {
          for (const l of lines) {
            const text = '[' + l.time_local + '] ' + l.service + ' (' + l.level + '): ' + l.event + (l.detail ? ' — ' + l.detail : '') + (l.correlation_id ? ' [corr=' + l.correlation_id + ']' : '');
            logList.appendChild(el('li', text));
          }
        }
        card.appendChild(logList);

        card.appendChild(el('h3', 'Correlation IDs'));
        const ids = (data.evidence && data.evidence.correlation_ids) || [];
        if (ids.length === 0) {
          card.appendChild(el('p', 'None'));
        } else {
          const idWrap = el('p');
          ids.forEach((id, i) => {
            if (i > 0) idWrap.appendChild(document.createTextNode(', '));
            idWrap.appendChild(el('code', id));
          });
          card.appendChild(idWrap);
        }

        card.appendChild(el('h3', 'Next step'));
        card.appendChild(el('p', data.next_step));

        const details = el('details');
        details.appendChild(el('summary', 'Raw JSON evidence (untrusted log data)'));
        details.appendChild(el('pre', JSON.stringify(data.evidence, null, 2)));
        card.appendChild(details);

        out.appendChild(card);
      } catch (err) {
        out.innerHTML = '';
        out.appendChild(el('pre', String(err)));
      } finally {
        btn.disabled = false;
      }
    });

    const restockOut = document.getElementById('restock-out');
    const winSel = document.getElementById('win');
    const refreshBtn = document.getElementById('refresh');
    async function loadRestock() {
      refreshBtn.disabled = true;
      try {
        const w = encodeURIComponent(winSel.value);
        const res = await fetch('api/ops/restock-suggestions?windowMinutes=' + w + '&targetMinutes=60');
        const data = await res.json();
        restockOut.innerHTML = '';
        if (!res.ok) {
          restockOut.appendChild(el('pre', JSON.stringify(data, null, 2)));
          return;
        }
        const rows = data.suggestions || [];
        if (rows.length === 0) {
          restockOut.appendChild(el('p', 'No confirmed sales in the last ' + data.window_minutes + ' minutes yet.', 'sub'));
          return;
        }
        const table = el('table');
        const thead = el('thead');
        const hrow = el('tr');
        for (const h of ['Store', 'Product', 'Available', 'Sold', 'Sales/min', 'Min to Stock-Out', 'Suggested Qty', 'Status']) {
          hrow.appendChild(el('th', h));
        }
        thead.appendChild(hrow);
        table.appendChild(thead);
        const tbody = el('tbody');
        for (const r of rows) {
          const tr = el('tr');
          tr.appendChild(el('td', r.store_id));
          tr.appendChild(el('td', r.name || r.product_id));
          tr.appendChild(el('td', String(r.available)));
          tr.appendChild(el('td', String(r.sold_in_window)));
          tr.appendChild(el('td', String(r.sales_per_minute)));
          tr.appendChild(el('td', String(r.minutes_to_stockout)));
          tr.appendChild(el('td', String(r.suggested_qty)));
          tr.appendChild(el('td', r.urgency, 'urg-' + r.urgency));
          tbody.appendChild(tr);
        }
        table.appendChild(tbody);
        restockOut.appendChild(table);
      } catch (err) {
        restockOut.innerHTML = '';
        restockOut.appendChild(el('pre', String(err)));
      } finally {
        refreshBtn.disabled = false;
      }
    }
    refreshBtn.addEventListener('click', loadRestock);
    winSel.addEventListener('change', loadRestock);
    loadRestock();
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

  const RestockProxyQuerySchema = z.object({
    windowMinutes: z.coerce.number().int().min(1).max(1_440).default(60),
    targetMinutes: z.coerce.number().int().min(1).max(1_440).default(60),
    limit: z.coerce.number().int().min(1).max(500).default(100),
  });

  app.get('/api/ops/restock-suggestions', { preHandler: auth }, async (request, reply) => {
    const parsed = RestockProxyQuerySchema.safeParse(request.query ?? {});
    if (!parsed.success) {
      return reply.code(400).send({ error: 'invalid_query', details: parsed.error.issues });
    }
    const catalogBase = (config.catalogUrl ?? 'http://catalog-1:3007').replace(/\/+$/, '');
    const qs = new URLSearchParams({
      windowMinutes: String(parsed.data.windowMinutes),
      targetMinutes: String(parsed.data.targetMinutes),
      limit: String(parsed.data.limit),
    });
    const fetchFn = config.fetchImpl ?? fetch;
    try {
      const resp = await fetchFn(`${catalogBase}/internal/ops/restock-suggestions?${qs.toString()}`, {
        headers: { [SERVICE_TOKEN_HEADER]: config.internalServiceToken },
        signal: AbortSignal.timeout(4_000),
      });
      const text = await resp.text();
      return reply
        .code(resp.status)
        .type(resp.headers.get('content-type') ?? 'application/json; charset=utf-8')
        .send(text);
    } catch (err) {
      logger.warn(
        { err: err instanceof Error ? err.message : String(err) },
        'ops_restock_suggestions_upstream_failed',
      );
      return reply.code(503).send({ error: 'catalog_unavailable' });
    }
  });

  await app.ready();
  return app;
}
