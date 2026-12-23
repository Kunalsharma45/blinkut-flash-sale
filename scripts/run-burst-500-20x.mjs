import { Agent, request as httpRequest } from 'node:http';
import { createConnection } from 'node:net';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';

if (existsSync(resolve(import.meta.dirname, '..', '.env'))) {
  process.loadEnvFile(resolve(import.meta.dirname, '..', '.env'));
}

const BASE_URL = (process.env['BASE_URL'] ?? 'http://localhost:3000').replace(/\/+$/, '');
const INV1_URL = (process.env['INV1_INTERNAL_URL'] ?? 'http://127.0.0.1:3001').replace(/\/+$/, '');
const INV2_URL = (process.env['INV2_INTERNAL_URL'] ?? 'http://127.0.0.1:3003').replace(/\/+$/, '');
const SERVICE_TOKEN = process.env['INTERNAL_SERVICE_TOKEN'];
const RUNS = Number.parseInt(process.env['RUNS'] ?? '20', 10);
const STOCK = 100;
const USERS = 500;

if (!SERVICE_TOKEN) {
  throw new Error('INTERNAL_SERVICE_TOKEN is required');
}

function sendHttp(agent, url, method, headers, bodyObj) {
  const payload = bodyObj ? Buffer.from(JSON.stringify(bodyObj), 'utf8') : undefined;
  const parsed = new URL(url);
  return new Promise((resolvePromise, rejectPromise) => {
    const req = httpRequest(
      {
        hostname: parsed.hostname,
        port: parsed.port,
        path: `${parsed.pathname}${parsed.search}`,
        method,
        agent,
        headers: {
          ...headers,
          ...(payload
            ? {
                'content-type': 'application/json',
                'content-length': String(payload.length),
              }
            : {}),
        },
      },
      (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          const h = {};
          for (const [k, v] of Object.entries(res.headers)) {
            h[k.toLowerCase()] = Array.isArray(v) ? v[0] : v;
          }
          resolvePromise({
            status: res.statusCode ?? 0,
            headers: h,
            text: Buffer.concat(chunks).toString('utf8'),
          });
        });
      },
    );
    req.on('error', rejectPromise);
    if (payload) {
      req.write(payload);
    }
    req.end();
  });
}

async function createPrewarmedAgent(url, count) {
  const parsed = new URL(url);
  const port = Number(parsed.port || 80);
  const host = parsed.hostname;
  const pool = [];
  const batchSize = 20;
  for (let i = 0; i < count; i += batchSize) {
    const size = Math.min(batchSize, count - i);
    const batch = await Promise.all(
      Array.from({ length: size }, () =>
        new Promise((resolveSocket, rejectSocket) => {
          const sock = createConnection({ host, port });
          sock.setNoDelay(true);
          sock.once('connect', () => {
            sock.removeListener('error', rejectSocket);
            resolveSocket(sock);
          });
          sock.once('error', rejectSocket);
        }),
      ),
    );
    pool.push(...batch);
    await new Promise((r) => setTimeout(r, 2));
  }
  const agent = new Agent({ keepAlive: true, maxSockets: count, maxFreeSockets: count });
  const baseCreate = agent.createConnection.bind(agent);
  agent.createConnection = (options, onCreate) => {
    const pre = pool.pop();
    if (pre && !pre.destroyed) {
      return pre;
    }
    return baseCreate(options, onCreate);
  };
  const origDestroy = agent.destroy.bind(agent);
  agent.destroy = () => {
    while (pool.length > 0) {
      pool.pop()?.destroy();
    }
    origDestroy();
  };
  return { agent, openSockets: pool.length };
}

async function fetchStats(url) {
  const res = await fetch(`${url}/internal/stats`, {
    headers: { 'x-service-token': SERVICE_TOKEN },
  });
  return res.json();
}

function diffCauses(after, before) {
  const out = {};
  const keys = new Set([...Object.keys(after.shed_causes ?? {}), ...Object.keys(before.shed_causes ?? {})]);
  for (const k of keys) {
    const d = (after.shed_causes?.[k] ?? 0) - (before.shed_causes?.[k] ?? 0);
    if (d > 0) {
      out[k] = d;
    }
  }
  return out;
}

function mergeCauses(a, b) {
  const out = { ...a };
  for (const [k, v] of Object.entries(b)) {
    out[k] = (out[k] ?? 0) + v;
  }
  return out;
}

async function main() {
  const { agent, openSockets } = await createPrewarmedAgent(BASE_URL, USERS);
  try {
    console.log(`Pre-opened ${openSockets} distinct TCP sockets to ${BASE_URL}`);
    console.log(`Running 500-concurrent NO-RETRY burst x ${RUNS} (stock=${STOCK}, users=${USERS}, qty=1)`);

    let allPassed = true;
    for (let run = 1; run <= RUNS; run += 1) {
      const storeId = 'burst500-store';
      const productId = 'burst500-product';

      const setupRes = await fetch(`${BASE_URL}/api/eval/setup`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ store_id: storeId, product_id: productId, stock: STOCK, users: USERS }),
      });
      if (setupRes.status !== 200) {
        throw new Error(`eval/setup failed on run ${run}: HTTP ${setupRes.status}`);
      }
      const { users } = await setupRes.json();

      const before1 = await fetchStats(INV1_URL);
      const before2 = await fetchStats(INV2_URL);

      let inFlight = 0;
      let peakInFlight = 0;

      const results = await Promise.all(
        users.map(async (u) => {
          inFlight += 1;
          if (inFlight > peakInFlight) {
            peakInFlight = inFlight;
          }
          try {
            const res = await sendHttp(
              agent,
              `${BASE_URL}/api/cart/reserve`,
              'POST',
              { authorization: `Bearer ${u.token}`, connection: 'keep-alive' },
              { store_id: storeId, product_id: productId, qty: 1 },
            );
            return { status: res.status, replica: res.headers['x-inventory-replica'] ?? 'unknown' };
          } catch (err) {
            return { status: -1, replica: 'error', err: err instanceof Error ? err.message : String(err) };
          } finally {
            inFlight -= 1;
          }
        }),
      );

      const after1 = await fetchStats(INV1_URL);
      const after2 = await fetchStats(INV2_URL);
      const causes = mergeCauses(diffCauses(after1, before1), diffCauses(after2, before2));

      const ok = results.filter((r) => r.status === 200).length;
      const conflict409 = results.filter((r) => r.status === 409).length;
      const shed429 = results.filter((r) => r.status === 429).length;
      const errors = results.filter((r) => r.status !== 200 && r.status !== 409 && r.status !== 429).length;
      const replicaCounts = {};
      for (const r of results) {
        if (r.replica !== 'error') {
          replicaCounts[r.replica] = (replicaCounts[r.replica] ?? 0) + 1;
        }
      }

      const stock = await (
        await fetch(`${INV1_URL}/internal/stock/${encodeURIComponent(storeId)}/${encodeURIComponent(productId)}`, {
          headers: { 'x-service-token': SERVICE_TOKEN },
        })
      ).json();
      const audit = await (
        await fetch(`${INV1_URL}/internal/audit`, {
          headers: { 'x-service-token': SERVICE_TOKEN },
        })
      ).json();

      const pass =
        ok === STOCK &&
        conflict409 === USERS - STOCK &&
        shed429 === 0 &&
        errors === 0 &&
        peakInFlight === USERS &&
        stock.available === 0 &&
        stock.held === STOCK &&
        stock.sold === 0 &&
        audit.oversell_violations_total === 0;

      if (!pass) {
        allPassed = false;
      }

      console.log(
        `Run ${String(run).padStart(2, '0')}/${RUNS}: ok=${ok} 409=${conflict409} 429=${shed429} err=${errors} client_peak=${peakInFlight} srv_peak=${after1.in_flight_peak}+${after2.in_flight_peak} avail=${stock.available} held=${stock.held} sold=${stock.sold} viol=${audit.oversell_violations_total} shed_causes=${JSON.stringify(causes)} replicas=${JSON.stringify(replicaCounts)} ${pass ? 'PASS' : 'FAIL'}`,
      );
    }

    if (!allPassed) {
      process.exit(1);
    }
  } finally {
    agent.destroy();
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
