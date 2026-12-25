import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const COMPOSE_ARGS = ['-f', 'docker-compose.yml', '-f', 'docker-compose.prod.yml'];
const ONE_SHOT_SERVICES = ['redpanda-init', 'migrate'];
const CORE_SERVICES = [
  'postgres',
  'redis',
  'redpanda',
  'inventory-1',
  'inventory-2',
  'catalog-1',
  'catalog-2',
  'checkout',
  'payment-mock',
  'notification',
  'gateway-1',
  'gateway-2',
];
const OBS_SERVICES = ['prometheus', 'loki', 'alloy', 'grafana', 'ops-copilot'];
const OBS_WITH_HEALTHCHECK = ['prometheus', 'alloy', 'grafana', 'ops-copilot'];
const EXPECTED_PROM_TARGETS = [
  'gateway-1:9100',
  'gateway-2:9100',
  'inventory-1:3001',
  'inventory-2:3001',
  'catalog-1:3007',
  'catalog-2:3007',
  'checkout:3004',
  'payment-mock:3005',
  'notification:3006',
];
const MUST_HAVE_NO_HOST_PORTS = [
  'postgres',
  'redis',
  'redpanda',
  'inventory-1',
  'inventory-2',
  'catalog-1',
  'catalog-2',
  'checkout',
  'payment-mock',
  'notification',
  'prometheus',
  'loki',
  'alloy',
];

function readEnvFile(path) {
  const map = new Map();
  for (const rawLine of readFileSync(path, 'utf8').split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) {
      continue;
    }
    const idx = line.indexOf('=');
    if (idx > 0) {
      map.set(line.slice(0, idx), line.slice(idx + 1));
    }
  }
  return map;
}

function compose(args) {
  return execFileSync('docker', ['compose', ...COMPOSE_ARGS, ...args], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

function inspectService(service) {
  const containerId = compose(['ps', '-aq', service]);
  if (!containerId) {
    return { service, state: 'missing', health: 'none', exitCode: -1, restarts: -1 };
  }
  const raw = execFileSync(
    'docker',
    [
      'inspect',
      '-f',
      '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}|{{.State.ExitCode}}|{{.RestartCount}}',
      containerId,
    ],
    { encoding: 'utf8' },
  ).trim();
  const [state, health, exitCodeRaw, restartsRaw] = raw.split('|');
  return {
    service,
    state,
    health,
    exitCode: Number.parseInt(exitCodeRaw ?? '-1', 10),
    restarts: Number.parseInt(restartsRaw ?? '-1', 10),
  };
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitForAllHealthy(timeoutMs = 180_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const oneShot = ONE_SHOT_SERVICES.map(inspectService);
    const core = CORE_SERVICES.map(inspectService);
    const obs = OBS_SERVICES.map(inspectService);

    const failedOneShot = oneShot.find((s) => s.state === 'exited' && s.exitCode !== 0);
    if (failedOneShot) {
      throw new Error(`One-shot service failed: ${JSON.stringify(failedOneShot)}`);
    }

    const oneShotOk = oneShot.every((s) => s.state === 'exited' && s.exitCode === 0);
    const coreOk = core.every((s) => s.state === 'running' && s.health === 'healthy');
    const obsOk = obs.every(
      (s) =>
        s.state === 'running' &&
        (!OBS_WITH_HEALTHCHECK.includes(s.service) || s.health === 'healthy'),
    );

    if (oneShotOk && coreOk && obsOk) {
      return { oneShot, core, obs };
    }
    await sleep(3_000);
  }

  const snapshot = {
    oneShot: ONE_SHOT_SERVICES.map(inspectService),
    core: CORE_SERVICES.map(inspectService),
    obs: OBS_SERVICES.map(inspectService),
  };
  throw new Error(`Timed out waiting for full stack health: ${JSON.stringify(snapshot)}`);
}

async function assertHttp(url, expectedStatus, init) {
  const res = await fetch(url, { ...init, signal: globalThis.AbortSignal.timeout(5_000) });
  if (res.status !== expectedStatus) {
    throw new Error(`${url} returned ${res.status}, expected ${expectedStatus}`);
  }
  return res;
}

async function waitForCondition(label, fn, timeoutMs = 45_000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = '';
  while (Date.now() < deadline) {
    try {
      const ok = await fn();
      if (ok) {
        return;
      }
    } catch (err) {
      lastErr = err instanceof Error ? err.message : String(err);
    }
    await sleep(2_000);
  }
  throw new Error(`Timed out waiting for ${label}${lastErr ? `: ${lastErr}` : ''}`);
}

async function main() {
  const envMap = readEnvFile(resolve('.env'));
  const grafanaUser = envMap.get('GRAFANA_ADMIN_USER') ?? 'admin';
  const grafanaPass = envMap.get('GRAFANA_ADMIN_PASSWORD') ?? '';
  const copilotUser = envMap.get('OPS_COPILOT_USER') ?? 'admin';
  const copilotPass = envMap.get('OPS_COPILOT_PASSWORD') ?? '';

  // 1. Verify compose graph isolation: no core/one-shot service depends on observability,
  //    and internal/monitoring services expose zero host ports.
  const cfg = JSON.parse(compose(['config', '--format', 'json']));
  for (const svc of [...ONE_SHOT_SERVICES, ...CORE_SERVICES]) {
    const deps = Object.keys(cfg.services?.[svc]?.depends_on ?? {});
    const bad = deps.filter((d) => OBS_SERVICES.includes(d));
    if (bad.length > 0) {
      throw new Error(`Core service '${svc}' must not depend on observability: ${bad.join(', ')}`);
    }
  }
  for (const svc of MUST_HAVE_NO_HOST_PORTS) {
    const ports = cfg.services?.[svc]?.ports ?? [];
    if (ports.length > 0) {
      throw new Error(`Service '${svc}' must not expose host ports in prod overlay: ${JSON.stringify(ports)}`);
    }
  }
  console.log('[ok] Compose dependency isolation and prod host-port restrictions verified.');

  // 1b. Verify every long-running service has restart policy 'unless-stopped'
  //     and one-shot services have 'no' (survives server reboot).
  for (const svc of [...CORE_SERVICES, ...OBS_SERVICES]) {
    const cid = compose(['ps', '-aq', svc]);
    const policy = execFileSync('docker', ['inspect', '-f', '{{.HostConfig.RestartPolicy.Name}}', cid], {
      encoding: 'utf8',
    }).trim();
    if (policy !== 'unless-stopped') {
      throw new Error(`Service '${svc}' restart policy is '${policy}', expected 'unless-stopped'`);
    }
  }
  for (const svc of ONE_SHOT_SERVICES) {
    const cid = compose(['ps', '-aq', svc]);
    const policy = execFileSync('docker', ['inspect', '-f', '{{.HostConfig.RestartPolicy.Name}}', cid], {
      encoding: 'utf8',
    }).trim();
    if (policy !== 'no' && policy !== '') {
      throw new Error(`One-shot '${svc}' restart policy is '${policy}', expected 'no'`);
    }
  }
  console.log('[ok] All 17 long-running services use restart: unless-stopped (one-shots use no).');

  // 2. Wait for every service to reach healthy/running.
  const initial = await waitForAllHealthy();
  for (const s of [...initial.core, ...initial.obs]) {
    if (s.restarts !== 0) {
      throw new Error(`Service '${s.service}' restarted ${s.restarts} time(s) during startup`);
    }
    console.log(`[ok] ${s.service}: state=${s.state} health=${s.health} restarts=${s.restarts}`);
  }

  // 3. Probe public gateway endpoints and verify internal/metrics/eval endpoints stay blocked.
  await assertHttp('http://127.0.0.1:3000/health/ready', 200);
  await assertHttp('http://127.0.0.1:3002/health/ready', 200);
  await assertHttp('http://127.0.0.1:3000/docs', 200);
  await assertHttp('http://127.0.0.1:3000/metrics', 404);
  await assertHttp('http://127.0.0.1:3000/internal/audit', 404);
  await assertHttp('http://127.0.0.1:3000/admin/config', 404);
  await assertHttp('http://127.0.0.1:3000/api/eval/setup', 404);
  console.log('[ok] Gateways ready and internal/metrics/admin/eval endpoints blocked.');

  // 4. Verify Prometheus scrapes all 9 internal service targets as UP.
  await waitForCondition('Prometheus targets UP', async () => {
    const raw = compose(['exec', '-T', 'prometheus', 'wget', '-qO-', 'http://127.0.0.1:9090/api/v1/targets']);
    const data = JSON.parse(raw);
    const active = data?.data?.activeTargets ?? [];
    const upInstances = new Set(
      active.filter((t) => t.health === 'up').map((t) => t.labels?.instance),
    );
    const missing = EXPECTED_PROM_TARGETS.filter((t) => !upInstances.has(t));
    if (missing.length > 0) {
      throw new Error(`Targets not UP yet: ${missing.join(', ')}`);
    }
    return true;
  });
  console.log(`[ok] Prometheus scraping all ${EXPECTED_PROM_TARGETS.length} targets UP.`);

  // 5. Verify Loki /ready and confirm Alloy pushed real Blinkut JSON logs into Loki.
  await waitForCondition('Loki /ready and Alloy log ingestion', async () => {
    const readyOut = compose([
      'exec',
      '-T',
      'ops-copilot',
      'node',
      '-e',
      "fetch('http://loki:3100/ready').then(async r=>{if(!r.ok)process.exit(1);console.log(await r.text());})",
    ]);
    if (!readyOut.toLowerCase().includes('ready')) {
      throw new Error(`Loki not ready: ${readyOut}`);
    }
    const queryOut = compose([
      'exec',
      '-T',
      'ops-copilot',
      'node',
      '-e',
      "fetch('http://loki:3100/loki/api/v1/query_range?query=' + encodeURIComponent('{service=~\".+\"}') + '&limit=5').then(async r=>{if(!r.ok)process.exit(1);console.log(await r.text());})",
    ]);
    const parsed = JSON.parse(queryOut);
    const streams = parsed?.data?.result ?? [];
    if (streams.length === 0) {
      throw new Error('No log streams ingested from Alloy yet');
    }
    return true;
  });
  console.log('[ok] Loki ready and Alloy log ingestion verified.');

  // 6. Verify Grafana subpath health & provisioned Blinkut overview dashboard.
  await assertHttp('http://127.0.0.1:3009/grafana/api/health', 200);
  const grafanaAuth = `Basic ${Buffer.from(`${grafanaUser}:${grafanaPass}`).toString('base64')}`;
  await assertHttp('http://127.0.0.1:3009/grafana/api/dashboards/uid/blinkut-overview', 200, {
    headers: { authorization: grafanaAuth },
  });
  console.log('[ok] Grafana /grafana/ health and provisioned blinkut-overview dashboard verified.');

  // 7. Verify Ops Copilot Basic Auth and live read-only spike explanation.
  await assertHttp('http://127.0.0.1:3008/health/ready', 200);
  await assertHttp('http://127.0.0.1:3008/api/chat', 401, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ question: 'why did checkout errors spike at 20:03?' }),
  });
  const copilotAuth = `Basic ${Buffer.from(`${copilotUser}:${copilotPass}`).toString('base64')}`;
  const chatRes = await assertHttp('http://127.0.0.1:3008/api/chat', 200, {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: copilotAuth },
    body: JSON.stringify({ question: 'why did checkout errors spike at 20:03?' }),
  });
  const report = await chatRes.json();
  for (const key of ['what_happened', 'evidence', 'likely_cause', 'confidence', 'next_step']) {
    if (!(key in report)) {
      throw new Error(`Ops Copilot report missing key: ${key}`);
    }
  }
  await assertHttp('http://127.0.0.1:3008/api/ops/restock-suggestions', 401);
  const restockRes = await assertHttp('http://127.0.0.1:3008/api/ops/restock-suggestions?windowMinutes=60&targetMinutes=60', 200, {
    headers: { authorization: copilotAuth },
  });
  const restockBody = await restockRes.json();
  if (!Array.isArray(restockBody.suggestions)) {
    throw new Error(`Restock suggestions missing array field: ${JSON.stringify(restockBody)}`);
  }
  console.log('[ok] Ops Copilot Basic Auth, live report, and restock suggestions endpoint verified.');

  // 8. Wait 15s and confirm every container stayed healthy with zero restarts.
  await sleep(15_000);
  for (const svc of [...CORE_SERVICES, ...OBS_SERVICES]) {
    const status = inspectService(svc);
    const healthyOk =
      status.state === 'running' &&
      (svc === 'loki' || status.health === 'healthy');
    if (!healthyOk || status.restarts !== 0) {
      throw new Error(`Stability check failed for '${svc}': ${JSON.stringify(status)}`);
    }
  }
  console.log('[ok] 15s stability check passed: all 17 long-running services healthy with 0 restarts.');
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
