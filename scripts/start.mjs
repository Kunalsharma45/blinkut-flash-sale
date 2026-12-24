import { execFileSync, spawnSync } from 'node:child_process';
import { copyFileSync, existsSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dirname, '..');
const ENV_PATH = resolve(ROOT, '.env');
const ENV_EXAMPLE_PATH = resolve(ROOT, '.env.example');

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
const ONE_SHOT_SERVICES = ['redpanda-init', 'migrate'];
const OBSERVABILITY_SERVICES = ['prometheus', 'loki', 'alloy', 'grafana', 'ops-copilot'];
const OBSERVABILITY_HEALTHY = ['prometheus', 'alloy', 'grafana', 'ops-copilot'];

function inspectStatus(service) {
  const containerId = execFileSync(
    'docker',
    ['compose', 'ps', '-aq', service],
    { cwd: ROOT, encoding: 'utf8' },
  ).trim();

  if (!containerId) {
    return { state: 'missing', health: 'none', exitCode: -1, restarts: -1 };
  }

  const raw = execFileSync(
    'docker',
    [
      'inspect',
      '-f',
      '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}|{{.State.ExitCode}}|{{.RestartCount}}',
      containerId,
    ],
    { cwd: ROOT, encoding: 'utf8' },
  ).trim();

  const [state, health, exitCodeRaw, restartsRaw] = raw.split('|');
  return {
    state,
    health,
    exitCode: Number.parseInt(exitCodeRaw ?? '-1', 10),
    restarts: Number.parseInt(restartsRaw ?? '-1', 10),
  };
}

async function waitForCore(timeoutMs = 180_000) {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    const oneShotStatuses = ONE_SHOT_SERVICES.map((svc) => ({ svc, ...inspectStatus(svc) }));
    const coreStatuses = CORE_SERVICES.map((svc) => ({ svc, ...inspectStatus(svc) }));

    const failedOneShot = oneShotStatuses.find((s) => s.state === 'exited' && s.exitCode !== 0);
    if (failedOneShot) {
      throw new Error(`One-shot service '${failedOneShot.svc}' exited with code ${failedOneShot.exitCode}`);
    }

    const allOneShotDone = oneShotStatuses.every((s) => s.state === 'exited' && s.exitCode === 0);
    const allHealthy = coreStatuses.every((s) => s.state === 'running' && s.health === 'healthy');

    if (allOneShotDone && allHealthy) {
      return { oneShotStatuses, coreStatuses };
    }

    await new Promise((r) => setTimeout(r, 2_000));
  }

  throw new Error(`Timed out after ${timeoutMs}ms waiting for Blinkut core services`);
}

async function waitForObservability(timeoutMs = 90_000) {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    const statuses = OBSERVABILITY_SERVICES.map((svc) => ({ svc, ...inspectStatus(svc) }));
    const ok = statuses.every((s) => {
      if (s.state !== 'running') {
        return false;
      }
      if (OBSERVABILITY_HEALTHY.includes(s.svc)) {
        return s.health === 'healthy';
      }
      return true;
    });
    if (ok) {
      return statuses;
    }
    await new Promise((r) => setTimeout(r, 2_000));
  }

  return OBSERVABILITY_SERVICES.map((svc) => ({ svc, ...inspectStatus(svc) }));
}

async function main() {
  if (!existsSync(ENV_PATH)) {
    copyFileSync(ENV_EXAMPLE_PATH, ENV_PATH);
    console.log('Created .env from .env.example (replace placeholder secrets before live deploy).');
  }

  // Stage 1: bring up core application services strictly without observability so a
  // monitoring misconfiguration can never stop or block the storefront API.
  console.log('Starting Blinkut core services...');
  const coreUp = spawnSync(
    'docker',
    ['compose', 'up', '-d', '--build', ...ONE_SHOT_SERVICES, ...CORE_SERVICES],
    { cwd: ROOT, stdio: 'inherit' },
  );
  if (coreUp.status !== 0) {
    process.exit(coreUp.status ?? 1);
  }

  console.log('Waiting for one-shot init/migrations and healthy core services...');
  const { oneShotStatuses, coreStatuses } = await waitForCore();

  for (const s of oneShotStatuses) {
    console.log(`  [ok] ${s.svc}: exited (${s.exitCode})`);
  }
  for (const s of coreStatuses) {
    console.log(`  [ok] ${s.svc}: ${s.state} (${s.health}, restarts=${s.restarts})`);
  }

  // Stage 2: start observability services independently (warnings only on failure).
  console.log('Starting Blinkut observability services (isolated from core)...');
  const obsUp = spawnSync(
    'docker',
    ['compose', 'up', '-d', '--build', ...OBSERVABILITY_SERVICES],
    { cwd: ROOT, stdio: 'inherit' },
  );
  if (obsUp.status !== 0) {
    console.warn('Warning: observability stack failed to start; core services remain healthy.');
    return;
  }

  const obsStatuses = await waitForObservability();
  for (const s of obsStatuses) {
    const tag =
      s.state === 'running' && (!OBSERVABILITY_HEALTHY.includes(s.svc) || s.health === 'healthy')
        ? 'ok'
        : 'warn';
    console.log(`  [${tag}] ${s.svc}: ${s.state} (${s.health}, restarts=${s.restarts})`);
  }

  console.log('Blinkut stack is ready.');
  console.log('  Gateway 1:   http://localhost:3000');
  console.log('  Gateway 2:   http://localhost:3002');
  console.log('  Ops Copilot: http://localhost:3008');
  console.log('  Grafana:     http://localhost:3009/grafana/');
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
