import { execFileSync, spawnSync } from 'node:child_process';
import { copyFileSync, existsSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dirname, '..');
const ENV_PATH = resolve(ROOT, '.env');
const ENV_EXAMPLE_PATH = resolve(ROOT, '.env.example');

const LONG_RUNNING_SERVICES = [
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
  'prometheus',
  'loki',
  'grafana',
  'ops-copilot',
];
const ONE_SHOT_SERVICES = ['redpanda-init', 'migrate'];

function inspectStatus(service) {
  const containerId = execFileSync(
    'docker',
    ['compose', 'ps', '-aq', service],
    { cwd: ROOT, encoding: 'utf8' },
  ).trim();

  if (!containerId) {
    return { state: 'missing', health: 'none', exitCode: -1 };
  }

  const raw = execFileSync(
    'docker',
    [
      'inspect',
      '-f',
      '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}|{{.State.ExitCode}}',
      containerId,
    ],
    { cwd: ROOT, encoding: 'utf8' },
  ).trim();

  const [state, health, exitCodeRaw] = raw.split('|');
  return { state, health, exitCode: Number.parseInt(exitCodeRaw ?? '-1', 10) };
}

async function waitForStack(timeoutMs = 180_000) {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    const oneShotStatuses = ONE_SHOT_SERVICES.map((svc) => ({ svc, ...inspectStatus(svc) }));
    const longStatuses = LONG_RUNNING_SERVICES.map((svc) => ({ svc, ...inspectStatus(svc) }));

    const failedOneShot = oneShotStatuses.find((s) => s.state === 'exited' && s.exitCode !== 0);
    if (failedOneShot) {
      throw new Error(`One-shot service '${failedOneShot.svc}' exited with code ${failedOneShot.exitCode}`);
    }

    const allOneShotDone = oneShotStatuses.every((s) => s.state === 'exited' && s.exitCode === 0);
    const allHealthy = longStatuses.every((s) => s.state === 'running' && s.health === 'healthy');

    if (allOneShotDone && allHealthy) {
      return { oneShotStatuses, longStatuses };
    }

    await new Promise((r) => setTimeout(r, 2_000));
  }

  throw new Error(`Timed out after ${timeoutMs}ms waiting for Blinkut stack health`);
}

async function main() {
  if (!existsSync(ENV_PATH)) {
    copyFileSync(ENV_EXAMPLE_PATH, ENV_PATH);
    console.log('Created .env from .env.example (replace placeholder secrets before live deploy).');
  }

  console.log('Starting Blinkut stack (docker compose up -d --build)...');
  const up = spawnSync('docker', ['compose', 'up', '-d', '--build'], {
    cwd: ROOT,
    stdio: 'inherit',
  });
  if (up.status !== 0) {
    process.exit(up.status ?? 1);
  }

  console.log('Waiting for one-shot init/migrations and healthy services...');
  const { oneShotStatuses, longStatuses } = await waitForStack();

  for (const s of oneShotStatuses) {
    console.log(`  [ok] ${s.svc}: exited (${s.exitCode})`);
  }
  for (const s of longStatuses) {
    console.log(`  [ok] ${s.svc}: ${s.state} (${s.health})`);
  }

  console.log('Blinkut stack is ready.');
  console.log('  Gateway 1: http://localhost:3000');
  console.log('  Gateway 2: http://localhost:3002');
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
