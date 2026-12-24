import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';

const rawPath = resolve(process.argv[2] ?? 'test-reports/integration-raw.log');
const sanitizedPath = resolve(process.argv[3] ?? 'test-reports/integration-sanitized.log');
const summaryPath = process.env.GITHUB_STEP_SUMMARY;
const exitCode = Number.parseInt(process.argv[4] ?? '0', 10);

function stripAnsi(text) {
  let out = '';
  for (let i = 0; i < text.length; i += 1) {
    if (text.charCodeAt(i) === 27 && text[i + 1] === '[') {
      i += 2;
      while (i < text.length && !((text[i] >= 'A' && text[i] <= 'Z') || (text[i] >= 'a' && text[i] <= 'z'))) {
        i += 1;
      }
      continue;
    }
    out += text[i];
  }
  return out;
}

function redact(text) {
  return text
    .replace(/(postgres(?:ql)?:\/\/[^:\s/]+:)[^@\s/]+(@)/gi, '$1[REDACTED]$2')
    .replace(/(redis:\/\/[^:\s/]*:)[^@\s/]+(@)/gi, '$1[REDACTED]$2')
    .replace(/(Bearer\s+)[A-Za-z0-9._\-+=/]+/gi, '$1[REDACTED]')
    .replace(/whsec_[A-Za-z0-9_-]+/g, 'whsec_[REDACTED]')
    .replace(/((?:password|secret|token|api_?key)["']?\s*[:=]\s*["']?)[^"',\s}\]]+/gi, '$1[REDACTED]')
    .replace(/^.*Serialized Error:.*$/gm, '[Serialized Error line omitted to prevent leaking pg.Client credentials]');
}

if (!existsSync(rawPath)) {
  const msg = 'No integration log file found at ' + rawPath;
  console.log(msg);
  if (summaryPath) {
    appendFileSync(summaryPath, `### Integration Tests Summary\n\n${msg}\n`);
  }
  process.exit(0);
}

const raw = readFileSync(rawPath, 'utf8');
const sanitized = redact(stripAnsi(raw));

mkdirSync(dirname(sanitizedPath), { recursive: true });
writeFileSync(sanitizedPath, sanitized, 'utf8');

const lines = sanitized.split(/\r?\n/);
const highlights = lines.filter((line) =>
  /(^\s*FAIL\s+|AssertionError|^\s*error\s*:|Uncaught Exception|Unhandled Errors|^\s*Test Files\s+|^\s*Tests\s+\d+|^\s*Errors\s+\d+|^\s*Duration\s+|originated in|code:\s*'|ECONNREFUSED|ECONNRESET|TypeError:|DRILL_|Timed out waiting|Expected |Got type=|Noise route)/i.test(
    line,
  ),
);

const statusLabel = exitCode === 0 ? 'PASSED' : `FAILED (exit ${exitCode})`;
const summaryLines = [
  `### Integration Tests: ${statusLabel}`,
  '',
  'Sanitized output (secrets and `Serialized Error` client dumps redacted):',
  '',
  '```text',
  ...(highlights.length > 0 ? highlights.slice(0, 60) : lines.slice(-40)),
  '```',
  '',
];

if (exitCode !== 0) {
  summaryLines.push('#### Tail of sanitized log');
  summaryLines.push('```text');
  summaryLines.push(...lines.slice(-40));
  summaryLines.push('```');
  summaryLines.push('');

  const annotationBody = (highlights.length > 0 ? highlights : lines.slice(-15))
    .slice(0, 10)
    .join(' | ')
    .replace(/%/g, '%25')
    .replace(/\r/g, '%0D')
    .replace(/\n/g, '%0A')
    .slice(0, 900);
  console.log(`::error title=Integration tests failed::${annotationBody}`);
}

if (summaryPath) {
  appendFileSync(summaryPath, `${summaryLines.join('\n')}\n`);
}
