import { Writable } from 'node:stream';
import Fastify from 'fastify';
import { describe, expect, it } from 'vitest';
import { createLogger, registerHttpLogging } from '../../src/logger.js';

function createMemoryStream() {
  const lines: string[] = [];
  const stream = new Writable({
    write(chunk: Buffer, _encoding, callback) {
      lines.push(chunk.toString('utf8'));
      callback();
    },
  });
  return { lines, stream };
}

describe('logger', () => {
  it('redacts tokens and secrets from JSON logs', () => {
    const { lines, stream } = createMemoryStream();
    const logger = createLogger({ service: 'test-svc', destination: stream });

    logger.info(
      {
        authorization: 'Bearer super-secret-jwt',
        'x-service-token': 'internal-secret',
        nested: { password: 'pw', token: 'tok' },
      },
      'auth_event',
    );

    const parsed = JSON.parse(lines.join('')) as Record<string, unknown>;
    expect(parsed['service']).toBe('test-svc');
    expect(parsed['authorization']).toBe('[REDACTED]');
    expect(parsed['x-service-token']).toBe('[REDACTED]');
    expect((parsed['nested'] as Record<string, unknown>)['password']).toBe('[REDACTED]');
    expect((parsed['nested'] as Record<string, unknown>)['token']).toBe('[REDACTED]');
  });

  it('logs required HTTP fields and propagates x-correlation-id', async () => {
    const { lines, stream } = createMemoryStream();
    const logger = createLogger({ service: 'gateway', destination: stream });
    const app = Fastify({ logger: false });
    registerHttpLogging(app, logger, 'gateway');

    app.get('/ping', (_request, reply) => {
      logger.info('inside_handler');
      return reply.send({ ok: true });
    });

    const res = await app.inject({
      method: 'GET',
      url: '/ping',
      headers: { 'x-correlation-id': 'corr-http-99' },
    });

    expect(res.statusCode).toBe(200);
    expect(res.headers['x-correlation-id']).toBe('corr-http-99');

    const entries = lines
      .join('')
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line) as Record<string, unknown>);

    const handlerLog = entries.find((e) => e['msg'] === 'inside_handler');
    expect(handlerLog?.['correlation_id']).toBe('corr-http-99');

    const httpLog = entries.find((e) => e['msg'] === 'http_request');
    expect(httpLog).toMatchObject({
      correlation_id: 'corr-http-99',
      service: 'gateway',
      route: '/ping',
      status: 200,
    });
    expect(typeof httpLog?.['duration_ms']).toBe('number');

    await app.close();
  });
});
