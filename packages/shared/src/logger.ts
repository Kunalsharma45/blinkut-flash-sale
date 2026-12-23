import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import pino, { type Logger, type LoggerOptions } from 'pino';
import {
  CORRELATION_ID_HEADER,
  enterCorrelationId,
  getCorrelationId,
  resolveCorrelationId,
} from './correlation.js';

declare module 'fastify' {
  interface FastifyRequest {
    correlationId: string;
    requestStartNs: bigint;
  }
}

export interface CreateLoggerOptions {
  service: string;
  level?: string;
  destination?: pino.DestinationStream;
}

const REDACT_PATHS = [
  'authorization',
  'x-service-token',
  'x-signature',
  'cookie',
  'set-cookie',
  'token',
  'password',
  'secret',
  '*.authorization',
  '*.token',
  '*.password',
  '*.secret',
  'headers.authorization',
  'headers["x-service-token"]',
  'headers["x-signature"]',
  'headers.cookie',
  'req.headers.authorization',
  'req.headers["x-service-token"]',
  'req.headers["x-signature"]',
  'req.headers.cookie',
];

export function createLogger(options: CreateLoggerOptions): Logger {
  const pinoOptions: LoggerOptions = {
    level: options.level ?? process.env['LOG_LEVEL'] ?? 'info',
    base: { service: options.service },
    timestamp: pino.stdTimeFunctions.isoTime,
    formatters: {
      level: (label) => ({ level: label }),
    },
    redact: {
      paths: REDACT_PATHS,
      censor: '[REDACTED]',
    },
    mixin: () => {
      const correlationId = getCorrelationId();
      return correlationId ? { correlation_id: correlationId } : {};
    },
  };

  return options.destination ? pino(pinoOptions, options.destination) : pino(pinoOptions);
}

export function registerHttpLogging(
  app: FastifyInstance,
  logger: Logger,
  serviceName: string,
): void {
  app.decorateRequest('correlationId', '');
  app.decorateRequest('requestStartNs', 0n);

  app.addHook('onRequest', async (request: FastifyRequest, reply: FastifyReply) => {
    const correlationId = resolveCorrelationId(request.headers[CORRELATION_ID_HEADER]);
    request.correlationId = correlationId;
    request.requestStartNs = process.hrtime.bigint();
    enterCorrelationId(correlationId);
    reply.header(CORRELATION_ID_HEADER, correlationId);
  });

  app.addHook('onResponse', async (request: FastifyRequest, reply: FastifyReply) => {
    const durationNs = process.hrtime.bigint() - request.requestStartNs;
    const durationMs = Number(durationNs) / 1_000_000;
    const route = request.routeOptions?.url ?? request.url.split('?')[0] ?? request.url;

    logger.info(
      {
        correlation_id: request.correlationId,
        service: serviceName,
        route,
        method: request.method,
        status: reply.statusCode,
        duration_ms: Math.round(durationMs * 100) / 100,
      },
      'http_request',
    );
  });
}
