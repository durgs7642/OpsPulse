import { createServer, type Server } from 'node:http';
import type { createDbPool } from '@opspulse/shared';
import { describeError, log } from './logger.js';
import type { IngestionMetrics } from './metrics.js';

type DbPool = Pick<ReturnType<typeof createDbPool>, 'query'>;

export interface HealthServerOptions {
  port: number;
  pool: DbPool;
  metrics: IngestionMetrics;
  isReady: () => boolean;
}

export interface RunningHealthServer {
  port: number;
  close: () => Promise<void>;
}

function sendJson(
  response: import('node:http').ServerResponse,
  statusCode: number,
  body: unknown,
): void {
  response.writeHead(statusCode, {
    'cache-control': 'no-store',
    'content-type': 'application/json; charset=utf-8',
  });
  response.end(JSON.stringify(body));
}

async function handleRequest(
  request: import('node:http').IncomingMessage,
  response: import('node:http').ServerResponse,
  options: HealthServerOptions,
): Promise<void> {
  const path = request.url?.split('?')[0] ?? '/';
  if (request.method !== 'GET') {
    sendJson(response, 405, { error: 'method_not_allowed' });
    return;
  }
  if (path === '/metrics') {
    sendJson(response, 200, {
      service: 'ingestion',
      ...options.metrics.snapshot(),
    });
    return;
  }
  if (path !== '/health') {
    sendJson(response, 404, { error: 'not_found' });
    return;
  }
  if (!options.isReady()) {
    sendJson(response, 503, { service: 'ingestion', status: 'not_ready' });
    return;
  }

  try {
    await options.pool.query('SELECT 1');
    sendJson(response, 200, {
      service: 'ingestion',
      status: 'ok',
      dependencies: { database: 'ok' },
    });
  } catch (error) {
    log('error', 'Health check failed.', {
      ...describeError(error),
      dependency: 'database',
    });
    sendJson(response, 503, {
      service: 'ingestion',
      status: 'unhealthy',
      dependencies: { database: 'unavailable' },
    });
  }
}

export async function startHealthServer(
  options: HealthServerOptions,
): Promise<RunningHealthServer> {
  const server: Server = createServer((request, response) => {
    void handleRequest(request, response, options).catch((error: unknown) => {
      log('error', 'Health server request failed.', describeError(error));
      if (!response.headersSent) {
        sendJson(response, 500, { error: 'internal_server_error' });
      } else {
        response.destroy();
      }
    });
  });

  const onServerError = (error: Error): void => {
    log('error', 'Health server encountered an error.', describeError(error));
  };
  server.on('error', onServerError);

  try {
    await new Promise<void>((resolve, reject) => {
      server.once('listening', resolve);
      server.once('error', reject);
      server.listen(options.port, '0.0.0.0');
    });
  } catch (error) {
    server.off('error', onServerError);
    throw new Error('Failed to start the ingestion health server.', {
      cause: error,
    });
  }

  const address = server.address();
  if (!address || typeof address === 'string') {
    server.off('error', onServerError);
    await closeServer(server);
    throw new Error('Ingestion health server has no TCP address.');
  }

  return {
    port: address.port,
    close: () => closeServer(server),
  };
}

function closeServer(server: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error) {
        reject(
          new Error('Failed to close ingestion health server.', {
            cause: error,
          }),
        );
        return;
      }
      resolve();
    });
  });
}
