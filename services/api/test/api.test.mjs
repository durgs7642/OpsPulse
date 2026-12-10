import { afterEach, describe, expect, it, vi } from 'vitest';
import { Buffer } from 'node:buffer';
import { buildApi, startLiveFeed } from '../src/app.ts';

const incident = {
  incident_id: '8b45d85f-8977-4b74-96e3-20fd4306d5c0',
  service: 'order',
  start_time: new Date('2026-12-10T10:00:00.000Z'),
  end_time: new Date('2026-12-10T10:05:00.000Z'),
  severity: 'high',
  status: 'open',
  affected_services: ['order', 'payment'],
  rca_status: 'done',
  summary: 'order incident',
  root_cause: 'payment errors increased',
  confidence: 0.82,
  suggested_fix: 'Inspect payment dependency.',
  context: { metrics: {} },
};

function makePool({ failHealth = false } = {}) {
  const clientQuery = vi.fn(async (sql) => {
    if (sql === 'BEGIN' || sql === 'COMMIT' || sql === 'ROLLBACK')
      return { rows: [], rowCount: 0 };
    if (sql.includes('FOR UPDATE')) return { rows: [incident], rowCount: 1 };
    if (sql.includes('INSERT INTO rca_jobs')) return { rows: [], rowCount: 1 };
    if (sql.includes("UPDATE incidents SET rca_status='pending'"))
      return { rows: [], rowCount: 1 };
    return { rows: [], rowCount: 0 };
  });
  const query = vi.fn(async (sql, params = []) => {
    if (sql === 'SELECT 1') {
      if (failHealth) throw new Error('database unavailable');
      return { rows: [{ '?column?': 1 }], rowCount: 1 };
    }
    if (sql.includes('MAX(time)')) return { rows: [], rowCount: 0 };
    if (sql.includes('time_bucket'))
      return {
        rows: [
          {
            bucket: new Date('2026-12-10T10:00:00.000Z'),
            service: 'order',
            samples: 3,
            cpu: 72,
            memory: 64,
            latency_ms: 180,
            error_rate: 0.02,
            anomaly_metrics: ['cpu', 'latencyMs'],
          },
        ],
        rowCount: 1,
      };
    if (sql.includes('COUNT(*)::text AS total'))
      return { rows: [{ total: '1' }], rowCount: 1 };
    if (sql.includes('FROM incidents') && sql.includes('ORDER BY start_time'))
      return { rows: [incident], rowCount: 1 };
    if (sql.includes('FROM logs'))
      return {
        rows: [
          {
            time: new Date('2026-12-10T10:03:00.000Z'),
            level: 'error',
            message: 'payment timeout',
            trace_id: 'trace-1',
          },
        ],
        rowCount: 1,
      };
    if (sql.includes('FROM incidents WHERE incident_id=$1'))
      return { rows: [incident], rowCount: 1 };
    if (sql.includes('UPDATE incidents SET status='))
      return { rows: [{ ...incident, status: params[1] }], rowCount: 1 };
    return { rows: [], rowCount: 0 };
  });
  return {
    query,
    connect: vi.fn(async () => ({ query: clientQuery, release: vi.fn() })),
    end: vi.fn(),
    clientQuery,
  };
}

describe('OpsPulse API integration', () => {
  const apps = [];
  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });
  async function createApp(options = {}) {
    const pool = makePool(options);
    const app = await buildApi({ pool, logger: false, ...options });
    apps.push(app);
    return { app, pool };
  }

  it('serves health and a documented service inventory', async () => {
    const { app } = await createApp();
    const health = await app.inject('/health');
    expect(health.statusCode).toBe(200);
    expect(health.json()).toEqual({ status: 'ok', database: 'ok' });
    const services = await app.inject('/services');
    expect(services.statusCode).toBe(200);
    expect(services.json()).toHaveLength(4);
    expect(
      services.json().find((item) => item.name === 'order').dependsOn,
    ).toEqual(['payment', 'inventory']);
    const docs = await app.inject('/docs/json');
    expect(docs.statusCode).toBe(200);
    expect(docs.json().paths['/incidents/{id}/analyze']).toBeDefined();
    expect(docs.json().paths['/ws/live']).toBeDefined();
  });

  it('uses downsampled metrics and validates metric filters', async () => {
    const { app, pool } = await createApp();
    const response = await app.inject(
      '/metrics?service=order&from=2026-12-10T10:00:00Z&to=2026-12-10T11:00:00Z',
    );
    expect(response.statusCode).toBe(200);
    expect(response.json()).toMatchObject([
      { service: 'order', anomalyMetrics: ['cpu', 'latencyMs'] },
    ]);
    expect(
      pool.query.mock.calls.some(([sql]) => sql.includes('time_bucket')),
    ).toBe(true);
    const invalid = await app.inject('/metrics?service=bogus');
    expect(invalid.statusCode).toBe(400);
  });

  it('filters and paginates incidents, returning RCA and logs on detail', async () => {
    const { app, pool } = await createApp();
    const list = await app.inject(
      '/incidents?status=open&severity=high&service=order&page=2&limit=10',
    );
    expect(list.statusCode).toBe(200);
    expect(list.json()).toMatchObject({ page: 2, limit: 10, total: 1 });
    expect(
      pool.query.mock.calls.some(([, params]) => params.includes('open')),
    ).toBe(true);
    const detail = await app.inject(`/incidents/${incident.incident_id}`);
    expect(detail.statusCode).toBe(200);
    expect(detail.json()).toMatchObject({
      rootCause: 'payment errors increased',
      suggestedFix: 'Inspect payment dependency.',
      logs: [{ message: 'payment timeout', traceId: 'trace-1' }],
    });
  });

  it('persists a new RCA job and supports acknowledgement/resolution', async () => {
    const { app, pool } = await createApp();
    const queued = await app.inject({
      method: 'POST',
      url: `/incidents/${incident.incident_id}/analyze`,
    });
    expect(queued.statusCode).toBe(202);
    expect(queued.json().rcaStatus).toBe('pending');
    expect(
      pool.clientQuery.mock.calls.some(([sql]) =>
        sql.includes('INSERT INTO rca_jobs'),
      ),
    ).toBe(true);
    const updated = await app.inject({
      method: 'PATCH',
      url: `/incidents/${incident.incident_id}`,
      payload: { status: 'acknowledged' },
    });
    expect(updated.statusCode).toBe(200);
    expect(updated.json().status).toBe('acknowledged');
    const invalid = await app.inject({
      method: 'PATCH',
      url: `/incidents/${incident.incident_id}`,
      payload: { status: 'anything' },
    });
    expect(invalid.statusCode).toBe(400);
  });

  it('returns central database errors, enforces CORS, and rate limits requests', async () => {
    const { app } = await createApp({ failHealth: true, rateLimitMax: 2 });
    const unavailable = await app.inject('/health');
    expect(unavailable.statusCode).toBe(503);
    const forbidden = await app.inject({
      url: '/health',
      headers: { origin: 'https://not-allowed.example' },
    });
    expect(forbidden.statusCode).toBe(403);
    await app.inject('/health');
    await app.inject('/health');
    const limited = await app.inject('/health');
    expect(limited.statusCode).toBe(429);
  });

  it('broadcasts validated Kafka metrics and incidents over WebSocket', async () => {
    const { app } = await createApp();
    let deliver;
    const consumer = {
      connect: vi.fn(),
      subscribe: vi.fn(),
      run: vi.fn(async ({ eachMessage }) => {
        deliver = eachMessage;
      }),
      stop: vi.fn(),
      disconnect: vi.fn(),
    };
    const stopFeed = await startLiveFeed(app, { consumer: () => consumer });
    await app.ready();
    const socket = await app.injectWS('/ws/live');
    const readNextMessage = () =>
      new Promise((resolve) => {
        socket.once('message', (payload) =>
          resolve(JSON.parse(payload.toString())),
        );
      });
    const metricMessage = readNextMessage();
    await deliver({
      topic: 'metrics',
      message: {
        value: Buffer.from(
          JSON.stringify({
            eventId: '4fc07203-c329-4b56-8bfb-b8e9d77e974d',
            time: '2026-12-10T10:03:00.000Z',
            service: 'order',
            cpu: 70,
            memory: 60,
            latencyMs: 120,
            errorRate: 0.01,
          }),
        ),
      },
    });
    expect(await metricMessage).toMatchObject({
      type: 'metric',
      data: { service: 'order' },
    });

    const incidentMessage = readNextMessage();
    await deliver({
      topic: 'incidents',
      message: {
        value: Buffer.from(
          JSON.stringify({
            schemaVersion: 1,
            incidentId: incident.incident_id,
            occurredAt: '2026-12-10T10:05:00.000Z',
            services: ['order'],
            severity: 'high',
            anomalyIds: ['67b7288e-ec89-4cc8-8f17-c2b1eaf4b139'],
            summary: 'order incident',
          }),
        ),
      },
    });
    expect(await incidentMessage).toMatchObject({
      type: 'incident',
      data: { incidentId: incident.incident_id },
    });
    socket.close();
    await stopFeed();
  });
});
