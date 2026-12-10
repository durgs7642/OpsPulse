import { randomUUID } from 'node:crypto';
import process from 'node:process';
import cors from '@fastify/cors';
import rateLimit from '@fastify/rate-limit';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import websocket from '@fastify/websocket';
import Fastify from 'fastify';
import type { FastifyInstance } from 'fastify';
import type { Pool, PoolClient, QueryResultRow } from 'pg';
import {
  IncidentSchema,
  MetricEventSchema,
  createDbPool,
  createKafkaClient,
} from '@opspulse/shared';
import type { Kafka } from 'kafkajs';
import { z } from 'zod';
import {
  createJsonSchemaTransform,
  serializerCompiler,
  validatorCompiler,
  type ZodTypeProvider,
} from 'fastify-type-provider-zod';
import {
  AcceptedResponseSchema,
  ErrorResponseSchema,
  HealthResponseSchema,
  IncidentDetailResponseSchema,
  IncidentIdParamsSchema,
  IncidentListItemSchema,
  IncidentListQuerySchema,
  IncidentListResponseSchema,
  MetricBucketSchema,
  MetricQuerySchema,
  PatchIncidentBodySchema,
  ServiceResponseSchema,
} from './schemas.js';

const SERVICE_NAMES = ['auth', 'payment', 'order', 'inventory'] as const;
type ServiceName = (typeof SERVICE_NAMES)[number];
const DEPENDENCIES: Record<ServiceName, ServiceName[]> = {
  order: ['payment', 'inventory'],
  payment: ['auth'],
  auth: [],
  inventory: [],
};
const SERVICE_LIST_SCHEMA = z.array(ServiceResponseSchema);
const METRIC_RESPONSE_SCHEMA = z.array(MetricBucketSchema);
const HealthFailureSchema = ErrorResponseSchema;

export type ApiApp = FastifyInstance & {
  publishLive: (event: { type: 'metric' | 'incident'; data: unknown }) => void;
};
export interface BuildApiOptions {
  pool?: Pool;
  origins?: string[];
  rateLimitMax?: number;
  logger?: boolean;
}

interface ServiceRow extends QueryResultRow {
  service: (typeof SERVICE_NAMES)[number];
  last_seen: Date | string | null;
}
interface MetricRow extends QueryResultRow {
  bucket: Date | string;
  service: (typeof SERVICE_NAMES)[number];
  samples: number | string;
  cpu: number | string | null;
  memory: number | string | null;
  latency_ms: number | string | null;
  error_rate: number | string | null;
  anomaly_metrics: ('cpu' | 'memory' | 'latencyMs' | 'errorRate')[];
}
interface IncidentRow extends QueryResultRow {
  incident_id: string;
  service: (typeof SERVICE_NAMES)[number];
  start_time: Date | string;
  end_time: Date | string;
  severity: 'low' | 'medium' | 'high' | 'critical';
  status: 'open' | 'acknowledged' | 'resolved' | 'closed';
  affected_services: (typeof SERVICE_NAMES)[number][];
  rca_status: 'pending' | 'in_progress' | 'done' | 'failed';
  summary: string | null;
  root_cause: string | null;
  confidence: number | string | null;
  suggested_fix?: string | null;
  context?: unknown;
}

function toIso(value: Date | string): string {
  return value instanceof Date
    ? value.toISOString()
    : new Date(value).toISOString();
}
function toNullableNumber(value: number | string | null): number | null {
  return value === null ? null : Number(value);
}
function incidentListItem(row: IncidentRow) {
  return IncidentListItemSchema.parse({
    incidentId: row.incident_id,
    service: row.service,
    startTime: toIso(row.start_time),
    endTime: toIso(row.end_time),
    severity: row.severity,
    status: row.status,
    affectedServices: row.affected_services,
    rcaStatus: row.rca_status,
    summary: row.summary,
    rootCause: row.root_cause,
    confidence: toNullableNumber(row.confidence),
  });
}

function makeError(
  statusCode: number,
  message: string,
): Error & { statusCode: number } {
  return Object.assign(new Error(message), { statusCode });
}

async function ensureRcaJobs(pool: Pool): Promise<void> {
  await pool.query(
    `CREATE TABLE IF NOT EXISTS rca_jobs (
      incident_id UUID PRIMARY KEY REFERENCES incidents(incident_id) ON DELETE CASCADE,
      event JSONB NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0,
      next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      last_error TEXT
    )`,
  );
}

export async function buildApi(options: BuildApiOptions = {}): Promise<ApiApp> {
  const pool = options.pool ?? createDbPool();
  const origins =
    options.origins ??
    (process.env.CORS_ORIGINS ?? 'http://localhost:5173')
      .split(',')
      .map((origin) => origin.trim())
      .filter(Boolean);
  const app = Fastify({
    logger: options.logger ?? true,
  }).withTypeProvider<ZodTypeProvider>();
  app.setValidatorCompiler(validatorCompiler);
  app.setSerializerCompiler(serializerCompiler);

  await app.register(cors, { origin: origins, credentials: false });
  await app.register(rateLimit, {
    max: options.rateLimitMax ?? 120,
    timeWindow: '1 minute',
    keyGenerator: (request) =>
      request.ip || request.socket?.remoteAddress || 'unknown',
  });
  await app.register(swagger, {
    openapi: {
      info: { title: 'OpsPulse API', version: '0.1.0' },
      servers: [{ url: 'http://localhost:3000' }],
      tags: [
        { name: 'health' },
        { name: 'services' },
        { name: 'metrics' },
        { name: 'incidents' },
        { name: 'live' },
      ],
    },
    transform: createJsonSchemaTransform({}),
  });
  await app.register(swaggerUi, { routePrefix: '/docs' });
  await app.register(websocket, { options: { maxPayload: 1024 } });

  const clients = new Set<{
    send: (payload: string) => void;
    readyState: number;
    close: () => void;
  }>();
  const publishLive: ApiApp['publishLive'] = (event) => {
    const payload = JSON.stringify(event);
    for (const client of clients) {
      if (client.readyState === 1) client.send(payload);
      else clients.delete(client);
    }
  };
  app.decorate('publishLive', publishLive);

  app.addHook('onRequest', async (request, reply) => {
    const origin = request.headers.origin;
    if (origin && !origins.includes(origin))
      return reply.code(403).send({
        error: 'Forbidden',
        message: 'Origin is not allowed.',
      });
  });

  app.setErrorHandler((error, request, reply) => {
    const err = error as Error & {
      statusCode?: unknown;
      validation?: unknown;
    };
    const statusCode =
      typeof err.statusCode === 'number' ? err.statusCode : 500;
    const status = statusCode >= 400 && statusCode < 600 ? statusCode : 500;
    const message = status >= 500 ? 'Internal server error.' : err.message;
    if (status >= 500) request.log.error({ err: error }, 'API request failed');
    const details = Array.isArray(err.validation)
      ? err.validation.map(
          (entry: { message?: string }) => entry.message ?? 'Invalid request.',
        )
      : undefined;
    return reply.code(status).send({
      error:
        status === 429
          ? 'Too Many Requests'
          : status >= 500
            ? 'Internal Server Error'
            : 'Bad Request',
      message,
      ...(details?.length ? { details } : {}),
    });
  });

  app.get(
    '/health',
    {
      schema: {
        tags: ['health'],
        response: { 200: HealthResponseSchema, 503: HealthFailureSchema },
      },
    },
    async (_request, reply) => {
      try {
        await pool.query('SELECT 1');
        return { status: 'ok' as const, database: 'ok' as const };
      } catch {
        return reply.code(503).send({
          error: 'Unavailable',
          message: 'Database health check failed.',
        });
      }
    },
  );

  app.get(
    '/services',
    { schema: { tags: ['services'], response: { 200: SERVICE_LIST_SCHEMA } } },
    async () => {
      const result = await pool.query<ServiceRow>(
        'SELECT service, MAX(time) AS last_seen FROM metrics GROUP BY service',
      );
      const seen = new Map(
        result.rows.map((row) => [row.service, row.last_seen]),
      );
      const now = Date.now();
      return SERVICE_NAMES.map((name) => {
        const lastSeen = seen.get(name) ?? null;
        const iso = lastSeen ? toIso(lastSeen) : null;
        const status: 'up' | 'unknown' =
          iso && now - Date.parse(iso) <= 5 * 60_000 ? 'up' : 'unknown';
        return {
          name,
          status,
          lastSeen: iso,
          dependsOn: DEPENDENCIES[name],
        };
      });
    },
  );

  app.get(
    '/metrics',
    {
      schema: {
        tags: ['metrics'],
        querystring: MetricQuerySchema,
        response: { 200: METRIC_RESPONSE_SCHEMA },
      },
    },
    async (request) => {
      const query = MetricQuerySchema.parse(request.query);
      const to = query.to ? new Date(query.to) : new Date();
      const from = query.from
        ? new Date(query.from)
        : new Date(to.getTime() - 60 * 60_000);
      if (from >= to) throw makeError(400, '`from` must be earlier than `to`.');
      if (to.getTime() - from.getTime() > 30 * 24 * 60 * 60_000)
        throw makeError(400, 'Metric range cannot exceed 30 days.');
      const duration = to.getTime() - from.getTime();
      const bucket =
        duration <= 6 * 60 * 60_000
          ? '1 minute'
          : duration <= 24 * 60 * 60_000
            ? '5 minutes'
            : duration <= 7 * 24 * 60 * 60_000
              ? '15 minutes'
              : '1 hour';
      const params: unknown[] = [bucket, from, to];
      let serviceClause = '';
      if (query.service) {
        params.push(query.service);
        serviceClause = `AND service = $${params.length}`;
      }
      const result = await pool.query<MetricRow>(
        `WITH metric_buckets AS (
          SELECT time_bucket($1::interval, time) AS bucket, service,
            COUNT(*)::int AS samples, AVG(cpu) AS cpu, AVG(memory) AS memory,
            AVG(latency_ms) AS latency_ms, AVG(error_rate) AS error_rate
          FROM metrics WHERE time >= $2 AND time <= $3 ${serviceClause}
          GROUP BY bucket, service
        ), anomaly_buckets AS (
          SELECT time_bucket($1::interval, observed_at) AS bucket, service,
            array_agg(DISTINCT metric) AS anomaly_metrics
          FROM anomalies WHERE observed_at >= $2 AND observed_at <= $3 ${serviceClause}
          GROUP BY bucket, service
        )
        SELECT m.*, COALESCE(a.anomaly_metrics, ARRAY[]::text[]) AS anomaly_metrics
        FROM metric_buckets m LEFT JOIN anomaly_buckets a USING (bucket, service)
        ORDER BY m.bucket, m.service`,
        params,
      );
      return result.rows.map((row) =>
        MetricBucketSchema.parse({
          bucket: toIso(row.bucket),
          service: row.service,
          samples: Number(row.samples),
          cpu: toNullableNumber(row.cpu),
          memory: toNullableNumber(row.memory),
          latencyMs: toNullableNumber(row.latency_ms),
          errorRate: toNullableNumber(row.error_rate),
          anomalyMetrics: row.anomaly_metrics,
        }),
      );
    },
  );

  app.get(
    '/incidents',
    {
      schema: {
        tags: ['incidents'],
        querystring: IncidentListQuerySchema,
        response: { 200: IncidentListResponseSchema },
      },
    },
    async (request) => {
      const query = IncidentListQuerySchema.parse(request.query);
      const filters: string[] = [];
      const params: unknown[] = [];
      if (query.status) {
        params.push(query.status);
        filters.push(`status = $${params.length}`);
      }
      if (query.severity) {
        params.push(query.severity);
        filters.push(`severity = $${params.length}`);
      }
      if (query.service) {
        params.push(query.service);
        filters.push(`service = $${params.length}`);
      }
      const where = filters.length ? `WHERE ${filters.join(' AND ')}` : '';
      const count = await pool.query<{ total: string }>(
        `SELECT COUNT(*)::text AS total FROM incidents ${where}`,
        params,
      );
      const pageParams = [
        ...params,
        query.limit,
        (query.page - 1) * query.limit,
      ];
      const result = await pool.query<IncidentRow>(
        `SELECT incident_id, service, start_time, end_time, severity, status,
          affected_services, rca_status, COALESCE(context->>'summary', service || ' incident') AS summary,
          root_cause, confidence
        FROM incidents ${where} ORDER BY start_time DESC LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
        pageParams,
      );
      return {
        data: result.rows.map(incidentListItem),
        page: query.page,
        limit: query.limit,
        total: Number(count.rows[0]?.total ?? 0),
      };
    },
  );

  app.get(
    '/incidents/:id',
    {
      schema: {
        tags: ['incidents'],
        params: IncidentIdParamsSchema,
        response: {
          200: IncidentDetailResponseSchema,
          404: ErrorResponseSchema,
        },
      },
    },
    async (request) => {
      const { id } = IncidentIdParamsSchema.parse(request.params);
      const [incidentResult, logsResult] = await Promise.all([
        pool.query<IncidentRow>(
          `SELECT incident_id, service, start_time, end_time, severity, status,
            affected_services, rca_status, COALESCE(context->>'summary', service || ' incident') AS summary,
            root_cause, confidence, suggested_fix, context
          FROM incidents WHERE incident_id=$1`,
          [id],
        ),
        pool.query<{
          time: Date | string;
          level: 'debug' | 'info' | 'warn' | 'error';
          message: string;
          trace_id: string | null;
        }>(
          `SELECT time, level, message, trace_id FROM logs
          WHERE service = (SELECT service FROM incidents WHERE incident_id=$1)
            AND time BETWEEN (SELECT start_time FROM incidents WHERE incident_id=$1)
              AND (SELECT end_time FROM incidents WHERE incident_id=$1)
          ORDER BY time DESC LIMIT 100`,
          [id],
        ),
      ]);
      const incident = incidentResult.rows[0];
      if (!incident) throw makeError(404, 'Incident not found.');
      return IncidentDetailResponseSchema.parse({
        ...incidentListItem(incident),
        context: incident.context ?? {},
        suggestedFix: incident.suggested_fix ?? null,
        logs: logsResult.rows.map((row) => ({
          time: toIso(row.time),
          level: row.level,
          message: row.message,
          traceId: row.trace_id,
        })),
      });
    },
  );

  app.post(
    '/incidents/:id/analyze',
    {
      config: { rateLimit: { max: 10, timeWindow: '1 minute' } },
      schema: {
        tags: ['incidents'],
        params: IncidentIdParamsSchema,
        response: { 202: AcceptedResponseSchema, 404: ErrorResponseSchema },
      },
    },
    async (request, reply) => {
      const { id } = IncidentIdParamsSchema.parse(request.params);
      const client: PoolClient = await pool.connect();
      try {
        await client.query('BEGIN');
        const incident = await client.query<IncidentRow>(
          'SELECT incident_id, service, start_time, end_time FROM incidents WHERE incident_id=$1 FOR UPDATE',
          [id],
        );
        const row = incident.rows[0];
        if (!row) {
          await client.query('ROLLBACK');
          throw makeError(404, 'Incident not found.');
        }
        await client.query(
          `INSERT INTO rca_jobs (incident_id,event,attempts,next_retry_at,last_error)
          VALUES ($1,$2::jsonb,0,NOW(),NULL)
          ON CONFLICT (incident_id) DO UPDATE SET event=EXCLUDED.event, attempts=0,
            next_retry_at=NOW(), last_error=NULL`,
          [id, JSON.stringify({ incidentId: id })],
        );
        await client.query(
          `UPDATE incidents SET rca_status='pending', root_cause=NULL, confidence=NULL,
            affected_services=ARRAY[]::text[], suggested_fix=NULL WHERE incident_id=$1`,
          [id],
        );
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => undefined);
        throw error;
      } finally {
        client.release();
      }
      return reply.code(202).send({
        incidentId: id,
        rcaStatus: 'pending' as const,
        message: 'RCA job queued.',
      });
    },
  );

  app.patch(
    '/incidents/:id',
    {
      schema: {
        tags: ['incidents'],
        params: IncidentIdParamsSchema,
        body: PatchIncidentBodySchema,
        response: { 200: IncidentListItemSchema, 404: ErrorResponseSchema },
      },
    },
    async (request) => {
      const { id } = IncidentIdParamsSchema.parse(request.params);
      const body = PatchIncidentBodySchema.parse(request.body);
      const result = await pool.query<IncidentRow>(
        `UPDATE incidents SET status=$2 WHERE incident_id=$1
        RETURNING incident_id, service, start_time, end_time, severity, status,
          affected_services, rca_status, COALESCE(context->>'summary', service || ' incident') AS summary,
          root_cause, confidence`,
        [id, body.status],
      );
      const updated = result.rows[0];
      if (!updated) throw makeError(404, 'Incident not found.');
      return incidentListItem(updated);
    },
  );

  app.get(
    '/ws/live',
    {
      websocket: true,
      schema: {
        tags: ['live'],
        summary: 'Subscribe to live metrics and incident events',
        description:
          'Upgrade to WebSocket. Receives validated Kafka metrics and incidents as typed JSON events.',
        response: { 101: z.object({}).strict() },
      },
    },
    (socket, request) => {
      const client = socket as unknown as {
        send: (payload: string) => void;
        readyState: number;
        close: () => void;
        on: (event: string, callback: () => void) => void;
      };
      clients.add(client);
      client.send(
        JSON.stringify({ type: 'connected', at: new Date().toISOString() }),
      );
      client.on('close', () => clients.delete(client));
      client.on('error', () => clients.delete(client));
      request.log.debug('WebSocket client connected to live feed.');
    },
  );

  // The Swagger plugin omits WebSocket upgrade routes, so add its HTTP
  // handshake contract explicitly to the generated OpenAPI document.
  app.addHook('onReady', async () => {
    const document = app.swagger();
    document.paths ??= {};
    document.paths['/ws/live'] = {
      get: {
        tags: ['live'],
        summary: 'Subscribe to live metrics and incident events',
        description:
          'Upgrade to WebSocket. Receives validated Kafka metrics and incidents as typed JSON events.',
        responses: {
          '101': { description: 'WebSocket connection established.' },
        },
      },
    };
  });

  return app as ApiApp;
}

export async function startLiveFeed(
  app: ApiApp,
  kafka: Kafka,
): Promise<() => Promise<void>> {
  const consumer = kafka.consumer({
    groupId: `opspulse-api-live-${process.env.API_INSTANCE_ID ?? randomUUID()}`,
    allowAutoTopicCreation: false,
  });
  await consumer.connect();
  await consumer.subscribe({ topic: 'metrics', fromBeginning: false });
  await consumer.subscribe({ topic: 'incidents', fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      if (!message.value) return;
      let value: unknown;
      try {
        value = JSON.parse(message.value.toString('utf8')) as unknown;
      } catch (error) {
        app.log.warn({ err: error, topic }, 'Dropped malformed live event.');
        return;
      }
      if (topic === 'metrics') {
        const parsed = MetricEventSchema.safeParse(value);
        if (parsed.success)
          app.publishLive({ type: 'metric', data: parsed.data });
        else
          app.log.warn(
            { issues: parsed.error.issues },
            'Dropped invalid metric from live feed.',
          );
      } else if (topic === 'incidents') {
        const parsed = IncidentSchema.safeParse(value);
        if (parsed.success)
          app.publishLive({ type: 'incident', data: parsed.data });
        else
          app.log.warn(
            { issues: parsed.error.issues },
            'Dropped invalid incident from live feed.',
          );
      }
    },
  });
  return async () => {
    await consumer.stop();
    await consumer.disconnect();
  };
}

export async function startApi(): Promise<ApiApp> {
  const pool = createDbPool();
  await ensureRcaJobs(pool);
  const app = await buildApi({ pool });
  const kafka = createKafkaClient({ clientId: 'opspulse-api-live' });
  const stopLiveFeed = await startLiveFeed(app, kafka);
  app.addHook('onClose', async () => {
    await stopLiveFeed();
    await pool.end();
  });
  const port = Number(process.env.PORT ?? 3000);
  await app.listen({ port, host: '0.0.0.0' });
  return app;
}
