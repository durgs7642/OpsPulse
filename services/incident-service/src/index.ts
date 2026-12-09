import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import type { Pool, PoolClient } from 'pg';
import {
  AnomalyEventSchema,
  IncidentSchema,
  createDbPool,
  createKafkaClient,
} from '@opspulse/shared';
import type { AnomalyEvent, Incident } from '@opspulse/shared';

const ANOMALIES_TOPIC = 'anomalies';
const INCIDENTS_TOPIC = 'incidents';
const DEPENDENCIES: Record<string, readonly string[]> = {
  order: ['payment', 'inventory'],
  payment: ['auth'],
  auth: [],
  inventory: [],
};
type Severity = Incident['severity'];

export interface SeverityInput {
  abnormalMetrics: number;
  durationMinutes: number;
  anomalyScore: number;
  affectedServices: number;
}

export function determineSeverity(input: SeverityInput): Severity {
  const points =
    Math.min(input.abnormalMetrics, 4) +
    (input.durationMinutes >= 10 ? 2 : input.durationMinutes >= 3 ? 1 : 0) +
    (input.anomalyScore >= 0.9 ? 2 : input.anomalyScore >= 0.7 ? 1 : 0) +
    (input.affectedServices >= 3 ? 2 : input.affectedServices >= 2 ? 1 : 0);
  return points >= 7
    ? 'critical'
    : points >= 5
      ? 'high'
      : points >= 3
        ? 'medium'
        : 'low';
}

export function shouldGroup(
  lastObservedAt: string,
  observedAt: string,
  windowMs = 120_000,
): boolean {
  const delta = Date.parse(observedAt) - Date.parse(lastObservedAt);
  return delta >= 0 && delta <= windowMs;
}

interface IncidentRow {
  incident_id: string;
  service: string;
  start_time: Date;
  end_time: Date;
  context: IncidentContext;
}
interface IncidentContext {
  metrics: Record<
    string,
    Record<
      string,
      {
        min: number | null;
        max: number | null;
        avg: number | null;
        baseline: {
          min: number | null;
          max: number | null;
          avg: number | null;
        };
      }
    >
  >;
  topErrors: Array<{ message: string; count: number }>;
  dependencies: Record<
    string,
    { status: 'normal' | 'anomalous' | 'unknown'; anomalyCount: number }
  >;
  anomalyCount: number;
  abnormalMetrics: number;
  maxAnomalyScore: number;
  lastObservedAt: string;
}

function parseAnomaly(value: Buffer | null): AnomalyEvent {
  if (!value) throw new Error('Anomaly message has no value.');
  const parsed = AnomalyEventSchema.safeParse(
    JSON.parse(value.toString('utf8')) as unknown,
  );
  if (!parsed.success)
    throw new Error(`Invalid anomaly: ${parsed.error.message}`);
  return parsed.data;
}

async function buildContext(
  client: PoolClient,
  service: string,
  at: Date,
  context: IncidentContext,
): Promise<IncidentContext> {
  const from = new Date(at.getTime() - 5 * 60_000);
  const metricRows = await client.query<{
    service: string;
    metric: string;
    min: string | null;
    max: string | null;
    avg: string | null;
    base_min: string | null;
    base_max: string | null;
    base_avg: string | null;
  }>(
    `WITH values AS (
      SELECT service, 'cpu' AS metric, time, cpu AS value FROM metrics UNION ALL
      SELECT service, 'memory', time, memory FROM metrics UNION ALL
      SELECT service, 'latencyMs', time, latency_ms FROM metrics UNION ALL
      SELECT service, 'errorRate', time, error_rate FROM metrics
    ), scoped AS (
      SELECT service, metric, value, time >= $2 AS recent
      FROM values WHERE time >= $1 AND time <= $3
        AND (service = $4 OR service = ANY($5::text[]))
    )
    SELECT service, metric,
      MIN(value) FILTER (WHERE recent) AS min, MAX(value) FILTER (WHERE recent) AS max,
      AVG(value) FILTER (WHERE recent) AS avg,
      MIN(value) FILTER (WHERE NOT recent) AS base_min, MAX(value) FILTER (WHERE NOT recent) AS base_max,
      AVG(value) FILTER (WHERE NOT recent) AS base_avg
    FROM scoped GROUP BY service, metric`,
    [
      new Date(from.getTime() - 30 * 60_000),
      from,
      at,
      service,
      DEPENDENCIES[service] ?? [],
    ],
  );
  const metrics: IncidentContext['metrics'] = {};
  for (const row of metricRows.rows) {
    (metrics[row.service] ??= {})[row.metric] = {
      min: numberOrNull(row.min),
      max: numberOrNull(row.max),
      avg: numberOrNull(row.avg),
      baseline: {
        min: numberOrNull(row.base_min),
        max: numberOrNull(row.base_max),
        avg: numberOrNull(row.base_avg),
      },
    };
  }
  const logs = await client.query<{ message: string; count: string }>(
    `SELECT message, COUNT(*)::text AS count FROM logs WHERE service = $1 AND time BETWEEN $2 AND $3 AND level = 'error' GROUP BY message ORDER BY COUNT(*) DESC, message LIMIT 10`,
    [service, from, at],
  );
  const depRows = await client.query<{ service: string; count: string }>(
    `SELECT service, COUNT(*)::text AS count FROM anomalies WHERE service = ANY($1::text[]) AND observed_at BETWEEN $2 AND $3 GROUP BY service`,
    [DEPENDENCIES[service] ?? [], from, at],
  );
  const depCounts = new Map(
    depRows.rows.map((row) => [row.service, Number(row.count)]),
  );
  const dependencies: IncidentContext['dependencies'] = Object.fromEntries(
    (DEPENDENCIES[service] ?? []).map((dep) => {
      const anomalyCount = depCounts.get(dep) ?? 0;
      const status: 'normal' | 'anomalous' | 'unknown' = anomalyCount
        ? 'anomalous'
        : metrics[dep]
          ? 'normal'
          : 'unknown';
      return [dep, { status, anomalyCount }];
    }),
  );
  const abnormalMetrics = await client.query<{ count: string }>(
    `SELECT COUNT(DISTINCT metric)::text AS count FROM anomalies WHERE service = $1 AND observed_at BETWEEN $2 AND $3`,
    [service, from, at],
  );
  return {
    metrics,
    topErrors: logs.rows.map((r) => ({
      message: r.message,
      count: Number(r.count),
    })),
    dependencies,
    anomalyCount: context.anomalyCount,
    abnormalMetrics: Number(abnormalMetrics.rows[0]?.count ?? 0),
    maxAnomalyScore: context.maxAnomalyScore,
    lastObservedAt: context.lastObservedAt,
  };
}

function numberOrNull(value: string | null): number | null {
  return value === null ? null : Number(value);
}

async function recordAnomaly(
  pool: Pool,
  anomaly: AnomalyEvent,
  silenceMs: number,
): Promise<boolean> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const inserted = await client.query(
      'INSERT INTO public.anomalies (anomaly_id, detected_at, service, metric, observed_at, value, score, method) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (anomaly_id) DO NOTHING RETURNING anomaly_id',
      [
        anomaly.anomalyId,
        anomaly.detectedAt,
        anomaly.service,
        anomaly.metric,
        anomaly.observedAt,
        anomaly.value,
        anomaly.score,
        anomaly.detector === 'zscore' ? 'z-score' : 'isolation-forest',
      ],
    );
    if (!inserted.rowCount) {
      await client.query('COMMIT');
      return false;
    }

    await closeSilentIncidents(client, new Date(anomaly.observedAt), silenceMs);
    const openResult = await client.query<IncidentRow>(
      `SELECT incident_id, service, start_time, end_time, context FROM incidents WHERE service = $1 AND status = 'open' ORDER BY start_time DESC LIMIT 1 FOR UPDATE`,
      [anomaly.service],
    );
    const previous = openResult.rows[0];
    let incidentId: string;
    let start: Date;
    let context: IncidentContext;
    if (
      previous &&
      shouldGroup(previous.end_time.toISOString(), anomaly.observedAt)
    ) {
      incidentId = previous.incident_id;
      start = previous.start_time;
      context = previous.context;
      context.anomalyCount += 1;
      context.maxAnomalyScore = Math.max(
        context.maxAnomalyScore,
        Math.abs(anomaly.score),
      );
      context.lastObservedAt = anomaly.observedAt;
    } else {
      incidentId = randomUUID();
      start = new Date(anomaly.observedAt);
      context = {
        metrics: {},
        topErrors: [],
        dependencies: {},
        anomalyCount: 1,
        abnormalMetrics: 1,
        maxAnomalyScore: Math.abs(anomaly.score),
        lastObservedAt: anomaly.observedAt,
      };
    }
    context = await buildContext(
      client,
      anomaly.service,
      new Date(anomaly.observedAt),
      context,
    );
    const affected = [
      ...new Set([
        anomaly.service,
        ...Object.entries(context.dependencies)
          .filter(([, status]) => status.status === 'anomalous')
          .map(([name]) => name),
      ]),
    ];
    const elapsed = (Date.parse(anomaly.observedAt) - start.getTime()) / 60_000;
    const severity = determineSeverity({
      abnormalMetrics: context.abnormalMetrics,
      durationMinutes: elapsed,
      anomalyScore: context.maxAnomalyScore,
      affectedServices: affected.length,
    });
    await client.query(
      `INSERT INTO incidents (incident_id, service, start_time, end_time, severity, status, context, affected_services)
      VALUES ($1,$2,$3,$4,$5,'open',$6::jsonb,$7)
      ON CONFLICT (incident_id) DO UPDATE SET end_time = EXCLUDED.end_time, severity = EXCLUDED.severity, context = EXCLUDED.context, affected_services = EXCLUDED.affected_services`,
      [
        incidentId,
        anomaly.service,
        start,
        anomaly.observedAt,
        severity,
        JSON.stringify(context),
        affected,
      ],
    );
    const event: Incident = IncidentSchema.parse({
      schemaVersion: 1,
      incidentId,
      occurredAt: anomaly.observedAt,
      services: affected,
      severity,
      anomalyIds: await listAnomalyIds(
        client,
        anomaly.service,
        start,
        new Date(anomaly.observedAt),
      ),
      summary: `${anomaly.service} incident: ${context.abnormalMetrics} abnormal metrics across ${affected.length} affected service(s).`,
    });
    await client.query(
      `INSERT INTO incident_outbox (incident_id, event) VALUES ($1,$2::jsonb) ON CONFLICT (incident_id) DO UPDATE SET event = EXCLUDED.event, created_at = NOW()`,
      [incidentId, JSON.stringify(event)],
    );
    await client.query('COMMIT');
    return true;
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

async function listAnomalyIds(
  client: PoolClient,
  service: string,
  start: Date,
  end: Date,
): Promise<string[]> {
  const result = await client.query<{ anomaly_id: string }>(
    'SELECT anomaly_id FROM anomalies WHERE service = $1 AND observed_at BETWEEN $2 AND $3 ORDER BY observed_at',
    [service, start, end],
  );
  return result.rows.map((row) => row.anomaly_id);
}

async function closeSilentIncidents(
  client: PoolClient,
  at: Date,
  silenceMs: number,
): Promise<void> {
  await client.query(
    `UPDATE incidents SET status = 'closed' WHERE status = 'open' AND end_time < $1`,
    [new Date(at.getTime() - silenceMs)],
  );
}

async function publishPending(
  pool: Pool,
  producer: ReturnType<ReturnType<typeof createKafkaClient>['producer']>,
): Promise<void> {
  const result = await pool.query<{ incident_id: string; event: Incident }>(
    'SELECT incident_id, event FROM incident_outbox ORDER BY created_at LIMIT 100',
  );
  for (const row of result.rows) {
    await producer.send({
      topic: INCIDENTS_TOPIC,
      messages: [
        {
          key: row.event.services[0] ?? null,
          value: JSON.stringify(row.event),
        },
      ],
    });
    await pool.query('DELETE FROM incident_outbox WHERE incident_id = $1', [
      row.incident_id,
    ]);
  }
}

export async function startIncidentService(): Promise<() => Promise<void>> {
  const silenceMinutes = Number(process.env.INCIDENT_SILENCE_MINUTES ?? 5);
  if (!Number.isFinite(silenceMinutes) || silenceMinutes <= 0)
    throw new Error('INCIDENT_SILENCE_MINUTES must be a positive number.');
  const pool = createDbPool();
  const kafka = createKafkaClient({ clientId: 'opspulse-incident-service' });
  const consumer = kafka.consumer({
    groupId:
      process.env.INCIDENT_GROUP_ID?.trim() || 'opspulse-incident-service',
    allowAutoTopicCreation: false,
  });
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await pool.query(
    `CREATE TABLE IF NOT EXISTS incident_outbox (incident_id UUID PRIMARY KEY REFERENCES incidents(incident_id) ON DELETE CASCADE, event JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`,
  );
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: ANOMALIES_TOPIC, fromBeginning: false });
  await publishPending(pool, producer);
  const silenceTimer = setInterval(
    () => {
      void pool
        .query(
          `UPDATE incidents SET status = 'closed' WHERE status = 'open' AND end_time < NOW() - ($1::double precision * INTERVAL '1 millisecond')`,
          [silenceMinutes * 60_000],
        )
        .catch((error: unknown) =>
          process.stderr.write(
            `incident silence close failed: ${String(error)}\n`,
          ),
        );
    },
    Math.min(silenceMinutes * 30_000, 60_000),
  );
  silenceTimer.unref();
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const anomaly = parseAnomaly(message.value);
      const inserted = await recordAnomaly(
        pool,
        anomaly,
        silenceMinutes * 60_000,
      );
      if (inserted) await publishPending(pool, producer);
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
      ]);
    },
  });
  let stopped = false;
  return async () => {
    if (stopped) return;
    stopped = true;
    clearInterval(silenceTimer);
    try {
      await consumer.stop();
    } finally {
      await consumer.disconnect();
      await producer.disconnect();
      await pool.end();
    }
  };
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  void startIncidentService()
    .then((stop) => {
      const shutdown = (): void => {
        void stop().catch((e: unknown) => {
          process.stderr.write(`${String(e)}\n`);
          process.exitCode = 1;
        });
      };
      process.once('SIGINT', shutdown);
      process.once('SIGTERM', shutdown);
    })
    .catch((error: unknown) => {
      process.stderr.write(`incident-service failed: ${String(error)}\n`);
      process.exitCode = 1;
    });
}
