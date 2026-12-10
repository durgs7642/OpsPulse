import { resolve } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import type { Pool } from 'pg';
import {
  IncidentSchema,
  createDbPool,
  createKafkaClient,
} from '@opspulse/shared';
import type { Incident } from '@opspulse/shared';
import {
  analyzeIncident,
  buildPrompt,
  createLocalOllamaClient,
  type IncidentEvidence,
  type LlmClient,
  type RcaResult,
} from './rca.js';

interface Job {
  incident_id: string;
  event: Incident;
  attempts: number;
}
interface IncidentRow {
  incident_id: string;
  service: string;
  severity: string;
  start_time: Date;
  end_time: Date;
  context: unknown;
}
const TOPIC = 'incidents';

function configNumber(name: string, fallback: number): number {
  const parsed = Number(process.env[name] ?? fallback);
  if (!Number.isFinite(parsed) || parsed <= 0)
    throw new Error(`${name} must be a positive number.`);
  return parsed;
}

async function persistJob(pool: Pool, incident: Incident): Promise<void> {
  await pool.query(
    `INSERT INTO rca_jobs (incident_id, event, attempts, next_retry_at) VALUES ($1,$2::jsonb,0,NOW()) ON CONFLICT (incident_id) DO NOTHING`,
    [incident.incidentId, JSON.stringify(incident)],
  );
}

export async function loadEvidence(
  pool: Pool,
  incidentId: string,
): Promise<IncidentEvidence> {
  const found = await pool.query<IncidentRow>(
    'SELECT incident_id, service, severity, start_time, end_time, context FROM incidents WHERE incident_id = $1',
    [incidentId],
  );
  const incident = found.rows[0];
  if (!incident)
    throw new Error(`Incident ${incidentId} was not found in the database.`);
  const errors = await pool.query<{ message: string; count: string }>(
    `SELECT message, COUNT(*)::text AS count FROM logs WHERE service = $1 AND time BETWEEN $2 AND $3 AND level = 'error' GROUP BY message ORDER BY COUNT(*) DESC, message LIMIT 10`,
    [incident.service, incident.start_time, incident.end_time],
  );
  const timeline = await pool.query<{
    time: Date;
    metric: string;
    value: number;
    score: number;
  }>(
    `SELECT observed_at AS time, metric, value, score FROM anomalies WHERE service = $1 AND observed_at BETWEEN $2 AND $3 ORDER BY observed_at, metric`,
    [incident.service, incident.start_time, incident.end_time],
  );
  const context =
    incident.context && typeof incident.context === 'object'
      ? (incident.context as Record<string, unknown>)
      : {};
  return {
    incidentId: incident.incident_id,
    service: incident.service,
    severity: incident.severity,
    startTime: incident.start_time.toISOString(),
    endTime: incident.end_time.toISOString(),
    context,
    topErrors: errors.rows.map((row) => ({
      message: row.message,
      count: Number(row.count),
    })),
    dependencies: context.dependencies ?? {},
    timeline: timeline.rows.map((row) => ({
      time: row.time.toISOString(),
      metric: row.metric,
      value: row.value,
      score: row.score,
    })),
  };
}

export async function saveResult(
  pool: Pool,
  incidentId: string,
  result: RcaResult,
): Promise<void> {
  await pool.query(
    `UPDATE incidents SET root_cause=$2, confidence=$3, affected_services=$4, suggested_fix=$5, rca_status='done' WHERE incident_id=$1`,
    [
      incidentId,
      result.root_cause,
      result.confidence,
      result.affected_services,
      result.suggested_fix,
    ],
  );
  await pool.query('DELETE FROM rca_jobs WHERE incident_id=$1', [incidentId]);
}

async function markFailure(
  pool: Pool,
  job: Job,
  error: unknown,
): Promise<void> {
  const attempts = job.attempts + 1;
  const delaySeconds = Math.min(300, 5 * 2 ** Math.min(attempts - 1, 6));
  await pool.query(
    `UPDATE incidents SET rca_status='failed' WHERE incident_id=$1`,
    [job.incident_id],
  );
  await pool.query(
    `UPDATE rca_jobs SET attempts=$2, next_retry_at=NOW() + ($3 * INTERVAL '1 second'), last_error=$4 WHERE incident_id=$1`,
    [
      job.incident_id,
      attempts,
      delaySeconds,
      error instanceof Error
        ? error.message.slice(0, 1000)
        : String(error).slice(0, 1000),
    ],
  );
  process.stderr.write(
    `${JSON.stringify({ component: 'rca-worker', event: 'retry_scheduled', incidentId: job.incident_id, attempts, delaySeconds, error: error instanceof Error ? error.message : String(error) })}\n`,
  );
}

async function runJob(
  pool: Pool,
  client: LlmClient,
  job: Job,
  timeoutMs: number,
): Promise<void> {
  await pool.query(
    `UPDATE incidents SET rca_status='in_progress' WHERE incident_id=$1`,
    [job.incident_id],
  );
  try {
    const evidence = await loadEvidence(pool, job.incident_id);
    const result = await analyzeIncident(
      client,
      buildPrompt(evidence),
      timeoutMs,
    );
    await saveResult(pool, job.incident_id, result);
  } catch (error) {
    await markFailure(pool, job, error);
  }
}

async function processDueJobs(
  pool: Pool,
  client: LlmClient,
  timeoutMs: number,
): Promise<void> {
  const jobs = await pool.query<Job>(
    `SELECT incident_id, event, attempts FROM rca_jobs WHERE next_retry_at <= NOW() ORDER BY next_retry_at LIMIT 10`,
  );
  for (const job of jobs.rows) await runJob(pool, client, job, timeoutMs);
}

export async function startRcaWorker(
  injectedClient?: LlmClient,
): Promise<() => Promise<void>> {
  const timeoutMs = configNumber('RCA_TIMEOUT_MS', 300_000);
  const client =
    injectedClient ??
    (await createLocalOllamaClient(
      process.env.LLM_BASE_URL ?? 'http://localhost:11434/v1',
      process.env.LLM_MODEL ?? 'llama3.2:3b',
    ));
  const pool = createDbPool();
  await pool.query(
    `ALTER TABLE incidents DROP CONSTRAINT IF EXISTS incidents_rca_status_check`,
  );
  await pool.query(
    `UPDATE incidents SET rca_status='done' WHERE rca_status='completed'`,
  );
  await pool.query(
    `ALTER TABLE incidents ADD CONSTRAINT incidents_rca_status_check CHECK (rca_status IN ('pending','in_progress','done','failed'))`,
  );
  await pool.query(
    `CREATE TABLE IF NOT EXISTS rca_jobs (incident_id UUID PRIMARY KEY REFERENCES incidents(incident_id) ON DELETE CASCADE, event JSONB NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), last_error TEXT)`,
  );
  const kafka = createKafkaClient({ clientId: 'opspulse-rca-worker' });
  const consumer = kafka.consumer({
    groupId: process.env.RCA_GROUP_ID?.trim() || 'opspulse-rca-worker',
    allowAutoTopicCreation: false,
  });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      if (!message.value)
        throw new Error('Incident Kafka message has no value.');
      const parsed = IncidentSchema.safeParse(
        JSON.parse(message.value.toString('utf8')) as unknown,
      );
      if (!parsed.success)
        throw new Error(`Invalid incident event: ${parsed.error.message}`);
      await persistJob(pool, parsed.data);
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
      ]);
    },
  });
  let polling = false;
  const timer = setInterval(() => {
    if (polling) return;
    polling = true;
    void processDueJobs(pool, client, timeoutMs)
      .catch((error: unknown) =>
        process.stderr.write(`RCA job poll failed: ${String(error)}\n`),
      )
      .finally(() => {
        polling = false;
      });
  }, 1000);
  timer.unref();
  let stopped = false;
  return async () => {
    if (stopped) return;
    stopped = true;
    clearInterval(timer);
    try {
      await consumer.stop();
    } finally {
      await consumer.disconnect();
      await pool.end();
    }
  };
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  void startRcaWorker()
    .then((stop) => {
      const shutdown = (): void => {
        void stop().catch((error: unknown) => {
          process.stderr.write(`RCA shutdown failed: ${String(error)}\n`);
          process.exitCode = 1;
        });
      };
      process.once('SIGINT', shutdown);
      process.once('SIGTERM', shutdown);
    })
    .catch((error: unknown) => {
      process.stderr.write(`rca-worker failed: ${String(error)}\n`);
      process.exitCode = 1;
    });
}
