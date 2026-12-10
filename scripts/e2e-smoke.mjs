import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import process from 'node:process';
import { URL } from 'node:url';
import { createDbPool, createKafkaClient } from '../shared/dist/index.js';

const pool = createDbPool();
const kafka = createKafkaClient({ clientId: 'opspulse-e2e-smoke' });
const producer = kafka.producer({ allowAutoTopicCreation: false });
const id = randomUUID();
const traceId = `e2e-${id}`;
const timestamp = new Date();
const event = {
  eventId: id,
  time: timestamp.toISOString(),
  service: 'order',
  cpu: 31,
  memory: 52,
  latencyMs: 173,
  errorRate: 0.008,
};
const log = {
  eventId: randomUUID(),
  time: timestamp.toISOString(),
  service: 'order',
  level: 'info',
  message: `e2e smoke ${id}`,
  traceId,
};

async function waitForPersistence() {
  const expiresAt = Date.now() + 30_000;
  while (Date.now() < expiresAt) {
    const result = await pool.query(
      `SELECT
         EXISTS(SELECT 1 FROM metrics WHERE event_id=$1) AS metric,
         EXISTS(SELECT 1 FROM logs WHERE trace_id=$2) AS log`,
      [id, traceId],
    );
    if (result.rows[0]?.metric && result.rows[0]?.log) return;
    await delay(250);
  }
  throw new Error(
    'Timed out waiting for the metric and log to reach TimescaleDB.',
  );
}

try {
  await pool.query('SELECT 1');
  await producer.connect();
  await producer.send({
    topic: 'metrics',
    messages: [{ key: event.service, value: JSON.stringify(event) }],
  });
  await producer.send({
    topic: 'logs',
    messages: [{ key: log.service, value: JSON.stringify(log) }],
  });
  await waitForPersistence();
  const from = new Date(timestamp.getTime() - 1_000).toISOString();
  const to = new Date(timestamp.getTime() + 60_000).toISOString();
  const baseUrl = process.env.E2E_API_URL ?? 'http://localhost:3000';
  const health = await globalThis.fetch(`${baseUrl}/health`);
  if (!health.ok) throw new Error(`API health returned HTTP ${health.status}.`);
  const url = new URL('/metrics', baseUrl);
  url.searchParams.set('service', 'order');
  url.searchParams.set('from', from);
  url.searchParams.set('to', to);
  const metricResponse = await globalThis.fetch(url);
  if (!metricResponse.ok)
    throw new Error(`API metrics returned HTTP ${metricResponse.status}.`);
  const buckets = await metricResponse.json();
  if (!buckets.some((bucket) => bucket.service === 'order'))
    throw new Error('API did not return the inserted metric sample.');
  process.stdout.write(
    `${JSON.stringify({ result: 'passed', eventId: id, metricPersisted: true, logPersisted: true, apiMetricsStatus: metricResponse.status })}\n`,
  );
} finally {
  await producer.disconnect().catch(() => undefined);
  await pool
    .query('DELETE FROM metrics WHERE event_id=$1', [id])
    .catch(() => undefined);
  await pool
    .query('DELETE FROM logs WHERE trace_id=$1', [traceId])
    .catch(() => undefined);
  await pool.end();
}
