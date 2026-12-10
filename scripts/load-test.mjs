import { randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { resolve } from 'node:path';
import process from 'node:process';
import { createDbPool, createKafkaClient } from '../shared/dist/index.js';

const SERVICE_NAMES = ['auth', 'payment', 'order', 'inventory'];

function argument(name, fallback) {
  const prefix = `--${name}=`;
  const inline = process.argv.find((value) => value.startsWith(prefix));
  if (inline) return inline.slice(prefix.length);
  const index = process.argv.indexOf(`--${name}`);
  return index >= 0 ? process.argv[index + 1] : fallback;
}

function boundedNumber(name, fallback, min, max) {
  const value = Number(argument(name, String(fallback)));
  if (!Number.isFinite(value) || value < min || value > max)
    throw new Error(`--${name} must be between ${min} and ${max}.`);
  return value;
}

const durationSeconds = boundedNumber('duration-seconds', 30, 1, 3600);
const ratePerService = boundedNumber(
  'metrics-per-service-per-second',
  25,
  1,
  10000,
);
const serviceCount = Math.floor(
  boundedNumber('services', 4, 1, SERVICE_NAMES.length),
);
const services = SERVICE_NAMES.slice(0, serviceCount);
const consumerGroup = process.env.INGESTION_GROUP_ID || 'opspulse-ingestion';
const runId = randomUUID();
const metricIds = [];
const traceId = `load-${runId}`;
const pool = createDbPool();
const producer = createKafkaClient({
  clientId: `opspulse-load-${runId.slice(0, 8)}`,
}).producer({
  allowAutoTopicCreation: false,
});
let activeResourceState;
let activeResourceSampling;

function dockerStats() {
  const ids = execFileSync(
    'docker',
    [
      'compose',
      'ps',
      '-q',
      'kafka',
      'timescaledb',
      'ingestion',
      'incident-service',
      'api',
      'dashboard',
    ],
    {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    },
  )
    .trim()
    .split(/\r?\n/)
    .filter(Boolean);
  if (!ids.length) return { cpuPercent: 0, memoryMiB: 0, containers: 0 };
  const output = execFileSync(
    'docker',
    [
      'stats',
      '--no-stream',
      '--format',
      '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}',
      ...ids,
    ],
    { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] },
  );
  let cpu = 0;
  let memoryMiB = 0;
  let containers = 0;
  for (const line of output.trim().split(/\r?\n/)) {
    const [name, cpuText, memoryText] = line.split('|');
    if (!name || !cpuText || !memoryText) continue;
    containers += 1;
    cpu += Number.parseFloat(cpuText);
    const used = memoryText.split('/')[0]?.trim() ?? '';
    const amount = Number.parseFloat(used);
    if (used.endsWith('GiB')) memoryMiB += amount * 1024;
    else if (used.endsWith('MiB')) memoryMiB += amount;
    else if (used.endsWith('KiB')) memoryMiB += amount / 1024;
  }
  return { cpuPercent: cpu, memoryMiB, containers };
}

function samplePeakResources(stopState) {
  return (async () => {
    const peak = { cpuPercent: 0, memoryMiB: 0, containers: 0 };
    while (!stopState.stop) {
      try {
        const sample = dockerStats();
        peak.cpuPercent = Math.max(peak.cpuPercent, sample.cpuPercent);
        peak.memoryMiB = Math.max(peak.memoryMiB, sample.memoryMiB);
        peak.containers = Math.max(peak.containers, sample.containers);
      } catch {
        // Docker stats may briefly fail while a container is restarting.
      }
      await delay(1000);
    }
    return peak;
  })();
}

function consumerLag() {
  const output = execFileSync(
    'docker',
    [
      'compose',
      'exec',
      '-T',
      'kafka',
      '/opt/kafka/bin/kafka-consumer-groups.sh',
      '--bootstrap-server',
      'kafka:29092',
      '--describe',
      '--group',
      consumerGroup,
    ],
    { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] },
  );
  const lines = output.trim().split(/\r?\n/);
  const header =
    lines
      .find((line) => line.trim().startsWith('GROUP'))
      ?.trim()
      .split(/\s+/) ?? [];
  const index = header.indexOf('LAG');
  if (index < 0) return null;
  const values = lines
    .filter((line) => line.trim() && !line.trim().startsWith('GROUP'))
    .map((line) => Number(line.trim().split(/\s+/)[index]))
    .filter(Number.isFinite);
  return values.length ? values.reduce((sum, value) => sum + value, 0) : null;
}

function percentile(values, quantile) {
  if (!values.length) return null;
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[
    Math.min(sorted.length - 1, Math.ceil(quantile * sorted.length) - 1)
  ];
}

async function waitForInsertedMetrics(expected) {
  const deadline = Date.now() + Math.max(60_000, durationSeconds * 2_000);
  let latest = [];
  while (Date.now() < deadline) {
    const result = await pool.query(
      `SELECT EXTRACT(EPOCH FROM inserted_at - time) * 1000 AS latency_ms
       FROM metrics WHERE event_id = ANY($1::uuid[])`,
      [metricIds],
    );
    latest = result.rows.map((row) => Number(row.latency_ms));
    if (latest.length >= expected) return latest;
    await delay(250);
  }
  throw new Error(
    `Timed out waiting for metric persistence (${latest.length}/${expected}).`,
  );
}

async function run() {
  await pool.query('SELECT 1');
  const beforeLag = consumerLag();
  await producer.connect();
  activeResourceState = { stop: false };
  activeResourceSampling = samplePeakResources(activeResourceState);
  const startedAt = Date.now();
  const intervalMs = 1000 / (ratePerService * services.length);
  let nextSampleAt = startedAt;
  let cursor = 0;
  while (Date.now() - startedAt < durationSeconds * 1000) {
    const metricMessages = [];
    const logMessages = [];
    const now = Date.now();
    while (
      nextSampleAt <= now &&
      Date.now() - startedAt < durationSeconds * 1000
    ) {
      const service = services[cursor % services.length];
      cursor += 1;
      const time = new Date().toISOString();
      const eventId = randomUUID();
      metricIds.push(eventId);
      metricMessages.push({
        key: service,
        value: JSON.stringify({
          eventId,
          time,
          service,
          cpu: 25 + (cursor % 40),
          memory: 45 + (cursor % 30),
          latencyMs: 100 + (cursor % 200),
          errorRate: 0.002 + (cursor % 30) / 1000,
        }),
      });
      logMessages.push({
        key: service,
        value: JSON.stringify({
          eventId: randomUUID(),
          time,
          service,
          level: 'info',
          message: `Load test ${runId}`,
          traceId,
        }),
      });
      nextSampleAt += intervalMs;
    }
    if (metricMessages.length) {
      await Promise.all([
        producer.send({ topic: 'metrics', messages: metricMessages }),
        producer.send({ topic: 'logs', messages: logMessages }),
      ]);
    }
    await delay(Math.min(100, Math.max(1, nextSampleAt - Date.now())));
  }
  const producerElapsedSeconds = (Date.now() - startedAt) / 1000;
  const metricLatencies = await waitForInsertedMetrics(metricIds.length);
  activeResourceState.stop = true;
  const resources = await activeResourceSampling;
  const afterLag = consumerLag();
  const metricEventsPerSecond = metricIds.length / producerElapsedSeconds;
  const allEventsPerSecond = (metricIds.length * 2) / producerElapsedSeconds;
  const p95 = percentile(metricLatencies, 0.95);
  const result = {
    runId,
    startedAt: new Date(startedAt).toISOString(),
    durationSeconds: Number(producerElapsedSeconds.toFixed(2)),
    services,
    targetMetricEventsPerServicePerSecond: ratePerService,
    metricsInserted: metricLatencies.length,
    totalTelemetryEventsProduced: metricLatencies.length * 2,
    measuredMetricsPerSecond: Number(metricEventsPerSecond.toFixed(2)),
    measuredTotalEventsPerSecond: Number(allEventsPerSecond.toFixed(2)),
    p95ProducedToInsertedMs: p95 === null ? null : Number(p95.toFixed(2)),
    consumerLagBefore: beforeLag,
    consumerLagAfter: afterLag,
    peakCpuPercentAcrossComposeContainers: Number(
      resources.cpuPercent.toFixed(2),
    ),
    peakMemoryMiBAcrossComposeContainers: Number(
      resources.memoryMiB.toFixed(1),
    ),
    containersSampled: resources.containers,
  };
  const markdown = [
    `# OpsPulse load test ${runId}`,
    '',
    `Started: ${result.startedAt}`,
    '',
    '| Services | Target metrics/service/s | Metrics inserted | Total events/s (metrics + logs) | p95 produce-to-insert (ms) | Consumer lag before -> after | Peak CPU (sum %) | Peak memory (MiB) |',
    '|---:|---:|---:|---:|---:|---:|---:|---:|',
    `| ${services.length} | ${ratePerService} | ${result.metricsInserted} | ${result.measuredTotalEventsPerSecond} | ${result.p95ProducedToInsertedMs ?? 'n/a'} | ${beforeLag ?? 'n/a'} -> ${afterLag ?? 'n/a'} | ${result.peakCpuPercentAcrossComposeContainers} | ${result.peakMemoryMiBAcrossComposeContainers} |`,
    '',
    `Run duration: ${result.durationSeconds}s. Sampled ${result.containersSampled} Docker containers.`,
  ].join('\n');
  const outputDirectory = resolve('load-test-results');
  await mkdir(outputDirectory, { recursive: true });
  await writeFile(resolve(outputDirectory, `${runId}.md`), markdown, 'utf8');
  process.stdout.write(`${markdown}\n\n${JSON.stringify(result, null, 2)}\n`);
  await producer.disconnect();
}

try {
  await run();
} finally {
  if (activeResourceState) activeResourceState.stop = true;
  await activeResourceSampling?.catch(() => undefined);
  await producer.disconnect().catch(() => undefined);
  if (metricIds.length) {
    await pool
      .query('DELETE FROM metrics WHERE event_id = ANY($1::uuid[])', [
        metricIds,
      ])
      .catch(() => undefined);
    await pool
      .query('DELETE FROM logs WHERE trace_id = $1', [traceId])
      .catch(() => undefined);
  }
  await pool.end();
}
