import { randomUUID } from 'node:crypto';
import { Buffer } from 'node:buffer';
import console from 'node:console';
import { get } from 'node:http';
import { spawnSync } from 'node:child_process';
import process from 'node:process';
import { clearTimeout, setTimeout } from 'node:timers';
import { fileURLToPath, URL } from 'node:url';
import { createDbPool, createKafkaClient } from '@opspulse/shared';

const repositoryRoot = fileURLToPath(new URL('../', import.meta.url));
const ingestionPort = Number(process.env.INGESTION_PORT?.trim() || 3001);
const configuredIngestionGroupId =
  process.env.INGESTION_GROUP_ID?.trim() || 'opspulse-ingestion';
const failureGroupId = `${configuredIngestionGroupId}-failure-test`;
const failureGroupEnvironment = {
  ...process.env,
  INGESTION_GROUP_ID: failureGroupId,
};
const topics = ['metrics', 'logs', 'metrics.dlq', 'logs.dlq'];
const pollIntervalMs = 250;
const kafka = createKafkaClient({ clientId: 'opspulse-failure-tests' });
const producer = kafka.producer({ allowAutoTopicCreation: false });
const pool = createDbPool();
let databaseStopped = false;
let ingestionStopped = false;
let producerConnected = false;

function runCompose(args, env = process.env) {
  const result = spawnSync('docker', ['compose', ...args], {
    cwd: repositoryRoot,
    encoding: 'utf8',
    env,
  });
  if (result.error) {
    throw new Error(`Docker Compose failed: ${result.error.message}`, {
      cause: result.error,
    });
  }
  if (result.status !== 0) {
    const output = `${result.stdout || ''}${result.stderr || ''}`.trim();
    throw new Error(
      `docker compose ${args.join(' ')} failed (${result.status ?? result.signal}): ${output}`,
    );
  }
  return result.stdout.trim();
}

function serviceIsRunning(service) {
  return runCompose(['ps', '--status', 'running', '-q', service]).length > 0;
}

function delay(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function getJson(path) {
  return new Promise((resolve, reject) => {
    const request = get(
      { host: '127.0.0.1', port: ingestionPort, path },
      (response) => {
        let body = '';
        response.setEncoding('utf8');
        response.on('data', (chunk) => {
          body += chunk;
        });
        response.on('end', () => {
          try {
            resolve({
              status: response.statusCode,
              body: JSON.parse(body),
            });
          } catch (error) {
            reject(error);
          }
        });
      },
    );
    request.on('error', reject);
  });
}

async function waitUntil(check, timeoutMs, description) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await check();
    if (result) {
      return result;
    }
    await delay(pollIntervalMs);
  }
  throw new Error(`Timed out waiting for ${description}.`);
}

async function waitForHealth(status = 200, timeoutMs = 60_000) {
  return waitUntil(
    async () => {
      try {
        const response = await getJson('/health');
        return response.status === status ? response : null;
      } catch {
        return null;
      }
    },
    timeoutMs,
    `ingestion /health to return HTTP ${status}`,
  );
}

async function getMetrics() {
  const response = await getJson('/metrics');
  if (response.status !== 200) {
    throw new Error(`Ingestion /metrics returned HTTP ${response.status}.`);
  }
  return response.body;
}

async function waitForConsumedDelta(
  baseline,
  minimumDelta,
  timeoutMs = 30_000,
) {
  return waitUntil(
    async () => {
      const metrics = await getMetrics();
      const delta = metrics.eventsConsumed - baseline;
      return delta >= minimumDelta ? delta : null;
    },
    timeoutMs,
    `${minimumDelta} more Kafka records to be consumed`,
  );
}

async function waitForGroupCaughtUp(timeoutMs = 90_000) {
  await waitUntil(
    async () => {
      const output = runCompose([
        'exec',
        '-T',
        'kafka',
        '/opt/kafka/bin/kafka-consumer-groups.sh',
        '--bootstrap-server',
        'localhost:9092',
        '--group',
        failureGroupId,
        '--describe',
      ]);
      const rows = output.split(/\r?\n/).flatMap((line) => {
        const columns = line.trim().split(/\s+/);
        if (
          columns[0] !== failureGroupId ||
          !['metrics', 'logs'].includes(columns[1])
        ) {
          return [];
        }
        return [columns];
      });
      if (rows.length === 0) {
        return null;
      }
      return rows.every((columns) => {
        const currentOffset = columns[3];
        const logEndOffset = columns[4];
        const lag = columns[5];
        if (currentOffset === '-') {
          return logEndOffset === '0';
        }
        return lag === '0';
      });
    },
    timeoutMs,
    'failure-test consumer group to catch up with Kafka',
  );
}

function createEvents(topic, count, label) {
  const time = new Date().toISOString();
  return Array.from({ length: count }, (_, index) => {
    const eventId = randomUUID();
    if (topic === 'metrics') {
      return {
        eventId,
        time,
        service: 'payment',
        cpu: 30,
        memory: 50,
        latencyMs: 120,
        errorRate: 0.01,
      };
    }
    return {
      eventId,
      time,
      service: 'payment',
      level: 'info',
      message: `failure-test:${label}:${index}`,
    };
  });
}

async function publishEvents(topic, events) {
  const chunkSize = 100;
  for (let start = 0; start < events.length; start += chunkSize) {
    const chunk = events.slice(start, start + chunkSize);
    await producer.send({
      topic,
      messages: chunk.map((event) => ({
        key: event.service,
        value: JSON.stringify(event),
      })),
    });
  }
}

async function publishTelemetry(events) {
  await Promise.all([
    publishEvents(
      'metrics',
      events.filter((event) => 'cpu' in event),
    ),
    publishEvents(
      'logs',
      events.filter((event) => 'level' in event),
    ),
  ]);
}

async function verifyPersisted(topic, events, label, timeoutMs = 90_000) {
  const table = topic === 'metrics' ? 'metrics' : 'logs';
  const eventIds = [...new Set(events.map(({ eventId }) => eventId))];
  if (eventIds.length !== events.length) {
    throw new Error(`${label}: expected event IDs must be unique.`);
  }
  await waitUntil(
    async () => {
      const { rows } = await pool.query(
        `SELECT COUNT(*)::int AS rows,
              COUNT(DISTINCT (time, event_id))::int AS unique_keys,
              COUNT(DISTINCT event_id)::int AS unique_event_ids
       FROM public.${table}
       WHERE event_id = ANY($1::uuid[])`,
        [eventIds],
      );
      const result = rows[0];
      if (
        result.rows > eventIds.length ||
        result.unique_keys > eventIds.length ||
        result.unique_event_ids > eventIds.length
      ) {
        throw new Error(`${label}: SQL found duplicate telemetry rows.`);
      }
      if (
        result.rows === eventIds.length &&
        result.unique_keys === eventIds.length &&
        result.unique_event_ids === eventIds.length
      ) {
        return result;
      }
      return null;
    },
    timeoutMs,
    `${label} ${table} rows to be persisted`,
  );
  console.log(
    `[failure-test] SQL PASS ${label} ${table}: ${eventIds.length} rows, ${eventIds.length} unique keys, no loss or duplicates.`,
  );
}

async function verifyInvalidEventAbsent(eventId) {
  const { rows } = await pool.query(
    `SELECT
       (SELECT COUNT(*)::int FROM public.metrics WHERE event_id = $1::uuid) AS metric_rows,
       (SELECT COUNT(*)::int FROM public.logs WHERE event_id = $1::uuid) AS log_rows`,
    [eventId],
  );
  if (rows[0].metric_rows !== 0 || rows[0].log_rows !== 0) {
    throw new Error('Invalid event unexpectedly appeared in telemetry tables.');
  }
  console.log(
    `[failure-test] SQL PASS invalid payload: metrics=0, logs=0 for event ${eventId}.`,
  );
}

function headerValue(headers, name) {
  const value = headers?.[name];
  const firstValue = Array.isArray(value) ? value[0] : value;
  if (firstValue === undefined) {
    return null;
  }
  return Buffer.isBuffer(firstValue)
    ? firstValue.toString('utf8')
    : String(firstValue);
}

async function waitForDeadLetter(eventId, timeoutMs = 60_000) {
  const consumer = kafka.consumer({
    groupId: `${failureGroupId}-dlq-verifier`,
    allowAutoTopicCreation: false,
  });
  await consumer.connect();
  try {
    await consumer.subscribe({ topic: 'metrics.dlq', fromBeginning: true });
    let resolveMatch;
    let rejectMatch;
    const match = new Promise((resolve, reject) => {
      resolveMatch = resolve;
      rejectMatch = reject;
    });
    const timer = setTimeout(
      () =>
        rejectMatch(
          new Error('Timed out waiting for the invalid event in metrics.dlq.'),
        ),
      timeoutMs,
    );

    void consumer
      .run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {
          if (!message.value?.includes(eventId)) {
            return;
          }
          const value = message.value.toString('utf8');
          await consumer.commitOffsets([
            {
              topic,
              partition,
              offset: (BigInt(message.offset) + 1n).toString(),
            },
          ]);
          resolveMatch({
            value,
            headers: message.headers,
          });
        },
      })
      .catch(rejectMatch);

    try {
      return await match;
    } finally {
      clearTimeout(timer);
    }
  } finally {
    try {
      await consumer.stop();
    } finally {
      await consumer.disconnect();
    }
  }
}

async function testKillAndRestart() {
  console.log('[failure-test] A: killing ingestion during a telemetry stream.');
  const metrics = createEvents('metrics', 80, 'kill-restart');
  const logs = createEvents('logs', 80, 'kill-restart');
  const beforeCrash = [...metrics.slice(0, 40), ...logs.slice(0, 40)];
  const afterRestart = [...metrics.slice(40), ...logs.slice(40)];
  const baseline = (await getMetrics()).eventsConsumed;

  await publishTelemetry(beforeCrash);
  const consumed = await waitForConsumedDelta(baseline, beforeCrash.length);
  runCompose(['kill', '--signal', 'SIGKILL', 'ingestion']);
  ingestionStopped = true;
  console.log(
    `[failure-test] A: killed after ${consumed} test records were consumed; restarting ingestion.`,
  );
  runCompose(['up', '-d', '--no-deps', 'ingestion'], failureGroupEnvironment);
  await waitForHealth();
  ingestionStopped = false;
  await publishTelemetry(afterRestart);

  await verifyPersisted('metrics', metrics, 'kill/restart');
  await verifyPersisted('logs', logs, 'kill/restart');
}

async function waitForDatabase(timeoutMs = 60_000) {
  let lastError;
  return waitUntil(
    async () => {
      try {
        await pool.query('SELECT 1');
        return true;
      } catch (error) {
        lastError = error;
        return null;
      }
    },
    timeoutMs,
    'TimescaleDB to become ready',
  ).catch((error) => {
    throw new Error('TimescaleDB did not recover.', {
      cause: lastError ?? error,
    });
  });
}

async function testDatabaseOutage() {
  console.log('[failure-test] B: stopping TimescaleDB for 30 seconds.');
  const metrics = createEvents('metrics', 10, 'database-outage');
  const logs = createEvents('logs', 10, 'database-outage');
  const events = [...metrics, ...logs];
  const baseline = (await getMetrics()).eventsConsumed;

  runCompose(['stop', 'timescaledb']);
  databaseStopped = true;
  await publishTelemetry(events);
  await waitForConsumedDelta(baseline, events.length);
  await waitForHealth(503);
  await delay(30_000);
  runCompose(['start', 'timescaledb']);
  await waitForDatabase();
  await waitForHealth();
  databaseStopped = false;

  await verifyPersisted('metrics', metrics, '30-second DB outage');
  await verifyPersisted('logs', logs, '30-second DB outage');
}

async function testDuplicateEvents() {
  console.log('[failure-test] C: publishing the same metric twice.');
  const [event] = createEvents('metrics', 1, 'duplicate');
  await producer.send({
    topic: 'metrics',
    messages: [
      { key: event.service, value: JSON.stringify(event) },
      { key: event.service, value: JSON.stringify(event) },
    ],
  });
  await verifyPersisted('metrics', [event], 'duplicate replay');
}

async function testInvalidEvent() {
  console.log('[failure-test] D: publishing an invalid metrics event.');
  const invalidEvent = {
    ...createEvents('metrics', 1, 'invalid')[0],
    cpu: 'not-a-number',
  };
  await producer.send({
    topic: 'metrics',
    messages: [
      {
        key: invalidEvent.service,
        value: JSON.stringify(invalidEvent),
      },
    ],
  });
  const deadLetter = await waitForDeadLetter(invalidEvent.eventId);
  const value = JSON.parse(deadLetter.value);
  const sourceTopic = headerValue(deadLetter.headers, 'sourceTopic');
  const error = headerValue(deadLetter.headers, 'error');
  const failedAt = headerValue(deadLetter.headers, 'failedAt');
  if (
    value.eventId !== invalidEvent.eventId ||
    sourceTopic !== 'metrics' ||
    !error?.includes('cpu') ||
    !failedAt
  ) {
    throw new Error('Invalid event was not preserved with its DLQ headers.');
  }
  console.log(
    `[failure-test] DLQ PASS: original event and failure headers verified for ${invalidEvent.eventId}.`,
  );
  await verifyInvalidEventAbsent(invalidEvent.eventId);
}

async function main() {
  if (
    !Number.isSafeInteger(ingestionPort) ||
    ingestionPort < 1 ||
    ingestionPort > 65_535
  ) {
    throw new RangeError('INGESTION_PORT must be an integer from 1 to 65535.');
  }
  if (!serviceIsRunning('kafka') || !serviceIsRunning('timescaledb')) {
    throw new Error(
      'Start Kafka and TimescaleDB first with docker compose up -d --wait kafka timescaledb.',
    );
  }
  const existingTopics = runCompose([
    'exec',
    '-T',
    'kafka',
    '/opt/kafka/bin/kafka-topics.sh',
    '--bootstrap-server',
    'localhost:9092',
    '--list',
  ]).split(/\r?\n/);
  const missingTopics = topics.filter(
    (topic) => !existingTopics.includes(topic),
  );
  if (missingTopics.length > 0) {
    throw new Error(
      `Create the required topics first with npm run topics:create. Missing: ${missingTopics.join(', ')}.`,
    );
  }

  await pool.query('SELECT 1');
  await producer.connect();
  producerConnected = true;
  const ingestionWasRunning = serviceIsRunning('ingestion');
  const simulatorWasRunning = serviceIsRunning('simulator');
  if (simulatorWasRunning) {
    runCompose(['stop', 'simulator']);
  }

  try {
    runCompose(
      ['up', '-d', '--no-deps', '--force-recreate', 'ingestion'],
      failureGroupEnvironment,
    );
    await waitForHealth();
    await waitForGroupCaughtUp();
    await testKillAndRestart();
    await testDatabaseOutage();
    await testDuplicateEvents();
    await testInvalidEvent();
    console.log('[failure-test] All four ingestion failure scenarios passed.');
  } finally {
    if (databaseStopped) {
      runCompose(['start', 'timescaledb']);
      await waitForDatabase();
      databaseStopped = false;
    }
    if (ingestionStopped) {
      runCompose(
        ['up', '-d', '--no-deps', 'ingestion'],
        failureGroupEnvironment,
      );
      await waitForHealth();
      ingestionStopped = false;
    }
    if (ingestionWasRunning) {
      runCompose(
        ['up', '-d', '--no-deps', '--force-recreate', 'ingestion'],
        process.env,
      );
      await waitForHealth();
    } else {
      runCompose(
        ['create', '--no-deps', '--force-recreate', 'ingestion'],
        process.env,
      );
    }
    if (simulatorWasRunning) {
      runCompose(['start', 'simulator']);
    }
    try {
      if (producerConnected) {
        await producer.disconnect();
      }
    } finally {
      await pool.end();
    }
  }
}

main().catch((error) => {
  process.stderr.write(
    `[failure-test] FAILED: ${error instanceof Error ? error.message : String(error)}\n`,
  );
  process.exitCode = 1;
});
