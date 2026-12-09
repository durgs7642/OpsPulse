import assert from 'node:assert/strict';
import { Buffer } from 'node:buffer';
import { randomUUID } from 'node:crypto';
import { get } from 'node:http';
import { clearTimeout, setTimeout } from 'node:timers';
import { describe, it } from 'node:test';
import {
  DEFAULT_BATCH_SIZE,
  DEFAULT_FLUSH_INTERVAL_MS,
  TelemetryBatchWriter,
} from '../dist/batch-writer.js';
import {
  InvalidKafkaMessageError,
  parseKafkaMessage,
} from '../dist/message-parser.js';
import { publishInvalidMessage } from '../dist/dlq.js';
import { OffsetTracker } from '../dist/offset-tracker.js';
import { IngestionMetrics } from '../dist/metrics.js';
import { startHealthServer } from '../dist/health-server.js';

const time = '2026-06-01T06:00:00.000Z';

function metricEvent(overrides = {}) {
  return {
    eventId: randomUUID(),
    time,
    service: 'payment',
    cpu: 30,
    memory: 50,
    latencyMs: 180,
    errorRate: 0.01,
    ...overrides,
  };
}

function logEvent(overrides = {}) {
  return {
    eventId: randomUUID(),
    time,
    service: 'payment',
    level: 'info',
    message: 'Payment authorization completed',
    traceId: randomUUID(),
    ...overrides,
  };
}

function createFakePool({ failures = 0 } = {}) {
  const queries = [];
  let failuresRemaining = failures;
  const client = {
    async query(text, values) {
      queries.push({ text, values });
      if (text.startsWith('INSERT') && failuresRemaining > 0) {
        failuresRemaining -= 1;
        throw new Error('simulated database outage');
      }
      if (!text.startsWith('INSERT')) {
        return { rowCount: null };
      }
      const columnCount = text.includes('public.metrics') ? 7 : 6;
      return { rowCount: values.length / columnCount };
    },
    release() {},
  };
  return {
    queries,
    async connect() {
      return client;
    },
  };
}

function bufferedEvent(topic, event, offset) {
  return {
    topic,
    event,
    offset: { topic, partition: 0, offset: String(offset), persisted: false },
  };
}

function getJson(port, path) {
  return new Promise((resolve, reject) => {
    const request = get({ host: '127.0.0.1', port, path }, (response) => {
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
    });
    request.on('error', reject);
  });
}

describe('parseKafkaMessage', () => {
  it('validates metric and log payloads against their topic schemas', () => {
    const metric = metricEvent();
    const log = logEvent();

    assert.deepEqual(
      parseKafkaMessage('metrics', Buffer.from(JSON.stringify(metric))),
      { topic: 'metrics', event: metric },
    );
    assert.deepEqual(parseKafkaMessage('logs', JSON.stringify(log)), {
      topic: 'logs',
      event: log,
    });
  });

  it('rejects invalid JSON, missing values, invalid schemas, and unsupported topics', () => {
    assert.throws(
      () => parseKafkaMessage('metrics', Buffer.from('{not json')),
      (error) =>
        error instanceof InvalidKafkaMessageError &&
        error.reason === 'message is not valid JSON' &&
        error.cause instanceof SyntaxError,
    );
    assert.throws(
      () => parseKafkaMessage('logs', null),
      /message value is missing/,
    );
    assert.throws(
      () =>
        parseKafkaMessage('metrics', JSON.stringify(metricEvent({ cpu: 101 }))),
      /cpu/,
    );
    assert.throws(
      () => parseKafkaMessage('anomalies', '{}'),
      /topic is not supported/,
    );
  });
});

describe('invalid-message dead-lettering', () => {
  it('preserves the original record and attaches failure details to headers', async () => {
    const sent = [];
    const producer = {
      async send(record) {
        sent.push(record);
        return [];
      },
    };
    const message = {
      key: Buffer.from('payment'),
      value: Buffer.from('{bad json'),
      headers: { traceId: 'trace-1' },
    };

    await publishInvalidMessage(
      producer,
      'metrics',
      message,
      'message is not valid JSON',
      new Date(time),
    );

    assert.equal(sent[0].topic, 'metrics.dlq');
    assert.equal(sent[0].messages[0].key, message.key);
    assert.equal(sent[0].messages[0].value, message.value);
    assert.deepEqual(sent[0].messages[0].headers, {
      traceId: 'trace-1',
      failedAt: time,
      sourceTopic: 'metrics',
      error: 'message is not valid JSON',
    });
  });
});

describe('IngestionMetrics', () => {
  it('tracks consumed, inserted, dead-lettered, and batch latency metrics', () => {
    const metrics = new IngestionMetrics();
    metrics.recordConsumed();
    metrics.recordConsumed();
    metrics.recordDeadLettered();
    metrics.recordBatch({
      metricsInserted: 2,
      logsInserted: 1,
      latencyMs: 10,
    });
    metrics.recordBatch({
      metricsInserted: 0,
      logsInserted: 3,
      latencyMs: 30,
    });

    assert.deepEqual(metrics.snapshot(), {
      eventsConsumed: 2,
      eventsInserted: 6,
      dlqCount: 1,
      batchLatencyMs: {
        batches: 2,
        latest: 30,
        average: 20,
        max: 30,
      },
    });
  });
});

describe('ingestion health server', () => {
  it('serves dependency health and ingestion metrics over HTTP', async () => {
    const metrics = new IngestionMetrics();
    metrics.recordConsumed();
    metrics.recordBatch({
      metricsInserted: 1,
      logsInserted: 0,
      latencyMs: 12.5,
    });
    const queries = [];
    const server = await startHealthServer({
      port: 0,
      pool: {
        async query(query) {
          queries.push(query);
        },
      },
      metrics,
      isReady: () => true,
    });

    try {
      const healthResponse = await getJson(server.port, '/health');
      assert.equal(healthResponse.status, 200);
      assert.deepEqual(healthResponse.body, {
        service: 'ingestion',
        status: 'ok',
        dependencies: { database: 'ok' },
      });
      assert.deepEqual(queries, ['SELECT 1']);

      const metricsResponse = await getJson(server.port, '/metrics');
      assert.equal(metricsResponse.status, 200);
      assert.deepEqual(metricsResponse.body, {
        service: 'ingestion',
        eventsConsumed: 1,
        eventsInserted: 1,
        dlqCount: 0,
        batchLatencyMs: {
          batches: 1,
          latest: 12.5,
          average: 12.5,
          max: 12.5,
        },
      });
    } finally {
      await server.close();
    }
  });

  it('returns 503 when not ready or the database health check fails', async () => {
    let ready = false;
    const server = await startHealthServer({
      port: 0,
      pool: {
        async query() {
          throw new Error('simulated database outage');
        },
      },
      metrics: new IngestionMetrics(),
      isReady: () => ready,
    });

    try {
      const notReadyResponse = await getJson(server.port, '/health');
      assert.equal(notReadyResponse.status, 503);
      assert.deepEqual(notReadyResponse.body, {
        service: 'ingestion',
        status: 'not_ready',
      });

      ready = true;
      const databaseFailureResponse = await getJson(server.port, '/health');
      assert.equal(databaseFailureResponse.status, 503);
      assert.deepEqual(databaseFailureResponse.body, {
        service: 'ingestion',
        status: 'unhealthy',
        dependencies: { database: 'unavailable' },
      });
    } finally {
      await server.close();
    }
  });
});

describe('OffsetTracker', () => {
  it('commits only the contiguous durable prefix of a partition', async () => {
    const commits = [];
    const tracker = new OffsetTracker({
      async commitOffsets(offsets) {
        commits.push(offsets);
      },
    });
    const first = tracker.register('metrics', 0, '10');
    const second = tracker.register('metrics', 0, '11');

    await tracker.markPersisted(second);
    assert.equal(commits.length, 0);

    await tracker.markPersisted(first);
    assert.deepEqual(commits, [
      [{ topic: 'metrics', partition: 0, offset: '12' }],
    ]);
  });

  it('commits each partition once when a whole batch becomes durable', async () => {
    const commits = [];
    const tracker = new OffsetTracker({
      async commitOffsets(offsets) {
        commits.push(...offsets);
      },
    });
    const metricsFirst = tracker.register('metrics', 0, '2');
    const metricsSecond = tracker.register('metrics', 0, '3');
    const logsFirst = tracker.register('logs', 1, '8');

    await tracker.markManyPersisted([metricsFirst, metricsSecond, logsFirst]);

    assert.deepEqual(
      commits.sort((left, right) => left.topic.localeCompare(right.topic)),
      [
        { topic: 'logs', partition: 1, offset: '9' },
        { topic: 'metrics', partition: 0, offset: '4' },
      ],
    );
  });

  it('retains durable offsets and retries the commit after a broker error', async () => {
    const commits = [];
    let fail = true;
    const tracker = new OffsetTracker({
      async commitOffsets(offsets) {
        if (fail) {
          fail = false;
          throw new Error('simulated Kafka commit failure');
        }
        commits.push(offsets);
      },
    });
    const offset = tracker.register('logs', 2, '4');

    await assert.rejects(tracker.markPersisted(offset), /commit persisted/);
    await tracker.markPersisted(offset);

    assert.deepEqual(commits, [[{ topic: 'logs', partition: 2, offset: '5' }]]);
  });
});

describe('TelemetryBatchWriter', () => {
  it('uses a 100-event limit and a one-second flush interval by default', () => {
    assert.equal(DEFAULT_BATCH_SIZE, 100);
    assert.equal(DEFAULT_FLUSH_INTERVAL_MS, 1_000);
  });

  it('bulk inserts both topics at 100 events with idempotent conflict handling', async () => {
    const pool = createFakePool();
    const batches = [];
    const writer = new TelemetryBatchWriter(pool, {
      onBatch: (result) => batches.push(result),
    });

    for (let index = 0; index < 50; index += 1) {
      await writer.add(bufferedEvent('metrics', metricEvent(), index));
      await writer.add(bufferedEvent('logs', logEvent(), index));
    }

    const inserts = pool.queries.filter(({ text }) =>
      text.startsWith('INSERT'),
    );
    assert.equal(inserts.length, 2);
    assert.match(inserts[0].text, /INSERT INTO public\.metrics/);
    assert.match(inserts[1].text, /INSERT INTO public\.logs/);
    assert.ok(
      inserts.every(({ text }) =>
        text.includes('ON CONFLICT (time, event_id) DO NOTHING'),
      ),
    );
    assert.equal(inserts[0].values.length, 50 * 7);
    assert.equal(inserts[1].values.length, 50 * 6);
    assert.deepEqual(
      [batches[0].metricsInserted, batches[0].logsInserted],
      [50, 50],
    );
    assert.equal(writer.bufferedCount, 0);
  });

  it('flushes a partial batch on its timer', async () => {
    const pool = createFakePool();
    let resolveBatch;
    const batch = new Promise((resolve) => {
      resolveBatch = resolve;
    });
    const writer = new TelemetryBatchWriter(pool, {
      flushIntervalMs: 10,
      onBatch: resolveBatch,
    });

    writer.start();
    try {
      await writer.add(bufferedEvent('metrics', metricEvent(), 0));
      let timeout;
      const timedOut = new Promise((_, reject) => {
        timeout = setTimeout(
          () => reject(new Error('partial batch did not flush on time')),
          1_000,
        );
      });
      try {
        const result = await Promise.race([batch, timedOut]);
        assert.equal(result.batchSize, 1);
        assert.equal(
          pool.queries.filter(({ text }) => text.startsWith('INSERT')).length,
          1,
        );
      } finally {
        clearTimeout(timeout);
      }
    } finally {
      writer.stopTimer();
    }
  });

  it('retries database failures with exponential full jitter and heartbeats', async () => {
    const pool = createFakePool({ failures: 2 });
    const delays = [];
    const attempts = [];
    let heartbeats = 0;
    const writer = new TelemetryBatchWriter(pool, {
      batchSize: 1,
      retryBaseDelayMs: 100,
      retryMaxDelayMs: 300,
      random: () => 0.5,
      sleep: async (milliseconds) => delays.push(milliseconds),
      onRetry: ({ attempt, delayMs }) => attempts.push({ attempt, delayMs }),
    });

    await writer.add(bufferedEvent('metrics', metricEvent(), 0), async () => {
      heartbeats += 1;
    });

    assert.deepEqual(delays, [50, 100]);
    assert.deepEqual(attempts, [
      { attempt: 1, delayMs: 50 },
      { attempt: 2, delayMs: 100 },
    ]);
    assert.equal(heartbeats, 2);
    assert.equal(writer.bufferedCount, 0);
    assert.equal(
      pool.queries.filter(({ text }) => text.startsWith('INSERT')).length,
      3,
    );
  });

  it('retains the batch after exhausting an explicitly bounded test retry policy', async () => {
    const pool = createFakePool({ failures: 1 });
    const persistedBatches = [];
    const writer = new TelemetryBatchWriter(pool, {
      batchSize: 1,
      maxAttempts: 1,
      onBatch: (_result, events) => persistedBatches.push(events),
    });

    await assert.rejects(
      writer.add(bufferedEvent('metrics', metricEvent(), 0)),
      /events remain buffered/,
    );
    assert.equal(writer.bufferedCount, 1);
    assert.equal(persistedBatches.length, 0);

    await writer.flush();
    assert.equal(writer.bufferedCount, 0);
    assert.equal(persistedBatches.length, 1);
    assert.ok(pool.queries.some(({ text }) => text === 'ROLLBACK'));
    assert.ok(pool.queries.some(({ text }) => text === 'COMMIT'));
    assert.equal(
      pool.queries.filter(({ text }) => text.startsWith('INSERT')).length,
      2,
    );
  });
});
