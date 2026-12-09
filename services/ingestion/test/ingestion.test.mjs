import assert from 'node:assert/strict';
import { Buffer } from 'node:buffer';
import { randomUUID } from 'node:crypto';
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

function createFakePool({ failOnce = false } = {}) {
  const queries = [];
  let shouldFail = failOnce;
  return {
    queries,
    async query(text, values) {
      queries.push({ text, values });
      if (shouldFail) {
        shouldFail = false;
        throw new Error('simulated database outage');
      }
      const columnCount = text.includes('public.metrics') ? 7 : 6;
      return { rowCount: values.length / columnCount };
    },
  };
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
      await writer.add({ topic: 'metrics', event: metricEvent() });
      await writer.add({ topic: 'logs', event: logEvent() });
    }

    assert.equal(pool.queries.length, 2);
    assert.match(pool.queries[0].text, /INSERT INTO public\.metrics/);
    assert.match(pool.queries[1].text, /INSERT INTO public\.logs/);
    assert.ok(
      pool.queries.every(({ text }) =>
        text.includes('ON CONFLICT (time, event_id) DO NOTHING'),
      ),
    );
    assert.equal(pool.queries[0].values.length, 50 * 7);
    assert.equal(pool.queries[1].values.length, 50 * 6);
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
      await writer.add({ topic: 'metrics', event: metricEvent() });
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
        assert.equal(pool.queries.length, 1);
      } finally {
        clearTimeout(timeout);
      }
    } finally {
      writer.stopTimer();
    }
  });

  it('retains the batch when a database insert fails', async () => {
    const pool = createFakePool({ failOnce: true });
    const writer = new TelemetryBatchWriter(pool, { batchSize: 1 });
    const event = { topic: 'metrics', event: metricEvent() };

    await assert.rejects(writer.add(event), /events remain buffered/);
    assert.equal(writer.bufferedCount, 1);

    await writer.flush();
    assert.equal(writer.bufferedCount, 0);
    assert.equal(pool.queries.length, 2);
  });
});
