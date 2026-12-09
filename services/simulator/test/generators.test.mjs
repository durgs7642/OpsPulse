import console from 'node:console';
import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  LogEventSchema,
  MetricEventSchema,
} from '../../../shared/dist/schemas.js';
import { generateLogEvent, generateMetricEvent } from '../dist/generators.js';
import {
  applyFaultsToLog,
  applyFaultsToMetric,
  createFaultRecord,
  FaultInjector,
} from '../dist/faults.js';
import { persistGroundTruth } from '../dist/ground-truth.js';
import {
  createSeededRandom,
  createSeededUuidGenerator,
} from '../dist/random.js';
import {
  parseEventsPerSec,
  parseSimulatorConfig,
  runSimulationTick,
  startSimulator,
} from '../dist/runner.js';

const services = ['auth', 'payment', 'order', 'inventory'];
const timestamp = new Date('2026-06-01T06:00:00.000Z');

function constantRandom(value) {
  return () => value;
}

describe('generateMetricEvent', () => {
  it('creates schema-valid events for all simulated services within normal bounds', () => {
    for (const service of services) {
      const event = generateMetricEvent(
        service,
        timestamp,
        constantRandom(0.5),
      );

      assert.equal(MetricEventSchema.safeParse(event).success, true);
      assert.equal(event.service, service);
      assert.ok(event.cpu >= 20 && event.cpu <= 40);
      assert.ok(event.memory >= 0 && event.memory <= 100);
      assert.ok(event.latencyMs >= 100 && event.latencyMs <= 250);
      assert.ok(event.errorRate >= 0 && event.errorRate <= 1);
    }
  });

  it('repeats the daily pattern every 24 hours for the same random samples', () => {
    const firstDay = generateMetricEvent(
      'payment',
      timestamp,
      constantRandom(0.5),
    );
    const nextDay = generateMetricEvent(
      'payment',
      new Date(timestamp.getTime() + 24 * 60 * 60 * 1000),
      constantRandom(0.5),
    );

    assert.deepEqual(
      [firstDay.cpu, firstDay.memory, firstDay.latencyMs, firstDay.errorRate],
      [nextDay.cpu, nextDay.memory, nextDay.latencyMs, nextDay.errorRate],
    );
  });

  it('changes telemetry across opposite points in the daily cycle', () => {
    const morning = generateMetricEvent(
      'payment',
      new Date('2026-06-01T06:00:00.000Z'),
      constantRandom(0.5),
    );
    const evening = generateMetricEvent(
      'payment',
      new Date('2026-06-01T18:00:00.000Z'),
      constantRandom(0.5),
    );

    assert.ok(morning.cpu > evening.cpu);
    assert.ok(morning.memory > evening.memory);
    assert.ok(morning.latencyMs > evening.latencyMs);
    assert.ok(morning.errorRate > evening.errorRate);
  });

  it('rejects random sources outside the [0, 1) range', () => {
    assert.throws(
      () => generateMetricEvent('auth', timestamp, constantRandom(1)),
      RangeError,
    );
  });
});

describe('generateLogEvent', () => {
  it('creates schema-valid service-specific INFO, WARN, and ERROR events', () => {
    const samples = [
      { randomValue: 0.1, expectedLevel: 'info' },
      { randomValue: 0.9, expectedLevel: 'warn' },
      { randomValue: 0.99, expectedLevel: 'error' },
    ];

    for (const { randomValue, expectedLevel } of samples) {
      const serviceMessages = services.map((service) => {
        const event = generateLogEvent(
          service,
          timestamp,
          constantRandom(randomValue),
        );

        assert.equal(LogEventSchema.safeParse(event).success, true);
        assert.equal(event.service, service);
        assert.equal(event.level, expectedLevel);
        assert.ok(event.message.length > 0);
        return event.message;
      });

      assert.equal(new Set(serviceMessages).size, services.length);
    }
  });
});

describe('simulator runner', () => {
  it('defaults the event rate to one and validates configured multipliers', () => {
    assert.equal(parseEventsPerSec(undefined), 1);
    assert.equal(parseEventsPerSec('3'), 3);
    assert.throws(() => parseEventsPerSec('0'), /positive integer/);
    assert.throws(() => parseEventsPerSec('1.5'), /positive integer/);
    assert.throws(() => parseEventsPerSec('9007199254740992'), /safe integer/);
  });

  it('emits the requested number of valid metric and log events per service', () => {
    const lines = [];
    runSimulationTick(2, timestamp, (line) => lines.push(line));

    assert.equal(lines.length, 16);
    const metrics = lines
      .filter((line) => line.startsWith('METRIC '))
      .map((line) => JSON.parse(line.slice('METRIC '.length)));
    const logs = lines
      .filter((line) => line.startsWith('LOG '))
      .map((line) => JSON.parse(line.slice('LOG '.length)));

    assert.equal(metrics.length, 8);
    assert.equal(logs.length, 8);
    assert.ok(
      metrics.every((event) => MetricEventSchema.safeParse(event).success),
    );
    assert.ok(logs.every((event) => LogEventSchema.safeParse(event).success));
    assert.deepEqual(
      new Set(metrics.map((event) => event.service)),
      new Set(services),
    );
    assert.deepEqual(
      new Set(logs.map((event) => event.service)),
      new Set(services),
    );
  });

  it('rejects invalid event rates before generating events', () => {
    assert.throws(
      () =>
        runSimulationTick(0, timestamp, () => assert.fail('unexpected output')),
      RangeError,
    );
  });

  it('parses fault frequency, seed, and the no-faults flag', () => {
    assert.deepEqual(parseSimulatorConfig({}, []), {
      eventsPerSec: 1,
      faultFrequencySeconds: 120,
      noFaults: false,
    });
    assert.deepEqual(
      parseSimulatorConfig(
        {
          EVENTS_PER_SEC: '2',
          FAULT_FREQUENCY_SECONDS: '45',
          SIMULATOR_SEED: ' reproducible ',
        },
        ['--no-faults'],
      ),
      {
        eventsPerSec: 2,
        faultFrequencySeconds: 45,
        noFaults: true,
        seed: 'reproducible',
      },
    );
    assert.throws(
      () => parseSimulatorConfig({ FAULT_FREQUENCY_SECONDS: '0' }, []),
      /positive integer/,
    );
    assert.throws(
      () => parseSimulatorConfig({}, ['--no-fault']),
      /Unsupported simulator argument/,
    );
  });

  it('runs clean training mode without creating injected faults', async () => {
    const output = [];
    const sent = [];
    let connected = false;
    let disconnected = false;
    const originalInfo = console.info;
    const originalLog = console.log;
    console.info = (line) => output.push(line);
    console.log = (line) => output.push(line);

    try {
      const stop = await startSimulator(
        {
          eventsPerSec: 1,
          faultFrequencySeconds: 120,
          noFaults: true,
        },
        {
          connect: async () => {
            connected = true;
          },
          send: async (record) => {
            sent.push(record);
            return [];
          },
          disconnect: async () => {
            disconnected = true;
          },
        },
      );
      await stop();
    } finally {
      console.info = originalInfo;
      console.log = originalLog;
    }

    assert.equal(
      output.some((line) => line.startsWith('FAULT_START ')),
      false,
    );
    assert.equal(connected, true);
    assert.equal(disconnected, true);
    assert.equal(output.filter((line) => line.startsWith('METRIC ')).length, 4);
    assert.equal(output.filter((line) => line.startsWith('LOG ')).length, 4);
    const metricRecord = sent.find(({ topic }) => topic === 'metrics');
    const logRecord = sent.find(({ topic }) => topic === 'logs');
    assert.ok(metricRecord);
    assert.ok(logRecord);
    for (const record of [metricRecord, logRecord]) {
      assert.deepEqual(
        record.messages.map(({ key }) => key),
        services,
      );
      assert.ok(
        record.messages.every(({ value }) => {
          const event = JSON.parse(value);
          return typeof event.eventId === 'string';
        }),
      );
    }
  });
});

describe('fault injector', () => {
  it('starts faults on randomized intervals and assigns a 1-3 minute duration', () => {
    const injector = new FaultInjector(
      {
        random: constantRandom(0),
        firstIntervalMs: 1_000,
        minIntervalMs: 180_000,
        maxIntervalMs: 180_000,
        minDurationMs: 60_000,
        maxDurationMs: 180_000,
      },
      timestamp,
    );

    assert.equal(
      injector.advance(new Date(timestamp.getTime() + 999)).started.length,
      0,
    );
    const started = injector.advance(new Date(timestamp.getTime() + 1_000));
    assert.equal(started.started.length, 1);
    assert.equal(started.started[0].faultType, 'latency_spike');
    assert.equal(started.started[0].service, 'auth');
    assert.equal(
      Date.parse(started.started[0].endTime) -
        Date.parse(started.started[0].startTime),
      60_000,
    );

    const active = injector.advance(
      new Date(Date.parse(started.started[0].startTime) + 59_999),
    );
    assert.equal(active.active.length, 1);
    const ended = injector.advance(
      new Date(Date.parse(started.started[0].endTime)),
    );
    assert.equal(ended.ended.length, 1);
    assert.equal(ended.active.length, 0);
  });

  it('applies each fault to metrics and emits matching ERROR evidence', () => {
    const cases = [
      { type: 'latency_spike', service: 'auth', metric: 'latencyMs' },
      { type: 'memory_leak', service: 'auth', metric: 'memory' },
      { type: 'error_burst', service: 'auth', metric: 'errorRate' },
    ];

    for (const { type, service, metric } of cases) {
      const fault = createFaultRecord(type, service, timestamp, 120_000);
      const activeAt = new Date(timestamp.getTime() + 60_000);
      const baseMetric = generateMetricEvent(
        service,
        timestamp,
        constantRandom(0.5),
      );
      const adjustedMetric = applyFaultsToMetric(baseMetric, [fault], activeAt);
      const baseLog = generateLogEvent(service, activeAt, constantRandom(0.1));
      const faultLog = applyFaultsToLog(baseLog, [fault], activeAt);

      assert.ok(adjustedMetric[metric] > baseMetric[metric]);
      assert.equal(faultLog.level, 'error');
      assert.equal(LogEventSchema.safeParse(faultLog).success, true);
    }

    const cascade = createFaultRecord(
      'cascading_failure',
      'auth',
      timestamp,
      120_000,
    );
    assert.equal(cascade.service, 'payment');

    for (const service of ['payment', 'order']) {
      const baseMetric = generateMetricEvent(
        service,
        timestamp,
        constantRandom(0.5),
      );
      const adjustedMetric = applyFaultsToMetric(
        baseMetric,
        [cascade],
        new Date(timestamp.getTime() + 30_000),
      );
      const faultLog = applyFaultsToLog(
        generateLogEvent(service, timestamp, constantRandom(0.1)),
        [cascade],
        timestamp,
      );

      assert.ok(adjustedMetric.latencyMs > baseMetric.latencyMs);
      assert.ok(adjustedMetric.errorRate > baseMetric.errorRate);
      assert.equal(faultLog.level, 'error');
      assert.match(faultLog.message, /timeout/);
    }
  });

  it('leaves unaffected services unchanged during a cascading failure', () => {
    const cascade = createFaultRecord(
      'cascading_failure',
      'payment',
      timestamp,
      120_000,
    );
    const inventoryMetric = generateMetricEvent(
      'inventory',
      timestamp,
      constantRandom(0.5),
    );

    assert.deepEqual(
      applyFaultsToMetric(inventoryMetric, [cascade], timestamp),
      inventoryMetric,
    );
  });

  it('rejects fault durations outside the required 1-3 minute range', () => {
    assert.throws(
      () => createFaultRecord('memory_leak', 'inventory', timestamp, 59_999),
      /1-3 minute duration/,
    );
    assert.throws(
      () => createFaultRecord('memory_leak', 'inventory', timestamp, 180_001),
      /1-3 minute duration/,
    );
  });
});

describe('seeded randomness', () => {
  it('reproduces metric values and UUIDs for the same seed', () => {
    const generate = () => {
      const random = createSeededRandom('training-run-1');
      const idGenerator = createSeededUuidGenerator(random);
      return generateMetricEvent('payment', timestamp, random, idGenerator);
    };

    const first = generate();
    const second = generate();
    assert.deepEqual(first, second);
    assert.match(
      first.eventId,
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
  });

  it('reproduces fault choices for the same seed', () => {
    const generate = () => {
      const random = createSeededRandom('fault-run-1');
      const idGenerator = createSeededUuidGenerator(random);
      const injector = new FaultInjector(
        {
          random,
          idGenerator,
          firstIntervalMs: 0,
          minIntervalMs: 180_000,
          maxIntervalMs: 180_000,
        },
        timestamp,
      );
      return injector.advance(timestamp).started.map((fault) => ({
        service: fault.service,
        faultType: fault.faultType,
        startTime: fault.startTime,
        endTime: fault.endTime,
      }));
    };

    assert.deepEqual(generate(), generate());
  });
});

describe('ground truth persistence', () => {
  it('inserts the fault record idempotently using the DB schema columns', async () => {
    const fault = createFaultRecord(
      'cascading_failure',
      'payment',
      timestamp,
      120_000,
    );
    let capturedQuery;
    let capturedValues;

    await persistGroundTruth(async (query, values) => {
      capturedQuery = query;
      capturedValues = values;
    }, fault);

    assert.match(capturedQuery, /INSERT INTO public\.ground_truth/);
    assert.match(capturedQuery, /ON CONFLICT \(ground_truth_id\) DO NOTHING/);
    assert.deepEqual(capturedValues, [
      fault.faultId,
      'payment',
      'cascading_failure',
      fault.startTime,
      fault.endTime,
    ]);
  });

  it('surfaces database insert failures', async () => {
    const fault = createFaultRecord('error_burst', 'auth', timestamp, 60_000);
    await assert.rejects(
      persistGroundTruth(async () => {
        throw new Error('database unavailable');
      }, fault),
      /database unavailable/,
    );
  });
});
