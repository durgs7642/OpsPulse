import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { describe, it } from 'node:test';
import { AnomalyEventSchema } from '../../../shared/dist/schemas.js';
import {
  DEFAULT_ZSCORE_MIN_SAMPLES,
  DEFAULT_ZSCORE_THRESHOLD,
  parseZScoreConfig,
  RollingZScoreDetector,
} from '../dist/zscore.js';

const baseTime = Date.parse('2026-06-01T06:00:00.000Z');

function metricEvent({
  service = 'payment',
  time = baseTime,
  cpu = 30,
  memory = 50,
  latencyMs = 120,
  errorRate = 0.01,
} = {}) {
  return {
    eventId: randomUUID(),
    time: new Date(time).toISOString(),
    service,
    cpu,
    memory,
    latencyMs,
    errorRate,
  };
}

function createDetector(options = {}) {
  let anomalyId = 0;
  return new RollingZScoreDetector({
    threshold: 3,
    minSamples: 4,
    now: () => new Date('2026-06-01T06:01:00.000Z'),
    createAnomalyId: () =>
      `00000000-0000-4000-8000-${String(++anomalyId).padStart(12, '0')}`,
    ...options,
  });
}

describe('RollingZScoreDetector', () => {
  it('uses a warm baseline per service and metric, then emits a valid anomaly', () => {
    const detector = createDetector();
    const baseline = [29, 30, 31, 30];

    for (const [index, cpu] of baseline.entries()) {
      assert.deepEqual(
        detector.observe(metricEvent({ cpu, time: baseTime + index * 1000 })),
        [],
      );
    }

    const anomalies = detector.observe(
      metricEvent({ cpu: 100, time: baseTime + 5000 }),
    );
    assert.equal(anomalies.length, 1);
    assert.equal(AnomalyEventSchema.safeParse(anomalies[0]).success, true);
    assert.equal(anomalies[0].service, 'payment');
    assert.equal(anomalies[0].metric, 'cpu');
    assert.equal(anomalies[0].value, 100);
    assert.equal(anomalies[0].detector, 'zscore');
    assert.ok(anomalies[0].score >= 3);
  });

  it('does not let another service satisfy the warm-up sample count', () => {
    const detector = createDetector();
    for (let index = 0; index < 5; index += 1) {
      detector.observe(
        metricEvent({
          service: 'auth',
          cpu: 20 + index,
          time: baseTime + index * 1000,
        }),
      );
    }

    assert.deepEqual(
      detector.observe(
        metricEvent({
          service: 'payment',
          cpu: 100,
          time: baseTime + 6000,
        }),
      ),
      [],
    );
  });

  it('maintains a separate rolling baseline for each metric', () => {
    const detector = createDetector({ minSamples: 3 });
    for (const [index, cpu] of [29, 30, 31].entries()) {
      detector.observe(
        metricEvent({
          cpu,
          memory: 50,
          time: baseTime + index * 1000,
        }),
      );
    }

    const anomalies = detector.observe(
      metricEvent({ cpu: 30, memory: 80, time: baseTime + 4000 }),
    );
    assert.deepEqual(
      anomalies.map(({ metric }) => metric),
      ['memory'],
    );
  });

  it('evicts baseline samples older than the 60-second window', () => {
    const detector = createDetector();
    for (let index = 0; index < 4; index += 1) {
      detector.observe(
        metricEvent({ cpu: 30 + index, time: baseTime + index * 1000 }),
      );
    }

    assert.deepEqual(
      detector.observe(metricEvent({ cpu: 100, time: baseTime + 65_000 })),
      [],
    );
  });

  it('flags deviations from a flat baseline and applies configured thresholds', () => {
    const detector = createDetector({ threshold: 5, minSamples: 3 });
    for (let index = 0; index < 3; index += 1) {
      detector.observe(metricEvent({ cpu: 30, time: baseTime + index * 1000 }));
    }

    const [anomaly] = detector.observe(
      metricEvent({ cpu: 31, time: baseTime + 4000 }),
    );
    assert.equal(anomaly.score, 5);
    assert.equal(anomaly.detector, 'zscore');

    const config = parseZScoreConfig({
      ZSCORE_THRESHOLD: '4.5',
      ZSCORE_MIN_SAMPLES: '12',
    });
    assert.deepEqual(config, { threshold: 4.5, minSamples: 12 });
    assert.equal(DEFAULT_ZSCORE_THRESHOLD, 3);
    assert.equal(DEFAULT_ZSCORE_MIN_SAMPLES, 10);
    assert.throws(
      () => parseZScoreConfig({ ZSCORE_THRESHOLD: '0' }),
      /ZSCORE_THRESHOLD/,
    );
  });
});
