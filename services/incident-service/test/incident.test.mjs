import test from 'node:test';
import assert from 'node:assert/strict';
import { determineSeverity, shouldGroup } from '../dist/index.js';

test('groups same-service anomalies through the inclusive two-minute boundary', () => {
  assert.equal(
    shouldGroup('2026-01-01T00:00:00Z', '2026-01-01T00:02:00Z'),
    true,
  );
  assert.equal(
    shouldGroup('2026-01-01T00:00:00Z', '2026-01-01T00:02:01Z'),
    false,
  );
  assert.equal(
    shouldGroup('2026-01-01T00:00:00Z', '2025-12-31T23:59:59Z'),
    false,
  );
});

test('severity combines metric count, duration, anomaly score, and service impact', () => {
  assert.equal(
    determineSeverity({
      abnormalMetrics: 1,
      durationMinutes: 0,
      anomalyScore: 0.2,
      affectedServices: 1,
    }),
    'low',
  );
  assert.equal(
    determineSeverity({
      abnormalMetrics: 3,
      durationMinutes: 0,
      anomalyScore: 0.2,
      affectedServices: 1,
    }),
    'medium',
  );
  assert.equal(
    determineSeverity({
      abnormalMetrics: 3,
      durationMinutes: 4,
      anomalyScore: 0.75,
      affectedServices: 2,
    }),
    'high',
  );
  assert.equal(
    determineSeverity({
      abnormalMetrics: 4,
      durationMinutes: 12,
      anomalyScore: 0.95,
      affectedServices: 3,
    }),
    'critical',
  );
});
