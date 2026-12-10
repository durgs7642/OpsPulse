import type { Incident } from '@opspulse/shared';

export interface SeverityInput {
  abnormalMetrics: number;
  durationMinutes: number;
  anomalyScore: number;
  affectedServices: number;
}

export function determineSeverity(input: SeverityInput): Incident['severity'] {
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
