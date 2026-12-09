import { randomUUID } from 'node:crypto';
import process from 'node:process';
import {
  AnomalyEventSchema,
  type AnomalyEvent,
  type MetricEvent,
} from '@opspulse/shared';

export const ZSCORE_WINDOW_MS = 60_000;
export const DEFAULT_ZSCORE_THRESHOLD = 3;
export const DEFAULT_ZSCORE_MIN_SAMPLES = 10;

const METRICS = ['cpu', 'memory', 'latencyMs', 'errorRate'] as const;

export type MetricName = (typeof METRICS)[number];

export interface ZScoreConfig {
  threshold: number;
  minSamples: number;
}

export interface ZScoreDetectorOptions extends ZScoreConfig {
  createAnomalyId?: () => string;
  now?: () => Date;
}

interface Sample {
  observedAtMs: number;
  value: number;
}

function validateConfig(config: ZScoreConfig): void {
  if (!Number.isFinite(config.threshold) || config.threshold <= 0) {
    throw new RangeError('ZSCORE_THRESHOLD must be a positive finite number.');
  }
  if (!Number.isSafeInteger(config.minSamples) || config.minSamples < 2) {
    throw new RangeError(
      'ZSCORE_MIN_SAMPLES must be an integer of at least 2.',
    );
  }
}

function parsePositiveNumber(
  env: NodeJS.ProcessEnv,
  name: string,
  defaultValue: number,
): number {
  const raw = env[name]?.trim();
  if (!raw) {
    return defaultValue;
  }
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive finite number.`);
  }
  return value;
}

export function parseZScoreConfig(
  env: NodeJS.ProcessEnv = process.env,
): ZScoreConfig {
  const config = {
    threshold: parsePositiveNumber(
      env,
      'ZSCORE_THRESHOLD',
      DEFAULT_ZSCORE_THRESHOLD,
    ),
    minSamples: parsePositiveNumber(
      env,
      'ZSCORE_MIN_SAMPLES',
      DEFAULT_ZSCORE_MIN_SAMPLES,
    ),
  };
  validateConfig(config);
  return config;
}

export class RollingZScoreDetector {
  private readonly samples = new Map<string, Sample[]>();
  private readonly createAnomalyId: () => string;
  private readonly now: () => Date;

  constructor(private readonly config: ZScoreDetectorOptions) {
    validateConfig(config);
    this.createAnomalyId = config.createAnomalyId ?? randomUUID;
    this.now = config.now ?? (() => new Date());
  }

  observe(event: MetricEvent): AnomalyEvent[] {
    const observedAtMs = Date.parse(event.time);
    if (!Number.isFinite(observedAtMs)) {
      throw new RangeError('Metric event time must be a valid ISO timestamp.');
    }

    const anomalies: AnomalyEvent[] = [];
    for (const metric of METRICS) {
      const key = `${event.service}:${metric}`;
      const samples = this.samples.get(key) ?? [];
      const windowStartMs = observedAtMs - ZSCORE_WINDOW_MS;
      const inWindow = samples.filter(
        (sample) =>
          sample.observedAtMs >= windowStartMs &&
          sample.observedAtMs <= observedAtMs,
      );
      const value = event[metric];

      if (inWindow.length >= this.config.minSamples) {
        const mean =
          inWindow.reduce((sum, sample) => sum + sample.value, 0) /
          inWindow.length;
        const variance =
          inWindow.reduce(
            (sum, sample) => sum + (sample.value - mean) ** 2,
            0,
          ) / inWindow.length;
        const standardDeviation = Math.sqrt(variance);
        const deviation = Math.abs(value - mean);
        const score =
          standardDeviation === 0
            ? deviation === 0
              ? 0
              : this.config.threshold
            : deviation / standardDeviation;

        if (score >= this.config.threshold) {
          anomalies.push(
            AnomalyEventSchema.parse({
              schemaVersion: 1,
              anomalyId: this.createAnomalyId(),
              detectedAt: this.now().toISOString(),
              service: event.service,
              metric,
              observedAt: event.time,
              value,
              score,
              detector: 'zscore',
            }),
          );
        }
      }

      const retainedSamples = samples.filter(
        (sample) => sample.observedAtMs >= windowStartMs,
      );
      retainedSamples.push({ observedAtMs, value });
      retainedSamples.sort(
        (first, second) => first.observedAtMs - second.observedAtMs,
      );
      this.samples.set(key, retainedSamples);
    }

    return anomalies;
  }
}
