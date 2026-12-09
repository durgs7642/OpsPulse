import { randomUUID } from 'node:crypto';
import type { LogEvent, MetricEvent } from '@opspulse/shared';
import type { IdGenerator, RandomSource } from './random.js';

export type ServiceName = MetricEvent['service'];
export type { RandomSource } from './random.js';

const DAY_MS = 24 * 60 * 60 * 1000;

const SERVICE_PROFILES: Record<
  ServiceName,
  {
    cpu: number;
    memory: number;
    latencyMs: number;
    errorRate: number;
  }
> = {
  auth: { cpu: 28, memory: 44, latencyMs: 145, errorRate: 0.004 },
  payment: { cpu: 32, memory: 58, latencyMs: 195, errorRate: 0.012 },
  order: { cpu: 30, memory: 49, latencyMs: 175, errorRate: 0.008 },
  inventory: { cpu: 27, memory: 53, latencyMs: 140, errorRate: 0.006 },
};

const LOG_MESSAGES: Record<ServiceName, Record<LogEvent['level'], string[]>> = {
  auth: {
    debug: ['Authentication request received'],
    info: ['JWT validation completed'],
    warn: ['Token refresh latency elevated'],
    error: ['Identity provider returned a transient error'],
  },
  payment: {
    debug: ['Payment authorization request received'],
    info: ['Payment authorization completed'],
    warn: ['Payment gateway response delayed'],
    error: ['Payment provider returned a transient error'],
  },
  order: {
    debug: ['Order request received'],
    info: ['Order status updated'],
    warn: ['Order fulfillment queue backed up'],
    error: ['Payment dependency request failed'],
  },
  inventory: {
    debug: ['Inventory lookup request received'],
    info: ['Inventory reservation completed'],
    warn: ['Stock lookup latency elevated'],
    error: ['Inventory database query failed'],
  },
};

const LOG_LEVELS: Array<{
  level: LogEvent['level'];
  upperBound: number;
}> = [
  { level: 'info', upperBound: 0.8 },
  { level: 'warn', upperBound: 0.97 },
  { level: 'error', upperBound: 1 },
];

function nextUnit(random: RandomSource): number {
  const value = random();
  if (!Number.isFinite(value) || value < 0 || value >= 1) {
    throw new RangeError('Random source must return a finite value in [0, 1).');
  }
  return value;
}

function sampleStandardNormal(random: RandomSource): number {
  const radius = Math.sqrt(-2 * Math.log(1 - nextUnit(random)));
  const angle = 2 * Math.PI * nextUnit(random);
  return radius * Math.cos(angle);
}

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

function round(value: number, decimalPlaces: number): number {
  const scale = 10 ** decimalPlaces;
  return Math.round(value * scale) / scale;
}

function dailyWave(time: Date): number {
  const millisecondsIntoDay = ((time.getTime() % DAY_MS) + DAY_MS) % DAY_MS;
  return Math.sin((2 * Math.PI * millisecondsIntoDay) / DAY_MS);
}

export function generateMetricEvent(
  service: ServiceName,
  time = new Date(),
  random: RandomSource = Math.random,
  idGenerator: IdGenerator = randomUUID,
): MetricEvent {
  const profile = SERVICE_PROFILES[service];
  const wave = dailyWave(time);

  return {
    eventId: idGenerator(),
    time: time.toISOString(),
    service,
    cpu: round(
      clamp(
        profile.cpu + 2.5 * wave + 2 * sampleStandardNormal(random),
        20,
        40,
      ),
      2,
    ),
    memory: round(
      clamp(
        profile.memory + 2 * wave + 0.8 * sampleStandardNormal(random),
        0,
        100,
      ),
      2,
    ),
    latencyMs: Math.round(
      clamp(
        profile.latencyMs + 12 * wave + 12 * sampleStandardNormal(random),
        100,
        250,
      ),
    ),
    errorRate: round(
      clamp(
        profile.errorRate + 0.002 * wave + 0.004 * sampleStandardNormal(random),
        0,
        1,
      ),
      4,
    ),
  };
}

export function generateLogEvent(
  service: ServiceName,
  time = new Date(),
  random: RandomSource = Math.random,
  idGenerator: IdGenerator = randomUUID,
): LogEvent {
  const levelSample = nextUnit(random);
  const { level } =
    LOG_LEVELS.find(({ upperBound }) => levelSample < upperBound) ??
    LOG_LEVELS[LOG_LEVELS.length - 1]!;
  const messages = LOG_MESSAGES[service][level];
  const message = messages[Math.floor(nextUnit(random) * messages.length)]!;

  return {
    eventId: idGenerator(),
    time: time.toISOString(),
    service,
    level,
    message,
    traceId: idGenerator(),
  };
}
