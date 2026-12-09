import { randomUUID } from 'node:crypto';
import type { LogEvent, MetricEvent } from '@opspulse/shared';
import type { IdGenerator, RandomSource } from './random.js';
import type { ServiceName } from './generators.js';

const MIN_FAULT_DURATION_MS = 60_000;
const MAX_FAULT_DURATION_MS = 180_000;
const SERVICES = ['auth', 'payment', 'order', 'inventory'] as const;
const FAULT_TYPES = [
  'latency_spike',
  'memory_leak',
  'error_burst',
  'cascading_failure',
] as const;

export type FaultType = (typeof FAULT_TYPES)[number];

export interface FaultRecord {
  faultId: string;
  service: ServiceName;
  faultType: FaultType;
  startTime: string;
  endTime: string;
}

export interface FaultInjectorOptions {
  random?: RandomSource;
  idGenerator?: IdGenerator;
  minIntervalMs?: number;
  maxIntervalMs?: number;
  minDurationMs?: number;
  maxDurationMs?: number;
  firstIntervalMs?: number;
}

export interface FaultUpdate {
  started: FaultRecord[];
  ended: FaultRecord[];
  active: FaultRecord[];
}

function assertRandomValue(random: RandomSource): number {
  const value = random();
  if (!Number.isFinite(value) || value < 0 || value >= 1) {
    throw new RangeError('Random source must return a finite value in [0, 1).');
  }
  return value;
}

function assertIntegerRange(
  name: string,
  min: number,
  max: number,
  allowZero = false,
): void {
  const minimum = allowZero ? 0 : 1;
  if (
    !Number.isSafeInteger(min) ||
    !Number.isSafeInteger(max) ||
    min < minimum ||
    max < min
  ) {
    throw new RangeError(`${name} must be a valid integer range.`);
  }
}

function sampleInteger(random: RandomSource, min: number, max: number): number {
  return min + Math.floor(assertRandomValue(random) * (max - min + 1));
}

export function createFaultRecord(
  faultType: FaultType,
  service: ServiceName,
  startTime: Date,
  durationMs: number,
  idGenerator: IdGenerator = randomUUID,
): FaultRecord {
  if (
    !Number.isFinite(startTime.getTime()) ||
    !Number.isSafeInteger(durationMs) ||
    durationMs < MIN_FAULT_DURATION_MS ||
    durationMs > MAX_FAULT_DURATION_MS
  ) {
    throw new RangeError(
      'Fault start time and 1-3 minute duration are required.',
    );
  }

  return {
    faultId: idGenerator(),
    service: faultType === 'cascading_failure' ? 'payment' : service,
    faultType,
    startTime: startTime.toISOString(),
    endTime: new Date(startTime.getTime() + durationMs).toISOString(),
  };
}

export class FaultInjector {
  private readonly random: RandomSource;
  private readonly idGenerator: IdGenerator;
  private readonly minIntervalMs: number;
  private readonly maxIntervalMs: number;
  private readonly minDurationMs: number;
  private readonly maxDurationMs: number;
  private nextFaultAt: number;
  private activeFaults: FaultRecord[] = [];

  constructor(options: FaultInjectorOptions = {}, startTime = new Date()) {
    this.random = options.random ?? Math.random;
    this.idGenerator = options.idGenerator ?? randomUUID;
    this.minIntervalMs = options.minIntervalMs ?? 60_000;
    this.maxIntervalMs = options.maxIntervalMs ?? 180_000;
    this.minDurationMs = options.minDurationMs ?? MIN_FAULT_DURATION_MS;
    this.maxDurationMs = options.maxDurationMs ?? MAX_FAULT_DURATION_MS;

    assertIntegerRange(
      'Fault interval',
      this.minIntervalMs,
      this.maxIntervalMs,
    );
    assertIntegerRange(
      'Fault duration',
      this.minDurationMs,
      this.maxDurationMs,
    );
    if (
      this.minDurationMs < MIN_FAULT_DURATION_MS ||
      this.maxDurationMs > MAX_FAULT_DURATION_MS
    ) {
      throw new RangeError('Fault duration must be between 1 and 3 minutes.');
    }
    if (!Number.isFinite(startTime.getTime())) {
      throw new RangeError('Fault injector start time must be a valid date.');
    }

    const firstIntervalMs =
      options.firstIntervalMs ??
      sampleInteger(this.random, this.minIntervalMs, this.maxIntervalMs);
    assertIntegerRange(
      'First fault interval',
      firstIntervalMs,
      firstIntervalMs,
      true,
    );
    this.nextFaultAt = startTime.getTime() + firstIntervalMs;
  }

  advance(time: Date): FaultUpdate {
    const now = time.getTime();
    if (!Number.isFinite(now)) {
      throw new RangeError('Fault injector time must be a valid date.');
    }

    const ended = this.activeFaults.filter(
      (fault) => Date.parse(fault.endTime) <= now,
    );
    this.activeFaults = this.activeFaults.filter(
      (fault) => Date.parse(fault.endTime) > now,
    );
    const started: FaultRecord[] = [];

    if (now >= this.nextFaultAt) {
      const faultType =
        FAULT_TYPES[
          Math.floor(assertRandomValue(this.random) * FAULT_TYPES.length)
        ]!;
      const service =
        faultType === 'cascading_failure'
          ? 'payment'
          : SERVICES[
              Math.floor(assertRandomValue(this.random) * SERVICES.length)
            ]!;
      const durationMs = sampleInteger(
        this.random,
        this.minDurationMs,
        this.maxDurationMs,
      );
      const fault = createFaultRecord(
        faultType,
        service,
        time,
        durationMs,
        this.idGenerator,
      );
      this.activeFaults.push(fault);
      started.push(fault);
      this.nextFaultAt =
        now +
        sampleInteger(this.random, this.minIntervalMs, this.maxIntervalMs);
    }

    return {
      started,
      ended,
      active: [...this.activeFaults],
    };
  }
}

function faultAffectsService(
  fault: FaultRecord,
  service: ServiceName,
): boolean {
  if (fault.faultType === 'cascading_failure') {
    return service === 'payment' || service === 'order';
  }
  return fault.service === service;
}

function isFaultActive(fault: FaultRecord, time: Date): boolean {
  const timestamp = time.getTime();
  return (
    timestamp >= Date.parse(fault.startTime) &&
    timestamp < Date.parse(fault.endTime)
  );
}

export function applyFaultsToMetric(
  metric: MetricEvent,
  faults: readonly FaultRecord[],
  time: Date,
): MetricEvent {
  const adjusted = { ...metric };

  for (const fault of faults) {
    if (
      !faultAffectsService(fault, metric.service) ||
      !isFaultActive(fault, time)
    ) {
      continue;
    }

    switch (fault.faultType) {
      case 'latency_spike':
        adjusted.latencyMs += 250;
        break;
      case 'memory_leak': {
        const progress =
          (time.getTime() - Date.parse(fault.startTime)) /
          (Date.parse(fault.endTime) - Date.parse(fault.startTime));
        adjusted.memory = Math.min(100, adjusted.memory + 35 * progress);
        break;
      }
      case 'error_burst':
        adjusted.errorRate = Math.max(adjusted.errorRate, 0.3);
        break;
      case 'cascading_failure':
        adjusted.cpu = Math.min(
          100,
          adjusted.cpu + (metric.service === 'payment' ? 10 : 6),
        );
        adjusted.latencyMs += metric.service === 'payment' ? 250 : 150;
        adjusted.errorRate = Math.max(
          adjusted.errorRate,
          metric.service === 'payment' ? 0.35 : 0.2,
        );
        break;
    }
  }

  return adjusted;
}

function faultMessage(fault: FaultRecord, service: ServiceName): string {
  switch (fault.faultType) {
    case 'latency_spike':
      return `DB connection timeout: ${service} requests exceeded the latency threshold`;
    case 'memory_leak':
      return `Memory leak detected: ${service} heap usage is increasing`;
    case 'error_burst':
      return `Error burst: ${service} requests are failing`;
    case 'cascading_failure':
      return service === 'payment'
        ? 'DB connection timeout: payment service is failing requests'
        : 'Payment dependency timeout: order requests are failing';
  }
}

export function applyFaultsToLog(
  log: LogEvent,
  faults: readonly FaultRecord[],
  time: Date,
): LogEvent {
  const fault = faults.find(
    (activeFault) =>
      faultAffectsService(activeFault, log.service) &&
      isFaultActive(activeFault, time),
  );
  if (!fault) {
    return log;
  }

  return {
    ...log,
    level: 'error',
    message: faultMessage(fault, log.service),
  };
}
