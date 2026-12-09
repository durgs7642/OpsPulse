import { performance } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { createDbPool } from '@opspulse/shared';
import type { IngestionEvent } from './message-parser.js';
import type { PendingOffset } from './offset-tracker.js';

export const DEFAULT_BATCH_SIZE = 100;
export const DEFAULT_FLUSH_INTERVAL_MS = 1_000;

type DbPool = ReturnType<typeof createDbPool>;

export interface BatchInsertResult {
  batchSize: number;
  metricsReceived: number;
  logsReceived: number;
  metricsInserted: number;
  logsInserted: number;
  latencyMs: number;
}

export type BufferedIngestionEvent = IngestionEvent & {
  offset: PendingOffset;
};

export interface BatchRetryInfo {
  attempt: number;
  delayMs: number;
  error: unknown;
}

export interface BatchWriterOptions {
  batchSize?: number;
  flushIntervalMs?: number;
  retryBaseDelayMs?: number;
  retryMaxDelayMs?: number;
  maxAttempts?: number;
  random?: () => number;
  sleep?: (milliseconds: number) => Promise<void>;
  onBatch?: (
    result: BatchInsertResult,
    events: readonly BufferedIngestionEvent[],
  ) => void | Promise<void>;
  onRetry?: (info: BatchRetryInfo) => void;
  onError?: (error: unknown) => void;
}

function buildInsertStatement(
  table: 'metrics' | 'logs',
  columns: readonly string[],
  rowCount: number,
): string {
  const placeholders = Array.from({ length: rowCount }, (_, rowIndex) => {
    const values = columns.map(
      (_, columnIndex) => `$${rowIndex * columns.length + columnIndex + 1}`,
    );
    return `(${values.join(', ')})`;
  });

  return `INSERT INTO public.${table} (${columns.join(', ')}) VALUES ${placeholders.join(', ')} ON CONFLICT (time, event_id) DO NOTHING`;
}

export class TelemetryBatchWriter {
  private readonly batchSize: number;
  private readonly flushIntervalMs: number;
  private readonly retryBaseDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly maxAttempts: number;
  private readonly random: () => number;
  private readonly sleep: (milliseconds: number) => Promise<void>;
  private readonly onBatch: NonNullable<BatchWriterOptions['onBatch']>;
  private readonly onRetry: (info: BatchRetryInfo) => void;
  private readonly onError: (error: unknown) => void;
  private readonly buffer: BufferedIngestionEvent[] = [];
  private timer: NodeJS.Timeout | undefined;
  private flushInProgress: Promise<BatchInsertResult[]> | undefined;
  private heartbeat: (() => Promise<void>) | undefined;

  constructor(
    private readonly pool: DbPool,
    options: BatchWriterOptions = {},
  ) {
    this.batchSize = options.batchSize ?? DEFAULT_BATCH_SIZE;
    this.flushIntervalMs = options.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS;
    this.retryBaseDelayMs = options.retryBaseDelayMs ?? 250;
    this.retryMaxDelayMs = options.retryMaxDelayMs ?? 5_000;
    this.maxAttempts = options.maxAttempts ?? Number.POSITIVE_INFINITY;
    this.random = options.random ?? Math.random;
    this.sleep = options.sleep ?? ((milliseconds) => delay(milliseconds));
    if (!Number.isSafeInteger(this.batchSize) || this.batchSize < 1) {
      throw new RangeError('batchSize must be a positive safe integer.');
    }
    if (
      !Number.isSafeInteger(this.flushIntervalMs) ||
      this.flushIntervalMs < 1
    ) {
      throw new RangeError('flushIntervalMs must be a positive safe integer.');
    }
    if (
      !Number.isSafeInteger(this.retryBaseDelayMs) ||
      this.retryBaseDelayMs < 1 ||
      !Number.isSafeInteger(this.retryMaxDelayMs) ||
      this.retryMaxDelayMs < this.retryBaseDelayMs
    ) {
      throw new RangeError(
        'Retry delay bounds must be positive safe integers.',
      );
    }
    if (
      this.maxAttempts !== Number.POSITIVE_INFINITY &&
      (!Number.isSafeInteger(this.maxAttempts) || this.maxAttempts < 1)
    ) {
      throw new RangeError('maxAttempts must be a positive integer.');
    }
    this.onBatch = options.onBatch ?? (() => {});
    this.onRetry = options.onRetry ?? (() => {});
    this.onError =
      options.onError ??
      ((error) => {
        console.error('Telemetry batch flush failed.', error);
      });
  }

  get bufferedCount(): number {
    return this.buffer.length;
  }

  start(): void {
    if (this.timer) {
      throw new Error('Batch writer timer has already been started.');
    }
    this.timer = setInterval(() => {
      void this.flush().catch((error: unknown) => this.onError(error));
    }, this.flushIntervalMs);
  }

  stopTimer(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  async add(
    event: BufferedIngestionEvent,
    heartbeat?: () => Promise<void>,
  ): Promise<void> {
    if (heartbeat) {
      this.heartbeat = heartbeat;
    }
    this.buffer.push(event);
    if (this.buffer.length >= this.batchSize) {
      await this.flush();
    }
  }

  async flush(): Promise<BatchInsertResult[]> {
    if (this.flushInProgress) {
      await this.flushInProgress;
      return this.buffer.length > 0 ? this.flush() : [];
    }
    if (this.buffer.length === 0) {
      return [];
    }

    const operation = this.flushBatches();
    this.flushInProgress = operation;
    try {
      return await operation;
    } catch (error) {
      throw new Error(
        'Failed to flush telemetry batch; events remain buffered.',
        {
          cause: error,
        },
      );
    } finally {
      if (this.flushInProgress === operation) {
        this.flushInProgress = undefined;
      }
    }
  }

  private async flushBatches(): Promise<BatchInsertResult[]> {
    const results: BatchInsertResult[] = [];
    while (this.buffer.length > 0) {
      const batch = this.buffer.slice(0, this.batchSize);
      const result = await this.insertBatchWithRetry(batch, this.heartbeat);
      await this.onBatch(result, batch);
      this.buffer.splice(0, batch.length);
      results.push(result);
    }
    return results;
  }

  private async insertBatchWithRetry(
    batch: readonly BufferedIngestionEvent[],
    heartbeat: (() => Promise<void>) | undefined,
  ): Promise<BatchInsertResult> {
    let attempt = 0;
    while (true) {
      try {
        return await this.insertBatch(batch);
      } catch (error) {
        attempt += 1;
        if (attempt >= this.maxAttempts) {
          throw error;
        }

        const exponent = Math.min(attempt - 1, 52);
        const delayCeiling = Math.min(
          this.retryMaxDelayMs,
          this.retryBaseDelayMs * 2 ** exponent,
        );
        const randomValue = this.random();
        if (
          !Number.isFinite(randomValue) ||
          randomValue < 0 ||
          randomValue >= 1
        ) {
          throw new RangeError(
            'Retry random source must return a value in [0, 1).',
            { cause: error },
          );
        }
        const delayMs = Math.floor(randomValue * delayCeiling);
        this.onRetry({ attempt, delayMs, error });
        await heartbeat?.();
        await this.sleep(delayMs);
      }
    }
  }

  private async insertBatch(
    batch: readonly BufferedIngestionEvent[],
  ): Promise<BatchInsertResult> {
    const startedAt = performance.now();
    const client = await this.pool.connect();
    let transactionStarted = false;
    try {
      await client.query('BEGIN');
      transactionStarted = true;
      const metrics = batch
        .filter(
          (
            item,
          ): item is Extract<BufferedIngestionEvent, { topic: 'metrics' }> =>
            item.topic === 'metrics',
        )
        .map(({ event }) => event);
      const logs = batch
        .filter(
          (item): item is Extract<BufferedIngestionEvent, { topic: 'logs' }> =>
            item.topic === 'logs',
        )
        .map(({ event }) => event);
      let metricsInserted = 0;
      let logsInserted = 0;

      if (metrics.length > 0) {
        const values = metrics.flatMap((event) => [
          event.time,
          event.eventId,
          event.service,
          event.cpu,
          event.memory,
          event.latencyMs,
          event.errorRate,
        ]);
        const result = await client.query(
          buildInsertStatement(
            'metrics',
            [
              'time',
              'event_id',
              'service',
              'cpu',
              'memory',
              'latency_ms',
              'error_rate',
            ],
            metrics.length,
          ),
          values,
        );
        metricsInserted = result.rowCount ?? 0;
      }

      if (logs.length > 0) {
        const values = logs.flatMap((event) => [
          event.time,
          event.eventId,
          event.service,
          event.level,
          event.message,
          event.traceId ?? null,
        ]);
        const result = await client.query(
          buildInsertStatement(
            'logs',
            ['time', 'event_id', 'service', 'level', 'message', 'trace_id'],
            logs.length,
          ),
          values,
        );
        logsInserted = result.rowCount ?? 0;
      }

      await client.query('COMMIT');
      transactionStarted = false;
      return {
        batchSize: batch.length,
        metricsReceived: metrics.length,
        logsReceived: logs.length,
        metricsInserted,
        logsInserted,
        latencyMs: Number((performance.now() - startedAt).toFixed(2)),
      };
    } catch (error) {
      if (transactionStarted) {
        try {
          await client.query('ROLLBACK');
        } catch (rollbackError) {
          throw new AggregateError(
            [error, rollbackError],
            'Telemetry batch failed and its transaction could not be rolled back.',
            { cause: rollbackError },
          );
        }
      }
      throw new Error('Telemetry batch transaction failed.', { cause: error });
    } finally {
      client.release();
    }
  }
}
