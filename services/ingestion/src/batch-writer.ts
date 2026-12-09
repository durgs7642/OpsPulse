import { performance } from 'node:perf_hooks';
import { createDbPool } from '@opspulse/shared';
import type { IngestionEvent } from './message-parser.js';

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

export interface BatchWriterOptions {
  batchSize?: number;
  flushIntervalMs?: number;
  onBatch?: (result: BatchInsertResult) => void;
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
  private readonly onBatch: (result: BatchInsertResult) => void;
  private readonly onError: (error: unknown) => void;
  private readonly buffer: IngestionEvent[] = [];
  private timer: NodeJS.Timeout | undefined;
  private flushInProgress: Promise<BatchInsertResult[]> | undefined;

  constructor(
    private readonly pool: DbPool,
    options: BatchWriterOptions = {},
  ) {
    this.batchSize = options.batchSize ?? DEFAULT_BATCH_SIZE;
    this.flushIntervalMs = options.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS;
    if (!Number.isSafeInteger(this.batchSize) || this.batchSize < 1) {
      throw new RangeError('batchSize must be a positive safe integer.');
    }
    if (
      !Number.isSafeInteger(this.flushIntervalMs) ||
      this.flushIntervalMs < 1
    ) {
      throw new RangeError('flushIntervalMs must be a positive safe integer.');
    }
    this.onBatch = options.onBatch ?? (() => {});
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
      void this.flush()
        .then((results) => this.report(results))
        .catch((error: unknown) => this.onError(error));
    }, this.flushIntervalMs);
  }

  stopTimer(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  async add(event: IngestionEvent): Promise<void> {
    this.buffer.push(event);
    if (this.buffer.length >= this.batchSize) {
      this.report(await this.flush());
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
        'Failed to insert telemetry batch; events remain buffered.',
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
      const result = await this.insertBatch(batch);
      this.buffer.splice(0, batch.length);
      results.push(result);
    }
    return results;
  }

  private async insertBatch(
    batch: readonly IngestionEvent[],
  ): Promise<BatchInsertResult> {
    const startedAt = performance.now();
    const metrics = batch
      .filter(
        (item): item is Extract<IngestionEvent, { topic: 'metrics' }> =>
          item.topic === 'metrics',
      )
      .map(({ event }) => event);
    const logs = batch
      .filter(
        (item): item is Extract<IngestionEvent, { topic: 'logs' }> =>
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
      const result = await this.pool.query(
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
      const result = await this.pool.query(
        buildInsertStatement(
          'logs',
          ['time', 'event_id', 'service', 'level', 'message', 'trace_id'],
          logs.length,
        ),
        values,
      );
      logsInserted = result.rowCount ?? 0;
    }

    return {
      batchSize: batch.length,
      metricsReceived: metrics.length,
      logsReceived: logs.length,
      metricsInserted,
      logsInserted,
      latencyMs: Number((performance.now() - startedAt).toFixed(2)),
    };
  }

  private report(results: readonly BatchInsertResult[]): void {
    for (const result of results) {
      this.onBatch(result);
    }
  }
}
