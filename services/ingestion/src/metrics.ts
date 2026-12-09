export interface BatchMetrics {
  metricsInserted: number;
  logsInserted: number;
  latencyMs: number;
}

export interface IngestionMetricsSnapshot {
  eventsConsumed: number;
  eventsInserted: number;
  dlqCount: number;
  batchLatencyMs: {
    batches: number;
    latest: number | null;
    average: number | null;
    max: number | null;
  };
}

export class IngestionMetrics {
  private eventsConsumed = 0;
  private eventsInserted = 0;
  private dlqCount = 0;
  private batchCount = 0;
  private totalBatchLatencyMs = 0;
  private latestBatchLatencyMs: number | null = null;
  private maxBatchLatencyMs: number | null = null;

  recordConsumed(): void {
    this.eventsConsumed += 1;
  }

  recordDeadLettered(): void {
    this.dlqCount += 1;
  }

  recordBatch(batch: BatchMetrics): void {
    this.eventsInserted += batch.metricsInserted + batch.logsInserted;
    this.batchCount += 1;
    this.totalBatchLatencyMs += batch.latencyMs;
    this.latestBatchLatencyMs = batch.latencyMs;
    this.maxBatchLatencyMs =
      this.maxBatchLatencyMs === null
        ? batch.latencyMs
        : Math.max(this.maxBatchLatencyMs, batch.latencyMs);
  }

  snapshot(): IngestionMetricsSnapshot {
    return {
      eventsConsumed: this.eventsConsumed,
      eventsInserted: this.eventsInserted,
      dlqCount: this.dlqCount,
      batchLatencyMs: {
        batches: this.batchCount,
        latest: this.latestBatchLatencyMs,
        average:
          this.batchCount === 0
            ? null
            : Number((this.totalBatchLatencyMs / this.batchCount).toFixed(2)),
        max: this.maxBatchLatencyMs,
      },
    };
  }
}
