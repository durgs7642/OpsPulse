import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import process from 'node:process';
import { createDbPool, createKafkaClient } from '@opspulse/shared';
import { TelemetryBatchWriter } from './batch-writer.js';
import { publishInvalidMessage } from './dlq.js';
import {
  startHealthServer,
  type RunningHealthServer,
} from './health-server.js';
import { describeError, log } from './logger.js';
import {
  InvalidKafkaMessageError,
  parseKafkaMessage,
  type IngestionEvent,
} from './message-parser.js';
import { IngestionMetrics } from './metrics.js';
import { OffsetTracker } from './offset-tracker.js';

const INGESTION_TOPICS = ['metrics', 'logs'] as const;
const DEFAULT_GROUP_ID = 'opspulse-ingestion';
const DEFAULT_INGESTION_PORT = 3001;

function isIngestionTopic(topic: string): topic is 'metrics' | 'logs' {
  return topic === 'metrics' || topic === 'logs';
}

function getIngestionPort(): number {
  const configuredPort = process.env.INGESTION_PORT?.trim();
  if (!configuredPort) {
    return DEFAULT_INGESTION_PORT;
  }
  const port = Number(configuredPort);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65_535) {
    throw new RangeError('INGESTION_PORT must be an integer from 1 to 65535.');
  }
  return port;
}

export async function startIngestion(): Promise<() => Promise<void>> {
  const port = getIngestionPort();
  const kafka = createKafkaClient({ clientId: 'opspulse-ingestion' });
  const consumer = kafka.consumer({
    groupId: process.env.INGESTION_GROUP_ID?.trim() || DEFAULT_GROUP_ID,
    allowAutoTopicCreation: false,
  });
  const dlqProducer = kafka.producer({ allowAutoTopicCreation: false });
  const pool = createDbPool();
  const offsetTracker = new OffsetTracker(consumer);
  const metrics = new IngestionMetrics();
  const batchWriter = new TelemetryBatchWriter(pool, {
    onBatch: async (result, events) => {
      metrics.recordBatch(result);
      await offsetTracker.markManyPersisted(events.map(({ offset }) => offset));
      log('info', 'Persisted telemetry batch.', {
        ...result,
        ...metrics.snapshot(),
      });
    },
    onRetry: ({ attempt, delayMs, error }) =>
      log('warn', 'Database insert failed; retrying with backoff.', {
        ...describeError(error),
        attempt,
        delayMs,
      }),
    onError: (error) =>
      log('error', 'Telemetry batch flush failed; events remain buffered.', {
        ...describeError(error),
      }),
  });
  let ready = false;
  let healthServer: RunningHealthServer | undefined;

  try {
    await consumer.connect();
    await dlqProducer.connect();
    await consumer.subscribe({
      topics: [...INGESTION_TOPICS],
      fromBeginning: true,
    });
    batchWriter.start();
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        if (!isIngestionTopic(topic)) {
          throw new Error(`Received unsupported Kafka topic "${topic}".`);
        }
        metrics.recordConsumed();
        const pendingOffset = offsetTracker.register(
          topic,
          partition,
          message.offset,
        );
        let event: IngestionEvent;
        try {
          event = parseKafkaMessage(topic, message.value);
        } catch (error) {
          if (error instanceof InvalidKafkaMessageError) {
            try {
              await publishInvalidMessage(
                dlqProducer,
                topic,
                message,
                error.reason,
              );
              metrics.recordDeadLettered();
              await offsetTracker.markPersisted(pendingOffset);
              log('warn', 'Invalid message routed to dead-letter topic.', {
                topic,
                partition,
                offset: message.offset,
                reason: error.reason,
              });
              return;
            } catch (dlqError) {
              log('error', 'Failed to dead-letter invalid Kafka message.', {
                ...describeError(dlqError),
                topic,
                partition,
                offset: message.offset,
              });
              throw new Error(
                'Failed to route invalid Kafka message and commit its offset.',
                { cause: dlqError },
              );
            }
          }
          log('error', 'Failed to process Kafka message.', {
            ...describeError(error),
            topic,
            partition,
            offset: message.offset,
          });
          throw new Error('Failed to process a Kafka message.', {
            cause: error,
          });
        }
        await batchWriter.add({ ...event, offset: pendingOffset }, heartbeat);
      },
    });
    healthServer = await startHealthServer({
      port,
      pool,
      metrics,
      isReady: () => ready,
    });
    ready = true;
  } catch (error) {
    ready = false;
    batchWriter.stopTimer();
    if (healthServer) {
      try {
        await healthServer.close();
      } catch (closeError) {
        log(
          'error',
          'Failed to close health server during startup cleanup.',
          describeError(closeError),
        );
      }
    }
    try {
      await consumer.disconnect();
    } catch (closeError) {
      log('error', 'Failed to disconnect Kafka during startup cleanup.', {
        ...describeError(closeError),
      });
    }
    try {
      await dlqProducer.disconnect();
    } catch (closeError) {
      log(
        'error',
        'Failed to disconnect DLQ producer during startup cleanup.',
        {
          ...describeError(closeError),
        },
      );
    }
    try {
      await pool.end();
    } catch (closeError) {
      log('error', 'Failed to close PostgreSQL during startup cleanup.', {
        ...describeError(closeError),
      });
    }
    throw new Error('Failed to start the ingestion consumer.', {
      cause: error,
    });
  }

  log('info', 'Ingestion consumer started.', {
    topics: INGESTION_TOPICS,
    groupId: process.env.INGESTION_GROUP_ID?.trim() || DEFAULT_GROUP_ID,
    autoCommit: false,
    healthPort: healthServer.port,
  });

  let stopped = false;
  return async () => {
    if (stopped) {
      return;
    }
    stopped = true;
    ready = false;
    batchWriter.stopTimer();
    try {
      await consumer.stop();
      await batchWriter.flush();
    } finally {
      try {
        await healthServer.close();
      } finally {
        try {
          await consumer.disconnect();
        } finally {
          try {
            await dlqProducer.disconnect();
          } finally {
            await pool.end();
          }
        }
      }
    }
  };
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  void startIngestion()
    .then((stop) => {
      let stopping = false;
      const shutdown = (signal: string): void => {
        if (stopping) {
          return;
        }
        stopping = true;
        log('info', 'Stopping ingestion consumer.', { signal });
        void stop()
          .then(() => log('info', 'Ingestion consumer stopped.'))
          .catch((error: unknown) => {
            log('error', 'Ingestion consumer shutdown failed.', {
              ...describeError(error),
            });
            process.exitCode = 1;
          });
      };
      process.once('SIGINT', () => shutdown('SIGINT'));
      process.once('SIGTERM', () => shutdown('SIGTERM'));
    })
    .catch((error: unknown) => {
      log('error', 'Failed to run ingestion consumer.', {
        ...describeError(error),
      });
      process.exitCode = 1;
    });
}
