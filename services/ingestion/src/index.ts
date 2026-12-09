import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import process from 'node:process';
import { createDbPool, createKafkaClient } from '@opspulse/shared';
import { TelemetryBatchWriter } from './batch-writer.js';
import { parseKafkaMessage } from './message-parser.js';

const INGESTION_TOPICS = ['metrics', 'logs'] as const;
const DEFAULT_GROUP_ID = 'opspulse-ingestion';

function log(
  level: 'info' | 'error',
  message: string,
  fields: object = {},
): void {
  process.stdout.write(
    `${JSON.stringify({
      timestamp: new Date().toISOString(),
      level,
      service: 'ingestion',
      message,
      ...fields,
    })}\n`,
  );
}

function describeError(error: unknown): Record<string, unknown> {
  if (error instanceof Error) {
    return {
      error: error.message,
      errorName: error.name,
    };
  }
  return { error: String(error) };
}

export async function startIngestion(): Promise<() => Promise<void>> {
  const kafka = createKafkaClient({ clientId: 'opspulse-ingestion' });
  const consumer = kafka.consumer({
    groupId: process.env.INGESTION_GROUP_ID?.trim() || DEFAULT_GROUP_ID,
    allowAutoTopicCreation: false,
  });
  const pool = createDbPool();
  const batchWriter = new TelemetryBatchWriter(pool, {
    onBatch: (result) => log('info', 'Inserted telemetry batch.', result),
    onError: (error) =>
      log('error', 'Telemetry batch flush failed; events remain buffered.', {
        ...describeError(error),
      }),
  });

  try {
    await consumer.connect();
    await consumer.subscribe({
      topics: [...INGESTION_TOPICS],
      fromBeginning: true,
    });
    batchWriter.start();
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message }) => {
        try {
          await batchWriter.add(parseKafkaMessage(topic, message.value));
        } catch (error) {
          log('error', 'Failed to process Kafka message.', {
            ...describeError(error),
            topic,
            partition,
            offset: message.offset,
          });
          throw error;
        }
      },
    });
  } catch (error) {
    batchWriter.stopTimer();
    try {
      await consumer.disconnect();
    } catch (closeError) {
      log('error', 'Failed to disconnect Kafka during startup cleanup.', {
        ...describeError(closeError),
      });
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
  });

  let stopped = false;
  return async () => {
    if (stopped) {
      return;
    }
    stopped = true;
    batchWriter.stopTimer();
    try {
      await consumer.stop();
      const results = await batchWriter.flush();
      for (const result of results) {
        log('info', 'Inserted telemetry batch.', result);
      }
    } finally {
      try {
        await consumer.disconnect();
      } finally {
        await pool.end();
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
