import { resolve } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import { createKafkaClient, MetricEventSchema } from '@opspulse/shared';
import type { AnomalyEvent, MetricEvent } from '@opspulse/shared';
import {
  parseZScoreConfig,
  RollingZScoreDetector,
  type ZScoreConfig,
} from './zscore.js';

const METRICS_TOPIC = 'metrics';
const ANOMALIES_TOPIC = 'anomalies';
const DEFAULT_GROUP_ID = 'opspulse-zscore';

export interface AnomalyDetectorOptions extends Partial<ZScoreConfig> {
  groupId?: string;
}

function writeLog(
  level: 'info' | 'warn' | 'error',
  message: string,
  context: Record<string, unknown> = {},
): void {
  const output = JSON.stringify({
    timestamp: new Date().toISOString(),
    level,
    service: 'anomaly-detector',
    message,
    ...context,
  });
  (level === 'error' ? process.stderr : process.stdout).write(`${output}\n`);
}

function parseMetricMessage(value: Buffer | null): MetricEvent {
  if (value === null) {
    throw new Error('Kafka metrics message has no value.');
  }

  let payload: unknown;
  try {
    payload = JSON.parse(value.toString('utf8')) as unknown;
  } catch (error) {
    throw new Error('Kafka metrics message is not valid JSON.', {
      cause: error,
    });
  }

  const result = MetricEventSchema.safeParse(payload);
  if (!result.success) {
    const issues = result.error.issues
      .map(
        ({ path, message }) =>
          `${path.map(String).join('.') || '<root>'}: ${message}`,
      )
      .join('; ');
    throw new Error(`Kafka metrics message failed validation: ${issues}`);
  }
  return result.data;
}

export async function startAnomalyDetector(
  options: AnomalyDetectorOptions = {},
): Promise<() => Promise<void>> {
  const defaults = parseZScoreConfig();
  const config: ZScoreConfig = {
    threshold: options.threshold ?? defaults.threshold,
    minSamples: options.minSamples ?? defaults.minSamples,
  };
  const groupId =
    options.groupId?.trim() ||
    process.env.ANOMALY_DETECTOR_GROUP_ID?.trim() ||
    DEFAULT_GROUP_ID;
  const detector = new RollingZScoreDetector(config);
  const kafka = createKafkaClient({ clientId: 'opspulse-zscore' });
  const consumer = kafka.consumer({ groupId, allowAutoTopicCreation: false });
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    writeLog('error', 'Kafka consumer crashed.', {
      error: payload.error.message,
      restart: payload.restart,
    });
  });
  let consumerConnected = false;
  let producerConnected = false;

  try {
    await consumer.connect();
    consumerConnected = true;
    await producer.connect();
    producerConnected = true;
    await consumer.subscribe({ topic: METRICS_TOPIC, fromBeginning: false });
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message }) => {
        if (topic !== METRICS_TOPIC) {
          throw new Error(`Received unsupported Kafka topic "${topic}".`);
        }

        const metricEvent = parseMetricMessage(message.value);
        const anomalies = detector.observe(metricEvent);
        if (anomalies.length > 0) {
          await publishAnomalies(producer, metricEvent.service, anomalies);
          writeLog('warn', 'Detected anomalous telemetry.', {
            service: metricEvent.service,
            anomalyCount: anomalies.length,
            observedAt: metricEvent.time,
          });
        }

        await consumer.commitOffsets([
          {
            topic,
            partition,
            offset: (BigInt(message.offset) + 1n).toString(),
          },
        ]);
      },
    });
  } catch (error) {
    if (consumerConnected) {
      await consumer.disconnect().catch((disconnectError: unknown) => {
        writeLog('error', 'Failed to disconnect Kafka consumer on startup.', {
          error:
            disconnectError instanceof Error
              ? disconnectError.message
              : String(disconnectError),
        });
      });
    }
    if (producerConnected) {
      await producer.disconnect().catch((disconnectError: unknown) => {
        writeLog('error', 'Failed to disconnect Kafka producer on startup.', {
          error:
            disconnectError instanceof Error
              ? disconnectError.message
              : String(disconnectError),
        });
      });
    }
    throw new Error('Failed to start the z-score anomaly detector.', {
      cause: error,
    });
  }

  writeLog('info', 'Z-score anomaly detector started.', {
    topic: METRICS_TOPIC,
    outputTopic: ANOMALIES_TOPIC,
    groupId,
    windowMs: 60_000,
    threshold: config.threshold,
    minSamples: config.minSamples,
    autoCommit: false,
  });

  let stopped = false;
  return async () => {
    if (stopped) {
      return;
    }
    stopped = true;
    try {
      await consumer.stop();
    } finally {
      try {
        await consumer.disconnect();
      } finally {
        await producer.disconnect();
      }
    }
  };
}

async function publishAnomalies(
  producer: ReturnType<ReturnType<typeof createKafkaClient>['producer']>,
  service: string,
  anomalies: readonly AnomalyEvent[],
): Promise<void> {
  await producer.send({
    topic: ANOMALIES_TOPIC,
    messages: anomalies.map((anomaly) => ({
      key: service,
      value: JSON.stringify(anomaly),
    })),
  });
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  void startAnomalyDetector()
    .then((stop) => {
      let stopping = false;
      const shutdown = (signal: string): void => {
        if (stopping) {
          return;
        }
        stopping = true;
        writeLog('info', 'Stopping z-score anomaly detector.', { signal });
        void stop()
          .then(() => writeLog('info', 'Z-score anomaly detector stopped.'))
          .catch((error: unknown) => {
            writeLog('error', 'Anomaly detector shutdown failed.', {
              error: error instanceof Error ? error.message : String(error),
            });
            process.exitCode = 1;
          });
      };
      process.once('SIGINT', () => shutdown('SIGINT'));
      process.once('SIGTERM', () => shutdown('SIGTERM'));
    })
    .catch((error: unknown) => {
      writeLog('error', 'Failed to run z-score anomaly detector.', {
        error: error instanceof Error ? error.message : String(error),
      });
      process.exitCode = 1;
    });
}
