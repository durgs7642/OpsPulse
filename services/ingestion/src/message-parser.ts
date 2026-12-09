import {
  LogEventSchema,
  MetricEventSchema,
  type LogEvent,
  type MetricEvent,
} from '@opspulse/shared';

export type IngestionEvent =
  { topic: 'metrics'; event: MetricEvent } | { topic: 'logs'; event: LogEvent };

export class InvalidKafkaMessageError extends Error {
  constructor(
    readonly topic: string,
    readonly reason: string,
    cause?: unknown,
  ) {
    super(
      `Invalid Kafka message on topic "${topic}": ${reason}`,
      cause === undefined ? undefined : { cause },
    );
    this.name = 'InvalidKafkaMessageError';
  }
}

function decodeValue(topic: string, value: Buffer | string | null): unknown {
  if (value === null) {
    throw new InvalidKafkaMessageError(topic, 'message value is missing');
  }

  const text = typeof value === 'string' ? value : value.toString('utf8');
  try {
    return JSON.parse(text) as unknown;
  } catch (error) {
    throw new InvalidKafkaMessageError(
      topic,
      'message is not valid JSON',
      error,
    );
  }
}

function formatIssues(
  issues: ReadonlyArray<{ path: PropertyKey[]; message: string }>,
): string {
  return issues
    .map(
      ({ path, message }) =>
        `${path.map(String).join('.') || '<root>'}: ${message}`,
    )
    .join('; ');
}

export function parseKafkaMessage(
  topic: string,
  value: Buffer | string | null,
): IngestionEvent {
  const payload = decodeValue(topic, value);

  if (topic === 'metrics') {
    const result = MetricEventSchema.safeParse(payload);
    if (!result.success) {
      throw new InvalidKafkaMessageError(
        topic,
        formatIssues(result.error.issues),
      );
    }
    return { topic, event: result.data };
  }

  if (topic === 'logs') {
    const result = LogEventSchema.safeParse(payload);
    if (!result.success) {
      throw new InvalidKafkaMessageError(
        topic,
        formatIssues(result.error.issues),
      );
    }
    return { topic, event: result.data };
  }

  throw new InvalidKafkaMessageError(topic, 'topic is not supported');
}
