import { createKafkaClient } from '@opspulse/shared';

type KafkaProducer = ReturnType<
  ReturnType<typeof createKafkaClient>['producer']
>;

export interface InvalidKafkaMessage {
  key: Buffer | null;
  value: Buffer | null;
  headers?: Record<string, Buffer | string | (Buffer | string)[] | undefined>;
}

export async function publishInvalidMessage(
  producer: KafkaProducer,
  topic: 'metrics' | 'logs',
  message: InvalidKafkaMessage,
  reason: string,
  failedAt = new Date(),
): Promise<void> {
  await producer.send({
    topic: `${topic}.dlq`,
    messages: [
      {
        key: message.key,
        value: message.value,
        headers: {
          ...(message.headers ?? {}),
          failedAt: failedAt.toISOString(),
          sourceTopic: topic,
          error: reason,
        },
      },
    ],
  });
}
