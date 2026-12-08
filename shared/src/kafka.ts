import process from 'node:process';
import { Kafka } from 'kafkajs';

export interface KafkaClientConfig {
  clientId: string;
  brokers?: readonly string[];
}

const resolveBrokers = (brokers?: readonly string[]): string[] => {
  const configuredBrokers = brokers ?? process.env.KAFKA_BROKERS?.split(',');

  if (!configuredBrokers?.length) {
    throw new Error(
      'KAFKA_BROKERS must contain at least one Kafka broker address.',
    );
  }

  const normalizedBrokers = configuredBrokers.map((broker) => broker.trim());

  if (normalizedBrokers.some((broker) => broker.length === 0)) {
    throw new Error('KAFKA_BROKERS must not contain empty broker addresses.');
  }

  return normalizedBrokers;
};

export const createKafkaClient = ({
  clientId,
  brokers,
}: KafkaClientConfig): Kafka => {
  if (!clientId.trim()) {
    throw new Error('A non-empty Kafka clientId is required.');
  }

  return new Kafka({
    clientId,
    brokers: resolveBrokers(brokers),
  });
};
