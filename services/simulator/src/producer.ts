import { createKafkaClient } from '@opspulse/shared';
import type { LogEvent, MetricEvent } from '@opspulse/shared';
import type { SimulatorEvent } from './runner.js';

export type SimulatorProducer = ReturnType<
  ReturnType<typeof createKafkaClient>['producer']
>;

export function createSimulatorProducer(): SimulatorProducer {
  return createKafkaClient({ clientId: 'opspulse-simulator' }).producer({
    allowAutoTopicCreation: false,
  });
}

export async function publishSimulatorEvents(
  producer: SimulatorProducer,
  events: readonly SimulatorEvent[],
): Promise<void> {
  const metrics: MetricEvent[] = [];
  const logs: LogEvent[] = [];

  for (const { topic, event } of events) {
    if (topic === 'metrics') {
      metrics.push(event);
    } else {
      logs.push(event);
    }
  }

  if (metrics.length > 0) {
    await producer.send({
      topic: 'metrics',
      messages: metrics.map((event) => ({
        key: event.service,
        value: JSON.stringify(event),
      })),
    });
  }

  if (logs.length > 0) {
    await producer.send({
      topic: 'logs',
      messages: logs.map((event) => ({
        key: event.service,
        value: JSON.stringify(event),
      })),
    });
  }
}
