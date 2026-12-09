import type { createKafkaClient } from '@opspulse/shared';

type KafkaConsumer = ReturnType<
  ReturnType<typeof createKafkaClient>['consumer']
>;

export interface PendingOffset {
  topic: string;
  partition: number;
  offset: string;
  persisted: boolean;
}

export class OffsetTracker {
  private readonly pending = new Map<string, PendingOffset[]>();
  private readonly commitTails = new Map<string, Promise<void>>();

  constructor(
    private readonly consumer: Pick<KafkaConsumer, 'commitOffsets'>,
  ) {}

  register(topic: string, partition: number, offset: string): PendingOffset {
    const key = this.partitionKey(topic, partition);
    const queue = this.pending.get(key) ?? [];
    const existing = queue.find((item) => item.offset === offset);
    if (existing) {
      return existing;
    }

    const pendingOffset = { topic, partition, offset, persisted: false };
    queue.push(pendingOffset);
    this.pending.set(key, queue);
    return pendingOffset;
  }

  async markPersisted(offset: PendingOffset): Promise<void> {
    await this.markManyPersisted([offset]);
  }

  async markManyPersisted(offsets: readonly PendingOffset[]): Promise<void> {
    const keys = new Set<string>();
    for (const offset of offsets) {
      offset.persisted = true;
      keys.add(this.partitionKey(offset.topic, offset.partition));
    }
    await Promise.all([...keys].map((key) => this.scheduleCommit(key)));
  }

  private async scheduleCommit(key: string): Promise<void> {
    const previous = this.commitTails.get(key) ?? Promise.resolve();
    const operation = previous
      .catch(() => undefined)
      .then(() => this.commitContiguous(key));
    this.commitTails.set(key, operation);

    try {
      await operation;
    } catch (error) {
      throw new Error('Failed to commit persisted Kafka offsets.', {
        cause: error,
      });
    } finally {
      if (this.commitTails.get(key) === operation) {
        this.commitTails.delete(key);
      }
    }
  }

  private async commitContiguous(key: string): Promise<void> {
    const queue = this.pending.get(key);
    if (!queue?.length) {
      return;
    }

    const firstUnpersisted = queue.findIndex((offset) => !offset.persisted);
    const readyCount =
      firstUnpersisted === -1 ? queue.length : firstUnpersisted;
    if (readyCount === 0) {
      return;
    }

    const lastReady = queue[readyCount - 1];
    if (!lastReady) {
      return;
    }

    await this.consumer.commitOffsets([
      {
        topic: lastReady.topic,
        partition: lastReady.partition,
        offset: (BigInt(lastReady.offset) + 1n).toString(),
      },
    ]);
    queue.splice(0, readyCount);
    if (queue.length === 0) {
      this.pending.delete(key);
    }
  }

  private partitionKey(topic: string, partition: number): string {
    return `${topic}:${partition}`;
  }
}
