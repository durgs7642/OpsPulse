import { resolve } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import { createDbPool, createKafkaClient } from '@opspulse/shared';
import { notifyIncident, parseIncident } from './notifier.js';

const INCIDENTS_TOPIC = 'incidents';

export async function startAlertNotifier(): Promise<() => Promise<void>> {
  const webhookUrl = process.env.SLACK_WEBHOOK_URL?.trim();
  if (!webhookUrl) throw new Error('SLACK_WEBHOOK_URL must be configured.');
  const timeoutMs = Number(process.env.SLACK_TIMEOUT_MS ?? 5_000);
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1)
    throw new Error('SLACK_TIMEOUT_MS must be a positive integer.');

  const pool = createDbPool();
  await pool.query(`
    CREATE TABLE IF NOT EXISTS incident_notifications (
      incident_id UUID PRIMARY KEY,
      severity TEXT NOT NULL CHECK (severity IN ('high', 'critical')),
      status TEXT NOT NULL CHECK (status IN ('sending', 'pending', 'sent')),
      attempts INTEGER NOT NULL DEFAULT 0,
      last_error TEXT,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      sent_at TIMESTAMPTZ
    )
  `);
  const kafka = createKafkaClient({ clientId: 'opspulse-alert-notifier' });
  const consumer = kafka.consumer({
    groupId: process.env.ALERT_GROUP_ID?.trim() || 'opspulse-alert-notifier',
    allowAutoTopicCreation: false,
  });

  try {
    await consumer.connect();
    await consumer.subscribe({ topic: INCIDENTS_TOPIC, fromBeginning: false });
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message }) => {
        if (topic !== INCIDENTS_TOPIC) return;
        const incident = parseIncident(message.value ?? '');
        const result = await notifyIncident(pool, incident, {
          webhookUrl,
          timeoutMs,
        });
        if (result.sent)
          process.stdout.write(
            `${JSON.stringify({ component: 'alert-notifier', event: 'sent', incidentId: incident.incidentId, severity: incident.severity })}\n`,
          );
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
    await consumer.disconnect().catch(() => undefined);
    await pool.end();
    throw error;
  }

  let stopped = false;
  return async () => {
    if (stopped) return;
    stopped = true;
    try {
      await consumer.stop();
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
  void startAlertNotifier()
    .then((stop) => {
      const shutdown = (): void => {
        void stop().catch((error: unknown) => {
          process.stderr.write(
            `alert notifier shutdown failed: ${String(error)}\n`,
          );
          process.exitCode = 1;
        });
      };
      process.once('SIGINT', shutdown);
      process.once('SIGTERM', shutdown);
    })
    .catch((error: unknown) => {
      process.stderr.write(`alert notifier failed: ${String(error)}\n`);
      process.exitCode = 1;
    });
}
