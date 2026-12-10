import test from 'node:test';
import assert from 'node:assert/strict';
import {
  createSlackPayload,
  isNotifiableIncident,
  notifyIncident,
  parseIncident,
  postSlackWebhook,
} from '../dist/notifier.js';

const event = (severity = 'critical') => ({
  schemaVersion: 1,
  incidentId: 'f9a92ded-2b22-43e5-8021-d9fb89ff74e5',
  occurredAt: '2026-12-10T10:00:00.000Z',
  services: ['order', 'payment'],
  severity,
  anomalyIds: ['67b7288e-ec89-4cc8-8f17-c2b1eaf4b139'],
  summary: 'payment dependency errors increased',
});

function fakePool() {
  const rows = new Map();
  return {
    rows,
    query: async (sql, params = []) => {
      const id = params[0];
      if (sql.includes('INSERT INTO incident_notifications')) {
        const current = rows.get(id);
        if (current?.status === 'sent') return { rows: [], rowCount: 0 };
        rows.set(id, {
          status: 'sending',
          attempts: (current?.attempts ?? 0) + 1,
        });
        return { rows: [{ incident_id: id }], rowCount: 1 };
      }
      if (sql.includes("SET status='sent'")) {
        rows.set(id, { ...rows.get(id), status: 'sent' });
        return { rows: [], rowCount: 1 };
      }
      if (sql.includes("SET status='pending'")) {
        rows.set(id, {
          ...rows.get(id),
          status: 'pending',
          error: params[1],
        });
        return { rows: [], rowCount: 1 };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    },
  };
}

test('validates the incident contract and builds a useful Slack alert', () => {
  const parsed = parseIncident(JSON.stringify(event()));
  assert.equal(isNotifiableIncident(parsed), true);
  assert.equal(isNotifiableIncident(event('low')), false);
  const payload = createSlackPayload(parsed);
  assert.match(payload.text, /CRITICAL incident/);
  assert.equal(payload.blocks.length, 2);
  assert.equal(payload.blocks[1].fields[0].type, 'plain_text');
  assert.throws(() => parseIncident('{bad json'), /not valid JSON/);
  assert.throws(
    () => parseIncident(JSON.stringify({ severity: 'urgent' })),
    /Invalid incident event/,
  );
});

test('posts JSON to the webhook and reports HTTP failures', async () => {
  let request;
  await postSlackWebhook(
    'https://hooks.slack.invalid/example',
    createSlackPayload(event()),
    async (url, init) => {
      request = { url, init };
      return new globalThis.Response('', { status: 200 });
    },
  );
  assert.equal(request.url, 'https://hooks.slack.invalid/example');
  assert.equal(JSON.parse(request.init.body).blocks.length, 2);
  await assert.rejects(
    postSlackWebhook(
      'https://hooks.slack.invalid/example',
      createSlackPayload(event()),
      async () => new globalThis.Response('', { status: 500 }),
    ),
    /HTTP 500/,
  );
});

test('only high and critical incidents are sent, with persistent deduplication', async () => {
  const pool = fakePool();
  let sends = 0;
  const options = {
    webhookUrl: 'https://hooks.slack.invalid/example',
    fetchImpl: async () => {
      sends += 1;
      return new globalThis.Response('', { status: 200 });
    },
  };
  assert.deepEqual(await notifyIncident(pool, event('medium'), options), {
    eligible: false,
    sent: false,
    duplicate: false,
  });
  assert.equal((await notifyIncident(pool, event(), options)).sent, true);
  assert.deepEqual(await notifyIncident(pool, event(), options), {
    eligible: true,
    sent: false,
    duplicate: true,
  });
  assert.equal(sends, 1);
});

test('failed webhook attempts remain retryable and record the failure', async () => {
  const pool = fakePool();
  const options = {
    webhookUrl: 'https://hooks.slack.invalid/example',
    fetchImpl: async () => new globalThis.Response('', { status: 503 }),
  };
  await assert.rejects(notifyIncident(pool, event(), options), /HTTP 503/);
  const record = pool.rows.get(event().incidentId);
  assert.equal(record.status, 'pending');
  assert.equal(record.attempts, 1);
  assert.match(record.error, /HTTP 503/);
});
