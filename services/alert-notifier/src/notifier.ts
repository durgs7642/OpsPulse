import { IncidentSchema } from '@opspulse/shared';
import type { Incident } from '@opspulse/shared';
import type { Pool } from 'pg';

export interface SlackPayload {
  text: string;
  blocks: Array<Record<string, unknown>>;
}

export type WebhookFetch = (
  input: string | URL | Request,
  init?: RequestInit,
) => Promise<Response>;

export interface NotificationResult {
  eligible: boolean;
  sent: boolean;
  duplicate: boolean;
}

export function parseIncident(value: Buffer | string): Incident {
  const raw = typeof value === 'string' ? value : value.toString('utf8');
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw) as unknown;
  } catch (error) {
    throw new Error('Incident message is not valid JSON.', { cause: error });
  }
  const result = IncidentSchema.safeParse(parsed);
  if (!result.success)
    throw new Error(`Invalid incident event: ${result.error.message}`);
  return result.data;
}

export function isNotifiableIncident(incident: Incident): boolean {
  return incident.severity === 'high' || incident.severity === 'critical';
}

function slackText(incident: Incident): string {
  const services = incident.services.join(', ');
  const summary = incident.summary ?? `${services} incident`;
  return `OpsPulse ${incident.severity.toUpperCase()} incident: ${summary} (${incident.incidentId})`;
}

export function createSlackPayload(incident: Incident): SlackPayload {
  const summary = incident.summary ?? 'No incident summary was provided.';
  return {
    text: slackText(incident),
    blocks: [
      {
        type: 'header',
        text: {
          type: 'plain_text',
          text: `${incident.severity.toUpperCase()} incident`,
        },
      },
      {
        type: 'section',
        fields: [
          {
            type: 'plain_text',
            text: `Services: ${incident.services.join(', ')}`,
          },
          { type: 'plain_text', text: `Summary: ${summary}` },
          { type: 'plain_text', text: `Incident ID: ${incident.incidentId}` },
          { type: 'plain_text', text: `Occurred: ${incident.occurredAt}` },
        ],
      },
    ],
  };
}

export async function postSlackWebhook(
  url: string,
  payload: SlackPayload,
  fetchImpl: WebhookFetch = fetch,
  timeoutMs = 5_000,
): Promise<void> {
  const response = await fetchImpl(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!response.ok)
    throw new Error(`Slack webhook returned HTTP ${response.status}.`);
}

export async function notifyIncident(
  pool: Pick<Pool, 'query'>,
  incident: Incident,
  options: {
    webhookUrl: string;
    fetchImpl?: WebhookFetch;
    timeoutMs?: number;
  },
): Promise<NotificationResult> {
  if (!isNotifiableIncident(incident))
    return { eligible: false, sent: false, duplicate: false };
  const claimed = await pool.query<{ incident_id: string }>(
    `INSERT INTO incident_notifications (incident_id, severity, status, attempts)
     VALUES ($1, $2, 'sending', 1)
     ON CONFLICT (incident_id) DO UPDATE SET
       severity = EXCLUDED.severity,
       status = 'sending',
       attempts = incident_notifications.attempts + 1,
       last_error = NULL
     WHERE incident_notifications.status <> 'sent'
     RETURNING incident_id`,
    [incident.incidentId, incident.severity],
  );
  if (!claimed.rowCount)
    return { eligible: true, sent: false, duplicate: true };

  try {
    await postSlackWebhook(
      options.webhookUrl,
      createSlackPayload(incident),
      options.fetchImpl,
      options.timeoutMs,
    );
    await pool.query(
      `UPDATE incident_notifications SET status='sent', sent_at=NOW(), last_error=NULL
       WHERE incident_id=$1`,
      [incident.incidentId],
    );
    return { eligible: true, sent: true, duplicate: false };
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    await pool.query(
      `UPDATE incident_notifications SET status='pending', last_error=$2
       WHERE incident_id=$1`,
      [incident.incidentId, message.slice(0, 1000)],
    );
    throw error;
  }
}
