export type ServiceName = 'auth' | 'payment' | 'order' | 'inventory';
export type Severity = 'low' | 'medium' | 'high' | 'critical';
export type IncidentStatus = 'open' | 'acknowledged' | 'resolved' | 'closed';
export type RcaStatus = 'pending' | 'in_progress' | 'done' | 'failed';
export type MetricName = 'cpu' | 'memory' | 'latencyMs' | 'errorRate';

export interface ServiceHealth {
  name: ServiceName;
  status: 'up' | 'unknown';
  lastSeen: string | null;
  dependsOn: ServiceName[];
}

export interface MetricBucket {
  bucket: string;
  service: ServiceName;
  samples: number;
  cpu: number | null;
  memory: number | null;
  latencyMs: number | null;
  errorRate: number | null;
  anomalyMetrics: MetricName[];
}

export interface Incident {
  incidentId: string;
  service: ServiceName;
  startTime: string;
  endTime: string;
  severity: Severity;
  status: IncidentStatus;
  affectedServices: ServiceName[];
  rcaStatus: RcaStatus;
  summary: string | null;
  rootCause: string | null;
  confidence: number | null;
}

export interface IncidentDetail extends Incident {
  context: unknown;
  suggestedFix: string | null;
  logs: Array<{
    time: string;
    level: 'debug' | 'info' | 'warn' | 'error';
    message: string;
    traceId: string | null;
  }>;
}

export interface IncidentPage {
  data: Incident[];
  page: number;
  limit: number;
  total: number;
}

export type LiveEvent =
  | {
      type: 'metric';
      data: {
        eventId: string;
        time: string;
        service: ServiceName;
        cpu: number;
        memory: number;
        latencyMs: number;
        errorRate: number;
      };
    }
  | {
      type: 'incident';
      data: {
        incidentId: string;
        severity: Severity;
        services: ServiceName[];
        summary?: string;
      };
    }
  | { type: 'connected'; at: string };

const API_BASE = import.meta.env.VITE_API_BASE_URL || '/api';

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: { 'content-type': 'application/json', ...init?.headers },
  });
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as {
      message?: string;
    } | null;
    throw new Error(body?.message ?? `Request failed (${response.status})`);
  }
  return (await response.json()) as T;
}

export const api = {
  services: () => request<ServiceHealth[]>('/services'),
  metrics: (from: string, to: string, service?: ServiceName) => {
    const query = new URLSearchParams({ from, to });
    if (service) query.set('service', service);
    return request<MetricBucket[]>(`/metrics?${query}`);
  },
  incidents: (filters: {
    status?: IncidentStatus;
    severity?: Severity;
    service?: ServiceName;
    page?: number;
    limit?: number;
  }) => {
    const query = new URLSearchParams();
    for (const [key, value] of Object.entries(filters))
      if (value !== undefined) query.set(key, String(value));
    return request<IncidentPage>(`/incidents?${query}`);
  },
  incident: (id: string) => request<IncidentDetail>(`/incidents/${id}`),
  analyze: (id: string) =>
    request<{ incidentId: string; rcaStatus: 'pending'; message: string }>(
      `/incidents/${id}/analyze`,
      { method: 'POST' },
    ),
  updateStatus: (id: string, status: 'acknowledged' | 'resolved') =>
    request<Incident>(`/incidents/${id}`, {
      method: 'PATCH',
      body: JSON.stringify({ status }),
    }),
};

export function liveSocketUrl(): string {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${protocol}//${window.location.host}/ws/live`;
}
