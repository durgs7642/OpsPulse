import { useCallback, useEffect, useMemo, useState } from 'react';
import type { ReactNode } from 'react';
import {
  Link,
  NavLink,
  Outlet,
  Route,
  Routes,
  useNavigate,
  useParams,
} from 'react-router-dom';
import {
  CartesianGrid,
  ComposedChart,
  Line,
  ResponsiveContainer,
  Scatter,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { api, liveSocketUrl } from './api';
import type {
  Incident,
  IncidentDetail,
  IncidentStatus,
  LiveEvent,
  MetricBucket,
  MetricName,
  ServiceHealth,
  ServiceName,
  Severity,
} from './api';
import { errorMessage, formatTime, titleCase } from './format';

const SERVICES: ServiceName[] = ['order', 'payment', 'auth', 'inventory'];
const SERVICE_LABELS: Record<ServiceName, string> = {
  order: 'Order service',
  payment: 'Payment service',
  auth: 'Auth service',
  inventory: 'Inventory service',
};

function AppLayout() {
  return (
    <div className="app-shell">
      <aside className="sidebar">
        <Link className="brand" to="/">
          <span className="brand-mark">⚡</span>
          <span>OpsPulse</span>
        </Link>
        <div className="workspace-label">Observability</div>
        <nav className="side-nav" aria-label="Main navigation">
          <NavLink
            to="/"
            end
            className={({ isActive }) => `nav-link ${isActive ? 'active' : ''}`}
          >
            <span className="nav-icon">▦</span> Live Dashboard
          </NavLink>
          <NavLink
            to="/incidents"
            className={({ isActive }) => `nav-link ${isActive ? 'active' : ''}`}
          >
            <span className="nav-icon">⚠</span> Incidents
          </NavLink>
        </nav>
        <div className="workspace-label">Developer Tools</div>
        <nav className="side-nav" aria-label="Developer tools">
          <a
            href="http://localhost:8080"
            target="_blank"
            rel="noopener noreferrer"
            className="nav-link"
          >
            <span className="nav-icon">⇄</span> Kafka UI
            <span className="nav-ext-icon">↗</span>
          </a>
        </nav>
        <div className="sidebar-bottom">
          <span className="pulse-dot" /> Local environment
        </div>
      </aside>
      <main className="main-panel">
        <header className="topbar">
          <div className="breadcrumb">
            OpsPulse <span>/</span> Reliability Center
          </div>
          <div className="topbar-right">
            <span className="topbar-dot" /> System Monitor
          </div>
        </header>
        <div className="page-content">
          <Outlet />
        </div>
      </main>
    </div>
  );
}

function PageHeading({
  eyebrow,
  title,
  description,
  action,
}: {
  eyebrow: string;
  title: string;
  description: string;
  action?: ReactNode;
}) {
  return (
    <div className="page-heading">
      <div>
        <div className="eyebrow">{eyebrow}</div>
        <h1>{title}</h1>
        <p>{description}</p>
      </div>
      {action}
    </div>
  );
}

function Loading({ label = 'Loading data…' }: { label?: string }) {
  return (
    <div className="state-card">
      <span className="spinner" />
      {label}
    </div>
  );
}

function ErrorCard({ message, retry }: { message: string; retry: () => void }) {
  return (
    <div className="error-card" role="alert">
      <strong>Could not load this view</strong>
      <span>{message}</span>
      <button className="button button-secondary button-small" onClick={retry}>
        Try again
      </button>
    </div>
  );
}

function SeverityBadge({ severity }: { severity: Severity }) {
  return (
    <span className={`severity-badge severity-${severity}`}>{severity}</span>
  );
}

function StatusBadge({ status }: { status: IncidentStatus }) {
  return (
    <span className={`status-badge status-${status}`}>{titleCase(status)}</span>
  );
}

function mergeLiveMetric(
  rows: MetricBucket[],
  event: Extract<LiveEvent, { type: 'metric' }>['data'],
): MetricBucket[] {
  const bucketTime = new Date(
    Math.floor(Date.parse(event.time) / 60_000) * 60_000,
  ).toISOString();
  const index = rows.findIndex(
    (row) => row.service === event.service && row.bucket === bucketTime,
  );
  const next = [...rows];
  if (index < 0) {
    next.push({
      bucket: bucketTime,
      service: event.service,
      samples: 1,
      cpu: event.cpu,
      memory: event.memory,
      latencyMs: event.latencyMs,
      errorRate: event.errorRate,
      anomalyMetrics: [],
    });
  } else {
    const old = next[index]!;
    const total = old.samples + 1;
    const average = (before: number | null, value: number): number | null =>
      before === null ? null : (before * old.samples + value) / total;
    next[index] = {
      ...old,
      samples: total,
      cpu: average(old.cpu, event.cpu),
      memory: average(old.memory, event.memory),
      latencyMs: average(old.latencyMs, event.latencyMs),
      errorRate: average(old.errorRate, event.errorRate),
    };
  }
  return next
    .filter((row) => Date.parse(row.bucket) >= Date.now() - 6 * 60 * 60_000)
    .sort((left, right) => Date.parse(left.bucket) - Date.parse(right.bucket));
}

function MetricChart({
  title,
  data,
  field,
  color,
  unit,
}: {
  title: string;
  data: MetricBucket[];
  field: 'latencyMs' | 'cpu' | 'errorRate';
  color: string;
  unit: string;
}) {
  const anomalies = useMemo(
    () =>
      data.filter((row) => row.anomalyMetrics.includes(field as MetricName)),
    [data, field],
  );
  const tooltipFormatter = (
    value: number | string | readonly (number | string)[] | undefined,
  ) => [
    `${Number(value ?? 0).toFixed(field === 'errorRate' ? 3 : 1)}${unit}`,
    title,
  ];
  return (
    <div className="chart-card">
      <div className="chart-title">
        {title}
        <span className="chart-period">Last 6 hours</span>
      </div>
      {data.length === 0 ? (
        <div className="chart-empty">Waiting for metric samples</div>
      ) : (
        <div className="chart-frame">
          <ResponsiveContainer width="100%" height="100%">
            <ComposedChart
              data={data}
              margin={{ top: 8, right: 8, left: -24, bottom: 0 }}
            >
              <CartesianGrid stroke="#e8edf4" vertical={false} />
              <XAxis
                dataKey="bucket"
                tickFormatter={(value: string) => formatTime(value)}
                minTickGap={35}
                tickLine={false}
                axisLine={false}
              />
              <YAxis
                tickLine={false}
                axisLine={false}
                width={44}
                tick={{ fontSize: 10 }}
              />
              <Tooltip
                labelFormatter={(value) => formatTime(String(value), true)}
                formatter={tooltipFormatter}
              />
              <Line
                type="monotone"
                dataKey={field}
                stroke={color}
                strokeWidth={2}
                dot={false}
                connectNulls
              />
              <Scatter
                data={anomalies}
                dataKey={field}
                fill="#e05252"
                shape="circle"
              />
            </ComposedChart>
          </ResponsiveContainer>
        </div>
      )}
      <div className="chart-legend">
        <span style={{ background: color }} /> Average{' '}
        <span className="legend-anomaly" /> Anomaly
      </div>
    </div>
  );
}

function LiveDashboard() {
  const [services, setServices] = useState<ServiceHealth[]>([]);
  const [metrics, setMetrics] = useState<MetricBucket[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [connected, setConnected] = useState(false);
  const [liveMessage, setLiveMessage] = useState('');
  const refresh = useCallback(async () => {
    const to = new Date();
    const from = new Date(to.getTime() - 6 * 60 * 60_000);
    try {
      const [serviceRows, metricRows] = await Promise.all([
        api.services(),
        api.metrics(from.toISOString(), to.toISOString()),
      ]);
      setServices(serviceRows);
      setMetrics(metricRows);
      setError('');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void refresh();
    let socket: WebSocket | undefined;
    let reconnectTimer: number | undefined;
    let disposed = false;
    const connect = () => {
      if (disposed) return;
      socket = new WebSocket(liveSocketUrl());
      socket.onopen = () => setConnected(true);
      socket.onmessage = (message) => {
        try {
          const event = JSON.parse(String(message.data)) as LiveEvent;
          if (event.type === 'metric')
            setMetrics((current) => mergeLiveMetric(current, event.data));
          if (event.type === 'incident') {
            setLiveMessage(
              `${event.data.severity} incident: ${event.data.summary ?? event.data.services.join(', ')}`,
            );
            window.setTimeout(() => setLiveMessage(''), 7000);
          }
        } catch {
          // Ignore malformed messages; the server validates events before broadcast.
        }
      };
      socket.onclose = () => {
        setConnected(false);
        if (!disposed) reconnectTimer = window.setTimeout(connect, 3000);
      };
      socket.onerror = () => socket?.close();
    };
    connect();
    return () => {
      disposed = true;
      if (reconnectTimer !== undefined) window.clearTimeout(reconnectTimer);
      socket?.close();
    };
  }, [refresh]);

  useEffect(() => {
    const timer = window.setInterval(
      () => void refresh(),
      connected ? 60_000 : 5_000,
    );
    return () => window.clearInterval(timer);
  }, [connected, refresh]);

  const serviceUp = services.filter(
    (service) => service.status === 'up',
  ).length;
  if (loading) return <Loading label="Connecting to services…" />;
  if (error && services.length === 0)
    return <ErrorCard message={error} retry={() => void refresh()} />;

  return (
    <>
      <PageHeading
        eyebrow="SERVICE HEALTH"
        title="Live dashboard"
        description="A real-time view of latency, CPU, and error rate across your services."
        action={
          <div
            className={`connection-pill ${connected ? 'is-live' : 'is-polling'}`}
          >
            <span />
            {connected ? 'Live connection' : 'Polling fallback'}
          </div>
        }
      />
      {liveMessage && (
        <Link className="live-alert" to="/incidents">
          {liveMessage}
          <span>View incidents →</span>
        </Link>
      )}
      {error && (
        <div className="inline-warning">
          Refresh failed: {error}. Showing the latest available data.
        </div>
      )}
      <div className="summary-grid">
        <div className="summary-card">
          <span className="summary-icon icon-blue">⌂</span>
          <div>
            <span className="summary-label">Services reporting</span>
            <strong>
              {serviceUp}
              <small> / {services.length}</small>
            </strong>
          </div>
        </div>
        <div className="summary-card">
          <span className="summary-icon icon-green">↗</span>
          <div>
            <span className="summary-label">Metric buckets</span>
            <strong>{metrics.length.toLocaleString()}</strong>
          </div>
        </div>
        <div className="summary-card">
          <span className="summary-icon icon-red">●</span>
          <div>
            <span className="summary-label">Anomalous buckets</span>
            <strong>
              {metrics.filter((row) => row.anomalyMetrics.length > 0).length}
            </strong>
          </div>
        </div>
        <div className="summary-card">
          <span className="summary-icon icon-purple">◷</span>
          <div>
            <span className="summary-label">Updated</span>
            <strong className="summary-time">
              {new Date().toLocaleTimeString([], {
                hour: '2-digit',
                minute: '2-digit',
              })}
            </strong>
          </div>
        </div>
      </div>
      <div className="section-heading">
        <div>
          <h2>Service signals</h2>
          <p>Red markers identify buckets containing detected anomalies.</p>
        </div>
        <span className="range-label">6 hour window</span>
      </div>
      <div className="service-grid">
        {SERVICES.map((name) => {
          const health = services.find((service) => service.name === name);
          const points = metrics.filter((row) => row.service === name);
          return (
            <section className="service-card" key={name}>
              <div className="service-card-header">
                <div>
                  <span className={`service-symbol symbol-${name}`}>
                    {name.slice(0, 1).toUpperCase()}
                  </span>
                  <div>
                    <h3>{SERVICE_LABELS[name]}</h3>
                    <p>
                      {health?.dependsOn.length
                        ? `Depends on ${health.dependsOn.join(', ')}`
                        : 'No downstream dependencies'}
                    </p>
                  </div>
                </div>
                <span
                  className={`service-state ${health?.status === 'up' ? 'state-up' : 'state-unknown'}`}
                >
                  <i />
                  {health?.status === 'up' ? 'Healthy' : 'No recent data'}
                </span>
              </div>
              <div className="chart-row">
                <MetricChart
                  title="Latency"
                  data={points}
                  field="latencyMs"
                  color="#4a77e8"
                  unit=" ms"
                />
                <MetricChart
                  title="CPU"
                  data={points}
                  field="cpu"
                  color="#24a68a"
                  unit="%"
                />
                <MetricChart
                  title="Error rate"
                  data={points}
                  field="errorRate"
                  color="#9974df"
                  unit=""
                />
              </div>
            </section>
          );
        })}
      </div>
    </>
  );
}

function IncidentListPage() {
  const [status, setStatus] = useState<IncidentStatus | ''>('');
  const [severity, setSeverity] = useState<Severity | ''>('');
  const [service, setService] = useState<ServiceName | ''>('');
  const [sort, setSort] = useState<'newest' | 'oldest' | 'severity'>('newest');
  const [page, setPage] = useState(1);
  const [rows, setRows] = useState<Incident[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const load = useCallback(async () => {
    setLoading(true);
    try {
      const result = await api.incidents({
        ...(status ? { status } : {}),
        ...(severity ? { severity } : {}),
        ...(service ? { service } : {}),
        page,
        limit: 20,
      });
      const sorted = [...result.data].sort((a, b) => {
        if (sort === 'oldest')
          return Date.parse(a.startTime) - Date.parse(b.startTime);
        if (sort === 'severity') {
          const rank: Record<Severity, number> = {
            critical: 0,
            high: 1,
            medium: 2,
            low: 3,
          };
          return rank[a.severity] - rank[b.severity];
        }
        return Date.parse(b.startTime) - Date.parse(a.startTime);
      });
      setRows(sorted);
      setTotal(result.total);
      setError('');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setLoading(false);
    }
  }, [status, severity, service, page, sort]);
  useEffect(() => {
    void load();
  }, [load]);

  return (
    <>
      <PageHeading
        eyebrow="RELIABILITY"
        title="Incidents"
        description="Review active and resolved service disruptions."
        action={
          <div className="count-chip">
            <strong>{total}</strong> total
          </div>
        }
      />
      <div className="filter-bar">
        <label>
          Status
          <select
            value={status}
            onChange={(event) => {
              setStatus(event.target.value as IncidentStatus | '');
              setPage(1);
            }}
          >
            <option value="">All statuses</option>
            <option value="open">Open</option>
            <option value="acknowledged">Acknowledged</option>
            <option value="resolved">Resolved</option>
            <option value="closed">Closed</option>
          </select>
        </label>
        <label>
          Severity
          <select
            value={severity}
            onChange={(event) => {
              setSeverity(event.target.value as Severity | '');
              setPage(1);
            }}
          >
            <option value="">All severities</option>
            <option value="critical">Critical</option>
            <option value="high">High</option>
            <option value="medium">Medium</option>
            <option value="low">Low</option>
          </select>
        </label>
        <label>
          Service
          <select
            value={service}
            onChange={(event) => {
              setService(event.target.value as ServiceName | '');
              setPage(1);
            }}
          >
            <option value="">All services</option>
            {SERVICES.map((name) => (
              <option key={name} value={name}>
                {name}
              </option>
            ))}
          </select>
        </label>
        <label className="sort-filter">
          Sort
          <select
            value={sort}
            onChange={(event) => setSort(event.target.value as typeof sort)}
          >
            <option value="newest">Newest first</option>
            <option value="oldest">Oldest first</option>
            <option value="severity">Highest severity</option>
          </select>
        </label>
      </div>
      {error && <ErrorCard message={error} retry={() => void load()} />}
      {loading ? (
        <Loading label="Loading incidents…" />
      ) : rows.length === 0 ? (
        <div className="empty-card">
          <span>◇</span>
          <h3>No incidents match these filters</h3>
          <p>Try clearing one or more filters.</p>
        </div>
      ) : (
        <div className="table-card">
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>Incident</th>
                  <th>Service</th>
                  <th>Severity</th>
                  <th>Status</th>
                  <th>Started</th>
                  <th>RCA</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {rows.map((incident) => (
                  <tr key={incident.incidentId}>
                    <td>
                      <Link
                        className="incident-link"
                        to={`/incidents/${incident.incidentId}`}
                      >
                        {incident.summary ?? `${incident.service} incident`}
                      </Link>
                      <small className="incident-id">
                        {incident.incidentId.slice(0, 8)}
                      </small>
                    </td>
                    <td>
                      <span className="service-name">
                        <span
                          className={`mini-service mini-${incident.service}`}
                        />
                        {incident.service}
                      </span>
                    </td>
                    <td>
                      <SeverityBadge severity={incident.severity} />
                    </td>
                    <td>
                      <StatusBadge status={incident.status} />
                    </td>
                    <td className="muted-cell">
                      {formatTime(incident.startTime, true)}
                    </td>
                    <td>
                      <span className={`rca-state rca-${incident.rcaStatus}`}>
                        {titleCase(incident.rcaStatus)}
                      </span>
                    </td>
                    <td>
                      <Link
                        className="row-arrow"
                        aria-label="Open incident"
                        to={`/incidents/${incident.incidentId}`}
                      >
                        →
                      </Link>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="pagination">
            <span>
              Page {page} of {Math.max(1, Math.ceil(total / 20))}
            </span>
            <div>
              <button
                className="button button-secondary button-small"
                disabled={page <= 1}
                onClick={() => setPage((value) => value - 1)}
              >
                Previous
              </button>
              <button
                className="button button-secondary button-small"
                disabled={page * 20 >= total}
                onClick={() => setPage((value) => value + 1)}
              >
                Next
              </button>
            </div>
          </div>
        </div>
      )}
    </>
  );
}

function IncidentDetailPage() {
  const { id = '' } = useParams();
  const navigate = useNavigate();
  const [incident, setIncident] = useState<IncidentDetail | null>(null);
  const [metrics, setMetrics] = useState<MetricBucket[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [actionError, setActionError] = useState('');
  const [showRca, setShowRca] = useState(false);
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    try {
      const detail = await api.incident(id);
      setIncident(detail);
      const start = Date.parse(detail.startTime);
      const end = Math.max(Date.parse(detail.endTime), start + 60_000);
      const metricRows = await api.metrics(
        new Date(start).toISOString(),
        new Date(end).toISOString(),
        detail.service,
      );
      setMetrics(metricRows);
      setError('');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setLoading(false);
    }
  }, [id]);
  useEffect(() => {
    void load();
  }, [load]);
  useEffect(() => {
    if (!incident || !['pending', 'in_progress'].includes(incident.rcaStatus))
      return;
    const timer = window.setInterval(
      () =>
        void api
          .incident(id)
          .then(setIncident)
          .catch(() => undefined),
      5000,
    );
    return () => window.clearInterval(timer);
  }, [id, incident?.rcaStatus]);

  const runAnalysis = async () => {
    setBusy(true);
    setActionError('');
    try {
      await api.analyze(id);
      setShowRca(true);
      await load();
    } catch (cause) {
      setActionError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  };
  const changeStatus = async (status: 'acknowledged' | 'resolved') => {
    if (!incident) return;
    setBusy(true);
    setActionError('');
    try {
      const updated = await api.updateStatus(id, status);
      setIncident({ ...incident, ...updated });
    } catch (cause) {
      setActionError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  };

  if (loading) return <Loading label="Loading incident details…" />;
  if (error || !incident)
    return (
      <ErrorCard
        message={error || 'Incident not found.'}
        retry={() => void load()}
      />
    );

  return (
    <>
      <button className="back-link" onClick={() => navigate('/incidents')}>
        ← All incidents
      </button>
      <PageHeading
        eyebrow="INCIDENT DETAILS"
        title={incident.summary ?? `${incident.service} incident`}
        description={`${incident.incidentId} · ${formatTime(incident.startTime, true)} – ${formatTime(incident.endTime)}`}
        action={<SeverityBadge severity={incident.severity} />}
      />
      {actionError && (
        <div className="inline-warning" role="alert">
          {actionError}
        </div>
      )}
      <div className="detail-toolbar">
        <div>
          <StatusBadge status={incident.status} />
          <span className={`rca-state rca-${incident.rcaStatus}`}>
            RCA {titleCase(incident.rcaStatus)}
          </span>
        </div>
        <label className="status-control">
          Update status
          <select
            disabled={busy}
            value={
              incident.status === 'acknowledged' ||
              incident.status === 'resolved'
                ? incident.status
                : ''
            }
            onChange={(event) => {
              if (event.target.value)
                void changeStatus(
                  event.target.value as 'acknowledged' | 'resolved',
                );
            }}
          >
            <option value="" disabled>
              Choose status
            </option>
            <option value="acknowledged">Acknowledge</option>
            <option value="resolved">Resolve</option>
          </select>
        </label>
      </div>
      <section className="content-card incident-chart-card">
        <div className="section-heading">
          <div>
            <h2>Incident timeline</h2>
            <p>
              Metric averages in the incident window; red markers are anomalies.
            </p>
          </div>
          <span className="service-tag">{incident.service}</span>
        </div>
        {metrics.length === 0 ? (
          <div className="chart-empty large-empty">
            No metric samples were recorded during this incident.
          </div>
        ) : (
          <div className="detail-chart">
            <ResponsiveContainer width="100%" height="100%">
              <ComposedChart
                data={metrics}
                margin={{ top: 15, right: 18, left: 0, bottom: 0 }}
              >
                <CartesianGrid stroke="#e8edf4" vertical={false} />
                <XAxis
                  dataKey="bucket"
                  tickFormatter={(value: string) => formatTime(value)}
                  minTickGap={30}
                  tickLine={false}
                  axisLine={false}
                />
                <YAxis yAxisId="left" tickLine={false} axisLine={false} />
                <YAxis
                  yAxisId="right"
                  orientation="right"
                  tickLine={false}
                  axisLine={false}
                />
                <Tooltip
                  labelFormatter={(value) => formatTime(String(value), true)}
                />
                <Line
                  yAxisId="left"
                  type="monotone"
                  dataKey="cpu"
                  name="CPU %"
                  stroke="#24a68a"
                  dot={false}
                  connectNulls
                />
                <Line
                  yAxisId="right"
                  type="monotone"
                  dataKey="latencyMs"
                  name="Latency ms"
                  stroke="#4a77e8"
                  dot={false}
                  connectNulls
                />
                <Scatter
                  yAxisId="left"
                  data={metrics.filter((row) =>
                    row.anomalyMetrics.includes('cpu'),
                  )}
                  dataKey="cpu"
                  name="CPU anomaly"
                  fill="#e05252"
                />
                <Scatter
                  yAxisId="right"
                  data={metrics.filter((row) =>
                    row.anomalyMetrics.includes('latencyMs'),
                  )}
                  dataKey="latencyMs"
                  name="Latency anomaly"
                  fill="#e05252"
                />
              </ComposedChart>
            </ResponsiveContainer>
          </div>
        )}
      </section>
      <div className="detail-grid">
        <section className="content-card rca-card">
          <div className="section-heading">
            <div>
              <h2>Root cause analysis</h2>
              <p>Evidence-based explanation for this incident.</p>
            </div>
            <span className={`rca-state rca-${incident.rcaStatus}`}>
              {titleCase(incident.rcaStatus)}
            </span>
          </div>
          <button
            className="button button-primary rca-button"
            disabled={
              busy || ['pending', 'in_progress'].includes(incident.rcaStatus)
            }
            onClick={() => {
              if (incident.rcaStatus !== 'done' || !incident.rootCause)
                void runAnalysis();
              else setShowRca((value) => !value);
            }}
          >
            {busy
              ? 'Queueing analysis…'
              : incident.rcaStatus === 'done'
                ? showRca
                  ? 'Hide analysis'
                  : 'Why did this happen?'
                : 'Run RCA analysis'}
          </button>
          {incident.rcaStatus === 'done' && showRca && (
            <div className="rca-result">
              <div className="rca-root-cause">
                <span>ROOT CAUSE</span>
                <p>{incident.rootCause ?? 'No root cause returned.'}</p>
              </div>
              <div className="confidence-row">
                <span>Confidence</span>
                <strong>
                  {incident.confidence === null
                    ? '—'
                    : `${Math.round(incident.confidence * 100)}%`}
                </strong>
                <div className="confidence-track">
                  <i
                    style={{
                      width: `${Math.max(0, Math.min(100, (incident.confidence ?? 0) * 100))}%`,
                    }}
                  />
                </div>
              </div>
              <div className="rca-root-cause">
                <span>AFFECTED SERVICES</span>
                <div className="tag-row">
                  {incident.affectedServices.length ? (
                    incident.affectedServices.map((name) => (
                      <span className="service-tag" key={name}>
                        {name}
                      </span>
                    ))
                  ) : (
                    <span className="muted-cell">Not specified</span>
                  )}
                </div>
              </div>
              <div className="rca-root-cause">
                <span>SUGGESTED FIX</span>
                <p>{incident.suggestedFix ?? 'No fix was suggested.'}</p>
              </div>
            </div>
          )}
          {incident.rcaStatus === 'failed' && (
            <p className="inline-warning">
              The last RCA attempt failed. Queue a new analysis to retry.
            </p>
          )}
          {incident.rcaStatus === 'pending' ||
          incident.rcaStatus === 'in_progress' ? (
            <p className="processing-note">
              Analysis is running. This panel will refresh when it completes.
            </p>
          ) : null}
        </section>
        <section className="content-card">
          <div className="section-heading">
            <div>
              <h2>Service context</h2>
              <p>Impacted services and event window.</p>
            </div>
          </div>
          <div className="context-row">
            <span>Primary service</span>
            <strong>{incident.service}</strong>
          </div>
          <div className="context-row">
            <span>Affected services</span>
            <div className="tag-row">
              {incident.affectedServices.map((name) => (
                <span className="service-tag" key={name}>
                  {name}
                </span>
              ))}
            </div>
          </div>
          <div className="context-row">
            <span>Started</span>
            <strong>{formatTime(incident.startTime, true)}</strong>
          </div>
          <div className="context-row">
            <span>Last signal</span>
            <strong>{formatTime(incident.endTime, true)}</strong>
          </div>
        </section>
      </div>
      <section className="content-card logs-card">
        <div className="section-heading">
          <div>
            <h2>Error logs</h2>
            <p>{incident.logs.length} log entries from this incident window.</p>
          </div>
        </div>
        {incident.logs.length === 0 ? (
          <div className="chart-empty">No logs were recorded.</div>
        ) : (
          <div className="logs-list">
            {incident.logs.map((log, index) => (
              <div className="log-row" key={`${log.time}-${index}`}>
                <time>{formatTime(log.time, true)}</time>
                <span className={`log-level log-${log.level}`}>
                  {log.level}
                </span>
                <span className="log-message">{log.message}</span>
                {log.traceId && <code>{log.traceId}</code>}
              </div>
            ))}
          </div>
        )}
      </section>
    </>
  );
}

function App() {
  return (
    <Routes>
      <Route element={<AppLayout />}>
        <Route index element={<LiveDashboard />} />
        <Route path="incidents" element={<IncidentListPage />} />
        <Route path="incidents/:id" element={<IncidentDetailPage />} />
        <Route
          path="*"
          element={
            <div className="empty-card">
              <h3>Page not found</h3>
              <Link to="/">Return to dashboard</Link>
            </div>
          }
        />
      </Route>
    </Routes>
  );
}

export default App;
