CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS public.metrics (
    time TIMESTAMPTZ NOT NULL,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    event_id UUID NOT NULL,
    service TEXT NOT NULL CHECK (service IN ('auth', 'payment', 'order', 'inventory')),
    cpu DOUBLE PRECISION NOT NULL CHECK (cpu BETWEEN 0 AND 100),
    memory DOUBLE PRECISION NOT NULL CHECK (memory BETWEEN 0 AND 100),
    latency_ms DOUBLE PRECISION NOT NULL CHECK (latency_ms >= 0),
    error_rate DOUBLE PRECISION NOT NULL CHECK (error_rate BETWEEN 0 AND 1),
    PRIMARY KEY (time, event_id)
);

SELECT create_hypertable(
    'public.metrics',
    by_range('time'),
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS metrics_service_time_idx
    ON public.metrics (service, time DESC);

CREATE TABLE IF NOT EXISTS public.logs (
    time TIMESTAMPTZ NOT NULL,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    event_id UUID NOT NULL,
    service TEXT NOT NULL CHECK (service IN ('auth', 'payment', 'order', 'inventory')),
    level TEXT NOT NULL CHECK (level IN ('debug', 'info', 'warn', 'error')),
    message TEXT NOT NULL CHECK (length(message) > 0),
    trace_id TEXT,
    PRIMARY KEY (time, event_id)
);

SELECT create_hypertable(
    'public.logs',
    by_range('time'),
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS logs_service_time_idx
    ON public.logs (service, time DESC);

CREATE INDEX IF NOT EXISTS logs_trace_id_time_idx
    ON public.logs (trace_id, time DESC)
    WHERE trace_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS public.anomalies (
    anomaly_id UUID PRIMARY KEY,
    detected_at TIMESTAMPTZ NOT NULL,
    service TEXT NOT NULL CHECK (service IN ('auth', 'payment', 'order', 'inventory')),
    metric TEXT NOT NULL CHECK (metric IN ('cpu', 'memory', 'latencyMs', 'errorRate')),
    observed_at TIMESTAMPTZ NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    method TEXT NOT NULL CHECK (method IN ('z-score', 'isolation-forest', 'ensemble'))
);

CREATE INDEX IF NOT EXISTS anomalies_service_detected_at_idx
    ON public.anomalies (service, detected_at DESC);

CREATE INDEX IF NOT EXISTS anomalies_observed_at_idx
    ON public.anomalies (observed_at DESC);

CREATE TABLE IF NOT EXISTS public.incidents (
    incident_id UUID PRIMARY KEY,
    service TEXT NOT NULL CHECK (service IN ('auth', 'payment', 'order', 'inventory')),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'acknowledged', 'resolved', 'closed')),
    context JSONB NOT NULL DEFAULT '{}'::JSONB,
    root_cause TEXT,
    confidence DOUBLE PRECISION CHECK (confidence BETWEEN 0 AND 1),
    affected_services TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    suggested_fix TEXT,
    rca_status TEXT NOT NULL DEFAULT 'pending' CHECK (rca_status IN ('pending', 'in_progress', 'done', 'failed')),
    CHECK (end_time >= start_time)
);

CREATE INDEX IF NOT EXISTS incidents_service_start_time_idx
    ON public.incidents (service, start_time DESC);

CREATE INDEX IF NOT EXISTS incidents_status_severity_start_time_idx
    ON public.incidents (status, severity, start_time DESC);

CREATE INDEX IF NOT EXISTS incidents_context_gin_idx
    ON public.incidents USING GIN (context);

CREATE TABLE IF NOT EXISTS public.ground_truth (
    ground_truth_id UUID PRIMARY KEY,
    service TEXT NOT NULL CHECK (service IN ('auth', 'payment', 'order', 'inventory')),
    fault_type TEXT NOT NULL CHECK (length(fault_type) > 0),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    CHECK (end_time >= start_time)
);

CREATE INDEX IF NOT EXISTS ground_truth_service_start_time_idx
    ON public.ground_truth (service, start_time DESC);

CREATE TABLE IF NOT EXISTS public.incident_notifications (
    incident_id UUID PRIMARY KEY,
    severity TEXT NOT NULL CHECK (severity IN ('high', 'critical')),
    status TEXT NOT NULL CHECK (status IN ('sending', 'pending', 'sent')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
);
