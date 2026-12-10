ALTER TABLE public.metrics
    ADD COLUMN IF NOT EXISTS inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE public.logs
    ADD COLUMN IF NOT EXISTS inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE TABLE IF NOT EXISTS public.incident_notifications (
    incident_id UUID PRIMARY KEY,
    severity TEXT NOT NULL CHECK (severity IN ('high', 'critical')),
    status TEXT NOT NULL CHECK (status IN ('sending', 'pending', 'sent')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
);
