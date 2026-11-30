CREATE TABLE IF NOT EXISTS ev_events (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    station_id TEXT NOT NULL,
    zone TEXT NOT NULL,
    port_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('idle', 'charging')),
    power_kw DOUBLE PRECISION NOT NULL,
    rated_power_kw DOUBLE PRECISION NOT NULL CHECK (rated_power_kw > 0),
    session_id UUID,
    is_injected_anomaly BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (power_kw >= 0 AND power_kw <= rated_power_kw),
    CHECK (
        (status = 'idle' AND power_kw = 0 AND session_id IS NULL)
        OR (status = 'charging' AND power_kw > 0 AND session_id IS NOT NULL)
    ),
    CHECK (is_injected_anomaly = FALSE)
);
