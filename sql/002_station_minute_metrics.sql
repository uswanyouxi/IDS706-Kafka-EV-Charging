-- Repeatable on the existing volume and on fresh setups. Applied by app.migrate
-- under a transaction-scoped advisory lock before minute consumption starts.
CREATE TABLE IF NOT EXISTS station_minute_metrics (
    station_id TEXT NOT NULL,
    minute_start TIMESTAMPTZ NOT NULL,
    sample_count BIGINT NOT NULL CHECK (sample_count > 0),
    charging_sample_count BIGINT NOT NULL,
    power_sum_kw NUMERIC NOT NULL CHECK (power_sum_kw >= 0),
    avg_sample_power_kw NUMERIC GENERATED ALWAYS AS
        (power_sum_kw / sample_count) STORED,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (station_id, minute_start),
    CHECK (charging_sample_count >= 0 AND charging_sample_count <= sample_count),
    CHECK (
        minute_start AT TIME ZONE 'UTC' =
        date_trunc('minute', minute_start AT TIME ZONE 'UTC')
    )
);

-- Independent of ev_events: the two consumer groups may process in either order.
CREATE TABLE IF NOT EXISTS minute_processed_events (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
