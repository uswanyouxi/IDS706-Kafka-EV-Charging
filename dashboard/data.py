"""One consistent, read-only PostgreSQL snapshot per fragment refresh."""
import pandas as pd
import psycopg
from psycopg.rows import dict_row

LATEST_PORT_SQL = """
SELECT station_id, zone, port_id, status, power_kw, event_time,
       event_time BETWEEN CURRENT_TIMESTAMP - (%s * INTERVAL '1 second')
                      AND CURRENT_TIMESTAMP AS is_fresh
FROM (
    SELECT DISTINCT ON (station_id, port_id)
           station_id, zone, port_id, status, power_kw, event_time
    FROM ev_events
    ORDER BY station_id, port_id, event_time DESC, ingested_at DESC, event_id DESC
) latest
ORDER BY station_id, port_id
"""


def read_snapshot(conn, history_minutes=60, stale_seconds=30):
    summary = conn.execute("""
        SELECT count(*) AS total_events, max(event_time) AS latest_event_time,
               CURRENT_TIMESTAMP AS observed_at FROM ev_events
    """).fetchone()
    ports = pd.DataFrame(conn.execute(LATEST_PORT_SQL, (stale_seconds,)).fetchall())
    if ports.empty:
        fresh = pd.DataFrame(columns=["status", "power_kw", "zone"])
        zones = pd.DataFrame(columns=["zone", "power_kw"])
    else:
        ports["display_status"] = ports.apply(
            lambda row: row["status"] if row["is_fresh"] else "stale", axis=1,
        )
        ports["port_label"] = ports["port_id"].map(lambda port: "Port " + port.rsplit("-", 1)[-1])
        fresh = ports.loc[ports["is_fresh"]]
        zone_names = ports[["zone"]].drop_duplicates()
        zones = zone_names.merge(
            fresh.groupby("zone", as_index=False)["power_kw"].sum(), on="zone", how="left",
        ).fillna({"power_kw": 0.0})
    minutes = pd.DataFrame(conn.execute("""
        SELECT station_id, minute_start, sample_count, charging_sample_count,
               avg_sample_power_kw::double precision AS avg_sample_power_kw
        FROM station_minute_metrics
        WHERE minute_start >= CURRENT_TIMESTAMP - (%s * INTERVAL '1 minute')
        ORDER BY minute_start, station_id
    """, (history_minutes,)).fetchall())
    if not minutes.empty:
        minutes["minute_utc"] = pd.to_datetime(minutes["minute_start"], utc=True).dt.strftime("%Y-%m-%d %H:%M UTC")
    recent = pd.DataFrame(conn.execute("""
        SELECT event_id::text, event_time, station_id, zone, port_id, status,
               power_kw, rated_power_kw, session_id::text, is_injected_anomaly
        FROM ev_events ORDER BY event_time DESC, event_id DESC LIMIT 20
    """).fetchall())
    return {
        **summary,
        "charging_ports": int((fresh["status"] == "charging").sum()),
        "total_power_kw": float(fresh["power_kw"].sum()),
        "stale_ports": int((~ports["is_fresh"]).sum()) if not ports.empty else 0,
        "ports": ports, "zones": zones, "minutes": minutes, "recent": recent,
    }


def load_snapshot(history_minutes=60, stale_seconds=30):
    with psycopg.connect(connect_timeout=3, row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        conn.execute("SET LOCAL TIME ZONE 'UTC'")
        conn.execute("SET LOCAL statement_timeout = '3000ms'")
        return read_snapshot(conn, history_minutes, stale_seconds)
