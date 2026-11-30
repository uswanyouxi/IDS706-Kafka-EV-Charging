"""Repeatable Phase 2A migration, also run on every minute-processor startup."""
from pathlib import Path

import psycopg

MIGRATION = Path(__file__).resolve().parents[1] / "sql" / "002_station_minute_metrics.sql"


def apply_migrations(conn):
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (706202,))
        conn.execute(MIGRATION.read_text(encoding="utf-8"))


def main():
    with psycopg.connect(autocommit=True, connect_timeout=10) as conn:
        apply_migrations(conn)
    print("PASS: repeatable Phase 2A migration applied", flush=True)


if __name__ == "__main__":
    main()
