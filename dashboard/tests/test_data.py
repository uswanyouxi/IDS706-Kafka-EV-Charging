import os
import unittest
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row

from dashboard.data import read_snapshot


@unittest.skipUnless(os.getenv("PGHOST"), "Requires the dashboard Compose database environment")
class DashboardDataTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg.connect(autocommit=True, row_factory=dict_row, connect_timeout=5)
        self.addCleanup(self.conn.close)
        self.conn.execute("CREATE TEMP TABLE ev_events (LIKE public.ev_events INCLUDING ALL)")
        self.conn.execute("CREATE TEMP TABLE station_minute_metrics (LIKE public.station_minute_metrics INCLUDING ALL)")

    def insert_event(self, station, zone, port, seconds_ago, power):
        self.conn.execute("""
            INSERT INTO ev_events (event_id, event_time, station_id, zone, port_id,
                status, power_kw, rated_power_kw, session_id, is_injected_anomaly)
            VALUES (%s, CURRENT_TIMESTAMP - (%s * INTERVAL '1 second'),
                %s, %s, %s, %s, %s, 22, %s, FALSE)
        """, (uuid4(), seconds_ago, station, zone, port,
              "charging" if power else "idle", power, uuid4() if power else None))

    def test_latest_per_port_and_stale_readings_are_excluded(self):
        self.insert_event("EV-LIB", "Library", "EV-LIB-1", 20, 7)
        self.insert_event("EV-LIB", "Library", "EV-LIB-1", 1, 0)
        self.insert_event("EV-RES", "Residence", "EV-RES-1", 90, 5)
        self.insert_event("EV-SCI", "Science", "EV-SCI-1", 2, 4)
        data = read_snapshot(self.conn)
        self.assertEqual(data["total_events"], 4)
        self.assertEqual(data["charging_ports"], 1)
        self.assertEqual(data["total_power_kw"], 4)
        self.assertEqual(data["stale_ports"], 1)
        self.assertEqual(len(data["ports"]), 3)
        self.assertEqual(dict(zip(data["zones"]["zone"], data["zones"]["power_kw"])), {"Library": 0, "Residence": 0, "Science": 4})

    def test_minute_chart_reads_persisted_metrics(self):
        self.conn.execute("""
            INSERT INTO station_minute_metrics
              (station_id, minute_start, sample_count, charging_sample_count, power_sum_kw)
            VALUES ('EV-LIB', date_trunc('minute', CURRENT_TIMESTAMP), 123, 60, 246)
        """)
        data = read_snapshot(self.conn)
        self.assertEqual(len(data["minutes"]), 1)
        self.assertEqual(data["minutes"].iloc[0]["sample_count"], 123)
        self.assertEqual(data["minutes"].iloc[0]["avg_sample_power_kw"], 2)

    def test_empty_database_has_zero_current_kpis(self):
        data = read_snapshot(self.conn)
        self.assertEqual(data["total_events"], 0)
        self.assertEqual(data["charging_ports"], 0)
        self.assertEqual(data["total_power_kw"], 0)
        self.assertIsNone(data["latest_event_time"])
        self.assertTrue(data["ports"].empty)
        self.assertTrue(data["minutes"].empty)
        self.assertTrue(data["recent"].empty)
