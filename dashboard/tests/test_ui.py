import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import pandas as pd
import psycopg
from streamlit.testing.v1 import AppTest


class DashboardUITests(unittest.TestCase):
    def test_empty_data_renders_without_exception(self):
        empty = {
            "total_events": 0, "charging_ports": 0, "total_power_kw": 0,
            "latest_event_time": None, "observed_at": datetime.now(timezone.utc),
            "stale_ports": 0, "ports": pd.DataFrame(), "zones": pd.DataFrame(),
            "minutes": pd.DataFrame(), "recent": pd.DataFrame(),
        }
        with patch("dashboard.data.load_snapshot", return_value=empty):
            app = AppTest.from_file("dashboard/app.py").run(timeout=15)
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.metric), 4)
        self.assertEqual(app.metric[0].value, "0")
        self.assertTrue(any("Waiting for the first" in item.value for item in app.info))

    def test_database_unavailable_renders_retry_message(self):
        with patch("dashboard.data.load_snapshot", side_effect=psycopg.OperationalError("isolated test failure")):
            app = AppTest.from_file("dashboard/app.py").run(timeout=15)
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.metric), 4)
        self.assertTrue(all(metric.value == "—" for metric in app.metric))
        self.assertTrue(any("Retrying automatically" in item.value for item in app.warning))
