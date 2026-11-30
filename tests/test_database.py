"""Integration checks use only a session-local temporary ev_events table."""
import json
import os
import random
import unittest
from unittest.mock import MagicMock

import psycopg

from app.producer import make_ports
from app.raw_writer import persist_and_commit


@unittest.skipUnless(os.getenv("PGHOST"), "Requires the raw-writer Compose environment")
class DatabaseTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg.connect(autocommit=True, connect_timeout=5)
        self.addCleanup(self.conn.close)
        self.conn.execute("CREATE TEMP TABLE ev_events (LIKE public.ev_events INCLUDING ALL)")
        event = make_ports(random.Random(42), 1000)[0].sample(1001, random.Random(42))
        self.message = MagicMock()
        self.message.value.return_value = json.dumps(event).encode()
        self.message.key.return_value = event["station_id"].encode()
        self.consumer = MagicMock()

    def test_replayed_event_stores_one_row(self):
        persist_and_commit(self.conn, self.consumer, self.message)
        persist_and_commit(self.conn, self.consumer, self.message)
        self.assertEqual(self.conn.execute("SELECT count(*) FROM ev_events").fetchone()[0], 1)
        self.assertEqual(self.consumer.commit.call_count, 2)

    def test_database_constraint_failure_rolls_back_without_kafka_commit(self):
        self.conn.execute("ALTER TABLE ev_events ADD CHECK (station_id <> 'EV-LIB')")
        with self.assertRaises(psycopg.errors.CheckViolation):
            persist_and_commit(self.conn, self.consumer, self.message)
        self.consumer.commit.assert_not_called()
        self.assertEqual(self.conn.execute("SELECT count(*) FROM ev_events").fetchone()[0], 0)
