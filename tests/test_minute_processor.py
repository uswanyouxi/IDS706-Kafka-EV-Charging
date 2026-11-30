import json
import os
import random
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from threading import Event
from unittest.mock import MagicMock
from uuid import uuid4

import psycopg

from app.minute_processor import consume_loop, persist_and_commit
from app.producer import make_ports


def event_message(stamp="2026-11-30T10:01:10Z", power=6):
    event = make_ports(random.Random(42), 1000)[0].sample(1001, random.Random(42))
    event.update(event_id=str(uuid4()), event_time=stamp, power_kw=power)
    if power == 0:
        event.update(status="idle", session_id=None)
    message = MagicMock()
    message.key.return_value = event["station_id"].encode()
    message.value.return_value = json.dumps(event).encode()
    message.error.return_value = None
    return message


class MinuteOrderingTests(unittest.TestCase):
    def test_database_commit_precedes_offset_commit(self):
        order = []
        conn, consumer = MagicMock(), MagicMock()
        conn.execute.side_effect = lambda *_: order.append("execute") or MagicMock()
        conn.transaction.return_value.__exit__.side_effect = lambda *_: order.append("db_commit")
        consumer.commit.side_effect = lambda **_: order.append("kafka_commit")
        message = event_message()
        persist_and_commit(conn, consumer, message)
        self.assertEqual(order, ["execute", "execute", "db_commit", "kafka_commit"])
        consumer.commit.assert_called_once_with(message=message, asynchronous=False)

    def test_failed_transaction_commit_prevents_offset_commit(self):
        conn, consumer = MagicMock(), MagicMock()
        conn.transaction.return_value.__exit__.side_effect = RuntimeError("commit failed")
        with self.assertRaises(RuntimeError):
            persist_and_commit(conn, consumer, event_message())
        consumer.commit.assert_not_called()

    def test_failed_write_stops_before_next_poll(self):
        conn, consumer = MagicMock(), MagicMock()
        consumer.poll.return_value = event_message()
        conn.execute.side_effect = RuntimeError("write failed")
        with self.assertRaises(RuntimeError):
            consume_loop(conn, consumer, Event())
        consumer.poll.assert_called_once()
        consumer.commit.assert_not_called()


@unittest.skipUnless(os.getenv("PGHOST"), "Requires a Compose database environment")
class MinuteDatabaseTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg.connect(autocommit=True, connect_timeout=5)
        self.addCleanup(self.conn.close)
        self.conn.execute("CREATE TEMP TABLE station_minute_metrics (LIKE public.station_minute_metrics INCLUDING ALL)")
        self.conn.execute("CREATE TEMP TABLE minute_processed_events (LIKE public.minute_processed_events INCLUDING ALL)")
        self.consumer = MagicMock()

    def snapshot(self):
        row = self.conn.execute("""
            SELECT COALESCE(sum(sample_count), 0)::bigint,
                   COALESCE(sum(charging_sample_count), 0)::bigint,
                   COALESCE(sum(power_sum_kw), 0),
                   (SELECT count(*) FROM minute_processed_events)
            FROM station_minute_metrics
        """).fetchone()
        return dict(zip(("sample_count", "charging_sample_count", "power_sum_kw", "processed_ids"), row))

    def test_isolated_replay_before_and_after(self):
        message = event_message()
        before = self.snapshot()
        persist_and_commit(self.conn, self.consumer, message)
        after_first = self.snapshot()
        persist_and_commit(self.conn, self.consumer, message)
        after_replay = self.snapshot()
        print("ISOLATED REPLAY BEFORE: " + json.dumps(before, default=str), flush=True)
        print("ISOLATED REPLAY AFTER FIRST: " + json.dumps(after_first, default=str), flush=True)
        print("ISOLATED REPLAY AFTER REPLAY: " + json.dumps(after_replay, default=str), flush=True)
        self.assertEqual(before["sample_count"], 0)
        self.assertEqual(after_first["sample_count"], 1)
        self.assertEqual(after_first, after_replay)
        self.assertEqual(self.consumer.commit.call_count, 2)

    def test_average_includes_idle_samples(self):
        for power in (6, 0, 3):
            persist_and_commit(self.conn, self.consumer, event_message(power=power))
        row = self.conn.execute("SELECT sample_count, charging_sample_count, power_sum_kw, avg_sample_power_kw FROM station_minute_metrics").fetchone()
        self.assertEqual(row, (3, 2, Decimal(9), Decimal(3)))

    def test_late_event_updates_its_utc_minute_and_station(self):
        for stamp in ("2026-11-30T10:02:05Z", "2026-11-30T10:01:59.999999Z", "2026-11-30T10:02:00Z"):
            persist_and_commit(self.conn, self.consumer, event_message(stamp=stamp))
        message = event_message(stamp="2026-11-30T10:02:30Z")
        event = json.loads(message.value())
        event["station_id"] = "EV-RES"
        message.key.return_value = b"EV-RES"
        message.value.return_value = json.dumps(event).encode()
        persist_and_commit(self.conn, self.consumer, message)
        rows = self.conn.execute("SELECT station_id, minute_start, sample_count FROM station_minute_metrics ORDER BY station_id, minute_start").fetchall()
        self.assertEqual(rows, [
            ("EV-LIB", datetime(2026, 11, 30, 10, 1, tzinfo=timezone.utc), 1),
            ("EV-LIB", datetime(2026, 11, 30, 10, 2, tzinfo=timezone.utc), 2),
            ("EV-RES", datetime(2026, 11, 30, 10, 2, tzinfo=timezone.utc), 1),
        ])

    def test_metric_failure_rolls_back_processed_id_and_stops_polling(self):
        persist_and_commit(self.conn, self.consumer, event_message())
        self.conn.execute("ALTER TABLE station_minute_metrics ADD CHECK (sample_count < 2)")
        self.consumer.reset_mock()
        self.consumer.poll.return_value = event_message()
        with self.assertRaises(psycopg.errors.CheckViolation):
            consume_loop(self.conn, self.consumer, Event())
        self.assertEqual(self.snapshot()["processed_ids"], 1)
        self.assertEqual(self.snapshot()["sample_count"], 1)
        self.consumer.commit.assert_not_called()
        self.consumer.poll.assert_called_once()

    def test_offset_commit_failure_is_safe_to_replay(self):
        message = event_message()
        self.consumer.commit.side_effect = RuntimeError("Kafka commit failed")
        with self.assertRaises(RuntimeError):
            persist_and_commit(self.conn, self.consumer, message)
        self.assertEqual(self.snapshot()["sample_count"], 1)
        self.consumer.commit.side_effect = None
        persist_and_commit(self.conn, self.consumer, message)
        self.assertEqual(self.snapshot()["sample_count"], 1)
        self.assertEqual(self.snapshot()["processed_ids"], 1)
