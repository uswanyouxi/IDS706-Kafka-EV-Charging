import json
import random
import unittest
from threading import Event
from unittest.mock import MagicMock, patch

from app.common import decode_event
from app.producer import make_ports
from app.raw_writer import consume_loop, persist_and_commit


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.ports = make_ports(random.Random(42), 1000)
        self.event = self.ports[0].sample(1001, random.Random(42))
        self.message = MagicMock()
        self.message.value.return_value = json.dumps(self.event).encode()
        self.message.key.return_value = self.event["station_id"].encode()
        self.message.error.return_value = None

    def test_six_ports_and_persistent_session_lifecycle(self):
        self.assertEqual(len({p.station_id for p in self.ports}), 3)
        self.assertEqual(len({p.port_id for p in self.ports}), 6)
        port = self.ports[0]
        first = port.sample(1001, random.Random(1))
        second = port.sample(1007, random.Random(2))
        self.assertEqual(first["session_id"], second["session_id"])
        self.assertNotEqual(first["event_id"], second["event_id"])
        idle = port.sample(port.transition_at + 1, random.Random(3))
        self.assertEqual((idle["status"], idle["power_kw"], idle["session_id"]), ("idle", 0, None))
        resumed = port.sample(port.transition_at + 1, random.Random(4))
        self.assertNotEqual(first["session_id"], resumed["session_id"])
        for elapsed in range(0, 2400, 6):
            for port in self.ports:
                event = port.sample(1000 + elapsed, random.Random(elapsed))
                decode_event(json.dumps(event).encode(), event["station_id"].encode())

    def test_database_commit_precedes_kafka_commit(self):
        order = []
        conn, consumer = MagicMock(), MagicMock()
        conn.execute.side_effect = lambda *_: order.append("insert")
        conn.transaction.return_value.__exit__.side_effect = lambda *_: order.append("db_commit")
        consumer.commit.side_effect = lambda **_: order.append("kafka_commit")
        persist_and_commit(conn, consumer, self.message)
        self.assertEqual(order, ["insert", "db_commit", "kafka_commit"])
        consumer.commit.assert_called_once_with(message=self.message, asynchronous=False)

    def test_failed_write_does_not_poll_or_commit_past_event(self):
        conn, consumer = MagicMock(), MagicMock()
        consumer.poll.return_value = self.message
        conn.execute.side_effect = RuntimeError("simulated write failure")
        with self.assertRaisesRegex(RuntimeError, "simulated write failure"):
            consume_loop(conn, consumer, Event())
        consumer.commit.assert_not_called()
        consumer.poll.assert_called_once()

    def test_failed_database_commit_does_not_commit_kafka(self):
        conn, consumer = MagicMock(), MagicMock()
        conn.transaction.return_value.__exit__.side_effect = RuntimeError("simulated commit failure")
        with self.assertRaises(RuntimeError):
            persist_and_commit(conn, consumer, self.message)
        consumer.commit.assert_not_called()

    def test_key_mismatch_rejected_before_database_write(self):
        conn, consumer = MagicMock(), MagicMock()
        self.message.key.return_value = b"wrong-station"
        with self.assertRaises(ValueError):
            persist_and_commit(conn, consumer, self.message)
        conn.execute.assert_not_called()
        consumer.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
