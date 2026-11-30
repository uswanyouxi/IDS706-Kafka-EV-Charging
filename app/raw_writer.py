import logging
import os
import signal
from threading import Event

import psycopg
from confluent_kafka import Consumer, KafkaException

from app.common import BOOTSTRAP, FIELDS, TOPIC, decode_event, ensure_topic, heartbeat

LOG = logging.getLogger(__name__)
INSERT_SQL = """
INSERT INTO ev_events (
    event_id, event_time, station_id, zone, port_id, status,
    power_kw, rated_power_kw, session_id, is_injected_anomaly
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


def persist_and_commit(conn, consumer, message):
    event = decode_event(message.value(), message.key())
    # conn uses autocommit=True: this explicit transaction exits only after COMMIT.
    with conn.transaction():
        conn.execute(INSERT_SQL, tuple(event[field] for field in FIELDS))
    # Commit this message only (offset + 1), never all currently fetched offsets.
    consumer.commit(message=message, asynchronous=False)


def consume_loop(conn, consumer, stop):
    count = 0
    while not stop.is_set():
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            raise KafkaException(message.error())
        # Any validation, DB, or offset-commit error unwinds the loop immediately.
        # No later event can be polled or committed after a failed write.
        persist_and_commit(conn, consumer, message)
        heartbeat()
        count += 1
        if count % 30 == 0:
            LOG.info("Stored and committed %d events", count)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    ensure_topic()
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": os.getenv("KAFKA_GROUP_ID", "ev-charging-raw-writer-v1"),
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    })
    try:
        consumer.subscribe([TOPIC])
        with psycopg.connect(autocommit=True, connect_timeout=10) as conn:
            LOG.info("Raw writer started: DB transaction before synchronous Kafka commit")
            consume_loop(conn, consumer, stop)
    except Exception as exc:
        # Do not log connection objects, environment variables, or credentials.
        LOG.error("%s: stopping without polling or committing another event", type(exc).__name__)
        raise SystemExit(1) from None
    finally:
        consumer.close()  # Auto-commit is disabled, including during close/rebalance.


if __name__ == "__main__":
    main()
