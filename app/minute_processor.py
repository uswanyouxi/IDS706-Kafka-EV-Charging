import logging
import os
import signal
from datetime import datetime, timezone
from decimal import Decimal
from threading import Event

import psycopg
from confluent_kafka import Consumer, KafkaException

from app.common import BOOTSTRAP, TOPIC, decode_event, ensure_topic, heartbeat
from app.migrate import apply_migrations

LOG = logging.getLogger(__name__)
DEDUPE_SQL = """
INSERT INTO minute_processed_events (event_id) VALUES (%s)
ON CONFLICT (event_id) DO NOTHING RETURNING event_id
"""
UPSERT_SQL = """
INSERT INTO station_minute_metrics (
    station_id, minute_start, sample_count, charging_sample_count, power_sum_kw
) VALUES (%s, %s, 1, %s, %s)
ON CONFLICT (station_id, minute_start) DO UPDATE SET
    sample_count = station_minute_metrics.sample_count + EXCLUDED.sample_count,
    charging_sample_count = station_minute_metrics.charging_sample_count
        + EXCLUDED.charging_sample_count,
    power_sum_kw = station_minute_metrics.power_sum_kw + EXCLUDED.power_sum_kw,
    updated_at = clock_timestamp()
"""


def persist_and_commit(conn, consumer, message):
    event = decode_event(message.value(), message.key())
    minute = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
    minute = minute.astimezone(timezone.utc).replace(second=0, microsecond=0)
    # With autocommit=True this is a complete transaction, not a nested savepoint.
    # Concurrent duplicate inserts serialize on the event_id unique constraint.
    with conn.transaction():
        inserted = conn.execute(DEDUPE_SQL, (event["event_id"],)).fetchone()
        if inserted is not None:
            conn.execute(UPSERT_SQL, (
                event["station_id"], minute,
                int(event["status"] == "charging"), Decimal(str(event["power_kw"])),
            ))
    # A crash/commit failure here replays the event, which is deduplicated above.
    consumer.commit(message=message, asynchronous=False)


def consume_loop(conn, consumer, stop):
    count = 0
    while not stop.is_set():
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            raise KafkaException(message.error())
        # Any DB/validation/offset error exits before another poll or commit.
        persist_and_commit(conn, consumer, message)
        heartbeat()
        count += 1
        if count % 60 == 0:
            LOG.info("Processed and committed %d minute-metric events", count)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    ensure_topic()
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": os.getenv("KAFKA_GROUP_ID", "ev-charging-minute-metrics-v1"),
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    })
    try:
        with psycopg.connect(autocommit=True, connect_timeout=10) as conn:
            apply_migrations(conn)
            consumer.subscribe([TOPIC])
            LOG.info("Minute processor started: UTC event time, transactional deduplication")
            consume_loop(conn, consumer, stop)
    except Exception as exc:
        LOG.error("%s: stopping without polling or committing another event", type(exc).__name__)
        raise SystemExit(1) from None
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
