import json
import math
import os
import time
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID

from confluent_kafka import KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ev-charging.telemetry.v1")
HEARTBEAT = Path("/tmp/ev-heartbeat")
FIELDS = (
    "event_id", "event_time", "station_id", "zone", "port_id", "status",
    "power_kw", "rated_power_kw", "session_id", "is_injected_anomaly",
)


def ensure_topic():
    """Safe if both applications start together, or restart with existing data."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    future = admin.create_topics(
        [NewTopic(TOPIC, num_partitions=3, replication_factor=1)],
        request_timeout=20,
    )[TOPIC]
    try:
        future.result()
    except Exception as exc:
        if not exc.args or not hasattr(exc.args[0], "code"):
            raise
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    metadata = admin.list_topics(TOPIC, timeout=15).topics[TOPIC]
    if metadata.error or len(metadata.partitions) != 3:
        raise RuntimeError("Telemetry topic must have exactly three partitions")


def heartbeat():
    HEARTBEAT.write_text(str(time.time()), encoding="ascii")


def decode_event(value, key):
    event = json.loads(value)
    if set(event) != set(FIELDS):
        raise ValueError("Unexpected event fields")
    UUID(event["event_id"])
    stamp = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
    if stamp.utcoffset() != timedelta(0):
        raise ValueError("event_time must be UTC")
    for name in ("station_id", "zone", "port_id"):
        if not isinstance(event[name], str) or not event[name]:
            raise ValueError(f"Invalid {name}")
    if key != event["station_id"].encode("utf-8"):
        raise ValueError("Kafka key does not match station_id")
    power, rated = event["power_kw"], event["rated_power_kw"]
    if not all(type(n) in (int, float) and math.isfinite(n) for n in (power, rated)):
        raise ValueError("Power must be finite numeric values")
    if rated <= 0 or not 0 <= power <= rated:
        raise ValueError("Power outside rated limit")
    if event["status"] == "idle":
        if power != 0 or event["session_id"] is not None:
            raise ValueError("Invalid idle event")
    elif event["status"] == "charging":
        if power <= 0:
            raise ValueError("Charging power must be positive")
        UUID(event["session_id"])
    else:
        raise ValueError("Invalid status")
    if event["is_injected_anomaly"] is not False:
        raise ValueError("Phase 1 has no injected anomalies")
    return event
