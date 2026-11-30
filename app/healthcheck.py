import os
import time

import psycopg
from confluent_kafka.admin import AdminClient

from app.common import BOOTSTRAP, HEARTBEAT, TOPIC


def main():
    if not HEARTBEAT.exists() or time.time() - HEARTBEAT.stat().st_mtime > 45:
        raise SystemExit(1)
    metadata = AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(TOPIC, timeout=5)
    topic = metadata.topics[TOPIC]
    if topic.error or len(topic.partitions) != 3:
        raise SystemExit(1)
    if os.getenv("PGHOST"):
        with psycopg.connect(connect_timeout=3) as conn:
            if os.getenv("METRICS_HEALTHCHECK") == "true":
                conn.execute("SELECT 1 FROM station_minute_metrics LIMIT 1")
                conn.execute("SELECT 1 FROM minute_processed_events LIMIT 1")
            else:
                conn.execute("SELECT 1 FROM ev_events LIMIT 1")


if __name__ == "__main__":
    main()
