import json
import logging
import random
import signal
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import Event
from uuid import uuid4

from confluent_kafka import Producer

from app.common import BOOTSTRAP, TOPIC, ensure_topic, heartbeat

LOG = logging.getLogger(__name__)
STATIONS = (
    ("EV-LIB", "Library", 7.2),
    ("EV-RES", "Residence", 11.0),
    ("EV-SCI", "Science", 22.0),
)


@dataclass
class Port:
    station_id: str
    zone: str
    port_id: str
    rated: float
    session_id: str | None = None
    transition_at: float = 0.0
    started_at: float = 0.0
    duration: float = 0.0
    load: float = 0.75

    def start_session(self, now, rng):
        self.session_id = str(uuid4())
        self.started_at = now
        self.duration = rng.uniform(300, 900)
        self.transition_at = now + self.duration
        self.load = rng.uniform(0.65, 0.95)

    def sample(self, now, rng):
        if now >= self.transition_at:
            if self.session_id is None:
                self.start_session(now, rng)
            else:
                self.session_id = None
                self.transition_at = now + rng.uniform(30, 120)
        if self.session_id:
            progress = (now - self.started_at) / self.duration
            taper = 1.0 if progress < 0.7 else max(0.25, 1 - (progress - 0.7) * 2)
            self.load = max(0.5, min(0.98, self.load + rng.uniform(-0.035, 0.035)))
            power = round(min(self.rated, self.rated * self.load * taper), 3)
        else:
            power = 0.0
        return {
            "event_id": str(uuid4()),
            "event_time": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "station_id": self.station_id,
            "zone": self.zone,
            "port_id": self.port_id,
            "status": "charging" if self.session_id else "idle",
            "power_kw": power,
            "rated_power_kw": self.rated,
            "session_id": self.session_id,
            "is_injected_anomaly": False,
        }


def make_ports(rng, now):
    ports = []
    for station, zone, rated in STATIONS:
        for number in (1, 2):
            port = Port(station, zone, f"{station}-{number}", rated)
            if number == 1:
                port.start_session(now, rng)
            else:
                port.transition_at = now + rng.uniform(30, 120)
            ports.append(port)
    return ports


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    ensure_topic()
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "delivery.timeout.ms": 30000,
    })
    rng = random.Random()
    ports = make_ports(rng, time.monotonic())
    index = 0
    LOG.info("Producing continuously: topic=%s, 3 stations, 6 ports, 1 event/second", TOPIC)
    try:
        while not stop.is_set():
            started = time.monotonic()
            event = ports[index % len(ports)].sample(started, rng)
            errors = []
            producer.produce(
                TOPIC, key=event["station_id"].encode(),
                value=json.dumps(event).encode(),
                on_delivery=lambda error, _msg: errors.append(error) if error else None,
            )
            if producer.flush(35) or errors:
                raise RuntimeError("Kafka delivery failed")
            heartbeat()
            index += 1
            if index % 30 == 0:
                LOG.info("Delivered %d events", index)
            stop.wait(max(0, 1 - (time.monotonic() - started)))
    finally:
        producer.flush(5)


if __name__ == "__main__":
    main()
