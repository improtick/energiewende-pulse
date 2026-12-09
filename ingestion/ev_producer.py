"""EV charging simulator: thousands of German charging stations send JSON events into Kafka.

Run:  uv run python -m ingestion.ev_producer --count 2000 --rate 50

Each event is validated twice: by the Pydantic contract, then by the JSON Schema in Schema Registry when it is
serialised. A valid event goes to ev_charging_raw, keyed by station so one station's events stay in order.
A broken event goes, untouched, to ev_charging_dlq with the reason in its headers, so it never stops the stream.
--bad-ratio sends some deliberately broken events to exercise that path.
"""

import argparse
import json
import random
import time
import uuid
from datetime import UTC, date, datetime, timedelta
from typing import Any, Protocol

from pydantic import ValidationError

from common.log import get_logger
from common.settings import get_settings
from ingestion.schemas import DLQ_TOPIC, RAW_TOPIC, EvChargingEvent, json_schema_str
from ingestion.zones import ZONE_PLZ, ZONE_PREFIX, ZONES

log = get_logger("ev_producer")

VIN_CHARS = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"  # VINs never use I, O or Q
FIRST_NAMES = ["anna", "ben", "clara", "david", "emma", "felix", "hannah", "jonas", "lea", "max", "mia", "paul"]
DOMAINS = ["example.de", "mail.example.com", "post.example.org"]

# Relative charging activity per UTC hour (Germany is UTC+1 in winter): low at night, a morning bump at work,
# the big peak when people get home in the evening.
HOURLY_PROFILE = (1, 1, 1, 1, 1, 2, 4, 6, 7, 6, 5, 5, 5, 5, 6, 8, 10, 12, 12, 10, 7, 4, 2, 1)


class Station:
    def __init__(self, rng: random.Random, zone: str, number: int) -> None:
        self.station_id = f"DE-{ZONE_PREFIX[zone]}-{number:05d}"
        self.zone = zone
        self.plz = rng.choice(ZONE_PLZ[zone])


def make_stations(count: int, seed: int = 42) -> list[Station]:
    rng = random.Random(seed)
    return [Station(rng, ZONES[i % len(ZONES)], i) for i in range(count)]


def make_driver(rng: random.Random) -> tuple[str, str]:
    email = f"{rng.choice(FIRST_NAMES)}.{rng.randint(1, 9999)}@{rng.choice(DOMAINS)}"
    vin = "".join(rng.choice(VIN_CHARS) for _ in range(17))
    return email, vin


def make_event(rng: random.Random, station: Station, now: datetime) -> dict[str, Any]:
    email, vin = make_driver(rng)
    return {
        "schema_version": 1,
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "station_id": station.station_id,
        "transmission_zone": station.zone,
        "plz": station.plz,
        "user_email": email,
        "vehicle_id": vin,
        "kwh_delivered": round(rng.uniform(3, 80), 2),
        "event_timestamp": now.isoformat().replace("+00:00", "Z"),
    }


def event_time(rng: random.Random, day: date | None) -> datetime:
    """Now (live mode), or a realistic moment on a past UTC day (replay mode)."""
    if day is None:
        return datetime.now(UTC)
    hour = rng.choices(range(24), weights=HOURLY_PROFILE)[0]
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return start + timedelta(hours=hour, seconds=rng.randrange(3600))


def break_event(event: dict[str, Any], kind: int) -> dict[str, Any]:
    """Typical IoT payload bugs (kind 0-3), to prove the DLQ works."""
    broken = dict(event)
    match kind:
        case 0:
            broken["kwh_delivered"] = -5.0
        case 1:
            del broken["station_id"]
        case 2:
            broken["plz"] = "ABCDE"
        case _:
            broken["event_timestamp"] = "yesterday"
    return broken


class Sender(Protocol):
    def send_valid(self, event: EvChargingEvent) -> None: ...
    def send_dlq(self, raw: dict[str, Any], error: str) -> None: ...


def route(sender: Sender, raw: dict[str, Any]) -> bool:
    """Validate one event and send it to the raw topic or the DLQ. Returns True if it was valid."""
    try:
        event = EvChargingEvent.model_validate(raw)
    except ValidationError as exc:
        sender.send_dlq(raw, f"contract: {exc.errors(include_url=False)[0]['msg']}")
        return False
    try:
        sender.send_valid(event)
    except Exception as exc:  # a schema registry rejection must not stop the simulator
        sender.send_dlq(raw, f"schema_registry: {exc}")
        return False
    return True


class KafkaSender:
    """Sends to Kafka. Imported lazily so unit tests never need a broker."""

    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.json_schema import JSONSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        settings = get_settings()
        self._ctx = SerializationContext(RAW_TOPIC, MessageField.VALUE)
        registry = SchemaRegistryClient(settings.schema_registry_config())
        self._serialize = JSONSerializer(json_schema_str(), registry, conf={"auto.register.schemas": True})
        self._producer = Producer(
            settings.kafka_config() | {"acks": "all", "enable.idempotence": True, "linger.ms": 20}
        )
        # Fail fast with a clear message instead of retrying forever when the stack is not running.
        try:
            self._producer.list_topics(RAW_TOPIC, timeout=10)
            registry.get_subjects()
        except Exception as exc:
            raise SystemExit(f"Kafka or Schema Registry not reachable ({exc}). Is `make kafka-up` running?") from exc

    def send_valid(self, event: EvChargingEvent) -> None:
        payload = self._serialize(event.model_dump(mode="json"), self._ctx)
        self._producer.produce(RAW_TOPIC, key=event.station_id, value=payload, on_delivery=self._on_delivery)
        self._producer.poll(0)

    def send_dlq(self, raw: dict[str, Any], error: str) -> None:
        headers = [("error", error.encode()), ("source_topic", RAW_TOPIC.encode())]
        self._producer.produce(DLQ_TOPIC, value=json.dumps(raw, default=str).encode(), headers=headers)
        self._producer.poll(0)

    @staticmethod
    def _on_delivery(err: object, msg: object) -> None:
        if err is not None:
            log.error("delivery failed", extra={"fields": {"error": str(err)}})

    def flush(self) -> None:
        self._producer.flush(30)


def run(count: int, rate: float, stations: int, bad_ratio: float, seed: int | None, day: date | None = None) -> None:
    rng = random.Random(seed)
    fleet = make_stations(stations)
    sender = KafkaSender()
    valid = invalid = 0
    for i in range(count):
        event = make_event(rng, rng.choice(fleet), event_time(rng, day))
        if rng.random() < bad_ratio:
            event = break_event(event, rng.randrange(4))
        if route(sender, event):
            valid += 1
        else:
            invalid += 1
        if (i + 1) % 500 == 0:
            log.info("progress", extra={"fields": {"sent": i + 1, "valid": valid, "dlq": invalid}})
        if rate > 0:
            time.sleep(1 / rate)
    sender.flush()
    log.info("done", extra={"fields": {"valid": valid, "dlq": invalid}})


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate EV charging events into Kafka")
    parser.add_argument("--count", type=int, default=1000, help="events to send")
    parser.add_argument("--rate", type=float, default=20, help="events per second (0 = as fast as possible)")
    parser.add_argument("--stations", type=int, default=10_000, help="size of the simulated station fleet")
    parser.add_argument("--bad-ratio", type=float, default=0.02, help="share of deliberately broken events")
    parser.add_argument("--seed", type=int, default=None, help="fix the random generator for repeatable runs")
    parser.add_argument("--day", type=date.fromisoformat, default=None, help="replay a past UTC day (YYYY-MM-DD)")
    args = parser.parse_args()
    run(args.count, args.rate, args.stations, args.bad_ratio, args.seed, args.day)


if __name__ == "__main__":
    main()
