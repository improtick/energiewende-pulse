"""EV contract and DLQ routing, tested with a fake sender (no Kafka needed)."""

import json
import random
from datetime import UTC, date, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from ingestion import ev_producer as ev
from ingestion.schemas import EvChargingEvent, json_schema_str

NOW = datetime(2026, 12, 1, 14, 30, tzinfo=UTC)


class FakeSender:
    def __init__(self, fail_registry: bool = False) -> None:
        self.valid: list[EvChargingEvent] = []
        self.dlq: list[tuple[dict[str, Any], str]] = []
        self.fail_registry = fail_registry

    def send_valid(self, event: EvChargingEvent) -> None:
        if self.fail_registry:
            raise RuntimeError("schema mismatch")
        self.valid.append(event)

    def send_dlq(self, raw: dict[str, Any], error: str) -> None:
        self.dlq.append((raw, error))


def sample_event(seed: int = 1) -> dict[str, Any]:
    rng = random.Random(seed)
    return ev.make_event(rng, ev.make_stations(100)[seed], NOW)


def test_simulated_events_follow_the_contract() -> None:
    for seed in range(50):
        EvChargingEvent.model_validate(sample_event(seed))


def test_station_ids_match_their_zone() -> None:
    for station in ev.make_stations(8):
        assert station.station_id.startswith(f"DE-{ev.ZONE_PREFIX[station.zone]}-")


@pytest.mark.parametrize("kind", range(4))
def test_broken_events_go_to_the_dlq(kind: int) -> None:
    sender = FakeSender()
    broken = ev.break_event(sample_event(), kind)
    assert ev.route(sender, broken) is False
    assert not sender.valid
    raw, error = sender.dlq[0]
    assert raw == broken
    assert error.startswith("contract:")


def test_valid_event_goes_to_raw_topic() -> None:
    sender = FakeSender()
    assert ev.route(sender, sample_event()) is True
    assert len(sender.valid) == 1
    assert not sender.dlq


def test_registry_rejection_goes_to_dlq_instead_of_crashing() -> None:
    sender = FakeSender(fail_registry=True)
    assert ev.route(sender, sample_event()) is False
    assert sender.dlq[0][1] == "schema_registry: schema mismatch"


def test_non_utc_timestamp_is_rejected() -> None:
    event = sample_event() | {"event_timestamp": "2026-12-01T15:30:00+01:00"}
    with pytest.raises(ValidationError, match="UTC"):
        EvChargingEvent.model_validate(event)


def test_json_schema_is_strict() -> None:
    schema = json.loads(json_schema_str())
    assert schema["additionalProperties"] is False
    assert {"station_id", "user_email", "vehicle_id", "kwh_delivered"} <= set(schema["required"])


def test_replay_mode_spreads_events_over_the_given_day() -> None:
    rng = random.Random(7)
    times = [ev.event_time(rng, date(2026, 12, 8)) for _ in range(2000)]
    assert all(t.date() == date(2026, 12, 8) and t.tzinfo == UTC for t in times)
    evening = sum(16 <= t.hour <= 19 for t in times)
    night = sum(0 <= t.hour <= 3 for t in times)
    assert evening > 5 * night  # the evening peak is visible


def test_live_mode_uses_now() -> None:
    before = datetime.now(UTC)
    assert ev.event_time(random.Random(1), None) >= before
