"""The data contract for EV charging events.

The Pydantic model is the single source of truth: it validates each event in Python, and its JSON Schema is
registered in Schema Registry, so every consumer knows the exact shape of the topic.
"""

import json
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ingestion.zones import TransmissionZone

RAW_TOPIC = "ev_charging_raw"
DLQ_TOPIC = "ev_charging_dlq"
SCHEMA_SUBJECT = f"{RAW_TOPIC}-value"  # Schema Registry's default name: <topic>-value


class EvChargingEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", title="EvChargingEvent")

    schema_version: Literal[1] = 1
    event_id: UUID
    station_id: str = Field(pattern=r"^DE-(50H|AMP|TEN|TBW)-\d{5}$")
    transmission_zone: TransmissionZone
    plz: str = Field(pattern=r"^\d{5}$", description="German postal code")
    user_email: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", description="PII: pseudonymised in Silver")
    vehicle_id: str = Field(pattern=r"^[A-HJ-NPR-Z0-9]{17}$", description="VIN, PII: pseudonymised in Silver")
    kwh_delivered: float = Field(gt=0, le=400)
    event_timestamp: datetime

    @field_validator("event_timestamp")
    @classmethod
    def must_be_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(None):
            raise ValueError("event_timestamp must be in UTC, e.g. 2026-12-01T14:30:00Z")
        return value


def json_schema_str() -> str:
    """JSON Schema for Schema Registry. additionalProperties=false is the strict part of the contract."""
    return json.dumps(EvChargingEvent.model_json_schema())
