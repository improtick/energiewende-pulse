"""Silver GDPR gate tested on a local Spark session (runs in CI)."""

import hashlib
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.ev_silver import SILVER_COLUMNS, SILVER_DDL, bronze_to_silver

pytestmark = pytest.mark.spark
SALT = "s" * 48
BRONZE_SCHEMA = (
    "raw_value STRING, kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP, ingested_at TIMESTAMP"
)
EVENT = {
    "schema_version": 1,
    "event_id": "11111111-1111-4111-8111-111111111111",
    "station_id": "DE-50H-01024",
    "transmission_zone": "50Hertz",
    "plz": "09111",
    "user_email": " Anna.Schmidt@Example.de ",
    "vehicle_id": "wvwzzz1kz6w000001",
    "kwh_delivered": 42.5,
    "event_timestamp": "2026-12-01T14:37:12Z",
}


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def bronze(spark: SparkSession, *events: dict, raw: tuple[str, ...] = ()) -> DataFrame:
    ingested = datetime(2026, 12, 1, 15, tzinfo=UTC)
    rows = [(json.dumps(e), 0, i, ingested, ingested) for i, e in enumerate(events)]
    rows += [(r, 0, 1000 + i, ingested, ingested) for i, r in enumerate(raw)]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def expected_hash(value: str) -> str:
    return hashlib.sha256(f"{SALT}|{value}".encode()).hexdigest()


def test_email_and_vin_are_replaced_by_salted_hashes(spark: SparkSession) -> None:
    row = bronze_to_silver(bronze(spark, EVENT), SALT).collect()[0]
    assert row.user_pseudo_id == expected_hash("anna.schmidt@example.de")
    assert row.vehicle_pseudo_id == expected_hash("WVWZZZ1KZ6W000001")
    assert "anna" not in str(row.asDict()).lower()


def test_same_driver_gets_same_pseudonym_regardless_of_case(spark: SparkSession) -> None:
    other = EVENT | {"event_id": "22222222-2222-4222-8222-222222222222", "user_email": "anna.schmidt@EXAMPLE.de"}
    rows = bronze_to_silver(bronze(spark, EVENT, other), SALT).collect()
    assert len({r.user_pseudo_id for r in rows}) == 1


def test_duplicate_events_are_dropped(spark: SparkSession) -> None:
    rows = bronze_to_silver(bronze(spark, EVENT, EVENT, EVENT), SALT).collect()
    assert len(rows) == 1


def test_unparseable_rows_are_skipped(spark: SparkSession) -> None:
    rows = bronze_to_silver(bronze(spark, EVENT, raw=("not json", '{"event_id": null}')), SALT).collect()
    assert [r.event_id for r in rows] == [EVENT["event_id"]]


def test_event_is_assigned_to_its_quarter_hour(spark: SparkSession) -> None:
    row = bronze_to_silver(bronze(spark, EVENT), SALT).collect()[0]
    assert row.event_ts == datetime(2026, 12, 1, 14, 37, 12)
    assert row.interval_start_15min == datetime(2026, 12, 1, 14, 30)


def test_short_salt_is_refused(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="salt"):
        bronze_to_silver(bronze(spark, EVENT), "too-short")


def test_output_matches_silver_table_columns(spark: SparkSession) -> None:
    df = bronze_to_silver(bronze(spark, EVENT), SALT)
    assert tuple(df.columns) == SILVER_COLUMNS
    assert "user_email" not in df.columns and "vehicle_id" not in df.columns
    for column in SILVER_COLUMNS:
        assert f"  {column} " in SILVER_DDL


def test_streaming_path_uses_watermark_and_drops_duplicates(spark: SparkSession, tmp_path: Path) -> None:
    late_duplicate = EVENT | {"user_email": "someone.else@example.de"}  # same event_id
    bronze(spark, EVENT, late_duplicate).write.parquet(str(tmp_path / "bronze"))
    stream = bronze_to_silver(spark.readStream.schema(BRONZE_SCHEMA).parquet(str(tmp_path / "bronze")), SALT)
    query = (
        stream.writeStream.format("memory")
        .queryName("silver_test")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    assert spark.table("silver_test").count() == 1


def test_event_from_a_past_day_is_not_dropped_as_late(spark: SparkSession, tmp_path: Path) -> None:
    today = EVENT | {"event_timestamp": "2026-12-09T20:00:00Z"}
    replayed = EVENT | {"event_id": "33333333-3333-4333-8333-333333333333", "event_timestamp": "2026-12-01T08:00:00Z"}
    bronze(spark, today, replayed).write.parquet(str(tmp_path / "bronze"))
    stream = bronze_to_silver(spark.readStream.schema(BRONZE_SCHEMA).parquet(str(tmp_path / "bronze")), SALT)
    query = (
        stream.writeStream.format("memory")
        .queryName("silver_late_test")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    assert spark.table("silver_late_test").count() == 2
