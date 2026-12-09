"""Bronze mapping tested on a local Spark session (needs Java, so it runs in CI, not on your Mac)."""

import struct
from collections.abc import Iterator
from datetime import UTC, datetime

import pytest
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.ev_bronze import BRONZE_COLUMNS, BRONZE_DDL, kafka_options, kafka_to_bronze

pytestmark = pytest.mark.spark
EVENT_JSON = '{"event_id": "11111111-1111-4111-8111-111111111111", "user_email": "anna.1@example.de"}'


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


def kafka_row(value: bytes, offset: int = 0) -> tuple:
    ts = datetime(2026, 12, 1, 14, 30, tzinfo=UTC)
    return (b"DE-TEN-01126", value, "ev_charging_raw", 2, offset, ts, 0)


def kafka_frame(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    schema = (
        "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP, timestampType INT"
    )
    return spark.createDataFrame(rows, schema)


def test_confluent_header_is_stripped_and_schema_id_kept(spark: SparkSession) -> None:
    wire = b"\x00" + struct.pack(">I", 100_007) + EVENT_JSON.encode()
    row = kafka_to_bronze(kafka_frame(spark, [kafka_row(wire)])).collect()[0]
    assert row.raw_value == EVENT_JSON
    assert row.schema_id == 100_007
    assert row.kafka_key == "DE-TEN-01126"
    assert (row.kafka_topic, row.kafka_partition, row.kafka_offset) == ("ev_charging_raw", 2, 0)


def test_plain_json_without_header_is_kept_as_is(spark: SparkSession) -> None:
    row = kafka_to_bronze(kafka_frame(spark, [kafka_row(EVENT_JSON.encode())])).collect()[0]
    assert row.raw_value == EVENT_JSON
    assert row.schema_id is None


def test_output_matches_bronze_table_columns(spark: SparkSession) -> None:
    df = kafka_to_bronze(kafka_frame(spark, [kafka_row(b"\x00\x00\x00\x00\x01{}")]))
    assert tuple(df.columns) == BRONZE_COLUMNS
    for column in BRONZE_COLUMNS:
        assert f"  {column} " in BRONZE_DDL


def test_kafka_options_use_sasl_ssl() -> None:
    options = kafka_options("pkc-1.example:9092", "KEY", "SECRET")
    assert options["kafka.security.protocol"] == "SASL_SSL"
    assert "username='KEY' password='SECRET'" in options["kafka.sasl.jaas.config"]
    assert options["subscribe"] == "ev_charging_raw"
