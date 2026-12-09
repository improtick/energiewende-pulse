"""SMARD pivot tested on a local Spark session (runs in CI)."""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import pytest
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.smard_silver import SILVER_SMARD_DDL, SOURCES, job_date, pivot_smard

pytestmark = pytest.mark.spark
T0 = datetime(2026, 12, 7, 12, 0)
FETCHED = datetime(2026, 12, 8, 6, 0)
SCHEMA = "series STRING, region STRING, interval_start_utc TIMESTAMP, value DOUBLE, unit STRING, fetched_at TIMESTAMP"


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


def landing(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame([(*r, FETCHED) for r in rows], SCHEMA)


def sample(spark: SparkSession) -> DataFrame:
    return landing(
        spark,
        [
            ("wind_onshore", "TenneT", T0, 600.0, "MWh"),
            ("solar", "TenneT", T0, 200.0, "MWh"),
            ("lignite", "TenneT", T0, 200.0, "MWh"),
            ("grid_load", "TenneT", T0, 900.0, "MWh"),
            ("wind_onshore", "TransnetBW", T0, None, "MWh"),  # not published yet
            ("day_ahead_price", "DE-LU", T0, -12.5, "EUR/MWh"),
        ],
    )


def test_one_row_per_zone_and_quarter_hour(spark: SparkSession) -> None:
    rows = {r.transmission_zone: r for r in pivot_smard(sample(spark)).collect()}
    assert set(rows) == {"TenneT", "TransnetBW"}
    tennet = rows["TenneT"]
    assert tennet.wind_onshore_mwh == 600.0
    assert tennet.nuclear_mwh is None  # TenneT published no nuclear series
    assert tennet.renewable_mwh == 800.0
    assert tennet.conventional_mwh == 200.0
    assert tennet.renewable_share == pytest.approx(0.8)
    assert tennet.grid_load_mwh == 900.0


def test_price_is_copied_to_every_zone_including_negative_prices(spark: SparkSession) -> None:
    prices = {r.day_ahead_price_eur_mwh for r in pivot_smard(sample(spark)).collect()}
    assert prices == {-12.5}


def test_unpublished_interval_has_no_share_instead_of_zero(spark: SparkSession) -> None:
    row = pivot_smard(sample(spark)).where("transmission_zone = 'TransnetBW'").collect()[0]
    assert row.renewable_mwh is None
    assert row.renewable_share is None


def test_columns_match_table_ddl(spark: SparkSession) -> None:
    df = pivot_smard(sample(spark))
    for column in df.columns:
        assert f"  {column} " in SILVER_SMARD_DDL
    assert len(SOURCES) == 12


def test_every_quarter_hour_of_a_day_is_kept(spark: SparkSession) -> None:
    rows = [("solar", "Amprion", T0.replace(hour=0) + timedelta(minutes=15 * i), 1.0, "MWh") for i in range(96)]
    out = pivot_smard(landing(spark, rows))
    assert out.count() == 96
    assert {r.data_date for r in out.select("data_date").distinct().collect()} == {date(2026, 12, 7)}


def test_job_date_defaults_to_yesterday() -> None:
    assert job_date("2026-12-07") == date(2026, 12, 7)
    assert job_date("") == datetime.now(UTC).date() - timedelta(days=1)
