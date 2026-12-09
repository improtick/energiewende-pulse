"""Landing SMARD Parquet (one row per series, zone, quarter-hour) -> Silver smard_generation
(one row per zone and quarter-hour, one column per energy source, plus the day-ahead price).

Databricks job smard_silver:  --catalog energiewende_dev --date 2026-12-07   (empty --date = yesterday, UTC)

The job replaces exactly one day in the table, so rerunning or backfilling a date is always safe.
"""

import argparse
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.log import get_logger
from spark_jobs.session import get_spark

log = get_logger("smard_silver")

RENEWABLE = ("biomass", "hydro", "wind_offshore", "wind_onshore", "solar", "other_renewable")
CONVENTIONAL = ("nuclear", "lignite", "hard_coal", "natural_gas", "pumped_storage", "other_conventional")
SOURCES = RENEWABLE + CONVENTIONAL
ZONES = ("50Hertz", "Amprion", "TenneT", "TransnetBW")

SILVER_SMARD_DDL = (
    "CREATE TABLE IF NOT EXISTS {table} (\n"
    "  transmission_zone STRING NOT NULL,\n"
    "  interval_start_utc TIMESTAMP NOT NULL,\n"
    + "".join(f"  {s}_mwh DOUBLE,\n" for s in SOURCES)
    + "  grid_load_mwh DOUBLE,\n"
    "  renewable_mwh DOUBLE,\n"
    "  conventional_mwh DOUBLE,\n"
    "  total_generation_mwh DOUBLE,\n"
    "  renewable_share DOUBLE COMMENT 'renewable / total generation, 0..1; null if nothing published yet',\n"
    "  day_ahead_price_eur_mwh DOUBLE COMMENT 'DE-LU bidding zone, same price for all four zones',\n"
    "  data_date DATE NOT NULL,\n"
    "  fetched_at TIMESTAMP,\n"
    "  processed_at TIMESTAMP NOT NULL\n"
    ")\n"
    "CLUSTER BY (data_date, transmission_zone)\n"
    "COMMENT 'Silver: German grid generation, load and price per TSO zone and quarter-hour (SMARD)'"
)


def _sum(columns: tuple[str, ...]) -> Column:
    """Sum that treats a missing source as 0 but stays null when nothing at all was published."""
    cols = [F.col(f"{c}_mwh") for c in columns]
    any_value = F.greatest(*[c.isNotNull() for c in cols])
    total = sum((F.coalesce(c, F.lit(0.0)) for c in cols), F.lit(0.0))
    return F.when(any_value, total)


def pivot_smard(landing: DataFrame) -> DataFrame:
    """Long SMARD rows -> one wide row per zone and quarter-hour. Pure, so it is unit-tested locally."""
    zones = landing.where(F.col("region").isin(*ZONES))
    wide = (
        zones.groupBy(F.col("region").alias("transmission_zone"), "interval_start_utc")
        .pivot("series", [*SOURCES, "grid_load"])
        .agg(F.first("value"))
    )
    for name in [*SOURCES, "grid_load"]:
        wide = wide.withColumnRenamed(name, f"{name}_mwh")
    price = landing.where(F.col("series") == "day_ahead_price").select(
        "interval_start_utc", F.col("value").alias("day_ahead_price_eur_mwh")
    )
    fetched = landing.groupBy().agg(F.max("fetched_at").alias("fetched_at"))
    out = (
        wide.join(price, "interval_start_utc", "left")
        .crossJoin(fetched)
        .withColumn("renewable_mwh", _sum(RENEWABLE))
        .withColumn("conventional_mwh", _sum(CONVENTIONAL))
        .withColumn("total_generation_mwh", F.col("renewable_mwh") + F.col("conventional_mwh"))
        .withColumn(
            "renewable_share",
            F.when(F.col("total_generation_mwh") > 0, F.col("renewable_mwh") / F.col("total_generation_mwh")),
        )
        .withColumn("data_date", F.to_date("interval_start_utc"))
        .withColumn("processed_at", F.current_timestamp())
    )
    return out.select(
        "transmission_zone",
        "interval_start_utc",
        *[f"{s}_mwh" for s in SOURCES],
        "grid_load_mwh",
        "renewable_mwh",
        "conventional_mwh",
        "total_generation_mwh",
        "renewable_share",
        "day_ahead_price_eur_mwh",
        "data_date",
        "fetched_at",
        "processed_at",
    )


def job_date(value: str | None) -> date:
    """--date from Airflow, or yesterday (UTC) when started by hand without one."""
    return date.fromisoformat(value) if value else datetime.now(UTC).date() - timedelta(days=1)


def run(spark: SparkSession, catalog: str, day: date) -> None:
    source = f"/Volumes/{catalog}/bronze/landing/smard/date={day.isoformat()}/"
    table = f"{catalog}.silver.smard_generation"
    spark.sql(SILVER_SMARD_DDL.format(table=table))
    silver = pivot_smard(spark.read.parquet(source))
    silver.writeTo(table).overwrite(F.col("data_date") == F.lit(day))  # replace this one day only
    rows = spark.table(table).where(F.col("data_date") == F.lit(day)).count()
    log.info("smard silver written", extra={"fields": {"table": table, "date": str(day), "rows": rows}})


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="SMARD landing -> Silver for one day")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--date", default="", help="YYYY-MM-DD; empty = yesterday (UTC)")
    args = parser.parse_args(argv)
    run(get_spark(), args.catalog, job_date(args.date))


if __name__ == "__main__":
    main()
