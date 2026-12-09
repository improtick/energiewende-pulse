"""Bronze ev_charging_raw -> Silver ev_charging: the GDPR gate.

Databricks job ev_ingest, task ev_silver:  --catalog energiewende_dev --secret-scope energiewende_dev

1. Parse the raw JSON with the same contract the producer enforces.
2. Late and duplicate events: a 2-hour watermark on the event time bounds how long Spark remembers event IDs,
   and dropDuplicatesWithinWatermark removes repeats inside that window. A MERGE on event_id then makes the
   table idempotent even for duplicates that arrive later than the watermark.
3. Pseudonymise: e-mail and VIN are replaced by SHA-256(salt | normalised value). The salt lives in the
   secret scope, so nobody can rebuild the mapping from the table alone. Pseudonymised data is still
   personal data under GDPR, but analysts can count distinct drivers without ever seeing who they are.
"""

import argparse
from collections.abc import Callable

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.log import get_logger
from spark_jobs.session import get_dbutils, get_spark

log = get_logger("ev_silver")

WATERMARK = "2 hours"
MIN_SALT_LENGTH = 32
EVENT_SCHEMA = (
    "schema_version INT, event_id STRING, station_id STRING, transmission_zone STRING, plz STRING, "
    "user_email STRING, vehicle_id STRING, kwh_delivered DOUBLE, event_timestamp STRING"
)
SILVER_COLUMNS = (
    "event_id",
    "station_id",
    "transmission_zone",
    "plz",
    "user_pseudo_id",
    "vehicle_pseudo_id",
    "kwh_delivered",
    "event_ts",
    "interval_start_15min",
    "kafka_partition",
    "kafka_offset",
    "bronze_ingested_at",
    "silver_processed_at",
)
SILVER_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  event_id             STRING    NOT NULL,
  station_id           STRING    NOT NULL,
  transmission_zone    STRING    NOT NULL,
  plz                  STRING,
  user_pseudo_id       STRING    NOT NULL COMMENT 'SHA-256(salt|lower(email)); still personal data under GDPR',
  vehicle_pseudo_id    STRING    NOT NULL COMMENT 'SHA-256(salt|upper(VIN)); still personal data under GDPR',
  kwh_delivered        DOUBLE    NOT NULL,
  event_ts             TIMESTAMP NOT NULL,
  interval_start_15min TIMESTAMP NOT NULL COMMENT 'Quarter-hour the event falls into, joins the grid data',
  kafka_partition      INT,
  kafka_offset         BIGINT,
  bronze_ingested_at   TIMESTAMP,
  silver_processed_at  TIMESTAMP NOT NULL
)
CLUSTER BY (interval_start_15min, transmission_zone)
COMMENT 'Silver: deduplicated EV charging events without direct identifiers.'
"""


def pseudonymise(value: Column, salt: str) -> Column:
    return F.sha2(F.concat_ws("|", F.lit(salt), value), 256)


def quarter_hour(ts: Column) -> Column:
    return F.timestamp_seconds(F.floor(F.unix_seconds(ts) / 900) * 900)


def bronze_to_silver(bronze: DataFrame, salt: str) -> DataFrame:
    """Parse, deduplicate within the watermark and pseudonymise. Works on batch and streaming frames."""
    if len(salt) < MIN_SALT_LENGTH:
        raise ValueError(f"the pseudonymisation salt must have at least {MIN_SALT_LENGTH} characters")
    parsed = bronze.select(
        F.from_json("raw_value", EVENT_SCHEMA).alias("e"),
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        F.col("ingested_at").alias("bronze_ingested_at"),
    ).select("e.*", "kafka_partition", "kafka_offset", "kafka_timestamp", "bronze_ingested_at")
    events = (
        parsed.where(F.col("event_id").isNotNull())
        .withColumn("event_ts", F.to_timestamp("event_timestamp"))
        .where(F.col("event_ts").isNotNull())
    )
    if events.isStreaming:  # the job: remember event IDs only as long as the watermark allows
        events = events.withWatermark("kafka_timestamp", WATERMARK).dropDuplicatesWithinWatermark(["event_id"])
    else:  # batch (tests, backfills): a plain dedupe over everything
        events = events.dropDuplicates(["event_id"])
    return events.select(
        "event_id",
        "station_id",
        "transmission_zone",
        "plz",
        pseudonymise(F.lower(F.trim("user_email")), salt).alias("user_pseudo_id"),
        pseudonymise(F.upper(F.trim("vehicle_id")), salt).alias("vehicle_pseudo_id"),
        "kwh_delivered",
        "event_ts",
        quarter_hour(F.col("event_ts")).alias("interval_start_15min"),
        "kafka_partition",
        "kafka_offset",
        "bronze_ingested_at",
        F.current_timestamp().alias("silver_processed_at"),
    )


def merge_batch(table: str) -> Callable[[DataFrame, int], None]:
    """foreachBatch callback: insert only event_ids the table does not have yet (idempotent)."""

    def _merge(batch: DataFrame, _batch_id: int) -> None:
        batch.dropDuplicates(["event_id"]).createOrReplaceTempView("silver_updates")
        batch.sparkSession.sql(
            f"MERGE INTO {table} t USING silver_updates s ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *"
        )

    return _merge


def run(spark: SparkSession, catalog: str, secret_scope: str) -> None:
    source = f"{catalog}.bronze.ev_charging_raw"
    table = f"{catalog}.silver.ev_charging"
    checkpoint = f"/Volumes/{catalog}/bronze/checkpoints/ev_silver"
    salt = get_dbutils().secrets.get(secret_scope, "pii_salt")
    spark.sql(SILVER_DDL.format(table=table))
    stream = bronze_to_silver(spark.readStream.table(source), salt)
    query = (
        stream.writeStream.foreachBatch(merge_batch(table))
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    rows = spark.table(table).count()
    log.info("silver up to date", extra={"fields": {"table": table, "total_rows": rows}})


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bronze -> Silver EV events with pseudonymisation")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--secret-scope", required=True)
    args = parser.parse_args(argv)
    run(get_spark(), args.catalog, args.secret_scope)


if __name__ == "__main__":
    main()
