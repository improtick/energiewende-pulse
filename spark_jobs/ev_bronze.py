"""Confluent Cloud topic ev_charging_raw -> Bronze Delta table <catalog>.bronze.ev_charging_raw.

Databricks job ev_bronze:  --catalog energiewende_dev --secret-scope energiewende_dev

Spark Structured Streaming reads Kafka from the last committed offset (kept in the checkpoint), appends every
new message unchanged, then stops (trigger availableNow). That is the cheap pattern on serverless compute:
run it on a schedule instead of keeping a cluster up. Bronze is append-only and keeps personal data;
Silver is where it is pseudonymised.

Confluent's wire format puts 5 bytes before the JSON: a magic byte 0 and the 4-byte Schema Registry ID.
"""

import argparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.log import get_logger
from spark_jobs.session import get_dbutils, get_spark

log = get_logger("ev_bronze")

TOPIC = "ev_charging_raw"
BRONZE_COLUMNS = (
    "kafka_key",
    "raw_value",
    "schema_id",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "ingested_at",
    "ingest_date",
)
BRONZE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  kafka_key       STRING    COMMENT 'station_id',
  raw_value       STRING    COMMENT 'Event JSON exactly as sent, incl. e-mail and VIN (PII)',
  schema_id       INT       COMMENT 'Schema Registry ID from the Confluent wire format',
  kafka_topic     STRING,
  kafka_partition INT,
  kafka_offset    BIGINT,
  kafka_timestamp TIMESTAMP,
  ingested_at     TIMESTAMP NOT NULL,
  ingest_date     DATE      NOT NULL
)
CLUSTER BY (ingest_date)
COMMENT 'Bronze: raw EV charging events from Kafka, append-only. Contains personal data.'
"""


def _schema_id(value: Column) -> Column:
    """Bytes 2-5 of the Confluent header, big-endian, as an integer."""
    return F.conv(F.hex(F.substring(value, 2, 4)), 16, 10).cast("int")


def kafka_to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Map Spark's Kafka source columns to the Bronze table. Pure, so it is unit-tested locally."""
    value = F.col("value")
    has_header = F.substring(value, 1, 1) == F.unhex(F.lit("00"))
    payload = F.when(has_header, F.expr("substring(value, 6, length(value) - 5)")).otherwise(value)
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        payload.cast("string").alias("raw_value"),
        F.when(has_header, _schema_id(value)).alias("schema_id"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
        F.current_date().alias("ingest_date"),
    )


def kafka_options(bootstrap: str, api_key: str, api_secret: str) -> dict[str, str]:
    jaas = (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f"username='{api_key}' password='{api_secret}';"
    )
    return {
        "kafka.bootstrap.servers": bootstrap,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas,
        "subscribe": TOPIC,
        "startingOffsets": "earliest",  # only for the very first run; after that the checkpoint decides
    }


def run(spark: SparkSession, catalog: str, secret_scope: str) -> None:
    table = f"{catalog}.bronze.ev_charging_raw"
    checkpoint = f"/Volumes/{catalog}/bronze/checkpoints/ev_bronze"
    secrets = get_dbutils().secrets
    options = kafka_options(
        secrets.get(secret_scope, "kafka_bootstrap"),
        secrets.get(secret_scope, "kafka_api_key"),
        secrets.get(secret_scope, "kafka_api_secret"),
    )
    spark.sql(BRONZE_DDL.format(table=table))
    stream = kafka_to_bronze(spark.readStream.format("kafka").options(**options).load())
    query = stream.writeStream.option("checkpointLocation", checkpoint).trigger(availableNow=True).toTable(table)
    query.awaitTermination()
    rows = spark.table(table).count()
    log.info("bronze up to date", extra={"fields": {"table": table, "total_rows": rows}})


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Kafka -> Bronze Delta (availableNow)")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--secret-scope", required=True)
    args = parser.parse_args(argv)
    run(get_spark(), args.catalog, args.secret_scope)


if __name__ == "__main__":
    main()
