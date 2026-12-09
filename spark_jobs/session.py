"""Shared helpers for the Databricks jobs: Spark session and dbutils."""

from typing import Any

from pyspark.sql import SparkSession


def get_spark() -> SparkSession:
    """The serverless session inside a Databricks job; a plain local session anywhere else (tests)."""
    try:
        from databricks.connect import DatabricksSession

        spark = DatabricksSession.builder.getOrCreate()
    except ImportError:
        spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def get_dbutils() -> Any:
    from databricks.sdk.runtime import dbutils  # only exists on Databricks

    return dbutils
