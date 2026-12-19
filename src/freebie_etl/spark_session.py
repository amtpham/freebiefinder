"""SparkSession factory: reuse Databricks' session there, build a small one locally."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from freebie_etl.config import on_databricks


def get_spark(app_name: str = "freebie-finder") -> SparkSession:
    if on_databricks():
        # Notebooks/jobs already have a session; getOrCreate returns it.
        return SparkSession.builder.getOrCreate()

    # Windows: Spark launches "python3" for workers unless told otherwise.
    # (Our transforms avoid Python UDFs, but pin this so failures are clear.)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Default is 200 shuffle partitions -- absurd for a few hundred rows locally.
        .config("spark.sql.shuffle.partitions", "4")
        # pandas/Arrow transfer happens in the JVM + driver, no Python workers needed.
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
