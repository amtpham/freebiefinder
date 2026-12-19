"""Test helpers that avoid Python worker processes (which crash on Windows local Spark)."""

from __future__ import annotations

import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F


def strings_df(spark: SparkSession, values: list[str | None], col: str = "v") -> DataFrame:
    """One-column string DataFrame built via Arrow (driver -> JVM, no Python workers)."""
    return spark.createDataFrame(pd.DataFrame({col: pd.Series(values, dtype="object")}), schema=f"{col} string")


def apply(spark: SparkSession, fn, values: list[str | None]) -> list:
    """Run a Column -> Column normalizer over values; return results in order."""
    df = strings_df(spark, values).withColumn("_i", F.monotonically_increasing_id())
    out: Column = fn(F.col("v"))
    return [r[0] for r in df.orderBy("_i").select(out).collect()]


class MemorySink:
    """Sink that keeps tables in memory -- lets tests run whole layers with no storage."""

    def __init__(self):
        self.tables: dict[tuple[str, str], DataFrame] = {}

    def write(self, df: DataFrame, layer: str, name: str, **_options) -> int:
        df = df.cache()
        self.tables[(layer, name)] = df
        # Same naming as LocalSink, so SQL-defined layers (gold) can resolve ${silver}.offers
        df.createOrReplaceTempView(f"{layer}_{name}")
        return df.count()

    def read(self, layer: str, name: str) -> DataFrame:
        return self.tables[(layer, name)]
