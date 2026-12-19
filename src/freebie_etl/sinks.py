"""
Sinks: the *only* place that knows where tables are physically stored.

  DatabricksSink -> Delta tables in Unity Catalog (+ streaming writes for Auto Loader)
  LocalSink      -> Spark temp views (so later layers can read them) + a DuckDB file
                    (so you can inspect every layer with SQL, and the API can serve gold)

Transforms receive and return DataFrames and never touch storage directly, which
is what makes them testable without a cluster.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from freebie_etl.config import Settings


class Sink(Protocol):
    def write(self, df: DataFrame, layer: str, name: str) -> int: ...
    def read(self, layer: str, name: str) -> DataFrame: ...


class DatabricksSink:
    def __init__(self, spark: SparkSession, settings: Settings):
        self.spark, self.settings = spark, settings

    def write(self, df: DataFrame, layer: str, name: str) -> int:
        target = self.settings.table(layer, name)
        (df.write.format("delta").mode("overwrite")
           .option("overwriteSchema", "true")
           .saveAsTable(target))
        return self.spark.table(target).count()

    def write_stream(self, df: DataFrame, layer: str, name: str) -> int:
        """Incremental append. availableNow = process every new file, then stop (batch-style
        scheduling with streaming's exactly-once bookkeeping)."""
        target = self.settings.table(layer, name)
        query = (df.writeStream
                   .option("checkpointLocation", f"{self.settings.checkpoint_root}/{layer}_{name}")
                   .option("mergeSchema", "true")      # accept new columns (schema evolution)
                   .trigger(availableNow=True)
                   .toTable(target))
        query.awaitTermination()
        return self.spark.table(target).count()

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.table(self.settings.table(layer, name))


class LocalSink:
    def __init__(self, spark: SparkSession, duckdb_path: Path):
        import duckdb  # local-only dependency

        self.spark = spark
        duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(duckdb_path))

    def write(self, df: DataFrame, layer: str, name: str) -> int:
        # cache() materializes in memory so downstream layers don't recompute lineage
        # from the raw files on every read (local Spark can't write files on Windows).
        df = df.cache()
        df.createOrReplaceTempView(f"{layer}_{name}")

        arrow_table = df.toArrow()   # Spark 4: JVM -> Arrow directly, no pandas round-trip
        self.con.execute(f"CREATE SCHEMA IF NOT EXISTS {layer}")
        self.con.register("_incoming", arrow_table)
        self.con.execute(f"CREATE OR REPLACE TABLE {layer}.{name} AS SELECT * FROM _incoming")
        self.con.unregister("_incoming")
        return arrow_table.num_rows

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.table(f"{layer}_{name}")

    def close(self) -> None:
        self.con.close()
