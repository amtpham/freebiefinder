"""
A small data-quality framework: named rules, written as SQL boolean expressions.

    Rule("has_coordinates", "latitude IS NOT NULL AND longitude IS NOT NULL")

severity="error" -> the row fails and is quarantined (with every failed rule listed)
severity="warn"  -> the row passes, but the failure is counted in dq_results

This deliberately mirrors Databricks Lakeflow Declarative Pipelines (DLT) expectations
(@dlt.expect_or_drop / @dlt.expect), so porting is mechanical -- but it runs anywhere
Spark runs, including local unit tests.

Principle: row-level problems are quarantined, never silently dropped. Every bronze row
ends up in exactly one place: silver, quarantine, or a counted duplicate.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    condition: str          # SQL boolean; TRUE means the row passes
    severity: str = "error"  # "error" | "warn"

    def failed(self):
        # NULL counts as failure: "unknown" must never sneak through as valid.
        return ~F.coalesce(F.expr(self.condition), F.lit(False))


def evaluate(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Adds _dq_errors / _dq_warnings: arrays of the rule names each row failed."""
    def failures(severity: str):
        return F.array_compact(F.array(*[
            F.when(r.failed(), F.lit(r.name)) for r in rules if r.severity == severity
        ] or [F.lit(None).cast("string")]))
    return df.withColumn("_dq_errors", failures("error")).withColumn("_dq_warnings", failures("warn"))


def split(evaluated: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valid rows, rejected rows)."""
    ok = F.size("_dq_errors") == 0
    return evaluated.filter(ok), evaluated.filter(~ok)


def to_quarantine(rejected: DataFrame, source_table: str, key_col: str) -> DataFrame:
    """Uniform quarantine shape across all entities, so one table holds every reject."""
    return rejected.select(
        F.lit(source_table).alias("source_table"),
        F.col(key_col).cast("string").alias("source_key"),
        F.col("_dq_errors").alias("reasons"),
        F.col("_raw_record").alias("raw_record"),
        F.col("_source_file").alias("source_file"),
        F.current_timestamp().alias("quarantined_at"),
    )


def summarize(evaluated: DataFrame, table: str, rules: list[Rule]) -> DataFrame:
    """One row per rule: how many rows failed it. Written to silver.dq_results so data
    quality is queryable (and chartable on a dashboard) over time."""
    aggs = [F.count(F.lit(1)).alias("_total")]
    for r in rules:
        col = "_dq_errors" if r.severity == "error" else "_dq_warnings"
        aggs.append(F.sum(F.array_contains(col, r.name).cast("int")).alias(r.name))
    wide = evaluated.agg(*aggs)
    return wide.select(F.explode(F.array(*[
        F.struct(F.lit(table).alias("table_name"), F.lit(r.name).alias("check_name"),
                 F.lit(r.severity).alias("severity"), F.col(r.name).cast("long").alias("failed_rows"),
                 F.col("_total").cast("long").alias("total_rows"))
        for r in rules
    ])).alias("s")).select("s.*")
