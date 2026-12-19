"""
Bronze: land raw data *as received*, plus lineage metadata. No cleaning, no typing.

Rules this layer follows (and why):
  1. Everything stays a string. Typing ("$7.00" -> 7.0) is a business rule that can be
     wrong; if it lives in bronze, a parsing bug loses data. In silver it's re-runnable.
  2. JSON is landed as the raw line (`raw_payload`), parsed in silver. Nested JSON with
     schema drift is the #1 cause of ingestion failures; storing the payload verbatim
     means bronze can never reject a record, and silver can re-parse history anytime.
  3. Every row records where it came from (_source_file, _ingested_at, ...), so any
     silver/gold value can be traced back to a file.
  4. Only *structural* changes: column names are made Delta-safe ("Est. Value" ->
     est_value) because Delta rejects spaces and some punctuation in column names.

Two read modes share one projection:
  batch  - spark.read           (local runs, tests, backfills)
  stream - Auto Loader          (Databricks: only new files are processed each run)
"""

from __future__ import annotations

import re
from pathlib import Path
from dataclasses import dataclass, field

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from freebie_etl.config import Settings


@dataclass(frozen=True)
class RawSource:
    table: str            # bronze table name
    folder: str           # landing sub-folder (one per source)
    fmt: str              # "csv" or "json"
    source_system: str    # lineage tag
    options: dict = field(default_factory=dict)


CSV_OPTIONS = {
    "header": "true",
    "inferSchema": "false",   # rule 1: all strings
    "mode": "PERMISSIVE",     # malformed rows -> nulls, never a failed job
    "escape": '"',            # "Oct 29, 2026" contains a comma inside quotes
    "encoding": "UTF-8",
}

RAW_SOURCES = (
    RawSource("partner_promotions", "partner_feed", "csv", "partner_feed", CSV_OPTIONS),
    RawSource("crowd_promotions", "crowdsourced", "json", "crowdsourced"),
    RawSource("store_locations", "store_locator", "csv", "store_locator", CSV_OPTIONS),
)

# Small, curated, fully replaced each run -> plain batch read, no Auto Loader needed.
REFERENCE_FILES = {"ref_brands": "brands.csv", "ref_brand_aliases": "brand_aliases.csv"}


def sanitize_column_name(name: str) -> str:
    """'Est. Value' -> 'est_value', 'Signup Lead (days)' -> 'signup_lead_days'."""
    cleaned = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()
    return cleaned or "unnamed"


def _project(df: DataFrame, src: RawSource) -> DataFrame:
    """Shared by batch and stream: rename to Delta-safe names + attach lineage metadata.

    `_metadata` is a hidden column that file sources (and Auto Loader) expose; it must be
    selected in the same projection as the scan, before any rename/select hides it.
    """
    if src.fmt == "json":
        data_cols: list[Column] = [F.col("value").alias("raw_payload")]
    else:
        data_cols = [F.col(f"`{c}`").alias(sanitize_column_name(c)) for c in df.columns if c != "_rescued_data"]
        # Auto Loader adds _rescued_data (values that didn't fit the schema). Batch reads
        # don't, so add it as null: both modes then produce the identical bronze schema.
        data_cols.append(F.col("_rescued_data") if "_rescued_data" in df.columns
                         else F.lit(None).cast("string").alias("_rescued_data"))

    return df.select(
        *data_cols,
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modified_at"),
        F.lit(src.source_system).alias("_source_system"),
        F.current_timestamp().alias("_ingested_at"),
    )


def _reader_format(src: RawSource) -> str:
    # JSON Lines are read as plain text: one record per line, kept verbatim (rule 2).
    return "text" if src.fmt == "json" else src.fmt


def _batch_paths(folder: str) -> str | list[str]:
    """Hand Spark explicit file paths when the folder is on local disk.

    Spark lists directories through Hadoop, which on Windows needs native binaries
    (winutils.exe / hadoop.dll). Listing in Python sidesteps that; Spark only needs
    to open individual files. Remote/cloud paths are passed through unchanged.
    """
    p = Path(folder)
    if p.is_dir():
        files = sorted(f.as_posix() for f in p.iterdir() if f.is_file() and not f.name.startswith((".", "_")))
        if not files:
            raise FileNotFoundError(f"No raw files in {folder}")
        return files
    return folder


def read_batch(spark: SparkSession, src: RawSource, settings: Settings) -> DataFrame:
    reader = spark.read.format(_reader_format(src)).options(**src.options)
    return _project(reader.load(_batch_paths(f"{settings.landing_root}/{src.folder}")), src)


def read_stream(spark: SparkSession, src: RawSource, settings: Settings) -> DataFrame:
    """Auto Loader (Databricks only). Tracks which files it has already ingested in the
    checkpoint, so re-running the job never double-loads a file."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", _reader_format(src))
        .option("cloudFiles.schemaLocation", f"{settings.checkpoint_root}/schemas/{src.table}")
        .options(**src.options)
    )
    if src.fmt == "csv":
        # Schema inference/evolution only applies to CSV. The JSON source is read as
        # `text`, whose schema is fixed (one `value` column) -- it can't drift.
        reader = (reader
                  .option("cloudFiles.inferColumnTypes", "false")             # rule 1
                  .option("cloudFiles.schemaEvolutionMode", "addNewColumns"))  # new column -> new bronze column
    return _project(reader.load(f"{settings.landing_root}/{src.folder}"), src)


def read_reference(spark: SparkSession, settings: Settings) -> dict[str, DataFrame]:
    out = {}
    for table, filename in REFERENCE_FILES.items():
        df = spark.read.options(**CSV_OPTIONS).csv(f"{settings.reference_root}/{filename}")
        out[table] = df.select(
            *[F.col(c).alias(sanitize_column_name(c)) for c in df.columns],
            F.current_timestamp().alias("_ingested_at"),
        )
    return out


def run_bronze(spark: SparkSession, settings: Settings, sink) -> dict[str, int]:
    """Ingest every raw source + reference file. Returns {table: row_count}."""
    counts: dict[str, int] = {}
    for src in RAW_SOURCES:
        if settings.streaming:
            counts[src.table] = sink.write_stream(read_stream(spark, src, settings), "bronze", src.table)
        else:
            counts[src.table] = sink.write(read_batch(spark, src, settings), "bronze", src.table)
    for table, df in read_reference(spark, settings).items():
        counts[table] = sink.write(df, "bronze", table)
    return counts
