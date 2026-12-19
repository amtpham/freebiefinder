"""
Gold: business-level tables, defined entirely in SQL (src/freebie_etl/sql/gold/*.sql).

Python's only job here is orchestration: render each SELECT for the current environment,
run it, and hand the result to the sink. Files run in name order (01_, 02_, ...), which is
dependency order -- later tables read earlier ones via ${gold}.

Why SQL for gold: these are business definitions ("potential value per city"), and SQL
is the language analysts, reviewers and Databricks SQL dashboards all share.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from freebie_etl.config import Settings

SQL_DIR = Path(__file__).parent / "sql" / "gold"


@dataclass(frozen=True)
class GoldTable:
    name: str
    comment: str
    cluster_by: tuple[str, ...] = ()

    @property
    def sql_file(self) -> Path:
        matches = sorted(SQL_DIR.glob(f"*_{self.name}.sql"))
        assert len(matches) == 1, f"expected exactly one SQL file for {self.name}, got {matches}"
        return matches[0]


GOLD_TABLES = (
    GoldTable("dim_brand", "One row per master brand, with offer/store coverage."),
    GoldTable("dim_location", "One row per validated, deduplicated store."),
    GoldTable("dim_offer", "One row per birthday offer, merged across sources."),
    GoldTable("offer_locations", "Serving table for the API: one row per (offer, store).",
              cluster_by=("latitude", "longitude")),
    GoldTable("category_summary", "Birthday offer value by category."),
    GoldTable("city_coverage", "Potential birthday value per city (each brand counted once)."),
)


def render(table: GoldTable, settings: Settings) -> str:
    return settings.render_sql(table.sql_file.read_text(encoding="utf-8"))


def run_gold(spark: SparkSession, settings: Settings, sink) -> dict[str, int]:
    counts = {}
    for t in GOLD_TABLES:
        df = spark.sql(render(t, settings))
        counts[t.name] = sink.write(df, "gold", t.name, comment=t.comment, cluster_by=t.cluster_by)
    return counts
