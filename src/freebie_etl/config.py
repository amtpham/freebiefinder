"""
Where things live, in one place.

The pipeline code never hard-codes a table name or path. It asks Settings, so the
same transforms run against Unity Catalog on Databricks or against local files.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

LAYERS = ("bronze", "silver", "gold")
REPO_ROOT = Path(__file__).resolve().parents[2]


def on_databricks() -> bool:
    """Databricks sets this env var on every cluster and serverless environment."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


@dataclass(frozen=True)
class Settings:
    catalog: str              # Unity Catalog catalog (unused locally)
    schema_prefix: str        # schemas become <prefix>_bronze / _silver / _gold
    landing_root: str         # one sub-folder per raw source
    reference_root: str       # curated reference data (brands, aliases)
    checkpoint_root: str | None = None   # Auto Loader / streaming state (Databricks only)
    streaming: bool = False   # True -> Auto Loader incremental ingest; False -> batch read

    def schema(self, layer: str) -> str:
        assert layer in LAYERS, layer
        return f"{self.catalog}.{self.schema_prefix}_{layer}"

    def table(self, layer: str, name: str) -> str:
        return f"{self.schema(layer)}.{name}"

    @property
    def is_local(self) -> bool:
        return self.catalog == "local"

    def render_sql(self, sql: str) -> str:
        """SQL files reference tables as ${silver}.offers. Resolve to
        workspace.freebie_silver.offers on Databricks, or the temp view silver_offers locally."""
        for layer in LAYERS:
            sql = sql.replace(f"${{{layer}}}.", f"{layer}_" if self.is_local else f"{self.schema(layer)}.")
        return sql

    @classmethod
    def databricks(cls, catalog: str = "workspace", schema_prefix: str = "freebie") -> "Settings":
        # UC paths are always /Volumes/<catalog>/<schema>/<volume>/...
        # Data (landing) and pipeline state (checkpoints) live in separate volumes.
        bronze = f"/Volumes/{catalog}/{schema_prefix}_bronze"
        return cls(
            catalog=catalog,
            schema_prefix=schema_prefix,
            landing_root=f"{bronze}/landing",
            reference_root=f"{bronze}/landing/reference",
            checkpoint_root=f"{bronze}/pipeline_state/checkpoints",
            streaming=True,
        )

    @classmethod
    def local(cls, repo_root: Path = REPO_ROOT) -> "Settings":
        return cls(
            catalog="local",
            schema_prefix="freebie",
            landing_root=(repo_root / "data" / "raw").as_posix(),
            reference_root=(repo_root / "data" / "reference").as_posix(),
        )
