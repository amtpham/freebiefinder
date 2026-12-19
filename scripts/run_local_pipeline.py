"""
Run the medallion pipeline locally: same transforms as Databricks, output to DuckDB.

    python scripts/run_local_pipeline.py            # all layers built so far
    duckdb data/local/freebie.duckdb                # then inspect, e.g.:
      SELECT * FROM bronze.store_locations LIMIT 5;
"""

from __future__ import annotations

import time

from freebie_etl.bronze import run_bronze
from freebie_etl.gold import run_gold
from freebie_etl.config import REPO_ROOT, Settings
from freebie_etl.silver import run_silver
from freebie_etl.sinks import LocalSink
from freebie_etl.spark_session import get_spark

DUCKDB_PATH = REPO_ROOT / "data" / "local" / "freebie.duckdb"


def main() -> None:
    settings = Settings.local()
    spark = get_spark("freebie-local")
    sink = LocalSink(spark, DUCKDB_PATH)
    try:
        for layer, run in [("bronze", run_bronze), ("silver", run_silver), ("gold", run_gold)]:
            t0 = time.perf_counter()
            counts = run(spark, settings, sink)
            print(f"\n[{layer}] {time.perf_counter() - t0:.1f}s")
            for table, n in counts.items():
                print(f"  {layer}.{table:<22} {n:>5} rows")
        print(f"\nDuckDB: {DUCKDB_PATH}")
    finally:
        sink.close()
        spark.stop()


if __name__ == "__main__":
    main()
