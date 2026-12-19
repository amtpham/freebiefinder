# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver
# MAGIC Cleans, conforms and deduplicates bronze into silver entities, with a quarantine for
# MAGIC every rejected row and a `dq_results` table of rule pass/fail counts.
# MAGIC Logic: `src/freebie_etl/silver.py` (+ `normalize.py`, `quality.py`), unit-tested locally.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "freebie")
dbutils.widgets.text("bundle_root", "")

catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
bundle_root = dbutils.widgets.get("bundle_root")

import sys
sys.path.insert(0, f"{bundle_root}/src")

# COMMAND ----------

from freebie_etl.config import Settings
from freebie_etl.silver import run_silver
from freebie_etl.sinks import DatabricksSink

settings = Settings.databricks(catalog=catalog, schema_prefix=prefix)
counts = run_silver(spark, settings, DatabricksSink(spark, settings))

for table, n in counts.items():
    print(f"{settings.table('silver', table):<55} {n:>5} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data quality this run

# COMMAND ----------

display(spark.table(settings.table("silver", "dq_results")).orderBy("table_name", "severity"))

# COMMAND ----------

# Fail the task if quarantine grows unexpectedly -- a cheap circuit breaker so bad upstream
# data can't silently starve gold. Threshold: >20% of location rows rejected.
q = spark.table(settings.table("silver", "quarantine")).filter("source_table = 'store_locations'").count()
total = spark.table(settings.table("bronze", "store_locations")).count()
assert q <= 0.2 * total, f"{q}/{total} store locations quarantined -- investigate upstream data"
