# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze
# MAGIC Incrementally ingests new raw files with **Auto Loader** into Delta tables.
# MAGIC All logic lives in `src/freebie_etl/bronze.py` (unit-tested locally); this notebook
# MAGIC only wires it to Unity Catalog.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "freebie")
dbutils.widgets.text("bundle_root", "")

catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
bundle_root = dbutils.widgets.get("bundle_root")

# Make the repo's src/ importable (the bundle syncs it next to the notebooks).
import sys
sys.path.insert(0, f"{bundle_root}/src")

# COMMAND ----------

from freebie_etl.bronze import run_bronze
from freebie_etl.config import Settings
from freebie_etl.sinks import DatabricksSink

settings = Settings.databricks(catalog=catalog, schema_prefix=prefix)
counts = run_bronze(spark, settings, DatabricksSink(spark, settings))

for table, n in counts.items():
    print(f"{settings.table('bronze', table):<55} {n:>5} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Peek at lineage
# MAGIC Every bronze row knows which file it came from and when it landed.

# COMMAND ----------

display(spark.sql(f"""
  SELECT _source_system, _source_file, count(*) AS rows, max(_ingested_at) AS last_ingested
  FROM (
    SELECT _source_system, _source_file, _ingested_at FROM {settings.table('bronze', 'partner_promotions')}
    UNION ALL SELECT _source_system, _source_file, _ingested_at FROM {settings.table('bronze', 'crowd_promotions')}
    UNION ALL SELECT _source_system, _source_file, _ingested_at FROM {settings.table('bronze', 'store_locations')}
  ) GROUP BY ALL
"""))
