# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold
# MAGIC Business-level tables defined in SQL (`src/freebie_etl/sql/gold/*.sql`):
# MAGIC dimensions, the API's serving table (liquid-clustered by lat/lon), and analytics summaries.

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
from freebie_etl.gold import run_gold
from freebie_etl.sinks import DatabricksSink

settings = Settings.databricks(catalog=catalog, schema_prefix=prefix)
counts = run_gold(spark, settings, DatabricksSink(spark, settings))

for table, n in counts.items():
    print(f"{settings.table('gold', table):<55} {n:>5} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify liquid clustering on the serving table

# COMMAND ----------

display(spark.sql(f"DESCRIBE DETAIL {settings.table('gold', 'offer_locations')}")
        .select("name", "clusteringColumns", "numFiles", "sizeInBytes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Birthday value by category

# COMMAND ----------

display(spark.table(settings.table("gold", "category_summary")).orderBy("value_rank"))
