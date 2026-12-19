# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates the Unity Catalog schemas and the landing volume, then drops the seed files
# MAGIC into the volume -- simulating upstream systems delivering files.
# MAGIC
# MAGIC Idempotent: safe to run any number of times.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "freebie")
dbutils.widgets.text("bundle_root", "")

catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
bundle_root = dbutils.widgets.get("bundle_root")

# COMMAND ----------

LAYER_COMMENTS = {
    "bronze": "Raw data as received + lineage metadata. Append-only.",
    "silver": "Cleaned, conformed, deduplicated entities + quarantine.",
    "gold": "Business-level star schema and serving tables for the API.",
}
for layer, comment in LAYER_COMMENTS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{prefix}_{layer} COMMENT '{comment}'")

spark.sql(f"""
  CREATE VOLUME IF NOT EXISTS {catalog}.{prefix}_bronze.landing
  COMMENT 'Landing zone: one folder per upstream source. Auto Loader reads from here.'
""")
spark.sql(f"""
  CREATE VOLUME IF NOT EXISTS {catalog}.{prefix}_bronze.pipeline_state
  COMMENT 'Streaming checkpoints + Auto Loader schema tracking. Pipeline state, not data.'
""")

# COMMAND ----------

# Copy seed files from the deployed bundle into the volume. Unity Catalog volumes are
# mounted at /Volumes/..., so plain Python file APIs work on them.
# Existing files are NOT overwritten: in real life, upstream drops new files; it doesn't
# rewrite old ones, and Auto Loader ignores rewritten files by default.
import os
import shutil

landing = f"/Volumes/{catalog}/{prefix}_bronze/landing"
copies = {
    f"{bundle_root}/data/raw/partner_feed": f"{landing}/partner_feed",
    f"{bundle_root}/data/raw/crowdsourced": f"{landing}/crowdsourced",
    f"{bundle_root}/data/raw/store_locator": f"{landing}/store_locator",
    f"{bundle_root}/data/reference": f"{landing}/reference",
}
for src_dir, dst_dir in copies.items():
    os.makedirs(dst_dir, exist_ok=True)
    for name in os.listdir(src_dir):
        dst = f"{dst_dir}/{name}"
        if not os.path.exists(dst):
            shutil.copy(f"{src_dir}/{name}", dst)
            print(f"landed  {dst}")
        else:
            print(f"exists  {dst}")
