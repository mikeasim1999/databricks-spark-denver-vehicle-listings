# Databricks notebook source
# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Runtime params (from the orchestrator)
dbutils.widgets.text("initLoad", "false", "Initial Load Flag")
dbutils.widgets.text("incrementalInterval", "14", "Incremental Interval (days)")
dbutils.widgets.text("env", "dev", "Environment")

init_load = dbutils.widgets.get("initLoad").strip().lower() in ("true", "t", "yes", "y", "1", "on")
incremental_interval = 9999 if init_load else int(dbutils.widgets.get("incrementalInterval").strip())

try:
    run_id = dbutils.widgets.get("run_id")
    if not run_id:
        run_id = f"manual_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
except Exception:
    run_id = f"manual_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

# env to CATALOG
env = dbutils.widgets.get("env").strip().lower()
CATALOG = "analytics_lakehouse" if env in ("prod", "p", "pr") else "analytics_lakehouse_dev"

logger.info(f"env={env} | CATALOG={CATALOG} | run_id={run_id} | {'INITIAL' if init_load else 'INCREMENTAL'} | interval={incremental_interval}")

# Engine controls
SOURCE_SCHEMA = "silver"
TARGET_SCHEMA = "gold"
DATA_SOURCE   = "DVL"
QUERY_PATH    = "../../queries/gold"
MAX_PARALLEL_JOBS = 4

tables = [
    "daily_listings",
    "dealers",
    "vehicles",
    "vehicle_listings"
]
keys   = {
    "daily_listings": ["transaction_listing_id"],
    "vehicles": ["vehicle_id"],
    "vehicle_listings": ["vin"]
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## ETL

# COMMAND ----------

# MAGIC %run ../pyspark_runner
