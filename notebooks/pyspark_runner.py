# Databricks notebook source
# MAGIC %md
# MAGIC # Silver / Gold Runner — Databricks (serverless)
# MAGIC
# MAGIC Universal engine for Bronze→Silver and Silver→Gold workloads. Holds every helper,
# MAGIC the per-table ETL function, the execution loop, the summary and the clean exit.
# MAGIC
# MAGIC **Usage:** each workload notebook defines a CONFIG cell, then calls this engine with
# MAGIC a single `%run`:
# MAGIC
# MAGIC ```python
# MAGIC # Cell 1 — CONFIG (see contract below). MUST run before the %run.
# MAGIC tables = [...]; keys = {...}; SOURCE_SCHEMA = "bronze"; TARGET_SCHEMA = "silver"; ...
# MAGIC
# MAGIC # Cell 2
# MAGIC %run ../../shared_functions/silver_gold_runner_databricks
# MAGIC ```
# MAGIC
# MAGIC `%run` executes these cells in the caller's namespace, so the engine sees your config
# MAGIC and runs top-to-bottom (including the final execution + summary + exit).
# MAGIC
# MAGIC ---
# MAGIC ### Config contract — the caller MUST define these before the `%run`
# MAGIC
# MAGIC | Variable | Type | Meaning |
# MAGIC |---|---|---|
# MAGIC | `tables` | `list[str]` | tables to process; each needs a `<name>.sql` file |
# MAGIC | `keys` | `dict[str, list[str]]` | merge/PK columns per table (absent/empty ⇒ full-load only) |
# MAGIC | `full_load_tables` | `list[str]` | always OVERWRITE, even on incremental runs |
# MAGIC | `statement_tables` | `list[str]` | run the `.sql` file as-is (MERGE/DELETE); capture affected-row metrics |
# MAGIC | `cluster_tables` | `list[str]` | tables on which to enforce liquid clustering |
# MAGIC | `cluster_cols` | `dict[str, list[str]]` | desired `CLUSTER BY` columns per table |
# MAGIC | `table_stages` | `list[list[str]]` | dependency stages; stage 1 = everything not listed, then these in order |
# MAGIC | `dq_exempt_tables` | `list[str]` | skip all DQ checks for these |
# MAGIC | `modified_cols` | `list[str]` | candidate "last modified" columns, first match wins (watermark source) |
# MAGIC | `SOURCE_SCHEMA` | `str` | source schema (e.g. `bronze`) — referenced by your SQL as `{SOURCE_SCHEMA}` |
# MAGIC | `TARGET_SCHEMA` | `str` | target schema (e.g. `silver` / `gold`) |
# MAGIC | `DATA_SOURCE` | `str` | data-source tag used to pull DQ rules |
# MAGIC | `QUERY_PATH` | `str` | absolute Workspace path to the folder of `.sql` files (GitHub-synced) |
# MAGIC | `QUERY_PREFIX` | `str` | optional filename prefix filter (default `""`) |
# MAGIC | `INCREMENTAL_DELIMITER` | `str` | optional; default `-- << INCREMENTAL >> --` (matches current Databricks SQL) |
# MAGIC | `MAX_PARALLEL_JOBS` | `int` | optional; default `4` |
# MAGIC | `WATERMARK_DEFAULT` | `str` | optional; default `1999-01-01 00:00:00` |
# MAGIC
# MAGIC The **container** notebook also provides the runtime params + catalog, before the `%run`:
# MAGIC `init_load` (bool), `incremental_interval` (int), `CATALOG` (str), `run_id` (str).
# MAGIC The engine reads them — it no longer creates widgets or resolves `env` itself.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import os
import glob
import re
import uuid
import logging
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
from pyspark.sql.functions import col
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, LongType, DoubleType,
)
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Schema evolution is requested PER OPERATION, never via a session conf:
# spark.databricks.delta.schema.autoMerge.enabled is blocked on serverless (CONFIG_NOT_AVAILABLE).
#   OVERWRITE (full load)  -> .option("overwriteSchema", "true")
#   MERGE     (incremental) -> .withSchemaEvolution()
# So new columns you add to the SQL still flow through silently, with no session conf.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Controls come from the container notebook
# MAGIC
# MAGIC The workload notebook defines params, catalog and config BEFORE the `%run`; the engine
# MAGIC only reads them. Required from the container: `init_load`, `incremental_interval`,
# MAGIC `CATALOG`, `run_id` (plus the config-contract vars). The validation cell below enforces it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Config defaults + validation

# COMMAND ----------

# Optional config knobs get safe defaults if the caller didn't set them.
QUERY_PREFIX = globals().get("QUERY_PREFIX", "")
INCREMENTAL_DELIMITER = globals().get("INCREMENTAL_DELIMITER", "-- << INCREMENTAL >> --")
MAX_PARALLEL_JOBS = globals().get("MAX_PARALLEL_JOBS", 4)
RUN_PARALLEL = globals().get("RUN_PARALLEL", True)
WATERMARK_DEFAULT = globals().get("WATERMARK_DEFAULT", (datetime.now() - timedelta(days=incremental_interval)).strftime('%Y-%m-%d %H:%M:%S')) ## default to todays date - specified interval
full_load_tables = globals().get("full_load_tables", [])
statement_tables = globals().get("statement_tables", [])
cluster_tables = globals().get("cluster_tables", [])
cluster_cols = globals().get("cluster_cols", {})
table_stages = globals().get("table_stages", [])
dq_exempt_tables = globals().get("dq_exempt_tables", [])
modified_cols = globals().get("modified_cols", ["last_modified_datetime", "last_modified", "last_modified_date"])

# Required from the container (params + catalog come from there now, not the engine).
_REQUIRED = [
    "tables", "keys", "SOURCE_SCHEMA", "TARGET_SCHEMA", "DATA_SOURCE", "QUERY_PATH", "CATALOG", "init_load", "incremental_interval", "run_id",
]
_missing = [v for v in _REQUIRED if v not in globals()]
if _missing:
    raise ValueError(
        f"CONFIG is incomplete. Define these in the container before the %run: {_missing}. See the config contract at the top of this runner."
    )

logger.info(f"Engine start | Catalog: {CATALOG} | Run ID: {run_id} | Load type: {'INITIAL' if init_load else 'INCREMENTAL'} | incremental_interval={incremental_interval}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Functions

# COMMAND ----------

def find_modified_col(table_name, modified_columns):
    """Metadata-only lookup of the first matching 'modified' column in a table (case-insensitive)."""
    table_cols = {c.lower(): c for c in spark.table(table_name).columns}
    return next((table_cols[c.lower()] for c in modified_columns if c.lower() in table_cols), None)

# COMMAND ----------

def load_sql_queries():
    """
    Read every `<prefix>*.sql` from QUERY_PATH (GitHub-synced Workspace Files) into {table_name: query_text}. Plain Python file IO — reliable on serverless and avoids input_file_name(), which is unsupported on Spark Connect.
    """
    pattern = os.path.join(QUERY_PATH, f"{QUERY_PREFIX}*.sql")
    files = sorted(glob.glob(pattern))
    if not files:
        raise FileNotFoundError(f"No SQL files found at {pattern}")
    queries = {}
    for fp in files:
        table_name = os.path.splitext(os.path.basename(fp))[0]
        with open(fp, "r", encoding="utf-8") as f:
            queries[table_name] = f.read()
    logger.info(f"Loaded {len(queries)} SQL files from {QUERY_PATH}")
    return queries

sql_queries = load_sql_queries()

# COMMAND ----------

# === CONTROL LOG TABLE ===
CONTROL_LOG_TABLE = f"{CATALOG}.{TARGET_SCHEMA}.etl_run_log"

def ensure_control_log_table():
    try:
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {CONTROL_LOG_TABLE} (
                run_id STRING, 
                table_name STRING, 
                start_time TIMESTAMP, 
                end_time TIMESTAMP,
                status STRING, 
                effective_mode STRING, 
                incr_interval LONG,
                source_row_count LONG, 
                target_row_count LONG,
                num_inserted LONG, 
                num_updated LONG, 
                num_deleted LONG, 
                num_copied LONG,
                read_duration_seconds DOUBLE, 
                write_duration_seconds DOUBLE, 
                duration_seconds DOUBLE,
                error_message STRING
            ) USING DELTA
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
        """)
        logger.info(f"Control log table ready: {CONTROL_LOG_TABLE}")
    except Exception as e:
        logger.error(f"Failed to create control log table {CONTROL_LOG_TABLE}: {e}")
        raise

def log_run(run_id, table_name, status, effective_mode, incr_interval, start_time, source_row_count=None, target_row_count=None, num_inserted=None, num_updated=None, num_deleted=None, 
            num_copied=None, read_duration=None, write_duration=None, duration=None, error=None):
    """Append one row to the control table with an explicit schema (no inference surprises)."""
    try:
        log_row = (run_id, table_name, start_time, datetime.now(), status, effective_mode,  incr_interval, source_row_count, target_row_count, num_inserted, num_updated, num_deleted, 
                    num_copied,  read_duration, write_duration, duration, error)
        schema = StructType([
            StructField("run_id", StringType(), True),
            StructField("table_name", StringType(), True),
            StructField("start_time", TimestampType(), True),
            StructField("end_time", TimestampType(), True),
            StructField("status", StringType(), True),
            StructField("effective_mode", StringType(), True),
            StructField("incr_interval", LongType(), True),
            StructField("source_row_count", LongType(), True),
            StructField("target_row_count", LongType(), True),
            StructField("num_inserted", LongType(), True),
            StructField("num_updated", LongType(), True),
            StructField("num_deleted", LongType(), True),
            StructField("num_copied", LongType(), True),
            StructField("read_duration_seconds", DoubleType(), True),
            StructField("write_duration_seconds", DoubleType(), True),
            StructField("duration_seconds", DoubleType(), True),
            StructField("error_message", StringType(), True),
        ])
        spark.createDataFrame([log_row], schema).write.mode("append").saveAsTable(CONTROL_LOG_TABLE)
        logger.info(f"Logged {status} for {table_name} | Duration: {(duration or 0.0):.2f}s")
    except Exception as log_e:
        logger.error(f"Logging failed for {table_name}: {log_e}")  # never crash the ETL on logging

# COMMAND ----------

def ensure_clustering(table_name):
    """Enforce liquid clustering (CLUSTER BY) to match cluster_cols. Returns True if it changed."""
    desired = cluster_cols.get(table_name)
    if desired is None:
        logger.info(f"No clustering config for {table_name}, leaving as-is")
        return False

    full_name = f"{CATALOG}.{TARGET_SCHEMA}.{table_name}"
    current = spark.sql(f"DESCRIBE DETAIL {full_name}").select("clusteringColumns").collect()[0]["clusteringColumns"] or []

    table_columns = spark.table(full_name).columns
    missing = [c for c in desired if c not in table_columns]
    if missing:
        raise ValueError(f"Clustering config for {table_name} references missing columns: {missing}")

    to_add = [c for c in desired if c not in current]
    to_remove = [c for c in current if c not in desired]
    if not (to_add or to_remove):
        logger.info(f"Clustering already correct for {table_name}: {current}")
        return False

    cols_sql = ", ".join(f"`{c}`" for c in desired)
    spark.sql(f"ALTER TABLE {full_name} CLUSTER BY ({cols_sql})")
    logger.info(f"Clustering for {table_name}: {current} -> {desired}")
    return True

# COMMAND ----------

WATERMARK_TABLE = f"{CATALOG}.{TARGET_SCHEMA}.etl_watermark"

def ensure_watermark_table():
    try:
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} (
                table_name STRING, 
                watermark_column STRING, 
                watermark_value TIMESTAMP,
                run_id STRING,
                updated_at TIMESTAMP
            ) USING DELTA
        """)
        logger.info(f"Watermark table ready: {WATERMARK_TABLE}")
    except Exception as e:
        logger.error(f"Failed to create {WATERMARK_TABLE}: {e}")
        raise

def get_watermarks() -> dict:
    """Bulk-load all watermarks once per run as {table_name: 'YYYY-MM-DD HH:MM:SS.ffffff'}."""
    try:
        rows = spark.table(WATERMARK_TABLE).select("table_name", "watermark_value").collect()
        return {r["table_name"]: r["watermark_value"].strftime("%Y-%m-%d %H:%M:%S.%f") for r in rows if r["watermark_value"] is not None}
    except Exception as e:
        msg = str(e).split("\n", 1)[0]  # first line only
        logger.warning(f"Could not load watermarks; tables that need one will be forced to full load: {msg}")
        return {}

def calc_new_watermark(table_name: str):
    """
    Max modified value in the target after a write, or None if no modified column / empty / error.
    Stores the bare table_name as the key (so get_watermarks can find it) but queries the fully-qualified target table.
    """
    target_table = f"{CATALOG}.{TARGET_SCHEMA}.{table_name}"

    try:
        wm_col = find_modified_col(target_table, modified_cols)
        if wm_col is None:
            logger.info(f"{table_name}: no modified column found and could not calculate watermark, moving on")
            return None
        max_val = spark.sql(f"SELECT max(CAST(`{wm_col}` AS TIMESTAMP)) FROM {target_table}").collect()[0][0]
        if max_val is None:
            return None
        return {"table_name": table_name, "watermark_column": wm_col, "watermark_value": max_val}
    except Exception as e:
        msg = str(e).split("\n", 1)[0]  # first line only — no JVM stacktrace
        logger.warning(f"{table_name}: could not calculate watermark: {msg}")
        return None

def update_watermarks(results, run_id):
    """One MERGE for all new watermarks, from the main thread, after the run."""
    new_wms = [r["new_watermark"] for r in results
               if r.get("success") and not r.get("skipped", False) and r.get("new_watermark")]
    if not new_wms:
        logger.info("No watermarks to update")
        return
    schema = StructType([
        StructField("table_name", StringType()),
        StructField("watermark_column", StringType()),
        StructField("watermark_value", TimestampType()),
        StructField("run_id", StringType()),
        StructField("updated_at", TimestampType()),
    ])
    now = datetime.now()
    rows = [(w["table_name"], w["watermark_column"], w["watermark_value"], run_id, now) for w in new_wms]
    try:
        updates_df = spark.createDataFrame(rows, schema)
        (DeltaTable.forName(spark, WATERMARK_TABLE).alias("t")
            .merge(updates_df.alias("s"), "t.table_name = s.table_name")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        logger.info(f"Updated {len(new_wms)} watermarks")
    except Exception as e:
        logger.error(f"Failed to update watermarks: {e}")  # not fatal — next run re-derives safely

# COMMAND ----------

def pull_data_quality_checks(source):
    """Load active DQ rules for a data source once, and cache."""
    try:
        df = spark.sql(f"""
            SELECT table_name, rule_name, description, expression, UPPER(TRIM(severity)) AS severity
            FROM {CATALOG}.{TARGET_SCHEMA}.data_quality_checks
            WHERE data_source = '{source}' AND is_active = TRUE
        """)
        logger.info(f"Loaded data quality checks for {source}")
        return df
    except Exception as e:
        logger.error(f"Failed to load data quality checks for {source}: {e}")
        raise

data_quality_checks_df = pull_data_quality_checks(DATA_SOURCE).cache()

def build_dq_rules(table_name):
    """Auto PK NOT-NULL + UNIQUE from `keys`, plus active rules from data_quality_checks."""
    rules = []
    pk = keys.get(table_name, [])
    if pk:
        pk_cols = ", ".join(f"`{c}`" for c in pk)
        rules.append({
            "rule_name": "auto_pk_not_null",
            "description": f"Auto: primary key {pk} has no NULLs",
            "expression": "SELECT * FROM {model} WHERE " + " OR ".join(f"`{c}` IS NULL" for c in pk),
            "severity": "CRITICAL",
        })
        rules.append({
            "rule_name": "auto_pk_unique",
            "description": f"Auto: primary key {pk} is unique",
            "expression": f"SELECT {pk_cols} FROM {{model}} GROUP BY {pk_cols} HAVING COUNT(*) > 1",
            "severity": "CRITICAL",
        })
    rules += [r.asDict() for r in data_quality_checks_df.filter(col("table_name") == table_name).collect()]
    return rules

# COMMAND ----------

# === DQ SQL GUARD: a rule must be a single read-only SELECT/WITH over {model} ===
DQ_COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)
DQ_LITERALS = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`")
DQ_WRITE_WORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|CREATE|TRUNCATE|OPTIMIZE|VACUUM|RESTORE)\b", re.IGNORECASE)

def validate_dq_sql(table, rule_name, sql):
    code = DQ_LITERALS.sub("x", DQ_COMMENTS.sub(" ", sql or ""))
    if not re.match(r"\s*(SELECT|WITH)\b", code, re.IGNORECASE):
        raise ValueError(f"DQ rule {table}.{rule_name} must start with SELECT or WITH")
    bad = DQ_WRITE_WORDS.search(code)
    if bad:
        raise ValueError(f"DQ rule {table}.{rule_name} contains '{bad.group(1).upper()}'; read-only only")
    if "{model}" not in sql:
        raise ValueError(f"DQ rule {table}.{rule_name} does not reference {{model}}")

# COMMAND ----------

# === DQ LOG TABLE: one row per rule per table per run ===
DQ_LOG_TABLE = f"{CATALOG}.{TARGET_SCHEMA}.etl_data_quality_log"
DQ_LOG_SCHEMA = StructType([
    StructField("run_id", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("rule_name", StringType(), True),
    StructField("description", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("status", StringType(), True),
    StructField("fail_count", LongType(), True),
    StructField("expression", StringType(), True),
    StructField("check_time", TimestampType(), True),
    StructField("duration_seconds", DoubleType(), True),
    StructField("error_message", StringType(), True),
])

def ensure_dq_log_table():
    try:
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {DQ_LOG_TABLE} (
                run_id STRING, data_source STRING, table_name STRING, rule_name STRING,
                description STRING, severity STRING, status STRING, fail_count LONG,
                expression STRING, check_time TIMESTAMP, duration_seconds DOUBLE, error_message STRING
            ) USING DELTA
        """)
        logger.info(f"DQ log table ready: {DQ_LOG_TABLE}")
    except Exception as e:
        logger.error(f"Failed to create {DQ_LOG_TABLE}: {e}")
        raise

def write_dq_log(log_rows, table):
    if not log_rows:
        return
    try:
        spark.createDataFrame(log_rows, DQ_LOG_SCHEMA).write.mode("append").saveAsTable(DQ_LOG_TABLE)
    except Exception as e:
        logger.error(f"DQ logging failed for {table}: {e}")

# COMMAND ----------

def run_data_quality_checks(dataframe, rules, table, run_id):
    """Each rule returns failing rows; 0 rows = pass. CRITICAL failures raise; WARN counted."""
    if not rules:
        raise ValueError(
            f"{table} has no primary key in `keys` and no active DQ checks for data_source "
            f"'{DATA_SOURCE}'. Add a key, add rules, or add {table} to dq_exempt_tables."
        )
    critical_failures, warning_failures, log_rows = [], [], []
    try:
        for rule in rules:
            name = rule["rule_name"]
            expression = rule["expression"]
            check_start = datetime.now()
            fail_count = None
            try:
                validate_dq_sql(table, name, expression)
                try:
                    fail_count = spark.sql(expression, model=dataframe).count()
                except Exception as e:
                    raise ValueError(f"DQ rule {table}.{name} could not run: {expression} ({e})")
            except Exception as e:
                log_rows.append((run_id, DATA_SOURCE, table, name, rule.get("description"), rule["severity"],
                                 "ERROR", None, expression, check_start,
                                 (datetime.now() - check_start).total_seconds(), str(e)))
                raise

            if fail_count == 0:
                status = "PASS"
                logger.info(f"PASSED {name}")
            elif rule["severity"] == "CRITICAL":
                status = "FAIL"
                critical_failures.append(f"{name} ({fail_count:,})")
                logger.error(f"CRITICAL {name}: {fail_count:,} failures")
            else:
                status = "WARN"
                warning_failures.append(f"{name} ({fail_count:,})")
                logger.warning(f"WARNING {name}: {fail_count:,} failures")

            log_rows.append((run_id, DATA_SOURCE, table, name, rule.get("description"), rule["severity"],
                             status, fail_count, expression, check_start,
                             (datetime.now() - check_start).total_seconds(), None))
    finally:
        write_dq_log(log_rows, table)

    total = len(rules)
    passed = total - len(critical_failures) - len(warning_failures)
    logger.info(f"{table} DQ: {total} checks | {passed} passed | {len(warning_failures)} warn | {len(critical_failures)} critical")
    if critical_failures:
        raise Exception(f"Data quality validation FAILED for {table}: {', '.join(critical_failures)}")
    return len(warning_failures)

# COMMAND ----------

def build_stages(tables, table_stages):
    """First stage = every table not listed in table_stages; then the listed stages in order."""
    staged = [t for stage in table_stages for t in stage]
    unknown = [t for t in staged if t not in tables]
    if unknown:
        raise ValueError(f"table_stages lists tables not in `tables`: {unknown}")
    dupes = {t for t in staged if staged.count(t) > 1}
    if dupes:
        raise ValueError(f"table_stages lists tables more than once: {sorted(dupes)}")
    first_stage = [t for t in tables if t not in staged]
    return [s for s in [first_stage] + table_stages if s]

def optimize_table(table_name, res):
    if table_name in statement_tables or not res.get("success") or res.get("skipped", False):
        return
    tgt = f"{CATALOG}.{TARGET_SCHEMA}.{table_name}"
    sql = f"OPTIMIZE {tgt} FULL" if res.get("clustering_changed") else f"OPTIMIZE {tgt}"
    try:
        spark.sql(sql)
        logger.info(f"{sql} applied")
    except Exception as e:
        logger.warning(f"OPTIMIZE failed for {table_name}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main ETL Function

# COMMAND ----------

def execute_query_and_write(table_name, run_id):
    result = {"table": table_name, "success": False}
    start_time = datetime.now()
    duration = read_duration = write_duration = 0.0
    effective_mode = "unknown"
    num_source = num_target = num_inserted = num_updated = num_deleted = num_copied = 0
    watermark = watermarks.get(table_name, WATERMARK_DEFAULT)

    target_table = f"{CATALOG}.{TARGET_SCHEMA}.{table_name}"

    try:
        raw_sql = sql_queries.get(table_name)
        if raw_sql is None:
            raise ValueError(f"SQL file not found for {table_name}")

        # --- Decide the effective load mode -------------------------------------------------
        effective_init_load = init_load or table_name in full_load_tables

        if not effective_init_load and table_name not in statement_tables:
            if not spark.catalog.tableExists(target_table):
                logger.warning(f"{target_table} does not exist → forcing FULL LOAD")
                effective_init_load = True
            # Databricks guard: incremental SQL needs a watermark but none exists → full load
            elif "{watermark}" in raw_sql and watermarks.get(table_name) is None:
                logger.warning(f"{table_name}: incremental SQL needs a watermark but none in "
                               f"{WATERMARK_TABLE} → forcing FULL LOAD")
                effective_init_load = True
            logger.info(f"{table_name} effective mode = {'FULL LOAD' if effective_init_load else 'INCREMENTAL'}")

        # --- Pick which part of the SQL file to run -----------------------------------------
        if table_name in statement_tables:
            sql_query = raw_sql.strip()
            logger.info(f"{table_name} STATEMENT mode: running SQL file as-is")
        elif effective_init_load:
            if INCREMENTAL_DELIMITER in raw_sql:
                sql_query = raw_sql.split(INCREMENTAL_DELIMITER)[0].strip()
                logger.info(f"{table_name} FULL LOAD: using SQL before '{INCREMENTAL_DELIMITER}'")
            else:
                sql_query = raw_sql.strip()
                logger.warning(f"{table_name} full load but no delimiter → using entire file")
        else:
            sql_query = raw_sql.strip()
            logger.info(f"{table_name} INCREMENTAL: using full SQL file")

        sql_query = sql_query.format(
            CATALOG=CATALOG,
            SOURCE_SCHEMA=SOURCE_SCHEMA,
            TARGET_SCHEMA=TARGET_SCHEMA,
            incrementalInterval=incremental_interval,
            initLoad="true" if effective_init_load else "false",
            watermark=watermark,
        )

        # --- STATEMENT tables: run the SQL as a MERGE/DELETE and capture metrics -------------
        if table_name in statement_tables:
            write_start = datetime.now()
            rows = spark.sql(sql_query).collect()
            m = rows[0].asDict() if rows else {}
            result.update({
                "success": True, "skipped": False,
                "source_row_count": int(m.get("num_affected_rows") or 0),
                "target_row_count": None,
                "num_inserted": int(m.get("num_inserted_rows") or 0),
                "num_updated": int(m.get("num_updated_rows") or 0),
                "num_deleted": int(m.get("num_deleted_rows") or 0),
                "num_copied": 0,
                "duration": (datetime.now() - start_time).total_seconds(),
                "read_duration": 0.0,
                "write_duration": (datetime.now() - write_start).total_seconds(),
                "effective_mode": "statement",
            })
            logger.info(f"{table_name}: inserted={result['num_inserted']:,} "
                        f"updated={result['num_updated']:,} deleted={result['num_deleted']:,}")
            return result

        # --- Read ---------------------------------------------------------------------------
        read_start = datetime.now()
        df = spark.sql(sql_query).cache()
        has_data = bool(df.take(1))
        read_duration = (datetime.now() - read_start).total_seconds()

        if not has_data:
            logger.info(f"No source rows for {table_name} — skipping (no-op)")
            target_row_count = spark.table(target_table).count() if spark.catalog.tableExists(target_table) else 0
            result.update({
                "success": True, "skipped": True,
                "source_row_count": 0, "target_row_count": target_row_count,
                "num_inserted": 0, "num_updated": 0, "num_deleted": 0, "num_copied": 0,
                "duration": (datetime.now() - start_time).total_seconds(),
                "read_duration": read_duration, "write_duration": 0.0, "effective_mode": "skip",
            })
            return result

        # --- Data quality -------------------------------------------------------------------
        if table_name in dq_exempt_tables:
            logger.info(f"{table_name} is DQ exempt, skipping all checks")
        else:
            result["dq_warnings"] = run_data_quality_checks(df, build_dq_rules(table_name), table_name, run_id)

        # --- Write --------------------------------------------------------------------------
        pk = keys.get(table_name, [])
        has_pk = len(pk) > 0
        write_start = datetime.now()

        if has_pk and not effective_init_load:
            logger.info(f"INCREMENTAL: {table_name} — MERGE")
            source_missing = [c for c in pk if c not in df.columns]
            if source_missing:
                raise ValueError(f"Merge key(s) missing from source for {table_name}: {source_missing}")

            delta_table = DeltaTable.forName(spark, target_table)
            merge_condition = " AND ".join([f"target.`{c}` = source.`{c}`" for c in pk])
            modified_col = find_modified_col(target_table, modified_cols)

            merge_builder = (delta_table.alias("target")
                             .merge(df.alias("source"), merge_condition)
                             .whenNotMatchedInsertAll())
            if modified_col:
                update_condition = f"source.`{modified_col}` > target.`{modified_col}` OR target.`{modified_col}` IS NULL"
                set_clause = {c: f"source.`{c}`" for c in df.columns}
                merge_builder = merge_builder.whenMatchedUpdate(set=set_clause, condition=update_condition)
                logger.info(f"{table_name} time-based update on {modified_col}")
            else:
                merge_builder = merge_builder.whenMatchedUpdateAll()
                logger.info(f"{table_name} no modified column — updating all matched rows")
            # .withSchemaEvolution() = silent schema success on serverless (replaces the blocked autoMerge conf)
            merge_builder.withSchemaEvolution().execute()

            merge_row = (spark.sql(f"DESCRIBE HISTORY {target_table}")
                         .filter("operation = 'MERGE'").orderBy(col("version").desc()).limit(1).collect())
            if merge_row and merge_row[0].operationMetrics:
                m = merge_row[0].operationMetrics
                num_inserted = int(m.get("numTargetRowsInserted", 0))
                num_updated = int(m.get("numTargetRowsUpdated", 0))
                num_deleted = int(m.get("numTargetRowsDeleted", 0))
                num_copied = int(m.get("numTargetRowsCopied", 0))
                num_source = int(m.get("numSourceRows", 0))
            num_target = spark.sql(f"SELECT COUNT(*) FROM {target_table}").collect()[0][0]
            effective_mode = "merge"

        else:
            logger.info(f"FULL LOAD: {table_name} — OVERWRITE")
            df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(target_table)
            num_source = df.count()
            num_target = num_inserted = num_source
            num_updated = num_deleted = num_copied = 0
            effective_mode = "overwrite"

        write_duration = (datetime.now() - write_start).total_seconds()
        result["new_watermark"] = calc_new_watermark(table_name)

        clustering_warning = None
        if table_name in cluster_tables:
            try:
                result["clustering_changed"] = ensure_clustering(table_name)
            except Exception as e:
                clustering_warning = f"Clustering not applied: {e}"
                logger.warning(f"{table_name} | {clustering_warning}")

        duration = (datetime.now() - start_time).total_seconds()
        logger.info(f"{table_name}: Ins={num_inserted:,} Upd={num_updated:,} Del={num_deleted:,} "
                    f"Cpy={num_copied:,} Total={num_target:,}")

        result.update({
            "success": True, "skipped": False,
            "source_row_count": num_source, "target_row_count": num_target,
            "num_inserted": num_inserted, "num_updated": num_updated,
            "num_deleted": num_deleted, "num_copied": num_copied,
            "duration": duration, "read_duration": read_duration,
            "write_duration": write_duration, "effective_mode": effective_mode,
        })
        warnings = []
        if result.get("dq_warnings"):
            warnings.append(f"{result['dq_warnings']} DQ warning rule(s) failed; see etl_data_quality_log")
        if clustering_warning:
            warnings.append(clustering_warning)
        if warnings:
            result["warning"] = "; ".join(warnings)

    except Exception as e:
        duration = (datetime.now() - start_time).total_seconds()
        result["error"] = str(e)
        effective_mode = "error"
        logger.error(f"Failed: {table_name} | {e}")

    finally:
        if "df" in locals() and df is not None:
            try:
                df.unpersist()  # idempotent; avoids df.is_cached, which is unreliable on Spark Connect
            except Exception:
                pass
        result.setdefault("duration", duration)
        result.setdefault("effective_mode", effective_mode)
        if result.get("skipped", False):
            status = "SKIPPED"
        elif not result["success"]:
            status = "FAILED"
        elif result.get("warning"):
            status = "WARNING"
        else:
            status = "SUCCESS"
        log_run(
            run_id=run_id, table_name=table_name, status=status,
            effective_mode=result.get("effective_mode") or "error",
            incr_interval=incremental_interval, start_time=start_time,
            source_row_count=result.get("source_row_count"),
            target_row_count=result.get("target_row_count"),
            num_inserted=result.get("num_inserted"), num_updated=result.get("num_updated"),
            num_deleted=result.get("num_deleted"), num_copied=result.get("num_copied"),
            duration=result.get("duration"), read_duration=result.get("read_duration"),
            write_duration=result.get("write_duration"),
            error=result.get("error") or result.get("warning"),
        )
    return result

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execution Loop  (staged, parallel within a stage)

# COMMAND ----------

def run_all_queries(parallel: bool = True):
    ensure_control_log_table()
    ensure_dq_log_table()
    ensure_watermark_table()

    # Bulk-load all watermarks once per run, after the table is guaranteed to exist.
    global watermarks
    watermarks = get_watermarks()

    results = []
    stages = build_stages(tables, table_stages)

    if parallel:
        for i, stage in enumerate(stages, start=1):
            logger.info(f"Stage {i}/{len(stages)}: {len(stage)} table(s), max {MAX_PARALLEL_JOBS} parallel")
            with ThreadPoolExecutor(max_workers=MAX_PARALLEL_JOBS) as exe:
                future_to_tbl = {exe.submit(execute_query_and_write, tbl, run_id): tbl for tbl in stage}
                for fut in as_completed(future_to_tbl):
                    tbl = future_to_tbl[fut]
                    try:
                        res = fut.result()
                    except Exception as e:
                        logger.error(f"{tbl} CRITICAL FAILURE: {e}")
                        res = {"table": tbl, "success": False, "error": str(e), "duration": 0.0}
                    results.append(res)
                    optimize_table(tbl, res)
    else:
        logger.info("Running tables sequentially")
        for stage in stages:
            for tbl in stage:
                try:
                    res = execute_query_and_write(tbl, run_id)
                except Exception as e:
                    logger.error(f"{tbl} CRITICAL FAILURE: {e}")
                    res = {"table": tbl, "success": False, "error": str(e), "duration": 0.0}
                results.append(res)
                optimize_table(tbl, res)

    update_watermarks(results, run_id)
    data_quality_checks_df.unpersist()
    return results, run_id

run_start_time = datetime.now()
results, run_id = run_all_queries(parallel=RUN_PARALLEL)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

def metric_format(metric):
    """Null-safe thousands formatting (build_stages metrics can be None)."""
    return "" if metric is None else f"{metric:,}"

summary_rows = []
for r in results:
    status = ("Failed" if not r["success"] else "Skipped" if r.get("skipped")
              else "Warning" if r.get("warning") else "Success")
    if r["success"]:
        row = {
            "Table": r["table"], "Status": status,
            "Source": metric_format(r.get("source_row_count")),
            "Target": metric_format(r.get("target_row_count")),
            "Ins": metric_format(r.get("num_inserted")),
            "Upd": metric_format(r.get("num_updated")),
            "Del": metric_format(r.get("num_deleted")),
            "Cpy": metric_format(r.get("num_copied")),
            "Duration (s)": f"{r.get('duration', 0.0):.2f}",
            "Mode": r.get("effective_mode", "N/A"),
        }
    else:
        row = {
            "Table": r["table"], "Status": status,
            "Error": r.get("error", "Unknown"),
            "Duration (s)": f"{r.get('duration', 0.0):.2f}", "Mode": "error",
        }
    summary_rows.append(row)

summary_df = pd.DataFrame(summary_rows).sort_values("Table").reset_index(drop=True)
display(summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean exit for the orchestrator
# MAGIC
# MAGIC A failed **query** does not fail the notebook — it is caught, logged, and reported here.
# MAGIC The notebook only fails if the engine itself (logging/watermark tables, config) breaks.
# MAGIC This keeps one bad query out of ten from failing/retrying the whole job.

# COMMAND ----------

run_end_time = datetime.now()
total_duration = (run_end_time - run_start_time).total_seconds()
failed_tables = [r["table"] for r in results if not r.get("success", False)]
skipped_tables = [r["table"] for r in results if r.get("skipped", False)]

logger.info(
    f"ETL SUMMARY | Run ID: {run_id} | Tables: {len(results)} | "
    f"Success: {len(results) - len(failed_tables)} | Failed: {len(failed_tables)} | "
    f"Skipped: {len(skipped_tables)} | Total: {total_duration:.2f}s"
)

if failed_tables:
    exit_message = f"ETL completed with FAILURES — failed tables: {', '.join(failed_tables)}"
    logger.error(exit_message)
else:
    exit_message = "ETL completed successfully"
    logger.info(exit_message)

dbutils.notebook.exit(exit_message)
