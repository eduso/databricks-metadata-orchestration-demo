# Databricks notebook source
# MAGIC %md
# MAGIC # Generic Transform — Pipeline Executor Stub
# MAGIC
# MAGIC Simulates execution of any pipeline registered in `pipeline_metadata`.
# MAGIC
# MAGIC For the demo this stub:
# MAGIC 1. Reads pipeline metadata for the given `pipeline_id`
# MAGIC 2. Logs what a real executor would do (type-dispatch)
# MAGIC 3. Writes a deterministic record into `<catalog>.control.pipeline_runs`
# MAGIC    so the observability dashboard has data to display
# MAGIC
# MAGIC In production this would be replaced by: DLT triggers, a dedicated notebook
# MAGIC per pipeline, pipeline_task for Lakeflow Connect, etc.

# COMMAND ----------

import time
import uuid
from datetime import datetime, timezone

dbutils.widgets.text("pipeline_id", "")
dbutils.widgets.text("catalog", "banking_demo_metadata")
pipeline_id = dbutils.widgets.get("pipeline_id")
catalog = dbutils.widgets.get("catalog")
if not pipeline_id:
    raise ValueError("pipeline_id is required")

# COMMAND ----------

meta = spark.sql(f"""
    SELECT * FROM {catalog}.control.pipeline_metadata
    WHERE pipeline_id = '{pipeline_id}'
""").collect()

if not meta:
    raise ValueError(f"pipeline_id '{pipeline_id}' not found in metadata")

row = meta[0].asDict()
print(f"Executing pipeline: {row['pipeline_name']}")
print(f"  type        = {row['pipeline_type']}")
print(f"  subsidiary  = {row['subsidiary']}")
print(f"  target      = {row['target_table']}")
print(f"  depends_on  = {row['depends_on']}")

# COMMAND ----------

pipeline_type = row["pipeline_type"]
target_table = row["target_table"]

start_ts = datetime.now(timezone.utc)
time.sleep(2)  # minimal simulated work so the demo graph shows duration

if pipeline_type == "SQL":
    print(f"  [sim] SQL task → would write to {target_table}")
elif pipeline_type == "DLT":
    print(f"  [sim] DLT pipeline → would refresh DLT pipeline for {target_table}")
elif pipeline_type == "PYTHON":
    print(f"  [sim] Python notebook → would process and write {target_table}")
elif pipeline_type == "LAKEFLOW_CONNECT":
    print(f"  [sim] Lakeflow Connect → would pull CDC into {target_table}")
else:
    print(f"  [sim] {pipeline_type} → generic task")

end_ts = datetime.now(timezone.utc)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.control.pipeline_runs (
        run_id         STRING,
        pipeline_id    STRING,
        pipeline_name  STRING,
        pipeline_type  STRING,
        subsidiary     STRING,
        target_table   STRING,
        status         STRING,
        started_at     TIMESTAMP,
        ended_at       TIMESTAMP,
        duration_sec   DOUBLE,
        job_run_id     STRING,
        executed_by    STRING
    )
""")

run_id = str(uuid.uuid4())
ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()

def _unwrap(opt, default=""):
    try:
        if opt.isDefined():
            return str(opt.get())
    except Exception:
        pass
    return default

job_run_id = _unwrap(ctx.jobId(), "adhoc")
executed_by = _unwrap(ctx.userName(), "unknown")
safe_name = row["pipeline_name"].replace("'", "''")

spark.sql(f"""
    INSERT INTO {catalog}.control.pipeline_runs VALUES (
        '{run_id}',
        '{pipeline_id}',
        '{safe_name}',
        '{pipeline_type}',
        '{row['subsidiary']}',
        '{target_table}',
        'SUCCESS',
        TIMESTAMP '{start_ts.strftime("%Y-%m-%d %H:%M:%S")}',
        TIMESTAMP '{end_ts.strftime("%Y-%m-%d %H:%M:%S")}',
        {(end_ts - start_ts).total_seconds()},
        '{job_run_id}',
        '{executed_by}'
    )
""")

print(f"  → logged run_id={run_id}")
dbutils.jobs.taskValues.set(key="run_id", value=run_id)
dbutils.jobs.taskValues.set(key="status", value="SUCCESS")
