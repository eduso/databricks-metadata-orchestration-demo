# Databricks notebook source
# MAGIC %md
# MAGIC # Evaluate Condition
# MAGIC
# MAGIC Generic condition evaluator used by the master orchestrator.
# MAGIC Takes a SQL expression via `run_condition` parameter and emits a
# MAGIC task value `should_run` = `"true"` or `"false"`.
# MAGIC
# MAGIC The downstream `condition_task` compares this value to `"true"` and
# MAGIC gates the pipeline task execution.

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "")
dbutils.widgets.text("run_condition", "TRUE")

pipeline_id = dbutils.widgets.get("pipeline_id")
run_condition = dbutils.widgets.get("run_condition")

print(f"[{pipeline_id}] evaluating: {run_condition}")

# COMMAND ----------

result = spark.sql(f"SELECT CAST(({run_condition}) AS BOOLEAN) AS should_run").collect()[0][0]
should_run = "true" if result else "false"

print(f"[{pipeline_id}] → should_run = {should_run}")

dbutils.jobs.taskValues.set(key="should_run", value=should_run)
