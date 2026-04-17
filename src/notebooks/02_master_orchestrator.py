# Databricks notebook source
# MAGIC %md
# MAGIC # Master Orchestrator — metadata-driven DAG builder
# MAGIC
# MAGIC Replaces a legacy metadata-driven ETL framework (e.g. ADF metadata pattern).
# MAGIC
# MAGIC **Flow:**
# MAGIC 1. Read `<catalog>.control.pipeline_metadata`
# MAGIC 2. Validate DAG (missing parents, cycles)
# MAGIC 3. Build Jobs API v2.2 `tasks[]`:
# MAGIC    - Every pipeline → `notebook_task`
# MAGIC    - Pipelines with `run_condition != 'TRUE'` → gated by an `evaluate_condition`
# MAGIC      task + a `condition_task` that compares the emitted `should_run` value
# MAGIC    - `depends_on` resolved from metadata
# MAGIC    - `timeout_seconds`, `max_retries`, `min_retry_interval_millis`,
# MAGIC      `email_notifications.on_failure` from metadata
# MAGIC 4. Submit a one-time run via REST `/api/2.2/jobs/runs/submit`
# MAGIC    (or create a permanent job via `/api/2.2/jobs/create`)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.dropdown("mode", "submit_once", ["submit_once", "create_job", "dry_run"])
dbutils.widgets.text("catalog", "banking_demo_metadata")
dbutils.widgets.text("base_notebook_path", "/Workspace/Users/${workspace_user}/metadata-orchestration-demo/notebooks")
dbutils.widgets.text("run_name", "metadata_malla_demo")

MODE = dbutils.widgets.get("mode")
CATALOG = dbutils.widgets.get("catalog")
BASE_PATH = dbutils.widgets.get("base_notebook_path")
RUN_NAME = dbutils.widgets.get("run_name")

COND_NOTEBOOK = f"{BASE_PATH}/00_evaluate_condition"
GENERIC_NOTEBOOK = f"{BASE_PATH}/01_generic_transform"
PIPELINE_DIR = f"{BASE_PATH}/pipelines"

# Pipelines with a dedicated implementation notebook in PIPELINE_DIR/{pipeline_id}.
# Others fall back to the generic stub.
IMPLEMENTED_PIPELINES = {
    "p_dlt_silver_transactions",
    "p_dlt_silver_core_banking",
    "p_wealth_positions_intraday",
    "p_eod_balances_aggregation",
    "p_dlt_gold_customer_360",
}

print(f"mode={MODE}  catalog={CATALOG}  base={BASE_PATH}  run_name={RUN_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read metadata

# COMMAND ----------

meta_df = spark.sql(f"""
    SELECT
        pipeline_id,
        pipeline_name,
        pipeline_type,
        subsidiary,
        criticality,
        depends_on,
        run_condition,
        timeout_min,
        max_retries,
        retry_backoff_sec,
        owner,
        parameters,
        target_table
    FROM {CATALOG}.control.pipeline_metadata
    WHERE enabled = TRUE
""")

pipelines = [row.asDict() for row in meta_df.collect()]
print(f"Read {len(pipelines)} active pipelines")
for p in pipelines:
    deps = ", ".join(p["depends_on"]) if p["depends_on"] else "-"
    print(f"  {p['pipeline_id']:40s} [{p['pipeline_type']:17s}] deps: {deps}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Validate DAG (missing parents, cycles)

# COMMAND ----------

ids = {p["pipeline_id"] for p in pipelines}
errors = []

for p in pipelines:
    for dep in p["depends_on"] or []:
        if dep not in ids:
            errors.append(f"'{p['pipeline_id']}' depends on missing '{dep}'")

def has_cycle(pipelines):
    graph = {p["pipeline_id"]: list(p["depends_on"] or []) for p in pipelines}
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {n: WHITE for n in graph}
    stack = []

    def dfs(n):
        if color[n] == GRAY:
            stack.append(n)
            return True
        if color[n] == BLACK:
            return False
        color[n] = GRAY
        stack.append(n)
        for m in graph.get(n, []):
            if dfs(m):
                return True
        color[n] = BLACK
        stack.pop()
        return False

    for n in graph:
        stack = []
        if dfs(n):
            return stack
    return None

cycle = has_cycle(pipelines)
if cycle:
    errors.append(f"cycle detected: {' → '.join(cycle)}")

if errors:
    raise ValueError("DAG validation failed:\n  - " + "\n  - ".join(errors))
print("DAG valid ✔")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Build Jobs API tasks[]

# COMMAND ----------

def cond_eval_key(pid: str) -> str:
    return f"eval_{pid}"

def cond_gate_key(pid: str) -> str:
    return f"gate_{pid}"

def build_tasks(pipelines):
    tasks = []
    has_condition = {}

    for p in pipelines:
        pid = p["pipeline_id"]
        rc = (p["run_condition"] or "TRUE").strip()
        has_condition[pid] = rc.upper() != "TRUE"

        # optional condition evaluator + gate
        if has_condition[pid]:
            eval_key = cond_eval_key(pid)
            tasks.append({
                "task_key": eval_key,
                "description": f"Evaluate run_condition for {pid}",
                "notebook_task": {
                    "notebook_path": COND_NOTEBOOK,
                    "base_parameters": {
                        "pipeline_id": pid,
                        "run_condition": rc,
                    },
                },
                "timeout_seconds": 300,
                "max_retries": 1,
            })

            gate_key = cond_gate_key(pid)
            tasks.append({
                "task_key": gate_key,
                "description": f"Gate {pid} on condition result",
                "depends_on": [{"task_key": eval_key}],
                "condition_task": {
                    "op": "EQUAL_TO",
                    "left": f"{{{{tasks.{eval_key}.values.should_run}}}}",
                    "right": "true",
                },
            })

        # actual pipeline task
        depends = []
        for parent in (p["depends_on"] or []):
            depends.append({"task_key": parent})
        if has_condition[pid]:
            depends.append({"task_key": cond_gate_key(pid), "outcome": "true"})

        nb_path = f"{PIPELINE_DIR}/{pid}" if pid in IMPLEMENTED_PIPELINES else GENERIC_NOTEBOOK
        task = {
            "task_key": pid,
            "description": p["pipeline_name"],
            "notebook_task": {
                "notebook_path": nb_path,
                "base_parameters": {"pipeline_id": pid, "catalog": CATALOG},
            },
            "timeout_seconds": int((p["timeout_min"] or 30) * 60),
            "max_retries": int(p["max_retries"] or 0),
            "min_retry_interval_millis": int((p["retry_backoff_sec"] or 0) * 1000),
            "run_if": "ALL_SUCCESS",
        }
        if depends:
            task["depends_on"] = depends
        if p["owner"]:
            task["email_notifications"] = {"on_failure": [p["owner"]]}

        tasks.append(task)

    return tasks


tasks = build_tasks(pipelines)
print(f"Built {len(tasks)} tasks (from {len(pipelines)} pipelines)")
for t in tasks:
    d = ", ".join(x["task_key"] for x in t.get("depends_on", []))
    kind = "condition" if "condition_task" in t else "notebook"
    print(f"  {t['task_key']:50s} [{kind:9s}] deps: {d or '-'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Submit to Jobs API

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import json

w = WorkspaceClient()
workspace_url = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().get()

if MODE == "dry_run":
    print(json.dumps(tasks, indent=2, default=str)[:4000])
    print("\n(dry run — no submission)")

elif MODE == "submit_once":
    payload = {"run_name": RUN_NAME, "tasks": tasks}
    response = w.api_client.do("POST", "/api/2.2/jobs/runs/submit", body=payload)
    run_id = response["run_id"]
    print(f"✔ submitted one-time run: {workspace_url}/jobs/runs/{run_id}")
    dbutils.jobs.taskValues.set(key="run_id", value=str(run_id))

elif MODE == "create_job":
    payload = {"name": RUN_NAME, "tasks": tasks}
    response = w.api_client.do("POST", "/api/2.2/jobs/create", body=payload)
    job_id = response["job_id"]
    print(f"✔ created permanent job id={job_id}: {workspace_url}/jobs/{job_id}")

else:
    raise ValueError(f"unknown mode {MODE}")
