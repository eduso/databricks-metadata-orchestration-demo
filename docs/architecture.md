# Architecture

## The pattern

A single **control table** (Delta, in Unity Catalog) lists every pipeline. A lightweight **master orchestrator** (~150 lines of Python) reads the control table, validates the graph, translates each row into a Jobs API v2.2 task, and submits the run.

Everything else — observability, lineage, governance, retry policy, SLA enforcement — is either native or read straight from `system.lakeflow.*`.

```
┌─────────────────────────────────────────────────────────────────┐
│  control.pipeline_metadata (Delta, UC)                          │
│                                                                 │
│  pipeline_id | type | depends_on | run_condition | cron | …    │
│  ────────────────────────────────────────────────────────       │
│  p_silver_*  | DLT  | [p_ingest]  | TRUE           | hourly     │
│  p_eod_*     | SQL  | [p_silver]  | hour()=23      | 23:00      │
│  p_reg_*     | SQL  | [3 parents] | dayofmonth()=1 | monthly    │
└────────────────┬────────────────────────────────────────────────┘
                 │ 1. read
                 ▼
┌────────────────────────────────────────────────────────────────┐
│  02_master_orchestrator (notebook)                             │
│                                                                │
│  - validate DAG (cycles, missing parents)                      │
│  - for each row, build Jobs API task                           │
│      + if run_condition != TRUE: inject eval + gate            │
│  - submit via /api/2.2/jobs/runs/submit                        │
└────────────────┬───────────────────────────────────────────────┘
                 │ 2. submit
                 ▼
┌────────────────────────────────────────────────────────────────┐
│  Dynamically-generated DAG (Databricks Jobs)                   │
│                                                                │
│  For each pipeline with run_condition:                         │
│    eval_<pid>  [notebook: evaluate_condition]                  │
│    gate_<pid>  [condition_task: should_run == "true"]          │
│    <pid>       [notebook: pipelines/<pid> or generic]          │
│                                                                │
│  depends_on wired from metadata                                │
└────────────────┬───────────────────────────────────────────────┘
                 │ 3. run logs
                 ▼
┌────────────────────────────────────────────────────────────────┐
│  system.lakeflow.job_run_timeline                              │
│  system.lakeflow.job_task_run_timeline                         │
└────────────────┬───────────────────────────────────────────────┘
                 │ 4. SQL queries
                 ▼
        Lakeview dashboard (KPIs, SLA, timeline)
```

## Why this works

### 1. Single source of truth

The metadata table is the only place pipeline topology lives. To change the malla:

- Add a pipeline? → `INSERT INTO pipeline_metadata VALUES (...)`.
- Change a dependency? → `UPDATE pipeline_metadata SET depends_on = array(...) WHERE pipeline_id = ...`.
- Pause? → `UPDATE ... SET enabled = FALSE`.

No code deploy, no JSON export, no ARM templates.

### 2. The orchestrator is tiny

Under 200 lines of Python. Three things:

1. **Read** → Spark SQL against Delta
2. **Build** → list comprehension mapping each row to a `task_key` dict
3. **Submit** → single REST call

Because the surface is small, it's easy to audit, test, and modify.

### 3. Conditionals without branching code

For any pipeline with `run_condition != 'TRUE'`, the orchestrator inserts two extra tasks:

- `eval_<pid>` — runs a notebook that does `spark.sql(f"SELECT CAST(({run_condition}) AS BOOLEAN)")` and emits `dbutils.jobs.taskValues.set("should_run", "true"/"false")`
- `gate_<pid>` — a Jobs API `condition_task` (`EQUAL_TO "true"`) that compares the emitted value

The actual pipeline has `depends_on: [{task_key: gate_<pid>, outcome: "true"}]`. When the gate evaluates false, the downstream is automatically `EXCLUDED` by the Jobs scheduler.

**Key benefit:** conditions stay in metadata as plain SQL. No python branching, no hard-coded logic.

### 4. Native observability for free

Every run writes to `system.lakeflow.job_run_timeline` and `system.lakeflow.job_task_run_timeline`. Queries over these tables give you:

- Per-task duration histograms
- Success rate and failure mode
- Cost via join with `system.billing.usage`
- SLA breach (compare `execution_duration_seconds` with metadata's `sla_min * 60`)

No separate logging infrastructure, no Purview, no manual instrumentation.

### 5. UC governance without duplication

Permissions on the control table (metadata) and the data flow naturally from Unity Catalog:

```sql
GRANT SELECT ON SCHEMA banking_demo_metadata.bronze TO `data-analysts`;
GRANT MODIFY ON TABLE banking_demo_metadata.control.pipeline_metadata TO `data-platform`;
```

One plane — permissions, lineage, audit — instead of two separate systems (one for the orchestrator, one for the data).

## Scaling considerations

| Dimension | Limit | Mitigation |
|---|---|---|
| Tasks per job | ~100 (Jobs API) | Partition by `subsidiary` or `domain` → multiple master jobs |
| Metadata table size | millions of rows | Delta + partitioning on `subsidiary` |
| Concurrent runs | ~1000 (workspace) | Queue / throttle at orchestrator level |
| Parametrization | MAP<STRING,STRING> | For complex params, use a separate JSON column |

## Extending to production

**Lakeflow Declarative Pipelines** for the `DLT` type — instead of the stub notebook, the master orchestrator would submit a `pipeline_task` with the actual Lakeflow Declarative Pipeline ID.

**Lakeflow Connect** for `LAKEFLOW_CONNECT` type — point to a real ingestion pipeline ID.

**Secrets** — use Databricks Secret scopes, referenced via `{{secrets/scope/key}}` tokens in the `parameters` map.

**CI/CD** — the metadata should be sourced from git (YAML or SQL files) and synced to the Delta table via a `MERGE` in a CI pipeline on merge-to-main.

**Shadow runs** — during migration from ADF, run both in parallel and diff outputs to validate correctness before cutover.
