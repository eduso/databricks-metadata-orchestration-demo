# `pipeline_metadata` schema reference

The control plane for the orchestrator. A single Delta table in Unity Catalog.

| Column | Type | Purpose | Jobs API v2.2 mapping |
|---|---|---|---|
| `pipeline_id` | `STRING` | Stable ID used in `depends_on`. Convention: `p_<domain>_<action>`. | `task_key` |
| `pipeline_name` | `STRING` | Human-readable name. | `description` |
| `pipeline_type` | `STRING` | `NOTEBOOK`, `SQL`, `DLT`, `PYTHON`, `JAR`, `LAKEFLOW_CONNECT` | Determines task type used |
| `subsidiary` | `STRING` | Scope tag — `RETAIL`, `MICRO`, `INSURANCE`, `PENSION`, `WEALTH`, `OFFSHORE`, `GROUP`. | Job tag + dashboard filter |
| `criticality` | `STRING` | `P0`, `P1`, `P2`. | Alerting / escalation policy |
| `description` | `STRING` | What the pipeline does and why. | — |
| `source_tables` | `ARRAY<STRING>` | Upstream tables read. | Documentation; UC captures lineage automatically |
| `target_table` | `STRING` | Main output table. | Idem |
| `depends_on` | `ARRAY<STRING>` | `pipeline_id` of parents. | `depends_on: [{task_key: …}]` |
| `run_condition` | `STRING` | SQL expr that must evaluate to `TRUE` to run. | Pre-task + `condition_task` gate |
| `schedule_cron` | `STRING` | Quartz cron. `NULL` → on-demand. | `schedule.quartz_cron_expression` |
| `schedule_window_start` / `_end` | `STRING` | Optional `HH:MM` window. | Reinforced inside `run_condition` |
| `timeout_min` | `INT` | Task timeout. | `timeout_seconds = timeout_min * 60` |
| `max_retries` | `INT` | Retry count. | `max_retries` |
| `retry_backoff_sec` | `INT` | Delay between retries. | `min_retry_interval_millis = retry_backoff_sec * 1000` |
| `parameters` | `MAP<STRING,STRING>` | K/V injected at runtime. | `notebook_task.base_parameters` |
| `task_code_path` | `STRING` | Notebook path / SQL file / module. | Notebook path for the task |
| `owner` | `STRING` | Email of the owner. | `email_notifications.on_failure` |
| `sla_min` | `INT` | SLA target in minutes. | Cross-referenced against `system.lakeflow.job_task_run_timeline` |
| `enabled` | `BOOLEAN` | Feature flag. | Filter when building the DAG |
| `created_at` / `updated_at` | `TIMESTAMP` | Audit. | — |

## Convenience views

**`v_pipelines_active`** — flat list of enabled pipelines (all columns for orchestrator + dashboard).

**`v_pipeline_dag`** — edges `parent_pipeline → child_pipeline` (from `explode(depends_on)`). Ready for Graphviz / Sankey visualizations.

## Patterns demonstrated by the seeded pipelines

| Pattern | Pipeline |
|---|---|
| Streaming continuous | `p_ingest_cards_kafka` |
| Scheduled (every 15 min) | `p_ingest_cdc_core_banking` |
| DLT single-parent | `p_dlt_silver_transactions`, `p_dlt_silver_core_banking` |
| **Complex conditional** (hour + weekday) | `p_eod_balances_aggregation` |
| **Multi-prerequisite + monthly window** | `p_regulatory_report` |
| **Strict time window** | `p_stress_test_credit_portfolio` (02:00–05:00) |
| Intraday market-hours | `p_wealth_positions_intraday` |
| **Multi-parent join** | `p_dlt_gold_customer_360` (3 parents across LoBs) |
| Multi-parent + night window | `p_daily_reconciliation` |

## Extensions you may want

- `cost_center` — chargeback tagging
- `data_classification` — PII / confidential / public (backed by UC tags)
- `team_slack_channel` — for per-team alerting
- `git_commit_sha` — traceability of the code version that generated the row
