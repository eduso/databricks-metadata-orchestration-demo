-- Metadata-driven orchestration control plane.
-- Target: ${catalog}.control.pipeline_metadata
-- Pattern inspired by metadata frameworks commonly used in banking / ADF customers.

-- ======================================================================
-- Table: pipeline_metadata (source of truth for the orchestrator)
-- ======================================================================
CREATE OR REPLACE TABLE ${catalog}.control.pipeline_metadata (
  pipeline_id            STRING      NOT NULL COMMENT 'Stable ID used in depends_on',
  pipeline_name          STRING      NOT NULL,
  pipeline_type          STRING      NOT NULL COMMENT 'NOTEBOOK | SQL | DLT | PYTHON | JAR | LAKEFLOW_CONNECT',
  subsidiary             STRING               COMMENT 'RETAIL | MICRO | INSURANCE | PENSION | WEALTH | OFFSHORE | GROUP',
  criticality            STRING               COMMENT 'P0 | P1 | P2',
  description            STRING,
  source_tables          ARRAY<STRING>        COMMENT 'Upstream tables read',
  target_table           STRING               COMMENT 'Main output table',
  depends_on             ARRAY<STRING>        COMMENT 'pipeline_id array — prerequisites',
  run_condition          STRING               COMMENT 'SQL expr evaluated at runtime (TRUE → run)',
  schedule_cron          STRING               COMMENT 'Quartz cron or null for on-demand',
  schedule_window_start  STRING               COMMENT 'HH:MM optional execution window start',
  schedule_window_end    STRING               COMMENT 'HH:MM optional execution window end',
  timeout_min            INT                  COMMENT 'Task timeout in minutes',
  max_retries            INT                  COMMENT 'Number of retry attempts',
  retry_backoff_sec      INT                  COMMENT 'Delay between retries',
  parameters             MAP<STRING,STRING>   COMMENT 'Key/value params injected at runtime',
  task_code_path         STRING               COMMENT 'Notebook path / SQL file / module — what to execute',
  owner                  STRING,
  sla_min                INT                  COMMENT 'SLA in minutes',
  enabled                BOOLEAN     NOT NULL,
  created_at             TIMESTAMP,
  updated_at             TIMESTAMP
)
COMMENT 'Metadata-driven orchestration control plane — pattern for replacing legacy ETL orchestrators like ADF.';

-- ======================================================================
-- Seed: 10 representative banking pipelines covering every control pattern
-- ======================================================================
INSERT INTO ${catalog}.control.pipeline_metadata VALUES

-- 1. Streaming ingestion (no deps, always-on)
('p_ingest_cards_kafka',
 'Card transaction ingestion from Kafka',
 'PYTHON', 'RETAIL', 'P0',
 'Continuous stream of authorization events from the card network.',
 array('kafka.cards.authorizations'),
 '${catalog}.bronze.card_transactions',
 array(),
 'TRUE',
 NULL, NULL, NULL,
 60, 3, 30,
 map('kafka_topic','cards.authorizations','checkpoint_path','/Volumes/${catalog}/control/chk/cards'),
 '/Workspace/pipelines/ingest_cards_kafka',
 'platform-data@example.com', 5, TRUE,
 current_timestamp(), current_timestamp()),

-- 2. Scheduled CDC (every 15 min, no deps)
('p_ingest_cdc_core_banking',
 'Core banking CDC ingestion (Azure SQL)',
 'LAKEFLOW_CONNECT', 'RETAIL', 'P0',
 'CDC replication of accounts, balances, movements from the core banking Azure SQL.',
 array('azure_sql.core.accounts','azure_sql.core.movements'),
 '${catalog}.bronze.core_banking_cdc_movements',
 array(),
 'TRUE',
 '0 */15 * * * ?', NULL, NULL,
 20, 3, 60,
 map('connector','azure-sql','mode','incremental'),
 '/Workspace/pipelines/ingest_cdc_core',
 'platform-data@example.com', 10, TRUE,
 current_timestamp(), current_timestamp()),

-- 3. DLT silver transactions (depends on cards stream)
('p_dlt_silver_transactions',
 'DLT silver — normalized card transactions',
 'DLT', 'RETAIL', 'P1',
 'Cleans, deduplicates and enriches card transactions with MCC category and segmentation.',
 array('${catalog}.bronze.card_transactions'),
 '${catalog}.silver.transactions',
 array('p_ingest_cards_kafka'),
 'TRUE',
 '0 0 * * * ?', NULL, NULL,
 30, 2, 120,
 map('dlt_mode','continuous','expectations','enforce'),
 '/Workspace/pipelines/dlt_silver_transactions',
 'platform-data@example.com', 20, TRUE,
 current_timestamp(), current_timestamp()),

-- 4. DLT silver core banking (depends on CDC ingestion)
('p_dlt_silver_core_banking',
 'DLT silver — core banking accounts state',
 'DLT', 'RETAIL', 'P0',
 'Consolidates CDC into an idempotent silver with SCD2-style latest state per account.',
 array('${catalog}.bronze.core_banking_cdc_movements'),
 '${catalog}.silver.core_banking_accounts',
 array('p_ingest_cdc_core_banking'),
 'TRUE',
 '0 0 * * * ?', NULL, NULL,
 30, 2, 120,
 map('scd_type','2','enforce_pk','account_id'),
 '/Workspace/pipelines/dlt_silver_core',
 'platform-data@example.com', 20, TRUE,
 current_timestamp(), current_timestamp()),

-- 5. EOD balances (condition: only at 23:00 and after silver_core success)
('p_eod_balances_aggregation',
 'End-of-day balance aggregation by account',
 'SQL', 'RETAIL', 'P0',
 'Runs at end-of-day to aggregate balances and exposures.',
 array('${catalog}.silver.core_banking_accounts'),
 '${catalog}.gold.eod_balances',
 array('p_dlt_silver_core_banking'),
 'hour(current_timestamp()) = 23 AND dayofweek(current_date()) BETWEEN 2 AND 6',
 '0 0 23 * * ?', '23:00', '23:59',
 45, 2, 180,
 map('report_date_col','current_date'),
 '/Workspace/pipelines/eod_balances',
 'risk-reporting@example.com', 30, TRUE,
 current_timestamp(), current_timestamp()),

-- 6. Regulatory report (multi-prerequisite, windowed 00:00-03:00)
('p_regulatory_report',
 'Monthly regulatory report (REP-01)',
 'SQL', 'RETAIL', 'P0',
 'Generates the banking regulator Report-01 from EOD balances and transactions.',
 array('${catalog}.gold.eod_balances',
       '${catalog}.silver.transactions',
       '${catalog}.bronze.regulatory_refdata'),
 '${catalog}.gold.regulatory_report_01',
 array('p_eod_balances_aggregation','p_dlt_silver_transactions'),
 'dayofmonth(current_date()) = 1',
 '0 0 0 1 * ?', '00:00', '03:00',
 60, 3, 300,
 map('regulator','BANKING_REG','report_code','REP-01','period','monthly'),
 '/Workspace/pipelines/regulatory_report',
 'regulatory@example.com', 45, TRUE,
 current_timestamp(), current_timestamp()),

-- 7. Credit stress test (window 02:00-05:00, heavy compute)
('p_stress_test_credit_portfolio',
 'Credit portfolio stress test',
 'PYTHON', 'RETAIL', 'P1',
 'Monte Carlo simulation over credit portfolio — runs in low-traffic window.',
 array('${catalog}.silver.core_banking_accounts',
       '${catalog}.gold.eod_balances'),
 '${catalog}.gold.stress_test_results',
 array('p_eod_balances_aggregation'),
 'hour(current_timestamp()) BETWEEN 2 AND 4',
 '0 0 2 * * ?', '02:00', '05:00',
 180, 1, 0,
 map('simulations','10000','scenarios','BASE,ADVERSE,SEVERE'),
 '/Workspace/pipelines/stress_test',
 'risk-modeling@example.com', 120, TRUE,
 current_timestamp(), current_timestamp()),

-- 8. Wealth positions intraday (hourly, market-hours only, separate LoB)
('p_wealth_positions_intraday',
 'Intraday wealth positions snapshot',
 'PYTHON', 'WEALTH', 'P0',
 'Hourly snapshot of positions and intraday PnL, only during market hours.',
 array('${catalog}.bronze.wealth_positions'),
 '${catalog}.silver.wealth_positions_hourly',
 array(),
 'hour(current_timestamp()) BETWEEN 9 AND 16 AND dayofweek(current_date()) BETWEEN 2 AND 6',
 '0 0 9-16 * * MON-FRI', '09:00', '16:00',
 15, 2, 30,
 map('snapshot_tz','UTC','markets','NYSE,NASDAQ,LSE'),
 '/Workspace/pipelines/wealth_intraday',
 'platform-data@example.com', 10, TRUE,
 current_timestamp(), current_timestamp()),

-- 9. Gold Customer 360 (multi-dep hourly)
('p_dlt_gold_customer_360',
 'DLT gold — customer 360 unified view',
 'DLT', 'GROUP', 'P1',
 'Joins retail (RETAIL bank) and wealth (WEALTH mgmt) customers into a holding view.',
 array('${catalog}.silver.transactions',
       '${catalog}.silver.core_banking_accounts',
       '${catalog}.silver.wealth_positions_hourly'),
 '${catalog}.gold.customer_360',
 array('p_dlt_silver_transactions',
       'p_dlt_silver_core_banking',
       'p_wealth_positions_intraday'),
 'TRUE',
 '0 30 * * * ?', NULL, NULL,
 45, 2, 180,
 map('match_keys','document_id,client_id','join_strategy','left_outer'),
 '/Workspace/pipelines/dlt_gold_customer360',
 'data-governance@example.com', 30, TRUE,
 current_timestamp(), current_timestamp()),

-- 10. Daily reconciliation (multi-prerequisite, late-night window)
('p_daily_reconciliation',
 'Cross-LoB daily reconciliation',
 'SQL', 'GROUP', 'P0',
 'Reconciles movements across core banking, cards and wealth. Must finish before EOD.',
 array('${catalog}.silver.transactions',
       '${catalog}.silver.core_banking_accounts',
       '${catalog}.silver.wealth_positions_hourly'),
 '${catalog}.gold.daily_reconciliation',
 array('p_dlt_silver_transactions',
       'p_dlt_silver_core_banking',
       'p_wealth_positions_intraday'),
 'hour(current_timestamp()) BETWEEN 21 AND 22',
 '0 0 21 * * ?', '21:00', '22:30',
 40, 2, 120,
 map('tolerance_pct','0.01','fail_on_breach','true'),
 '/Workspace/pipelines/daily_reconciliation',
 'finance-ops@example.com', 30, TRUE,
 current_timestamp(), current_timestamp());

-- ======================================================================
-- Convenience views
-- ======================================================================
CREATE OR REPLACE VIEW ${catalog}.control.v_pipelines_active AS
SELECT pipeline_id, pipeline_name, pipeline_type, subsidiary, criticality,
       depends_on, run_condition, schedule_cron, owner, sla_min
FROM ${catalog}.control.pipeline_metadata
WHERE enabled = TRUE;

CREATE OR REPLACE VIEW ${catalog}.control.v_pipeline_dag AS
SELECT
  p.pipeline_id         AS child_pipeline,
  p.pipeline_name       AS child_name,
  explode(p.depends_on) AS parent_pipeline
FROM ${catalog}.control.pipeline_metadata p
WHERE p.enabled = TRUE AND size(p.depends_on) > 0;
