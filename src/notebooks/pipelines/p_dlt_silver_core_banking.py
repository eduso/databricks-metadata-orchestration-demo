# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Core Banking — latest state per account

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "p_dlt_silver_core_banking")
dbutils.widgets.text("catalog", "banking_demo_metadata")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.core_banking_accounts AS
WITH latest AS (
    SELECT account_id, product_type, segment, branch_code,
           balance_after AS current_balance,
           operation_type AS last_op,
           cdc_timestamp AS last_cdc_ts,
           row_number() OVER (PARTITION BY account_id ORDER BY cdc_timestamp DESC) AS rn
    FROM {CATALOG}.bronze.core_banking_cdc_movements
),
activity AS (
    SELECT account_id,
           count(*) AS total_movements,
           sum(balance_after - balance_before) AS net_delta,
           min(cdc_timestamp) AS first_seen,
           max(cdc_timestamp) AS last_seen
    FROM {CATALOG}.bronze.core_banking_cdc_movements
    GROUP BY account_id
)
SELECT
    l.account_id,
    l.product_type,
    l.segment,
    l.branch_code,
    l.current_balance,
    l.last_op,
    l.last_cdc_ts,
    a.total_movements,
    a.net_delta,
    a.first_seen,
    a.last_seen,
    current_timestamp() AS silver_processed_at
FROM latest l
JOIN activity a USING (account_id)
WHERE l.rn = 1
  AND l.last_op != 'DELETE'
""")

count = spark.table(f"{CATALOG}.silver.core_banking_accounts").count()
total_balance = spark.sql(f"SELECT round(sum(current_balance), 2) FROM {CATALOG}.silver.core_banking_accounts").collect()[0][0]
print(f"silver.core_banking_accounts rows={count:,} total_balance={total_balance}")

dbutils.jobs.taskValues.set(key="rows", value=str(count))
dbutils.jobs.taskValues.set(key="status", value="SUCCESS")
