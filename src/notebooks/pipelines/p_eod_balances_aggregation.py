# Databricks notebook source
# MAGIC %md
# MAGIC # Gold EOD Balances — aggregate by product/segment/day

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "p_eod_balances_aggregation")
dbutils.widgets.text("catalog", "banking_demo_metadata")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.eod_balances AS
SELECT
    current_date() AS report_date,
    product_type,
    segment,
    count(*) AS account_count,
    round(sum(current_balance), 2) AS total_balance_usd,
    round(avg(current_balance), 2) AS avg_balance_usd,
    round(max(current_balance), 2) AS max_balance_usd,
    round(min(current_balance), 2) AS min_balance_usd,
    round(sum(current_balance) / count(*), 2) AS balance_per_account,
    round(stddev(current_balance), 2) AS balance_stddev,
    current_timestamp() AS gold_processed_at
FROM {CATALOG}.silver.core_banking_accounts
GROUP BY ALL
""")

rows = spark.table(f"{CATALOG}.gold.eod_balances").count()
total = spark.sql(f"SELECT round(sum(total_balance_usd)/1e6, 2) FROM {CATALOG}.gold.eod_balances").collect()[0][0]
print(f"gold.eod_balances rows={rows} total_balance_musd={total}")

dbutils.jobs.taskValues.set(key="rows", value=str(rows))
dbutils.jobs.taskValues.set(key="status", value="SUCCESS")
