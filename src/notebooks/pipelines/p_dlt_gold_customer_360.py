# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Customer 360 — unified view cross-LoB
# MAGIC
# MAGIC Joins three silver tables for a holding-level view:
# MAGIC - `silver.core_banking_accounts` (retail)
# MAGIC - `silver.transactions` (cards)
# MAGIC - `silver.wealth_positions_hourly` (wealth management)
# MAGIC
# MAGIC In the real world the join key would be a document ID. Here we simulate
# MAGIC with `account_id` and `client_id` as distinct customer spaces to show the
# MAGIC structure.

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "p_dlt_gold_customer_360")
dbutils.widgets.text("catalog", "banking_demo_metadata")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.customer_360 AS
WITH retail_summary AS (
    SELECT
        account_id AS customer_key,
        'RETAIL' AS source_lob,
        segment,
        product_type AS primary_product,
        current_balance,
        total_movements,
        last_cdc_ts AS last_activity_ts
    FROM {CATALOG}.silver.core_banking_accounts
),
card_activity AS (
    SELECT
        account_id AS customer_key,
        count(*) AS card_txn_count,
        round(sum(amount_usd), 2) AS card_volume_usd,
        max(txn_timestamp) AS last_card_txn_ts,
        count(DISTINCT category) AS card_category_diversity
    FROM {CATALOG}.silver.transactions
    WHERE status = 'APPROVED'
    GROUP BY account_id
),
wealth_summary AS (
    SELECT
        client_id AS customer_key,
        'WEALTH' AS source_lob,
        first(portfolio_strategy) AS strategy,
        round(sum(market_value_usd), 2) AS aum_usd,
        round(sum(pnl_intraday), 2) AS total_pnl_usd,
        max(latest_snapshot_ts) AS last_activity_ts
    FROM {CATALOG}.silver.wealth_positions_hourly
    GROUP BY client_id
)
SELECT
    COALESCE(r.customer_key, w.customer_key) AS customer_key,
    CASE
        WHEN r.customer_key IS NOT NULL AND w.customer_key IS NOT NULL THEN 'MULTI_LOB'
        WHEN w.customer_key IS NOT NULL                                THEN 'WEALTH_ONLY'
        ELSE 'RETAIL_ONLY'
    END AS customer_tier,
    r.segment                    AS retail_segment,
    r.primary_product            AS retail_primary_product,
    r.current_balance             AS retail_balance_usd,
    c.card_txn_count,
    c.card_volume_usd,
    c.card_category_diversity,
    w.strategy                   AS wealth_strategy,
    w.aum_usd                    AS wealth_aum_usd,
    w.total_pnl_usd              AS wealth_pnl_usd,
    COALESCE(r.last_activity_ts, w.last_activity_ts) AS last_activity_ts,
    current_timestamp()          AS gold_processed_at
FROM retail_summary r
FULL OUTER JOIN card_activity c ON r.customer_key = c.customer_key
FULL OUTER JOIN wealth_summary w ON COALESCE(r.customer_key, c.customer_key) = w.customer_key
""")

rows = spark.table(f"{CATALOG}.gold.customer_360").count()
breakdown = spark.sql(f"SELECT customer_tier, count(*) FROM {CATALOG}.gold.customer_360 GROUP BY customer_tier").collect()
print(f"gold.customer_360 rows={rows:,}")
for r in breakdown:
    print(f"  {r[0]}: {r[1]:,}")

dbutils.jobs.taskValues.set(key="rows", value=str(rows))
dbutils.jobs.taskValues.set(key="status", value="SUCCESS")
