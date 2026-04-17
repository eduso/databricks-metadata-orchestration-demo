# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Transactions — dedup + MCC categorization

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "p_dlt_silver_transactions")
dbutils.widgets.text("catalog", "banking_demo_metadata")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.transactions AS
WITH deduped AS (
    SELECT * EXCEPT(rn) FROM (
        SELECT *, row_number() OVER (PARTITION BY transaction_id ORDER BY txn_timestamp) AS rn
        FROM {CATALOG}.bronze.card_transactions
    ) WHERE rn = 1
),
threshold AS (
    SELECT percentile_approx(amount, 0.99) AS p99_amount FROM deduped
)
SELECT
    d.transaction_id,
    d.account_id,
    d.card_number_masked,
    d.merchant_name,
    d.mcc,
    CASE
        WHEN d.mcc IN ('5411','5812','5999','5541') THEN 'RETAIL_GROCERY'
        WHEN d.mcc IN ('5732','5942','7832')         THEN 'ENTERTAINMENT'
        WHEN d.mcc = '4111'                          THEN 'TRANSPORT'
        WHEN d.mcc = '6011'                          THEN 'CASH_ADVANCE'
        WHEN d.mcc = '4511'                          THEN 'TRAVEL'
        ELSE 'OTHER'
    END AS category,
    d.amount                                           AS amount_original,
    d.currency,
    CASE
        WHEN d.currency = 'USD'   THEN d.amount
        WHEN d.currency = 'EUR'   THEN d.amount * 1.08
        WHEN d.currency = 'LOCAL' THEN d.amount * 0.25
    END AS amount_usd,
    d.txn_timestamp,
    d.channel,
    d.status,
    d.city,
    d.amount > t.p99_amount                            AS is_high_amount,
    current_timestamp()                                AS silver_processed_at
FROM deduped d
CROSS JOIN threshold t
""")

count = spark.table(f"{CATALOG}.silver.transactions").count()
high_amount = spark.sql(f"SELECT count(*) FROM {CATALOG}.silver.transactions WHERE is_high_amount").collect()[0][0]
print(f"silver.transactions rows={count:,} high_amount_flagged={high_amount:,}")

dbutils.jobs.taskValues.set(key="rows", value=str(count))
dbutils.jobs.taskValues.set(key="status", value="SUCCESS")
