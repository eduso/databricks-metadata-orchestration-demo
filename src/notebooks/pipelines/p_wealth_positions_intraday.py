# Databricks notebook source
# MAGIC %md
# MAGIC # Wealth Positions Intraday — silver by client/ticker/hour

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "p_wealth_positions_intraday")
dbutils.widgets.text("catalog", "banking_demo_metadata")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.silver.wealth_positions_hourly AS
WITH ranked AS (
    SELECT
        client_id,
        ticker,
        instrument_type,
        country,
        portfolio_strategy,
        position_qty,
        market_value_usd,
        pnl_intraday,
        date_trunc('HOUR', snapshot_ts) AS hour_bucket,
        snapshot_ts,
        row_number() OVER (
            PARTITION BY client_id, ticker, date_trunc('HOUR', snapshot_ts)
            ORDER BY snapshot_ts DESC
        ) AS rn
    FROM {CATALOG}.bronze.wealth_positions
)
SELECT
    client_id,
    ticker,
    instrument_type,
    country,
    portfolio_strategy,
    hour_bucket,
    position_qty,
    market_value_usd,
    pnl_intraday,
    snapshot_ts AS latest_snapshot_ts,
    current_timestamp() AS silver_processed_at
FROM ranked
WHERE rn = 1
""")

rows = spark.table(f"{CATALOG}.silver.wealth_positions_hourly").count()
clients = spark.sql(f"SELECT count(DISTINCT client_id) FROM {CATALOG}.silver.wealth_positions_hourly").collect()[0][0]
total_mv = spark.sql(f"SELECT round(sum(market_value_usd)/1e6, 2) FROM {CATALOG}.silver.wealth_positions_hourly").collect()[0][0]
print(f"silver.wealth_positions_hourly rows={rows:,} distinct_clients={clients:,} total_mv_musd={total_mv}")

dbutils.jobs.taskValues.set(key="rows", value=str(rows))
dbutils.jobs.taskValues.set(key="status", value="SUCCESS")
