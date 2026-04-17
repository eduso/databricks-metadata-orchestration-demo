-- Generate synthetic bronze data for the metadata-driven pipelines demo.
-- Target catalog/schema: ${catalog}.bronze
-- Tables:
--   card_transactions            (100K rows)
--   core_banking_cdc_movements   (150K rows)
--   wealth_positions             ( 25K rows)
--   regulatory_refdata           (  5K rows)
--
-- Replace `${catalog}` with your catalog (e.g. banking_demo_metadata)
-- or parameterize via Databricks SQL parameter markers / DAB variables.

-- =====================================================================
-- card_transactions  (100K rows)
-- =====================================================================
CREATE OR REPLACE TABLE ${catalog}.bronze.card_transactions AS
WITH base AS (
  SELECT id FROM RANGE(100000)
),
cities AS (
  SELECT array(
    'Metro-North','Metro-South','Metro-East','Metro-West','Metro-Central',
    'Coastal-A','Coastal-B','Mountain-A','Mountain-B','Desert-A',
    'River-A','River-B','Lake-A','Lake-B','Forest-A',
    'Valley-A','Valley-B','Plateau-A'
  ) AS c
),
mccs AS (
  SELECT array('5411','5812','5999','4111','6011','5541','5732','5942','7832','4511') AS m
),
merchants AS (
  SELECT array(
    'Amazon','Walmart','IKEA','Starbucks','McDonalds','Uber','Netflix','Spotify',
    'Apple Store','Google Play','Zara','H&M','Target','Costco','Home Depot',
    'Best Buy','Whole Foods','Trader Joes','CVS Pharmacy','Walgreens',
    'Shell Gas','BP Gas','Chevron Gas','Bank ATM','Airport Duty Free',
    'Hotel Chain A','Hotel Chain B','Airline A','Airline B','Car Rental A',
    'Restaurant A','Restaurant B','Restaurant C','Coffee Shop A','Coffee Shop B',
    'Movie Theater','Streaming Service','Cloud Provider','SaaS Platform',
    'E-Commerce Marketplace','Food Delivery','Ride Share','Grocery Chain',
    'Electronics Retailer','Fashion Retailer','Sports Retailer',
    'Bookstore','Pharmacy Chain','Department Store','Mall Kiosk'
  ) AS mer
)
SELECT
  printf('TXN-%09d', base.id)                                   AS transaction_id,
  cast(1000000 + int(floor(rand(1) * 50000)) AS int)            AS account_id,
  printf('****-****-****-%04d', int(floor(rand(2) * 10000)))    AS card_number_masked,
  merchants.mer[int(floor(rand(3) * size(merchants.mer)))]      AS merchant_name,
  mccs.m[int(floor(rand(4) * size(mccs.m)))]                    AS mcc,
  cast(round(-1.0 * log(1 - rand(5)) * 50.0 + rand(6) * 20, 2) AS decimal(12,2)) AS amount,
  case when rand(7) < 0.7 then 'USD' when rand(7) < 0.9 then 'EUR' else 'LOCAL' end AS currency,
  timestampadd(SECOND,
    int(floor(rand(8) * 17193600)),
    TIMESTAMP '2025-10-01 00:00:00')                            AS txn_timestamp,
  case
    when rand(9) < 0.50 then 'POS'
    when rand(9) < 0.80 then 'ECOMM'
    when rand(9) < 0.90 then 'ATM'
    else 'CONTACTLESS'
  end                                                            AS channel,
  case
    when rand(10) < 0.90 then 'APPROVED'
    when rand(10) < 0.98 then 'DECLINED'
    else 'REVERSED'
  end                                                            AS status,
  cities.c[int(floor(rand(11) * size(cities.c)))]                AS city
FROM base
CROSS JOIN cities
CROSS JOIN mccs
CROSS JOIN merchants;

-- =====================================================================
-- core_banking_cdc_movements  (150K rows)
-- =====================================================================
CREATE OR REPLACE TABLE ${catalog}.bronze.core_banking_cdc_movements AS
WITH base AS (
  SELECT id FROM RANGE(150000)
),
branch_codes AS (
  SELECT array('N','S','E','W','C','NE','NW','SE') AS bc
)
SELECT
  printf('OP-%09d', base.id)                                   AS cdc_op_id,
  cast(1000000 + int(floor(rand(12) * 50000)) AS int)          AS account_id,
  case
    when rand(13) < 0.60 then 'INSERT'
    when rand(13) < 0.95 then 'UPDATE'
    else 'DELETE'
  end                                                          AS operation_type,
  cast(round(-5000 + rand(14) * 505000, 2) AS decimal(14,2))   AS balance_before,
  cast(round((-5000 + rand(14) * 505000) + ((rand(15) - 0.5) * 4000), 2) AS decimal(14,2)) AS balance_after,
  case
    when rand(16) < 0.40 then 'SAVINGS'
    when rand(16) < 0.65 then 'CHECKING'
    when rand(16) < 0.75 then 'TERM_DEPOSIT'
    when rand(16) < 0.90 then 'CREDIT_CARD'
    else 'LOAN'
  end                                                          AS product_type,
  case
    when rand(17) < 0.70 then 'RETAIL'
    when rand(17) < 0.85 then 'PREMIUM'
    when rand(17) < 0.95 then 'SMB'
    else 'CORPORATE'
  end                                                          AS segment,
  printf('BR-%s-%03d',
    branch_codes.bc[int(floor(rand(18) * size(branch_codes.bc)))],
    int(floor(rand(19) * 999) + 1))                            AS branch_code,
  timestampadd(SECOND,
    int(floor(rand(20) * 1468800)),
    TIMESTAMP '2026-04-01 00:00:00')                           AS cdc_timestamp,
  'CORE_BANKING'                                               AS source_system
FROM base
CROSS JOIN branch_codes;

-- =====================================================================
-- wealth_positions  (25K rows)
-- =====================================================================
CREATE OR REPLACE TABLE ${catalog}.bronze.wealth_positions AS
WITH base AS (
  SELECT id FROM RANGE(25000)
),
tickers AS (
  SELECT array(
    'ACME','NOVA','LMN','XYZ','OMEGA','KAPPA','ORION','PHOENIX','ATLAS','APEX',
    'AAPL','MSFT','GOOGL','AMZN','NVDA','META','TSLA','SPY','QQQ','BRK.B',
    'JPM','V','MA','BA','XOM','CVX','PFE','KO','PEP','WMT','DIS','NKE','HD',
    'MCD','INTC','ORCL','CSCO','IBM','TSM','BABA','JNJ','PG','UNH',
    'FUND-GLOBAL-1','FUND-EMERG-1','FUND-TECH-1','FUND-BOND-1','FUND-REIT-1',
    'ETF-WORLD','ETF-NASDAQ','ETF-SP500','ETF-EMERGING','ETF-BONDS'
  ) AS t
),
instruments AS (
  SELECT array('EQUITY','FIXED_INCOME','MUTUAL_FUND','ETF','STRUCTURED') AS i
),
countries AS (
  SELECT array('US','UK','DE','JP','SG','AE','CA','AU','CH','FR') AS c
),
strategies AS (
  SELECT array('CONSERVATIVE','BALANCED','AGGRESSIVE') AS s
)
SELECT
  printf('POS-%08d', base.id)                                  AS position_id,
  cast(2000000 + int(floor(rand(21) * 10000)) AS int)          AS client_id,
  case
    when rand(22) < 0.35 then 'EQUITY'
    when rand(22) < 0.65 then 'FIXED_INCOME'
    when rand(22) < 0.80 then 'MUTUAL_FUND'
    when rand(22) < 0.95 then 'ETF'
    else 'STRUCTURED'
  end                                                           AS instrument_type,
  tickers.t[int(floor(rand(23) * size(tickers.t)))]             AS ticker,
  cast(round(-1.0 * log(1 - rand(24)) * 500.0, 4) AS decimal(16,4))  AS position_qty,
  cast(round(exp(10.5 + (rand(25) - 0.5) * 2.4), 2) AS decimal(14,2)) AS market_value_usd,
  cast(round((rand(26) - 0.5) * 1000, 2) AS decimal(14,2))      AS pnl_intraday,
  countries.c[int(floor(rand(27) * size(countries.c)))]         AS country,
  case
    when rand(28) < 0.40 then 'CONSERVATIVE'
    when rand(28) < 0.80 then 'BALANCED'
    else 'AGGRESSIVE'
  end                                                           AS portfolio_strategy,
  timestampadd(HOUR,
    9 + int(floor(rand(29) * 8)),
    TIMESTAMP '2026-04-17 00:00:00')                            AS snapshot_ts
FROM base
CROSS JOIN tickers
CROSS JOIN instruments
CROSS JOIN countries
CROSS JOIN strategies;

-- =====================================================================
-- regulatory_refdata  (5K rows)
-- =====================================================================
CREATE OR REPLACE TABLE ${catalog}.bronze.regulatory_refdata AS
WITH base AS (
  SELECT id FROM RANGE(5000)
),
subsidiaries AS (
  SELECT array('RETAIL','MICRO','INSURANCE','PENSION','WEALTH','OFFSHORE') AS s
),
metrics AS (
  SELECT array(
    'CAPITAL_RATIO','NPL_RATIO','ROE','LIQUIDITY_COVERAGE',
    'LEVERAGE_RATIO','LOAN_TO_DEPOSIT','COST_OF_RISK','EFFICIENCY_RATIO'
  ) AS m
),
periods AS (
  SELECT array('2026-01','2026-02','2026-03','2026-04') AS p
)
SELECT
  printf('REG-%06d', base.id)                                  AS ref_id,
  case
    when rand(30) < 0.25 then 'REP-01'
    when rand(30) < 0.50 then 'REP-02'
    when rand(30) < 0.75 then 'REP-03'
    when rand(30) < 0.90 then 'REP-04'
    else 'REP-05'
  end                                                          AS report_code,
  subsidiaries.s[int(floor(rand(31) * size(subsidiaries.s)))]  AS subsidiary,
  periods.p[int(floor(rand(32) * size(periods.p)))]            AS reporting_period,
  metrics.m[int(floor(rand(33) * size(metrics.m)))]            AS metric_name,
  cast(round(0.01 + rand(34) * 99.99, 4) AS decimal(10,4))     AS metric_value,
  date_add(DATE '2025-10-17', int(floor(rand(35) * 183)))      AS due_date,
  case
    when rand(36) < 0.80 then 'SUBMITTED'
    when rand(36) < 0.95 then 'PENDING'
    else 'DRAFT'
  end                                                          AS submission_status,
  case
    when rand(37) < 0.45 then 'BANKING_REG'
    when rand(37) < 0.70 then 'SECURITIES_REG'
    when rand(37) < 0.85 then 'CENTRAL_BANK'
    when rand(37) < 0.93 then 'INSURANCE_REG'
    else 'PENSION_REG'
  end                                                          AS regulator
FROM base
CROSS JOIN subsidiaries
CROSS JOIN metrics
CROSS JOIN periods;
