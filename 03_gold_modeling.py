# Databricks notebook source
# MAGIC %md
# MAGIC ### Configuration

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "biovanguard_pharma"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

'''
dbutils.widgets.dropdown("day", "1", ["1", "2"])
day = dbutils.widgets.get("day")
'''
day = 2

print(f"Gold processing - Day {day}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Gold HCP dimension

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.gld_dim_hcp (
    hcp_sk STRING,
    hcp_id STRING,
    full_name STRING,
    specialty STRING,
    clinic_city STRING,
    territory_code STRING,
    tier STRING,
    email STRING,
    is_email_valid BOOLEAN,
    onboard_date DATE,
    onboard_year INT,
    created_date TIMESTAMP,
    modified_date TIMESTAMP,
    effective_start_date DATE,
    effective_end_date DATE,
    is_active BOOLEAN
)
USING DELTA
""")

print("HCP dimension created")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Seed UNKNOWN HCP

# COMMAND ----------

spark.sql(f"""
MERGE INTO {GOLD}.gld_dim_hcp AS t
USING (SELECT 'UNKNOWN' AS hcp_id) AS s
ON t.hcp_id = s.hcp_id

WHEN NOT MATCHED THEN INSERT (
    hcp_sk, hcp_id, full_name, specialty,
    clinic_city, territory_code, tier,
    email, is_email_valid,
    effective_start_date, effective_end_date,
    is_active
)
VALUES (
    '-1', 'UNKNOWN', 'Unassigned Physician',
    'UNKNOWN', 'Unknown', 'UNASSIGNED',
    'Standard', 'invalid_or_missing@unknown.com',
    FALSE, DATE '1900-01-01',
    DATE '9999-12-31', TRUE
)
""")

print("UNKNOWN HCP seeded")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Implement SCD Type 2

# COMMAND ----------

spark.sql(f"""
MERGE INTO {GOLD}.gld_dim_hcp AS t

USING (
    SELECT
        s.hcp_id AS merge_key,
        s.*
    FROM {SILVER}.slv_hcp_master s

    UNION ALL

    SELECT
        CAST(NULL AS STRING) AS merge_key,
        s.*
    FROM {SILVER}.slv_hcp_master s
    JOIN {GOLD}.gld_dim_hcp d
        ON s.hcp_id = d.hcp_id
        AND d.is_active = TRUE
    WHERE NOT (
        s.territory_code <=> d.territory_code
        AND s.tier <=> d.tier
        AND s.specialty <=> d.specialty
        AND s.clinic_city <=> d.clinic_city
    )
) AS s

ON t.hcp_id = s.merge_key
AND t.is_active = TRUE

WHEN MATCHED AND NOT (
    s.territory_code <=> t.territory_code
    AND s.tier <=> t.tier
    AND s.specialty <=> t.specialty
    AND s.clinic_city <=> t.clinic_city
)
THEN UPDATE SET
    t.is_active = FALSE,
    t.effective_end_date =
        date_sub(CAST(s._change_ts AS DATE), 1)

WHEN MATCHED THEN UPDATE SET
    t.full_name = s.full_name,
    t.email = s.email,
    t.is_email_valid = s.is_email_valid,
    t.modified_date = s.modified_date

WHEN NOT MATCHED THEN INSERT (
    hcp_sk, hcp_id, full_name, specialty,
    clinic_city, territory_code, tier,
    email, is_email_valid, onboard_date,
    onboard_year, created_date, modified_date,
    effective_start_date, effective_end_date,
    is_active
)
VALUES (
    uuid(),
    s.hcp_id,
    s.full_name,
    s.specialty,
    s.clinic_city,
    s.territory_code,
    s.tier,
    s.email,
    s.is_email_valid,
    s.onboard_date,
    s.onboard_year,
    s.created_date,
    s.modified_date,
    CASE
        WHEN s.merge_key IS NULL
        THEN CAST(s._change_ts AS DATE)
        ELSE COALESCE(
            s.onboard_date,
            CAST(s._change_ts AS DATE)
        )
    END,
    DATE '9999-12-31',
    TRUE
)
""")

display(spark.table(f"{GOLD}.gld_dim_hcp"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Gold Drug dimension

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.gld_dim_drug
USING DELTA
AS
SELECT
    drug_id,
    brand_name,
    therapeutic_area,
    unit_wac_price,
    rebate_pct,
    launch_date,
    launch_year
FROM {SILVER}.slv_drug_catalog
""")

display(spark.table(f"{GOLD}.gld_dim_drug"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Gold Fact table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.gld_fact_rx_sales (
    rx_id STRING,
    rx_date DATE,
    hcp_sk STRING,
    hcp_id STRING,
    drug_id STRING,
    channel STRING,
    payer_type STRING,
    trx_qty INT,
    nrx_qty INT,
    discount_amt DECIMAL(10,2),
    created_ts TIMESTAMP,
    modified_ts TIMESTAMP
)
USING DELTA
""")

print("Fact table created")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Load Fact table with point-in-time attribution

# COMMAND ----------

spark.sql(f"""
MERGE INTO {GOLD}.gld_fact_rx_sales AS t

USING (
    SELECT
        r.rx_id,
        r.rx_date,
        COALESCE(h.hcp_sk, '-1') AS hcp_sk,
        COALESCE(h.hcp_id, 'UNKNOWN') AS hcp_id,
        r.drug_id,
        r.channel,
        r.payer_type,
        r.trx_qty,
        r.nrx_qty,
        r.discount_amt,
        r.created_ts,
        r.modified_ts
    FROM {SILVER}.slv_rx_transactions r

    LEFT JOIN {GOLD}.gld_dim_hcp h
        ON r.hcp_id = h.hcp_id
        AND r.rx_date BETWEEN
            h.effective_start_date
            AND h.effective_end_date
) AS s

ON t.rx_id = s.rx_id

WHEN MATCHED THEN UPDATE SET *

WHEN NOT MATCHED THEN INSERT *
""")

display(spark.table(f"{GOLD}.gld_fact_rx_sales"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Analytics Reporting View

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW
{GOLD}.vw_commercial_rx_analytics AS

SELECT
    f.rx_id,
    f.rx_date,
    f.hcp_sk,
    f.hcp_id,
    h.full_name,
    h.specialty,
    h.clinic_city,
    h.territory_code,
    h.tier,
    h.email,
    h.is_email_valid,

    f.drug_id,
    d.brand_name,
    d.therapeutic_area,
    d.unit_wac_price,
    d.rebate_pct,

    f.channel,
    f.payer_type,
    f.trx_qty,
    f.nrx_qty,
    f.discount_amt,

    ROUND(
        f.trx_qty * d.unit_wac_price, 2
    ) AS gross_sales_amt,

    ROUND(
        f.trx_qty * d.unit_wac_price
        * d.rebate_pct / 100.0, 2
    ) AS expected_rebate_amt,

    ROUND(
        f.trx_qty * d.unit_wac_price
        - f.discount_amt, 2
    ) AS net_sales_amt,

    ROUND(
        f.nrx_qty * 100.0 / NULLIF(f.trx_qty, 0), 2
    ) AS nrx_share_pct,

    CASE
        WHEN f.trx_qty * d.unit_wac_price
             - f.discount_amt > 25000
        THEN 'High (>25K)'

        WHEN f.trx_qty * d.unit_wac_price
             - f.discount_amt >= 10000
        THEN 'Medium (10K-25K)'

        ELSE 'Low (<10K)'
    END AS revenue_band,

    CASE
        WHEN f.hcp_id = 'UNKNOWN'
             OR h.hcp_id IS NULL
        THEN TRUE
        ELSE FALSE
    END AS is_orphan_hcp

FROM {GOLD}.gld_fact_rx_sales f

LEFT JOIN {GOLD}.gld_dim_hcp h
    ON f.hcp_sk = h.hcp_sk

LEFT JOIN {GOLD}.gld_dim_drug d
    ON f.drug_id = d.drug_id
""")

display(spark.table(
    f"{GOLD}.vw_commercial_rx_analytics"
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Gold tables

# COMMAND ----------

CATALOG = "biovanguard_pharma"
GOLD = f"{CATALOG}.gold"

for table in [
    "gld_dim_hcp",
    "gld_dim_drug",
    "gld_fact_rx_sales",
    "vw_commercial_rx_analytics"
]:
    df = spark.table(f"{GOLD}.{table}")
    print(f"{table}: {df.count()} rows")

duplicates = spark.sql(f"""
SELECT hcp_id
FROM {GOLD}.gld_dim_hcp
WHERE is_active = TRUE
GROUP BY hcp_id
HAVING COUNT(*) > 1
""").count()

assert duplicates == 0, "Duplicate active HCP records"

fact_count = spark.table(
    f"{GOLD}.gld_fact_rx_sales"
).count()

view_count = spark.table(
    f"{GOLD}.vw_commercial_rx_analytics"
).count()

assert fact_count == view_count, "Fact and view mismatch"

duplicate_rx = spark.sql(f"""
SELECT rx_id
FROM {GOLD}.gld_fact_rx_sales
GROUP BY rx_id
HAVING COUNT(*) > 1
""").count()

assert duplicate_rx == 0, "Duplicate Rx records"

invalid_dates = spark.sql(f"""
SELECT *
FROM {GOLD}.gld_dim_hcp
WHERE effective_end_date < effective_start_date
""").count()

assert invalid_dates == 0, "Invalid SCD2 date ranges"

print("Gold validation checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update control table watermarks

# COMMAND ----------

CATALOG = "biovanguard_pharma"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

spark.sql(f"""
MERGE INTO {GOLD}.etl_control_table AS t

USING (
    SELECT
        'slv_hcp_master' AS table_id,
        MAX(created_date) AS max_created_date,
        MAX(modified_date) AS max_modified_date,
        MAX(_change_ts) AS watermark
    FROM {SILVER}.slv_hcp_master

    UNION ALL

    SELECT
        'slv_rx_transactions',
        MAX(created_ts),
        MAX(modified_ts),
        MAX(_change_ts)
    FROM (
        SELECT created_ts, modified_ts, _change_ts
        FROM {SILVER}.slv_rx_transactions

        UNION ALL

        SELECT created_ts, modified_ts, _change_ts
        FROM {SILVER}.slv_rx_quarantine
    )
) AS s

ON t.table_id = s.table_id

WHEN MATCHED THEN UPDATE SET
    t.max_created_date =
        greatest(t.max_created_date, s.max_created_date),
    t.max_modified_date =
        greatest(t.max_modified_date, s.max_modified_date),
    t.last_watermark_ts =
        greatest(t.last_watermark_ts, s.watermark),
    t.last_run_status = 'SUCCESS'
""")

display(spark.table(f"{GOLD}.etl_control_table"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Capture Day 1 HCP evidence

# COMMAND ----------

display(spark.sql("""
SELECT hcp_sk, hcp_id, territory_code,
       specialty, tier, effective_start_date,
       effective_end_date, is_active
FROM biovanguard_pharma.gold.gld_dim_hcp
WHERE hcp_id IN ('HCP-101', 'HCP-103')
ORDER BY hcp_id, effective_start_date
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD2 history

# COMMAND ----------

display(spark.sql("""
SELECT hcp_id, territory_code, specialty,
       tier, effective_start_date,
       effective_end_date, is_active
FROM biovanguard_pharma.gold.gld_dim_hcp
WHERE hcp_id IN ('HCP-101', 'HCP-103')
ORDER BY hcp_id, effective_start_date
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Point-in-time Revenue Attribution

# COMMAND ----------

display(spark.sql("""
SELECT rx_id, rx_date, hcp_id, hcp_sk,
       territory_code, tier, net_sales_amt
FROM biovanguard_pharma.gold.vw_commercial_rx_analytics
WHERE hcp_id = 'HCP-101'
ORDER BY rx_date
"""))

# COMMAND ----------

display(spark.sql("""
DESCRIBE HISTORY biovanguard_pharma.gold.etl_control_table
"""))

# COMMAND ----------

# Day 1 Control Table - Historical Evidence

display(spark.sql("""
SELECT *
FROM biovanguard_pharma.gold.etl_control_table
VERSION AS OF 2
"""))

# COMMAND ----------

for schema in ["bronze", "silver", "gold"]:
    print(f"\n{schema.upper()} SCHEMA")
    display(spark.sql(f"""
        SHOW TABLES IN biovanguard_pharma.{schema}
    """))

display(spark.sql("""
SHOW VOLUMES IN biovanguard_pharma.source_data
"""))

# COMMAND ----------

display(spark.sql("""
SELECT
    ROUND(SUM(gross_sales_amt), 2) AS gross_sales,
    ROUND(SUM(discount_amt), 2) AS discounts,
    ROUND(SUM(net_sales_amt), 2) AS net_sales,
    SUM(trx_qty) AS total_trx,
    SUM(nrx_qty) AS total_nrx,
    ROUND(
        SUM(nrx_qty) * 100.0 /
        NULLIF(SUM(trx_qty), 0), 2
    ) AS nrx_share_pct
FROM biovanguard_pharma.gold.vw_commercial_rx_analytics
"""))

# COMMAND ----------

display(spark.sql("""
WITH top_territory AS (
    SELECT territory_code,
           SUM(net_sales_amt) AS total_net_sales
    FROM biovanguard_pharma.gold.vw_commercial_rx_analytics
    GROUP BY territory_code
    ORDER BY total_net_sales DESC
    LIMIT 1
)
SELECT
    v.territory_code,
    v.tier,
    SUM(v.trx_qty) AS total_trx,
    ROUND(SUM(v.net_sales_amt), 2) AS net_sales
FROM biovanguard_pharma.gold.vw_commercial_rx_analytics v
JOIN top_territory t
    ON v.territory_code = t.territory_code
GROUP BY v.territory_code, v.tier
ORDER BY total_trx DESC
"""))

# COMMAND ----------

display(spark.sql("""
SELECT
    hcp_id,
    MAX(full_name) AS doctor_name,
    COUNT(DISTINCT rx_id) AS rx_count,
    SUM(trx_qty) AS total_trx,
    SUM(nrx_qty) AS total_nrx,
    ROUND(
        SUM(nrx_qty) * 100.0 /
        NULLIF(SUM(trx_qty), 0), 2
    ) AS nrx_share_pct
FROM biovanguard_pharma.gold.vw_commercial_rx_analytics
WHERE is_orphan_hcp = FALSE
GROUP BY hcp_id
HAVING COUNT(DISTINCT rx_id) >= 2
   AND SUM(trx_qty) > 0
ORDER BY nrx_share_pct DESC, hcp_id
LIMIT 3
"""))

# COMMAND ----------

display(spark.sql("""
SELECT
    rx_id,
    rx_date,
    hcp_id,
    brand_name,
    trx_qty,
    nrx_qty,
    net_sales_amt,
    SUM(net_sales_amt) OVER () AS total_unattributed_revenue
FROM biovanguard_pharma.gold.vw_commercial_rx_analytics
WHERE is_orphan_hcp = TRUE
ORDER BY net_sales_amt DESC
"""))

# COMMAND ----------

display(spark.sql("""
SELECT
    hcp_id,
    full_name,
    email,
    rx_id,
    net_sales_amt
FROM biovanguard_pharma.gold.vw_commercial_rx_analytics
WHERE hcp_id = 'UNKNOWN'
   OR email = 'invalid_or_missing@unknown.com'
   OR email IS NULL
   OR TRIM(email) = ''
ORDER BY net_sales_amt DESC
"""))