# Databricks notebook source
spark.sql("CREATE CATALOG IF NOT EXISTS biovanguard_pharma")

spark.sql("USE CATALOG biovanguard_pharma")

for schema in ["source_data", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    biovanguard_pharma.source_data.raw
""")

print("Catalog, schemas and volume created successfully.")

# COMMAND ----------

display(spark.sql("SHOW SCHEMAS IN biovanguard_pharma"))

# COMMAND ----------

RAW_PATH = "/Volumes/biovanguard_pharma/source_data/raw/"

display(dbutils.fs.ls(RAW_PATH))

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS
biovanguard_pharma.gold.etl_control_table (
    table_id STRING,
    max_created_date TIMESTAMP,
    max_modified_date TIMESTAMP,
    last_watermark_ts TIMESTAMP,
    last_run_status STRING
)
USING DELTA
""")

# COMMAND ----------

spark.sql("""
MERGE INTO biovanguard_pharma.gold.etl_control_table AS t
USING (
    SELECT 'slv_hcp_master' AS table_id
    UNION ALL
    SELECT 'slv_rx_transactions' AS table_id
) AS s
ON t.table_id = s.table_id

WHEN NOT MATCHED THEN
INSERT (
    table_id,
    max_created_date,
    max_modified_date,
    last_watermark_ts,
    last_run_status
)
VALUES (
    s.table_id,
    TIMESTAMP '1900-01-01 00:00:00',
    TIMESTAMP '1900-01-01 00:00:00',
    TIMESTAMP '1900-01-01 00:00:00',
    'INITIALIZED'
)
""")

display(spark.table(
    "biovanguard_pharma.gold.etl_control_table"
))