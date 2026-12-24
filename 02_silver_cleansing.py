# Databricks notebook source
# MAGIC %md
# MAGIC ### Configuration and helper functions

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "biovanguard_pharma"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

'''
dbutils.widgets.dropdown("day", "1", ["1", "2"])
day = dbutils.widgets.get("day")
'''
day = 2

def clean_text(col):
    return F.trim(F.regexp_replace(F.col(col), r"\s+", " "))

def default_value(col, value):
    c = clean_text(col)
    return F.when(c.isNull() | (c == ""), value).otherwise(c)

def parse_date(col):
    return F.expr(f"""
        COALESCE(
            try_to_timestamp({col}, 'yyyy-MM-dd'),
            try_to_timestamp({col}, 'dd-MM-yyyy'),
            try_to_timestamp({col}, 'yyyy/MM/dd')
        )
    """).cast("date")

def deduplicate(df, key, timestamp):
    w = Window.partitionBy(key).orderBy(
        F.col(timestamp).desc_nulls_last(),
        F.col("_ingestion_ts").desc()
    )

    return (
        df.withColumn("row_num", F.row_number().over(w))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

def get_watermark(table):
    return (
        spark.table(f"{GOLD}.etl_control_table")
        .filter(F.col("table_id") == table)
        .select("last_watermark_ts")
        .first()[0]
    )

def save_silver(df, table):
    df.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"{SILVER}.{table}")

    print(f"SUCCESS: {table} - {df.count()} rows")

print(f"Processing Silver - Day {day}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### HCP Master cleansing

# COMMAND ----------

filename = (
    "raw_hcp_master.csv" if day == "2"
    else "raw_hcp_master_day2.csv"
)

hcp = (
    spark.table(f"{BRONZE}.brz_hcp_master")
    .filter(F.col("_source_file").endswith("/" + filename))
    .withColumn("created_date", F.to_timestamp("created_date"))
    .withColumn("modified_date", F.to_timestamp("modified_date"))
    .withColumn("_change_ts", F.coalesce("modified_date", "created_date"))
    .filter(F.col("_change_ts") > F.lit(get_watermark("slv_hcp_master")))
)

hcp = (
    hcp
    .withColumn("hcp_id", F.upper(clean_text("hcp_id")))
    .withColumn("full_name", F.initcap(clean_text("full_name")))
    .withColumn("clinic_city", F.initcap(clean_text("clinic_city")))
    .withColumn("specialty",
        F.upper(default_value("specialty", "GENERAL PRACTICE")))
    .withColumn("territory_code",
        F.upper(default_value("territory_code", "UNASSIGNED")))
    .withColumn("tier",
        F.initcap(default_value("tier", "Standard")))
    .withColumn("email", F.lower(clean_text("email")))
    .withColumn("onboard_date", parse_date("onboard_date"))
    .withColumn("onboard_year", F.year("onboard_date"))
)

hcp = hcp.withColumn(
    "is_email_valid",
    F.coalesce(
        F.col("email").rlike(
            r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
        ),
        F.lit(False)
    )
)

hcp = hcp.withColumn(
    "email",
    F.when(F.col("is_email_valid"), F.col("email"))
    .otherwise("invalid_or_missing@unknown.com")
)

hcp = deduplicate(hcp, "hcp_id", "_change_ts")

save_silver(hcp, "slv_hcp_master")

display(hcp)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Drug Catalog cleansing

# COMMAND ----------

drug = (
    spark.table(f"{BRONZE}.brz_drug_catalog")
    .withColumn("drug_id", F.upper(clean_text("drug_id")))
    .withColumn("brand_name", F.initcap(clean_text("brand_name")))
    .withColumn("therapeutic_area",
        F.upper(clean_text("therapeutic_area")))
    .withColumn("unit_wac_price",
        F.col("unit_wac_price").cast("decimal(10,2)"))
    .withColumn("rebate_pct",
        F.coalesce(
            F.expr("try_cast(rebate_pct AS DECIMAL(10,2))"),
            F.lit(0).cast("decimal(10,2)")
        ))
    .withColumn("launch_date", parse_date("launch_date"))
    .withColumn("launch_year", F.year("launch_date"))
)

drug = deduplicate(drug, "drug_id", "_ingestion_ts")

save_silver(drug, "slv_drug_catalog")

display(drug)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Rx Transactions cleansing

# COMMAND ----------

filename = (
    "raw_rx_transactions.csv" if day == "2"
    else "raw_rx_transactions_day2.csv"
)

rx = (
    spark.table(f"{BRONZE}.brz_rx_transactions")
    .filter(F.col("_source_file").endswith("/" + filename))
    .withColumn("created_ts", F.to_timestamp("created_ts"))
    .withColumn("modified_ts", F.to_timestamp("modified_ts"))
    .withColumn("_change_ts", F.coalesce("modified_ts", "created_ts"))
    .filter(F.col("_change_ts") > F.lit(get_watermark("slv_rx_transactions")))
    .withColumn("rx_id", F.upper(clean_text("rx_id")))
    .withColumn("hcp_id", F.upper(clean_text("hcp_id")))
    .withColumn("drug_id", F.upper(clean_text("drug_id")))
    .withColumn("rx_date", parse_date("rx_date"))
    .withColumn("channel", F.initcap(clean_text("channel")))
    .withColumn("payer_type", default_value("payer_type", "Unknown"))
    .withColumn("trx_qty", F.col("trx_qty").cast("int"))
    .withColumn("nrx_qty", F.col("nrx_qty").cast("int"))
    .withColumn("discount_amt",
        F.regexp_replace("discount_amt", r"[$,]", "")
        .cast("decimal(10,2)"))
)

rx = deduplicate(rx, "rx_id", "_change_ts")

quarantine = (
    rx.filter(F.col("trx_qty") < 0)
    .withColumn("rejection_reason", F.lit("Negative TRx quantity"))
)

rx_clean = rx.filter(F.col("trx_qty") >= 0)

save_silver(quarantine, "slv_rx_quarantine")
save_silver(rx_clean, "slv_rx_transactions")

display(rx_clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Silver Layer

# COMMAND ----------

for table in [
    "slv_hcp_master",
    "slv_drug_catalog",
    "slv_rx_transactions",
    "slv_rx_quarantine"
]:
    df = spark.table(f"{SILVER}.{table}")
    print(f"{table}: {df.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify data quality

# COMMAND ----------

display(spark.sql("""
SELECT hcp_id, COUNT(*) AS duplicate_count
FROM biovanguard_pharma.silver.slv_hcp_master
GROUP BY hcp_id
HAVING COUNT(*) > 1
"""))

display(spark.sql("""
SELECT hcp_id, full_name, email, is_email_valid
FROM biovanguard_pharma.silver.slv_hcp_master
WHERE is_email_valid = FALSE
"""))

display(spark.sql("""
SELECT rx_id, trx_qty, rejection_reason
FROM biovanguard_pharma.silver.slv_rx_quarantine
"""))