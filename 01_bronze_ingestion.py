# Databricks notebook source
# MAGIC %md
# MAGIC ### **Configuration**

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "biovanguard_pharma"
RAW_PATH = f"/Volumes/{CATALOG}/source_data/raw/"

"""
dbutils.widgets.dropdown("day", "1", ["1", "2"])
day = dbutils.widgets.get("day")
"""
day = 2

print(f"Processing Day {day}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Source-to-target mapping**

# COMMAND ----------

if day == "2":
    files = {
        "raw_hcp_master.csv": "brz_hcp_master",
        "raw_drug_catalog.csv": "brz_drug_catalog",
        "raw_rx_transactions.csv": "brz_rx_transactions"
    }
else:
    files = {
        "raw_hcp_master_day2.csv": "brz_hcp_master",
        "raw_rx_transactions_day2.csv": "brz_rx_transactions"
    }

print(files)

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Bronze ingestion**

# COMMAND ----------

for filename, table in files.items():

    target = f"{CATALOG}.bronze.{table}"

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(RAW_PATH + filename)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingestion_ts", F.current_timestamp())
    )

    if spark.catalog.tableExists(target):
        already_loaded = (
            spark.table(target)
            .filter(F.col("_source_file").endswith("/" + filename))
            .limit(1)
            .count()
        )

        if already_loaded:
            print(f"SKIPPED: {filename} already loaded")
            continue

    df.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(target)

    print(f"SUCCESS: {filename} -> {table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Validate Bronze tables**

# COMMAND ----------

for table in [
    "brz_hcp_master",
    "brz_drug_catalog",
    "brz_rx_transactions"
]:
    df = spark.table(f"{CATALOG}.bronze.{table}")

    print(f"{table}: {df.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Display ingested data**

# COMMAND ----------

display(spark.table(
    "biovanguard_pharma.bronze.brz_hcp_master"
))