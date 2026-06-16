# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Layer: Raw Ingestion
# MAGIC Ingests raw CSV files (customers, accounts, transactions, branches, fx_rates)
# MAGIC into Delta tables with minimal transformation (add load metadata only).

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# Configurable paths
RAW_PATH = "/Volumes/finance_catalog/raw/landing"   # source CSV location (Unity Catalog Volume)
BRONZE_DB = "finance_catalog.bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE_DB}")

# COMMAND ----------

files = {
    "customers": "customers.csv",
    "accounts": "accounts.csv",
    "transactions": "transactions.csv",
    "branches": "branches.csv",
    "fx_rates": "fx_rates.csv"
}

for table, filename in files.items():
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{RAW_PATH}/{filename}")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(filename))
    )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{BRONZE_DB}.{table}")
    )

    print(f"Loaded {table}: {df.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

for table in files:
    display(spark.table(f"{BRONZE_DB}.{table}").limit(5))
