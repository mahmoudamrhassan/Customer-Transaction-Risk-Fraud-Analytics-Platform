# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Layer: Cleaned & Conformed
# MAGIC Cleans data types, removes duplicates/nulls, enforces referential integrity,
# MAGIC and joins transactions with account/customer dimensions.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_DB = "finance_catalog.bronze"
SILVER_DB = "finance_catalog.silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER_DB}")

# COMMAND ----------

# MAGIC %md ## Customers (Silver)

# COMMAND ----------

df_customers = (
    spark.table(f"{BRONZE_DB}.customers")
    .dropDuplicates(["customer_id"])
    .withColumn("dob", F.to_date("dob"))
    .withColumn("signup_date", F.to_date("signup_date"))
    .withColumn("age", F.floor(F.months_between(F.current_date(), F.col("dob")) / 12))
    .filter(F.col("customer_id").isNotNull())
)

df_customers.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{SILVER_DB}.customers")

# COMMAND ----------

# MAGIC %md ## Accounts (Silver)

# COMMAND ----------

df_accounts = (
    spark.table(f"{BRONZE_DB}.accounts")
    .dropDuplicates(["account_id"])
    .withColumn("open_date", F.to_date("open_date"))
    .filter(F.col("account_id").isNotNull())
)

df_accounts.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{SILVER_DB}.accounts")

# COMMAND ----------

# MAGIC %md ## FX Rates (Silver)

# COMMAND ----------

df_fx = (
    spark.table(f"{BRONZE_DB}.fx_rates")
    .withColumn("date", F.to_date("date"))
    .dropDuplicates(["date", "currency"])
)

df_fx.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{SILVER_DB}.fx_rates")

# COMMAND ----------

# MAGIC %md ## Transactions (Silver) - cleaned + enriched with FX to USD

# COMMAND ----------

df_txn_enriched = (
    df_txn.alias("t")
    .join(
        df_fx.alias("fx"),
        (F.col("t.currency") == F.col("fx.currency")) & (F.col("t.transaction_day") == F.col("fx.date")),
        "left"
    )
    .withColumn("amount_usd", F.round(F.col("t.amount") * F.coalesce(F.col("fx.rate_to_usd"), F.lit(1.0)), 2))
    .drop(F.col("fx.currency"))
    .join(df_accounts.select("account_id", "customer_id", "account_type"), "account_id", "left")
    .select(
        "transaction_id", "account_id", "customer_id", "account_type",
        "transaction_date", "transaction_day", "transaction_type",
        "amount", "currency", "amount_usd", "merchant_category",
        "channel", "is_fraud_flag"
    )
)

df_txn_enriched.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("transaction_day") \
    .saveAsTable(f"{SILVER_DB}.transactions")

print("Silver layer complete:", df_txn_enriched.count(), "transactions")
