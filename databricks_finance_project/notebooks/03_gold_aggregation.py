# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Layer: Business Aggregates
# MAGIC Creates business-ready aggregate tables for dashboards:
# MAGIC - Daily transaction summary
# MAGIC - Customer 360 / risk profile
# MAGIC - Fraud monitoring
# MAGIC - Branch performance

# COMMAND ----------

from pyspark.sql import functions as F

SILVER_DB = "finance_catalog.silver"
GOLD_DB = "finance_catalog.gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_DB}")

df_txn = spark.table(f"{SILVER_DB}.transactions")
df_customers = spark.table(f"{SILVER_DB}.customers")
df_accounts = spark.table(f"{SILVER_DB}.accounts")
df_branches = spark.table("finance_catalog.bronze.branches")

# COMMAND ----------

# MAGIC %md ## Gold 1: Daily Transaction Summary

# COMMAND ----------

daily_summary = (
    df_txn.groupBy("transaction_day", "transaction_type", "channel")
    .agg(
        F.count("*").alias("txn_count"),
        F.round(F.sum("amount_usd"), 2).alias("total_amount_usd"),
        F.round(F.avg("amount_usd"), 2).alias("avg_amount_usd"),
        F.sum("is_fraud_flag").alias("fraud_count")
    )
)

daily_summary.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD_DB}.daily_transaction_summary")

# COMMAND ----------

# MAGIC %md ## Gold 2: Customer 360 / Risk Profile

# COMMAND ----------

customer_txn_stats = (
    df_txn.groupBy("customer_id")
    .agg(
        F.count("*").alias("total_transactions"),
        F.round(F.sum("amount_usd"), 2).alias("total_spend_usd"),
        F.round(F.avg("amount_usd"), 2).alias("avg_txn_usd"),
        F.sum("is_fraud_flag").alias("fraud_flags"),
        F.max("transaction_date").alias("last_txn_date")
    )
)

customer_360 = (
    df_customers
    .join(customer_txn_stats, "customer_id", "left")
    .join(df_accounts.groupBy("customer_id").agg(F.count("*").alias("num_accounts")), "customer_id", "left")
    .withColumn(
        "risk_score",
        F.when(F.col("fraud_flags") > 0, F.lit("High"))
         .when(F.col("kyc_status") != "Verified", F.lit("Medium"))
         .otherwise(F.lit("Low"))
    )
    .fillna(0, subset=["total_transactions", "total_spend_usd", "avg_txn_usd", "fraud_flags", "num_accounts"])
)

customer_360.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD_DB}.customer_360")

# COMMAND ----------

# MAGIC %md ## Gold 3: Fraud Monitoring

# COMMAND ----------

fraud_txns = (
    df_txn.filter(F.col("is_fraud_flag") == 1)
    .join(df_customers.select("customer_id", "full_name", "segment", "branch_id"), "customer_id", "left")
    .join(df_branches.select("branch_id", "branch_name", "country", "region"), "branch_id", "left")
    .select(
        "transaction_id", "transaction_date", "customer_id", "full_name",
        "segment", "amount_usd", "currency", "channel",
        "branch_name", "country", "region"
    )
)

fraud_txns.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD_DB}.fraud_monitoring")

# COMMAND ----------

# MAGIC %md ## Gold 4: Branch Performance

# COMMAND ----------

branch_perf = (
    df_customers.select("customer_id", "branch_id")
    .join(df_txn, "customer_id")
    .join(df_branches, "branch_id")
    .groupBy("branch_id", "branch_name", "city", "country", "region")
    .agg(
        F.countDistinct("customer_id").alias("active_customers"),
        F.count("*").alias("txn_count"),
        F.round(F.sum("amount_usd"), 2).alias("total_volume_usd"),
        F.sum("is_fraud_flag").alias("fraud_count")
    )
)

branch_perf.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{GOLD_DB}.branch_performance")

print("Gold layer complete.")
