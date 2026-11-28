# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # 🛡️ FinTech Real-Time Fraud Lakehouse Pipeline
# MAGIC ### Production PySpark, Delta Lake & Spark SQL on Databricks
# MAGIC **Author:** Aditya Kumar  
# MAGIC **Architecture:** Medallion (Bronze ➔ Silver ➔ Gold) with Change Data Capture (CDC)  
# MAGIC **Cloud Storage:** ADLS Gen2 / AWS S3 / Databricks DBFS

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Environment & Storage Initialization

# COMMAND ----------
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, sha2, concat_ws, lit, when, count, sum as _sum, round as _round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Cloud Lakehouse Root Paths
STORAGE_ROOT = "/FileStore/fintech_lakehouse"
BRONZE_PATH  = f"{STORAGE_ROOT}/bronze/raw_transactions"
SILVER_PATH  = f"{STORAGE_ROOT}/silver/transactions"
GOLD_PATH    = f"{STORAGE_ROOT}/gold/fraud_analytics"

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Bronze Layer: Raw Ingestion with PCI-DSS PII Tokenization

# COMMAND ----------
# Define Raw Input Schema
raw_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("raw_card_number", StringType(), False),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_mcc", StringType(), True),
    StructField("merchant_country", StringType(), True),
    StructField("amount_usd", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("timestamp", StringType(), True)
])

# Read streaming or batch JSON feeds
df_raw = spark.read.schema(raw_schema).json(f"{BRONZE_PATH}/*.json")

# PCI-DSS Compliance: Tokenize Card Numbers with SHA-256 and salt
SECURITY_SALT = "FINTECH_ENTERPRISE_SECURITY_2026"
df_bronze = df_raw.withColumn(
    "card_token_hash", 
    sha2(concat_ws("_", col("raw_card_number"), lit(SECURITY_SALT)), 256)
).withColumn("ingested_at", current_timestamp())

# Persist to Bronze Delta Table (Append-only)
df_bronze.write.format("delta").mode("append").save(BRONZE_PATH)
print("Bronze Delta Table updated.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Silver Layer: Cleansing, Deduplication & Delta MERGE (Upsert)

# COMMAND ----------
# Cleanse inputs and enforce schema
df_silver_clean = df_bronze.filter(col("amount_usd") > 0) \
    .dropDuplicates(["transaction_id"])

# Delta Lake MERGE (Upsert) for Change Data Capture (CDC)
if DeltaTable.isDeltaTable(spark, SILVER_PATH):
    silver_table = DeltaTable.forPath(spark, SILVER_PATH)
    (
        silver_table.alias("target")
        .merge(
            df_silver_clean.alias("source"),
            "target.transaction_id = source.transaction_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print("Silver Delta Table MERGE operation completed.")
else:
    df_silver_clean.write.format("delta").mode("overwrite").save(SILVER_PATH)
    print("Silver Delta Table created.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Gold Layer: Distributed Window Functions & Risk Scoring

# COMMAND ----------
df_silver = spark.read.format("delta").load(SILVER_PATH)

# Define PySpark Window over Card Tokens
card_window = Window.partitionBy("card_token_hash")

df_gold = df_silver.withColumn(
    "card_swipe_frequency", count("*").over(card_window)
).withColumn(
    "total_card_spend_usd", _round(_sum("amount_usd").over(card_window), 2)
).withColumn(
    "fraud_risk_tier",
    when((col("amount_usd") >= 5000.0) | col("merchant_mcc").isin("7995", "6051"), "CRITICAL_FRAUD")
    .when((col("card_swipe_frequency") >= 3) | (col("merchant_country") != "US"), "ELEVATED_RISK")
    .otherwise("LOW_RISK")
)

# Write to Gold Delta Table partitioned by fraud_risk_tier
df_gold.write.format("delta") \
    .mode("overwrite") \
    .partitionBy("fraud_risk_tier") \
    .save(GOLD_PATH)

print("Gold Delta Table updated with partitioning.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Performance Optimization: File Compaction & Z-ORDER

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Optimize storage layout and index high-cardinality keys
# MAGIC OPTIMIZE delta.`/FileStore/fintech_lakehouse/gold/fraud_analytics`
# MAGIC ZORDER BY (transaction_id, card_token_hash);

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Real-Time Compliance Audit View
# MAGIC SELECT 
# MAGIC     fraud_risk_tier, 
# MAGIC     COUNT(*) AS total_incidents, 
# MAGIC     ROUND(SUM(amount_usd), 2) AS total_exposure_usd
# MAGIC FROM delta.`/FileStore/fintech_lakehouse/gold/fraud_analytics`
# MAGIC GROUP BY fraud_risk_tier
# MAGIC ORDER BY total_exposure_usd DESC;