# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # rm_fraud_02_silver
# Enriches validated bronze into `silver_transactions_enriched` with the
# features the fraud model consumes: temporal fields, per-customer amount
# z-score, and transaction velocity (1h / 24h counts).

# CELL ********************

WORKSPACE_ID = "43b0f67c-7504-4496-8660-6f88f8bbaf95"
FRAUD_LH_ID  = "ec400986-05d0-4c98-ab2d-1c5aedc64698"

TABLES_BASE   = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Tables"
BRONZE_VALID  = f"{TABLES_BASE}/bronze_transactions_valid"
SILVER_PATH   = f"{TABLES_BASE}/silver_transactions_enriched"

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.read.format("delta").load(BRONZE_VALID)

# Temporal features
df = (
    bronze
    .withColumn("hour_of_day", F.hour("event_time"))
    .withColumn("day_of_week", F.dayofweek("event_time"))          # 1=Sun..7=Sat
    .withColumn("is_weekend", F.col("day_of_week").isin(1, 7).cast("int"))
)

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Per-customer amount statistics -> z-score (how unusual is this spend for them)
cust = Window.partitionBy("customer_id")
df = (
    df.withColumn("_cust_mean", F.avg("amount").over(cust))
      .withColumn("_cust_std", F.stddev_pop("amount").over(cust))
      .withColumn(
          "amt_zscore_customer",
          F.when(F.col("_cust_std") > 0,
                 (F.col("amount") - F.col("_cust_mean")) / F.col("_cust_std"))
           .otherwise(F.lit(0.0)),
      )
)

# Customer segment from typical spend
df = df.withColumn(
    "customer_segment",
    F.when(F.col("_cust_mean") < 25, "low")
     .when(F.col("_cust_mean") < 100, "medium")
     .otherwise("high"),
)

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Velocity: count of a customer's transactions in the trailing 1h / 24h.
epoch = F.col("event_time").cast("long")
w_1h = (Window.partitionBy("customer_id").orderBy(epoch)
        .rangeBetween(-3600, 0))
w_24h = (Window.partitionBy("customer_id").orderBy(epoch)
         .rangeBetween(-86400, 0))

df = (
    df.withColumn("txn_count_1h", F.count("*").over(w_1h))
      .withColumn("txn_count_24h", F.count("*").over(w_24h))
)

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Simple per-row DQ score: fraction of feature columns that are non-null.
feature_cols = [
    "hour_of_day", "day_of_week", "is_weekend", "amt_zscore_customer",
    "customer_segment", "txn_count_1h", "txn_count_24h",
]
non_null = sum(F.col(c).isNotNull().cast("int") for c in feature_cols)
df = df.withColumn("_dq_score", (non_null / F.lit(len(feature_cols))).cast("double"))

silver = (
    df.select(
        "transaction_id", "customer_id", "amount", "currency", "merchant",
        "merchant_category", "channel", "customer_segment", "event_time",
        "hour_of_day", "day_of_week", "is_weekend", "amt_zscore_customer",
        "txn_count_1h", "txn_count_24h", "is_fraud", "_dq_score",
    )
    .withColumn("_processed_ts", F.current_timestamp())
)

(silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(SILVER_PATH))
print(f"Wrote {silver.count()} rows -> silver_transactions_enriched")
silver.select("amt_zscore_customer", "txn_count_1h", "txn_count_24h", "is_fraud").summary().show()

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
