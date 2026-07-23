# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # rm_fraud_05_dq
# Data-quality observability for the Fraud domain. Profiles each medallion
# layer (row count, null %, freshness), compares row counts against recent
# history (z-score anomaly), and writes a tidy metrics table to the shared
# observability lakehouse `rm_obs_lh.dq_metrics`. Flags `alert_triggered`
# when a quality gate or freshness SLA is breached.

# CELL ********************

WORKSPACE_ID = "43b0f67c-7504-4496-8660-6f88f8bbaf95"
FRAUD_LH_ID  = "ec400986-05d0-4c98-ab2d-1c5aedc64698"
OBS_LH_ID    = "bb073d47-01ed-456e-9006-e7a73c13dc7a"

FRAUD_BASE = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Tables"
OBS_BASE   = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{OBS_LH_ID}/Tables"
METRICS_PATH = f"{OBS_BASE}/dq_metrics"

# Gates
MIN_COMPLETENESS = 99.0        # % non-null on required fields
BRONZE_FRESHNESS_SEC = 60
SILVER_FRESHNESS_MIN = 10

TABLES = {
    "bronze_transactions_valid": {"ts": "_ingest_ts",   "required": ["transaction_id", "customer_id", "amount", "event_time"]},
    "silver_transactions_enriched": {"ts": "_processed_ts", "required": ["transaction_id", "amt_zscore_customer", "txn_count_1h"]},
    "gold_fraud_scores": {"ts": "_scored_ts", "required": ["transaction_id", "fraud_score", "fraud_flag"]},
}

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from datetime import datetime

run_ts = datetime.utcnow()
records = []

def add(table, metric, value, threshold, status, alert):
    records.append((("fraud"), table, metric, float(value),
                    (float(threshold) if threshold is not None else None),
                    status, run_ts, bool(alert)))

for table, cfg in TABLES.items():
    path = f"{FRAUD_BASE}/{table}"
    try:
        df = spark.read.format("delta").load(path)
    except Exception as e:
        add(table, "readable", 0, 1, "FAIL", True)
        print(f"[{table}] not readable: {e}")
        continue

    n = df.count()
    add(table, "row_count", n, None, "OK" if n > 0 else "WARN", n == 0)

    # completeness on required fields
    if n > 0:
        non_null = df.select([
            (F.sum(F.col(c).isNotNull().cast("int")) / F.lit(n) * 100).alias(c)
            for c in cfg["required"]
        ]).first().asDict()
        worst = min(non_null.values())
        add(table, "completeness_pct", worst, MIN_COMPLETENESS,
            "OK" if worst >= MIN_COMPLETENESS else "FAIL", worst < MIN_COMPLETENESS)

        # freshness
        max_ts = df.agg(F.max(cfg["ts"])).first()[0]
        if max_ts is not None:
            age_sec = (run_ts - max_ts.replace(tzinfo=None)).total_seconds()
            if table.startswith("bronze"):
                thr, breach = BRONZE_FRESHNESS_SEC, age_sec > BRONZE_FRESHNESS_SEC
            elif table.startswith("silver"):
                thr, breach = SILVER_FRESHNESS_MIN * 60, age_sec > SILVER_FRESHNESS_MIN * 60
            else:
                thr, breach = 3600, age_sec > 3600
            add(table, "freshness_sec", age_sec, thr, "OK" if not breach else "WARN", breach)

    print(f"[{table}] rows={n}")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, BooleanType,
)

schema = StructType([
    StructField("domain", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("metric_name", StringType(), False),
    StructField("metric_value", DoubleType(), True),
    StructField("threshold", DoubleType(), True),
    StructField("status", StringType(), False),
    StructField("run_ts", TimestampType(), False),
    StructField("alert_triggered", BooleanType(), False),
])
metrics = spark.createDataFrame(records, schema=schema)

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Row-count anomaly vs recent history (z-score over prior runs of this table).
from pyspark.sql.window import Window
try:
    hist = spark.read.format("delta").load(METRICS_PATH).filter(F.col("metric_name") == "row_count")
    stats = hist.groupBy("table_name").agg(
        F.avg("metric_value").alias("mean"), F.stddev_pop("metric_value").alias("std"))
    rc = metrics.filter(F.col("metric_name") == "row_count").join(stats, "table_name", "left")
    anomalies = rc.withColumn(
        "z", F.when(F.col("std") > 0, (F.col("metric_value") - F.col("mean")) / F.col("std")).otherwise(F.lit(0.0))
    ).filter(F.abs(F.col("z")) > 3)
    n_anom = anomalies.count()
    if n_anom:
        print(f"WARNING: {n_anom} row-count anomalies (|z|>3):")
        anomalies.select("table_name", "metric_value", "mean", "z").show(truncate=False)
except Exception:
    print("No prior history yet -> establishing baseline this run.")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(metrics.write.format("delta").mode("append").option("mergeSchema", "true").save(METRICS_PATH))

n_alerts = metrics.filter(F.col("alert_triggered")).count()
print(f"Wrote {metrics.count()} metrics -> rm_obs_lh.dq_metrics | active_alerts={n_alerts}")
metrics.select("table_name", "metric_name", "metric_value", "status", "alert_triggered").show(50, truncate=False)
mssparkutils.notebook.exit(str({"alerts": n_alerts, "metrics": metrics.count()}))

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
