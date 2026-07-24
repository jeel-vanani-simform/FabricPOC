# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # rm_fraud_04_score
# Loads the latest **rm_fraud_model** from the MLflow registry, scores
# `silver_transactions_enriched`, and writes `gold_fraud_scores` with a
# probability, a flag, and a human-readable risk reason. History-preserving
# (append), with inference latency logged.

# CELL ********************

WORKSPACE_ID = "43b0f67c-7504-4496-8660-6f88f8bbaf95"
FRAUD_LH_ID  = "ec400986-05d0-4c98-ab2d-1c5aedc64698"

TABLES_BASE = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Tables"
FILES_BASE  = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Files"
SILVER_PATH = f"{TABLES_BASE}/silver_transactions_enriched"
GOLD_PATH   = f"{TABLES_BASE}/gold_fraud_scores"
MODEL_PATH  = f"{FILES_BASE}/models/rm_fraud_model"     # PipelineModel saved by rm_fraud_03_train

MODEL_VERSION  = "file-v1"
FLAG_THRESHOLD = 0.5

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

model = PipelineModel.load(MODEL_PATH)
model_version = MODEL_VERSION
print(f"Loaded PipelineModel from {MODEL_PATH} (version {model_version})")

silver = spark.read.format("delta").load(SILVER_PATH)

t0 = time.time()
scored = model.transform(silver)
# probability vector -> P(fraud) = element 1
scored = scored.withColumn("fraud_score", vector_to_array("probability")[1])
scored = scored.cache()
n = scored.count()                      # force evaluation to time inference
inference_ms = int((time.time() - t0) * 1000 / max(1, n) * n)
print(f"Scored {n} rows in ~{inference_ms} ms")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Human-readable risk reason from the strongest contributing signals.
risk_reason = (
    F.concat_ws("; ",
        F.when(F.col("amt_zscore_customer") > 4, F.lit("amount far above customer baseline")),
        F.when(F.col("txn_count_1h") >= 4, F.lit("high velocity (>=4 txns/hour)")),
        F.when(F.col("hour_of_day").isin(0, 1, 2, 3, 4), F.lit("nocturnal transaction")),
        F.when(F.col("merchant_category").isin("gambling", "crypto", "jewelry"), F.lit("high-risk merchant category")),
    )
)

gold = (
    scored
    .withColumn("fraud_flag", (F.col("fraud_score") >= F.lit(FLAG_THRESHOLD)).cast("int"))
    .withColumn("risk_reason",
                F.when(F.length(risk_reason) > 0, risk_reason).otherwise(F.lit("model_signal")))
    .withColumn("model_version", F.lit(str(model_version)))
    .withColumn("inference_ms", F.lit(inference_ms))
    .withColumn("_scored_ts", F.current_timestamp())
    .select(
        "transaction_id", "customer_id", "amount", "merchant", "merchant_category",
        "channel", "event_time", "fraud_score", "fraud_flag", "risk_reason",
        "is_fraud", "model_version", "inference_ms", "_scored_ts",
    )
)

(gold.write.format("delta").mode("append").option("mergeSchema", "true").save(GOLD_PATH))
flagged = gold.filter(F.col("fraud_flag") == 1).count()
print(f"Wrote {gold.count()} scored rows -> gold_fraud_scores | flagged={flagged}")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
