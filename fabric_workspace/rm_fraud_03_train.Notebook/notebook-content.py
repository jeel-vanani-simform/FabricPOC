# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # rm_fraud_03_train
# Trains a gradient-boosted-tree fraud classifier on
# `silver_transactions_enriched`, evaluates on a held-out split, persists the
# fitted pipeline to the lakehouse `Files/models/rm_fraud_model`, and logs
# metrics to MLflow (best-effort).
#
# NOTE: the model is saved directly to lakehouse storage rather than via
# `mlflow.spark.log_model`, because MLflow's artifact staging path
# (`/user/trusted-service-user/Files/tmp/mlflow/...`) returns HTTP 400 in this
# workspace. Lakehouse Delta/Files writes are unaffected.

# CELL ********************

WORKSPACE_ID = "43b0f67c-7504-4496-8660-6f88f8bbaf95"
FRAUD_LH_ID  = "ec400986-05d0-4c98-ab2d-1c5aedc64698"

TABLES_BASE = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Tables"
FILES_BASE  = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Files"
SILVER_PATH = f"{TABLES_BASE}/silver_transactions_enriched"
MODEL_PATH  = f"{FILES_BASE}/models/rm_fraud_model"      # PipelineModel location

EXPERIMENT = "rm_fraud_experiment"

NUMERIC_FEATURES = [
    "amount", "amt_zscore_customer", "hour_of_day", "is_weekend",
    "txn_count_1h", "txn_count_24h",
]
CATEGORICAL_FEATURES = ["merchant_category", "channel", "customer_segment"]
LABEL = "is_fraud"

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

data = spark.read.format("delta").load(SILVER_PATH).filter(F.col(LABEL).isNotNull())
train, test = data.randomSplit([0.8, 0.2], seed=42)
print(f"train={train.count()}  test={test.count()}  fraud_rate={data.agg(F.avg(LABEL)).first()[0]:.4f}")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
            for c in CATEGORICAL_FEATURES]
encoder = OneHotEncoder(
    inputCols=[f"{c}_idx" for c in CATEGORICAL_FEATURES],
    outputCols=[f"{c}_ohe" for c in CATEGORICAL_FEATURES],
)
assembler = VectorAssembler(
    inputCols=NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES],
    outputCol="features",
)
gbt = GBTClassifier(labelCol=LABEL, featuresCol="features", maxIter=60, maxDepth=5, seed=42)
pipeline = Pipeline(stages=indexers + [encoder, assembler, gbt])

model = pipeline.fit(train)
preds = model.transform(test)

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

auc = BinaryClassificationEvaluator(
    labelCol=LABEL, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
).evaluate(preds)

tp = preds.filter((F.col(LABEL) == 1) & (F.col("prediction") == 1)).count()
fp = preds.filter((F.col(LABEL) == 0) & (F.col("prediction") == 1)).count()
fn = preds.filter((F.col(LABEL) == 1) & (F.col("prediction") == 0)).count()
precision = tp / (tp + fp) if (tp + fp) else 0.0
recall = tp / (tp + fn) if (tp + fn) else 0.0
f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
print(f"AUC={auc:.4f}  precision={precision:.4f}  recall={recall:.4f}  f1={f1:.4f}")

# Best-effort MLflow metric logging (model artifact NOT logged here on purpose).
try:
    import mlflow
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name="gbt_fraud"):
        mlflow.log_params({"maxIter": 60, "maxDepth": 5})
        mlflow.log_metrics({"auc": auc, "precision": precision, "recall": recall, "f1": f1})
    print("Logged metrics to MLflow.")
except Exception as e:
    print(f"MLflow metric logging skipped ({e}).")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Persist the fitted pipeline to lakehouse Files (reliable OneLake path).
model.write().overwrite().save(MODEL_PATH)
print(f"Saved PipelineModel -> {MODEL_PATH}")
mssparkutils.notebook.exit(str({"auc": round(auc, 4), "precision": round(precision, 4), "recall": round(recall, 4)}))

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
