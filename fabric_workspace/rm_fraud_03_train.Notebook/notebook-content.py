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
# `silver_transactions_enriched`, evaluates on a held-out split, and logs +
# registers the model as **rm_fraud_model** in MLflow.

# CELL ********************

WORKSPACE_ID = "43b0f67c-7504-4496-8660-6f88f8bbaf95"
FRAUD_LH_ID  = "ec400986-05d0-4c98-ab2d-1c5aedc64698"

TABLES_BASE = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Tables"
SILVER_PATH = f"{TABLES_BASE}/silver_transactions_enriched"

MODEL_NAME  = "rm_fraud_model"
EXPERIMENT  = "rm_fraud_experiment"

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
import mlflow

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

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mlflow.set_experiment(EXPERIMENT)
with mlflow.start_run(run_name="gbt_fraud") as run:
    model = pipeline.fit(train)
    preds = model.transform(test)

    auc = BinaryClassificationEvaluator(
        labelCol=LABEL, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    ).evaluate(preds)

    tp = preds.filter((F.col(LABEL) == 1) & (F.col("prediction") == 1)).count()
    fp = preds.filter((F.col(LABEL) == 0) & (F.col("prediction") == 1)).count()
    fn = preds.filter((F.col(LABEL) == 1) & (F.col("prediction") == 0)).count()
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0

    mlflow.log_params({"maxIter": 60, "maxDepth": 5, "features": len(NUMERIC_FEATURES) + len(CATEGORICAL_FEATURES)})
    mlflow.log_metrics({"auc": auc, "precision": precision, "recall": recall, "f1": f1})
    mlflow.spark.log_model(model, artifact_path="model", registered_model_name=MODEL_NAME)

    print(f"AUC={auc:.4f}  precision={precision:.4f}  recall={recall:.4f}  f1={f1:.4f}")
    print(f"Registered '{MODEL_NAME}' from run {run.info.run_id}")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
