# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # rm_fraud_06_orchestrator
# One-click end-to-end run of the Fraud domain. Executes each stage by name
# via `notebookutils.notebook.run`, so it works immediately after the first
# Git sync with **no item IDs to wire**. The formal `rm_fraud_pipeline`
# DataPipeline mirrors this DAG for scheduled runs.
#
# DAG:  generator -> bronze -> silver -> (train, first run only) -> score -> dq

# CELL ********************

RUN_TRAINING = True     # set False for incremental runs once a model is registered
TIMEOUT = 3600

stages = [
    ("rm_fraud_00_generator", "generate synthetic transactions"),
    ("rm_fraud_01_bronze",    "validate + quarantine against contract"),
    ("rm_fraud_02_silver",    "enrich + feature engineering"),
]
if RUN_TRAINING:
    stages.append(("rm_fraud_03_train", "train + register rm_fraud_model"))
stages += [
    ("rm_fraud_04_score", "score -> gold_fraud_scores"),
    ("rm_fraud_05_dq",    "data-quality observability"),
]

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import notebookutils

results = {}
for name, desc in stages:
    print(f"\n=== {name}  ({desc}) ===")
    out = notebookutils.notebook.run(name, TIMEOUT)
    results[name] = out
    print(f"    -> {out}")

print("\nAll stages complete.")
for k, v in results.items():
    print(f"  {k}: {v}")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
