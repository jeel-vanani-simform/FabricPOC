# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # rm_fraud_01_bronze
# Validates raw `bronze_transactions` against the **data contract**
# (`schemas/rm_fraud_contract.json`). Valid rows pass through to the curated
# bronze view; contract-violating rows are routed to
# `bronze_transactions_quarantine`. Emits a validity summary used by the DQ layer.

# CELL ********************

WORKSPACE_ID = "43b0f67c-7504-4496-8660-6f88f8bbaf95"
FRAUD_LH_ID  = "ec400986-05d0-4c98-ab2d-1c5aedc64698"   # rm_fraud_lh

TABLES_BASE      = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Tables"
BRONZE_PATH      = f"{TABLES_BASE}/bronze_transactions"
BRONZE_VALID     = f"{TABLES_BASE}/bronze_transactions_valid"
QUARANTINE_PATH  = f"{TABLES_BASE}/bronze_transactions_quarantine"

# Contract thresholds (mirror of schemas/rm_fraud_contract.json)
ALLOWED_CURRENCY = ["USD", "EUR", "GBP", "INR"]
ALLOWED_CHANNEL  = ["pos", "online", "atm", "wire", "mobile"]
AMOUNT_MIN, AMOUNT_MAX = 0.0, 100000.0

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

bronze = spark.read.format("delta").load(BRONZE_PATH)
print(f"Read {bronze.count()} raw bronze rows.")

# Build a per-row failure reason (null => row is valid).
reason = (
    F.when(F.col("transaction_id").isNull(), "null_transaction_id")
     .when(F.col("customer_id").isNull(), "null_customer_id")
     .when(F.col("amount").isNull(), "null_amount")
     .when((F.col("amount") < AMOUNT_MIN) | (F.col("amount") > AMOUNT_MAX), "amount_out_of_range")
     .when(~F.col("currency").isin(ALLOWED_CURRENCY), "bad_currency")
     .when(~F.col("channel").isin(ALLOWED_CHANNEL), "bad_channel")
     .when(F.col("event_time").isNull(), "null_event_time")
     .otherwise(F.lit(None))
)

tagged = bronze.withColumn("_reject_reason", reason)

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

valid = tagged.filter(F.col("_reject_reason").isNull()).drop("_reject_reason")
invalid = tagged.filter(F.col("_reject_reason").isNotNull())

# De-duplicate valid rows on the contract's unique key, keeping latest ingest.
from pyspark.sql.window import Window
w = Window.partitionBy("transaction_id").orderBy(F.col("_ingest_ts").desc())
valid_dedup = (
    valid.withColumn("_rn", F.row_number().over(w))
         .filter(F.col("_rn") == 1)
         .drop("_rn")
)

n_valid = valid_dedup.count()
n_invalid = invalid.count()
n_total = n_valid + n_invalid
print(f"valid={n_valid}  invalid={n_invalid}  completeness={100.0 * n_valid / max(1, n_total):.2f}%")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(valid_dedup.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(BRONZE_VALID))

if n_invalid > 0:
    (invalid.withColumn("_quarantined_ts", F.current_timestamp())
            .write.format("delta").mode("append").option("mergeSchema", "true").save(QUARANTINE_PATH))

print(f"Wrote {n_valid} valid rows -> bronze_transactions_valid")
print(f"Quarantined {n_invalid} rows -> bronze_transactions_quarantine")

# Surface a result for the pipeline / DQ layer.
mssparkutils.notebook.exit(str({"valid": n_valid, "invalid": n_invalid, "total": n_total}))

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
