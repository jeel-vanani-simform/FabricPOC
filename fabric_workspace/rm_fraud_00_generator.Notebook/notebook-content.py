# Fabric notebook source
# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # rm_fraud_00_generator
# Synthetic transaction generator for the Risk-Mesh **Fraud** domain.
#
# Produces realistic card/wire/online transactions with a controlled, *learnable*
# fraud population (~2.5%) and a ground-truth `is_fraud` label. Writes:
# - **Cold path** -> Lakehouse `rm_fraud_lh` Delta table `bronze_transactions`
# - **Hot path** -> Eventhouse KQL table `raw_transactions` (optional, config-gated)

# CELL ********************

# --- Configuration -------------------------------------------------------
WORKSPACE_ID = "43b0f67c-7504-4496-8660-6f88f8bbaf95"
FRAUD_LH_ID  = "ec400986-05d0-4c98-ab2d-1c5aedc64698"   # rm_fraud_lh

TABLES_BASE = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{FRAUD_LH_ID}/Tables"
BRONZE_PATH = f"{TABLES_BASE}/bronze_transactions"

# Generation knobs
N_CUSTOMERS   = 2000
N_TRANSACTIONS = 20000
FRAUD_RATE    = 0.025
RANDOM_SEED   = 42
WINDOW_DAYS   = 30          # transactions spread over the last N days

# Hot path (Eventhouse/KQL). Leave KQL_URI = "" to skip the hot-path write.
# Get the Query URI from the rm_fraud_eh Eventhouse page in the Fabric portal.
KQL_URI      = ""
KQL_DATABASE = "rm_fraud_eh"
KQL_TABLE    = "raw_transactions"

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import random
import uuid
from datetime import datetime, timedelta

random.seed(RANDOM_SEED)

MERCHANT_CATEGORIES = [
    "grocery", "fuel", "restaurant", "electronics", "travel",
    "gambling", "crypto", "jewelry", "utilities", "healthcare",
]
# Categories that are over-represented in fraud (learnable signal)
RISKY_CATEGORIES = {"gambling", "crypto", "jewelry", "electronics"}
CHANNELS  = ["pos", "online", "atm", "wire", "mobile"]
CURRENCIES = ["USD", "EUR", "GBP", "INR"]

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- Build customer profiles --------------------------------------------
# Each customer has a typical spend level and home currency; fraud is defined
# relative to the customer's own baseline so the model can learn a z-score.
customers = {}
for i in range(N_CUSTOMERS):
    cid = f"C{i:06d}"
    base = random.lognormvariate(3.6, 0.6)          # ~ median $37, long tail
    customers[cid] = {
        "base_amount": round(base, 2),
        "currency": random.choices(CURRENCIES, weights=[0.6, 0.15, 0.15, 0.10])[0],
        "home_hour": random.randint(7, 21),          # typical active hour
    }

customer_ids = list(customers.keys())
print(f"Built {len(customer_ids)} customer profiles.")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- Generate transactions ----------------------------------------------
now = datetime.utcnow()
rows = []
n_fraud = 0

for _ in range(N_TRANSACTIONS):
    cid = random.choice(customer_ids)
    prof = customers[cid]
    is_fraud = 1 if random.random() < FRAUD_RATE else 0

    if is_fraud:
        n_fraud += 1
        # Fraud signal: large multiple of baseline, odd hours, risky category,
        # often online/wire channel.
        amount = round(prof["base_amount"] * random.uniform(6, 25), 2)
        hour = random.choice([0, 1, 2, 3, 4])                 # nocturnal
        category = random.choice(list(RISKY_CATEGORIES))
        channel = random.choices(CHANNELS, weights=[0.1, 0.4, 0.1, 0.3, 0.1])[0]
    else:
        amount = round(max(1.0, random.gauss(prof["base_amount"], prof["base_amount"] * 0.4)), 2)
        hour = int(min(23, max(0, random.gauss(prof["home_hour"], 3))))
        category = random.choice(MERCHANT_CATEGORIES)
        channel = random.choices(CHANNELS, weights=[0.45, 0.25, 0.15, 0.05, 0.10])[0]

    day_offset = random.randint(0, WINDOW_DAYS - 1)
    event_time = (now - timedelta(days=day_offset)).replace(
        hour=hour, minute=random.randint(0, 59), second=random.randint(0, 59), microsecond=0
    )

    rows.append({
        "transaction_id": str(uuid.uuid4()),
        "customer_id": cid,
        "amount": float(amount),
        "currency": prof["currency"],
        "merchant": f"M{random.randint(0, 4999):04d}",
        "merchant_category": category,
        "channel": channel,
        "event_time": event_time,
        "is_fraud": is_fraud,
    })

print(f"Generated {len(rows)} transactions | injected fraud = {n_fraud} "
      f"({100.0 * n_fraud / len(rows):.2f}%)")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- Write cold path: Lakehouse bronze (Delta) --------------------------
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType,
)

schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("currency", StringType(), False),
    StructField("merchant", StringType(), False),
    StructField("merchant_category", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("is_fraud", IntegerType(), True),
])

df = (
    spark.createDataFrame(rows, schema=schema)
    .withColumn("raw_payload", F.to_json(F.struct("*")))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_source", F.lit("rm_fraud_00_generator"))
)

(
    df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .save(BRONZE_PATH)
)

print(f"Wrote {df.count()} rows to bronze: {BRONZE_PATH}")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- Write hot path: Eventhouse / KQL (optional) ------------------------
# Uses the Kusto Spark connector. Skipped unless KQL_URI is set. This is the
# real-time landing that feeds the KQL update policy + Data Activator alert.
if KQL_URI:
    hot = df.select(
        "transaction_id", "customer_id", "amount", "currency",
        "merchant", "merchant_category", "channel", "event_time",
    )
    (
        hot.write.format("com.microsoft.kusto.spark.datasource")
        .option("kustoCluster", KQL_URI)
        .option("kustoDatabase", KQL_DATABASE)
        .option("kustoTable", KQL_TABLE)
        .option("tableCreateOptions", "CreateIfNotExist")
        .option("accessToken", mssparkutils.credentials.getToken(KQL_URI))
        .mode("append")
        .save()
    )
    print(f"Wrote {hot.count()} rows to KQL hot path: {KQL_DATABASE}/{KQL_TABLE}")
else:
    print("KQL_URI not set -> skipped hot-path write (cold-path bronze is populated).")

# METADATA ********************
# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
