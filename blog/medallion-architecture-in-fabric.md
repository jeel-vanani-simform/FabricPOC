# Medallion Architecture in Microsoft Fabric: A Practical Guide

If you've spent any time around modern data platforms, you've probably run into the term "medallion architecture." It's one of those patterns that sounds fancier than it is — three layers of data, each a bit more refined than the last, named after Olympic medals: Bronze, Silver, Gold. Simple as the idea is, it's become the default way to structure data engineering pipelines on platforms like Databricks, Synapse, and now Microsoft Fabric.

What's interesting about Fabric specifically is that it changes some of the assumptions this pattern was originally built around. This post walks through what medallion architecture actually is, how it maps onto Fabric's tooling, why Fabric's unified storage layer (OneLake) changes the calculus, and the mistakes teams commonly make when they set one up.

## What Medallion Architecture Actually Solves

At its core, medallion architecture is about never processing data in a single, irreversible step. Instead of transforming raw data straight into a reporting table, you break the journey into three progressively cleaner layers:

- **Bronze (raw)** — data landed exactly as it arrived from the source, with no transformation beyond capturing metadata like ingestion timestamp and source system. If something goes wrong three layers downstream, you can always replay from here.
- **Silver (cleaned/conformed)** — data that's been deduplicated, type-cast, validated against a schema, and joined or enriched into a consistent shape. This is the layer most engineering work happens in.
- **Gold (curated/business-level)** — aggregated, denormalized data structured specifically for consumption — dashboards, ML features, reporting.

The value isn't the naming, it's the discipline: each layer has a single, well-defined responsibility, transformations are reproducible because raw data is never overwritten, and different teams can own different layers without stepping on each other.

## How Fabric Implements the Three Layers

Microsoft Fabric doesn't require any special "medallion" feature — the pattern is implemented using its standard building blocks:

**Bronze** is typically a Lakehouse's `Files` section, populated via a Data Factory pipeline (Copy Activity) or a notebook doing a straight read-and-write from the source. The goal is schema-on-read: land the data in whatever format it arrives in (CSV, JSON, Parquet) without forcing structure on it yet.

```python
# Bronze: land raw data as-is, tagging provenance
df_raw = spark.read.json("Files/landing/transactions/2024-01-15/")
df_raw = df_raw.withColumn("_ingested_at", current_timestamp()) \
               .withColumn("_source_file", input_file_name())
df_raw.write.format("json").mode("append").save("Files/bronze/transactions/")
```

**Silver** lives in the Lakehouse's `Tables` section as Delta tables, populated by Spark notebooks that clean, deduplicate, and validate. This is where most data quality logic belongs — casting types, dropping nulls in required fields, resolving duplicate records, and applying business rules that don't depend on aggregation.

```python
# Silver: clean, validate, and write as a managed Delta table
df_silver = (spark.read.format("json").load("Files/bronze/transactions/")
    .dropDuplicates(["transaction_id"])
    .filter(col("amount").isNotNull())
    .withColumn("amount", col("amount").cast("decimal(18,2)")))

df_silver.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_transactions")
```

**Gold** is also Delta tables, but aggregated and shaped around a consumption pattern rather than a source system — daily rollups, customer-level summaries, feature tables for a model. Fabric's real advantage here is Direct Lake mode: Power BI can query Gold Delta tables directly, without a separate import or a dedicated serving database, because the semantic model reads Parquet files straight off OneLake.

```python
# Gold: aggregate for a specific consumption pattern
df_gold = (spark.read.table("silver_transactions")
    .groupBy("customer_id", to_date("transaction_time").alias("date"))
    .agg(sum("amount").alias("daily_total"), count("*").alias("txn_count")))

df_gold.write.format("delta").mode("overwrite") \
    .saveAsTable("gold_customer_daily_summary")
```

## Why OneLake Changes the Equation

In a traditional data lake setup, Bronze, Silver, and Gold often live in genuinely separate storage accounts or containers, sometimes with different access controls and different compute engines reading each one. Moving data between layers means physically copying it.

Fabric collapses this. OneLake is a single logical data lake underneath every workspace — every Lakehouse's `Files` and `Tables` are just folders within it, stored once in open Delta/Parquet format. That has two practical consequences for medallion design:

1. **Layers become organizational boundaries, not infrastructure boundaries.** Bronze, Silver, and Gold can be three folders/schemas inside a single Lakehouse, or three separate Lakehouses in the same workspace — the choice is about governance and blast radius (who can write to what), not about needing separate storage.
2. **Shortcuts eliminate a lot of copying.** A Gold Lakehouse in one workspace can reference Silver tables in another workspace via a OneLake shortcut, without duplicating the data. This means teams can own their own Gold layer for reporting while still reading a shared, centrally-owned Silver layer.

The tradeoff is that because it's so easy to skip layers or blur boundaries, Fabric doesn't force the discipline on you — you have to build it in deliberately through workspace structure and permissions.

## Common Mistakes

A few patterns show up repeatedly in medallion setups that don't hold up over time, in Fabric or otherwise:

- **Skipping Silver entirely.** Going straight from Bronze to Gold feels faster at first, but it means every reporting query is doing cleaning and aggregation in the same step. When a data quality issue surfaces, there's no clean, deduplicated layer to debug against — you're stuck untangling raw and aggregated logic together.
- **Putting business logic in Bronze.** If Bronze transformations start filtering rows or applying business rules, you lose the ability to replay history when those rules change. Bronze should be a faithful copy, full stop.
- **No schema validation at the Bronze → Silver boundary.** Without an explicit contract (required fields, allowed value ranges, freshness expectations), malformed upstream data flows straight into Silver and Gold, and failures show up as wrong dashboard numbers rather than a loud, early error.
- **Ignoring Delta table layout for query patterns.** A Gold table with the wrong partitioning (or none) for how it's actually queried in Power BI or downstream notebooks defeats the point of curating it — you end up scanning far more data than necessary.

## Takeaways

- Treat Bronze as immutable and disposable-to-regenerate-from — never apply business logic there.
- Push data quality and validation work into the Bronze → Silver transition, with an explicit schema/contract rather than implicit assumptions.
- Design Gold tables around how they'll actually be queried, not just as a mirror of Silver with aggregation applied.
- In Fabric, decide layer boundaries deliberately — folders and permissions within one Lakehouse for simple cases, separate Lakehouses plus OneLake shortcuts when different teams need to own different layers.
- Take advantage of Direct Lake to avoid building a separate serving layer for Gold-layer BI reporting — it's one of the more concrete wins Fabric offers over the traditional medallion setup.

The pattern itself isn't new or Fabric-specific, but Fabric's unified storage model is worth understanding before you set one up — it changes where the real design decisions live, from infrastructure provisioning to workspace and permission structure.
