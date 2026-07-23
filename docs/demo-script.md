# Smart Operations Hub Demo Script

## Opening

This POC shows a support ticket operations data product built from scratch in Microsoft Fabric.

## Demo flow

1. Open the workspace and show the dedicated `lh_smart_operations_hub` lakehouse.
2. Show the bronze, silver, gold, quarantine, and demo folders.
3. Open `nb_ingest_bronze` and explain how raw ticket records land in bronze.
4. Open `nb_transform_silver` and show standardization and deduplication.
5. Open `nb_quality_checks` and explain how bad records are flagged instead of being silently published.
6. Open `nb_publish_gold` and show the KPI aggregation layer.
7. Open `nb_demo_queries` and use it to frame the executive questions the POC answers.
8. Show `pl_end_to_end_refresh` and explain the orchestration order.

## What to emphasize

- separate POC workspace structure
- governed layer progression from bronze to gold
- explicit quality control
- refreshability and repeatability
- clear business KPIs

## Closing line

This POC is intentionally small, but the architecture can scale into a broader operational data product without changing the core pattern.

