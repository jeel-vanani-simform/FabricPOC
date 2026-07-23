# POC Deployment Guide

## Build order

1. Create the Fabric workspace folder for the POC.
2. Create `lh_smart_operations_hub`.
3. Create the five notebooks.
4. Create `pl_end_to_end_refresh`.
5. Create the lakehouse directories under `Files/`.
6. Stage the sample support ticket data.
7. Run the notebooks in order.
8. Validate the gold KPI output.
9. Enable the refresh schedule.

## Execution order

1. `nb_ingest_bronze`
2. `nb_transform_silver`
3. `nb_quality_checks`
4. `nb_publish_gold`
5. `nb_demo_queries`

## Validation checklist

- bronze tables are populated
- silver tables are standardized
- quarantine records exist for invalid input
- gold KPIs show aggregated counts and averages
- demo questions match the business story

