# Fabric POC Assets

This folder mirrors the intended Fabric workspace structure for the Smart Operations Hub POC.

Create these Fabric artifacts in a new workspace folder:

- `poc_smart_operations_hub`
- `lh_smart_operations_hub`
- `nb_ingest_bronze`
- `nb_transform_silver`
- `nb_publish_gold`
- `nb_quality_checks`
- `nb_demo_queries`
- `pl_end_to_end_refresh`

Suggested artifact naming convention:

- `poc_` prefix for folders and pipelines
- `lh_` prefix for lakehouses
- `nb_` prefix for notebooks

Source files for the POC logic live alongside the documentation:

- `fabric/notebooks/*.py`
- `fabric/pipeline/pl_end_to_end_refresh.json`
- `fabric/sample_data/support_tickets.csv`
