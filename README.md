# Smart Operations Hub POC

This repository contains a from-scratch Microsoft Fabric proof of concept for a self-service operational data product.

The POC is intentionally small, but it is designed to feel complete:

- separate workspace folder structure
- separate lakehouse design
- bronze, silver, and gold data flow
- data quality gate
- scheduled refresh
- stakeholder-ready demo narrative

## What this POC demonstrates

1. Raw operational data lands in a bronze layer.
2. A notebook-based transform step standardizes and enriches records.
3. Quality checks quarantine bad data instead of silently publishing it.
4. Gold tables are curated for reporting and downstream use.
5. A scheduled refresh keeps the demo alive after the initial load.

## Recommended domain

The design uses a **support ticket operations** theme because it produces clear KPIs, simple sample data, and a strong executive story.

## Repository contents

- `docs/adr/0001-smart-operations-hub.md`
- `docs/architecture.md`
- `docs/demo-script.md`
- `docs/deployment.md`
- `docs/implementation-plan.md`
- `fabric/artifacts.md`
- `fabric/`
- `.github/workflows/fabric-refresh.yml`

## Next implementation step

Create the Fabric items in the target workspace:

- workspace folder: `poc_smart_operations_hub`
- lakehouse: `lh_smart_operations_hub`
- notebooks: `nb_ingest_bronze`, `nb_transform_silver`, `nb_publish_gold`, `nb_quality_checks`, `nb_demo_queries`
- pipeline: `pl_end_to_end_refresh`
