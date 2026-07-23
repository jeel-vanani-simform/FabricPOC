# Smart Operations Hub Architecture

## Goal

Deliver a polished Microsoft Fabric POC for support ticket operations with a separate workspace folder, a separate lakehouse, and a scheduled refresh.

## High-level layout

```text
Workspace
└── poc_smart_operations_hub
    ├── Lakehouse: lh_smart_operations_hub
    ├── Notebooks
    │   ├── nb_ingest_bronze
    │   ├── nb_transform_silver
    │   ├── nb_publish_gold
    │   ├── nb_quality_checks
    │   └── nb_demo_queries
    └── Pipeline: pl_end_to_end_refresh
```

## Data flow

```text
Raw CSV or JSON
    -> bronze tables
    -> silver standardized tables
    -> quality checks and quarantine
    -> gold KPI tables
    -> demo queries / dashboard
```

## Suggested tables

- `bronze_tickets`
- `bronze_agents`
- `silver_tickets`
- `silver_agents`
- `gold_ticket_kpis`
- `quarantine_records`

## KPI examples

- open ticket count
- average time to first response
- average resolution time
- SLA breach percentage
- tickets per category

## Scheduling approach

Use a Fabric pipeline for data refresh orchestration and a GitHub Actions schedule to keep the repo aligned with the run cadence.

## Why this architecture works

- it is easy to understand in a demo
- it scales naturally from sample data to real data
- it keeps the Fabric artifacts separated cleanly
- it leaves room for an AI layer later without redesigning the core

