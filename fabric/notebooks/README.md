# Notebook Execution Order

Use these notebook sources as the blueprint for the Fabric notebooks in the POC:

1. `nb_ingest_bronze.py`
2. `nb_transform_silver.py`
3. `nb_quality_checks.py`
4. `nb_publish_gold.py`
5. `nb_demo_queries.py`

The intended flow is:

`raw sample data -> bronze -> silver -> quality checks -> gold -> demo`

