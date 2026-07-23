# Fabric notebook source: nb_ingest_bronze

from pyspark.sql import functions as F


def build_bronze_tickets(source_df):
    return (
        source_df
        .withColumn('ingested_at', F.current_timestamp())
        .withColumnRenamed('ticket_id', 'source_ticket_id')
        .withColumn('record_type', F.lit('ticket'))
    )


def build_bronze_agents(source_df):
    return (
        source_df
        .withColumn('ingested_at', F.current_timestamp())
        .withColumnRenamed('agent_id', 'source_agent_id')
        .withColumn('record_type', F.lit('agent'))
    )


"""
Expected inputs:
- raw CSV or JSON files staged under Files/bronze/input

Expected outputs:
- lakehouse tables: bronze_tickets, bronze_agents
"""
