# Fabric notebook source
# META ********************
# META {"kernel_info":{"name":"synapse_pyspark"},"dependencies":{}}
# CELL ********************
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
