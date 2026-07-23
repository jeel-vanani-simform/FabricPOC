# Fabric notebook source
# META ********************
# META {"kernel_info":{"name":"synapse_pyspark"},"dependencies":{}}
# CELL ********************
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def standardize_tickets(bronze_df):
    return (
        bronze_df
        .withColumn('created_date', F.to_date('created_at'))
        .withColumn('priority', F.upper(F.col('priority')))
        .withColumn('status', F.upper(F.col('status')))
    )


def dedupe_tickets(df):
    window = Window.partitionBy('source_ticket_id').orderBy(F.col('ingested_at').desc())
    return (
        df.withColumn('rn', F.row_number().over(window))
          .filter(F.col('rn') == 1)
          .drop('rn')
    )
