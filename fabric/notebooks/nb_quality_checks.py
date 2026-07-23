# Fabric notebook source: nb_quality_checks

from pyspark.sql import functions as F


def score_ticket_quality(df):
    return (
        df
        .withColumn('has_missing_status', F.col('status').isNull())
        .withColumn('has_missing_priority', F.col('priority').isNull())
        .withColumn(
            'quality_pass',
            ~(F.col('has_missing_status') | F.col('has_missing_priority'))
        )
    )
