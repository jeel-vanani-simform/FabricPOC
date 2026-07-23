# Fabric notebook source: nb_publish_gold

from pyspark.sql import functions as F


def build_gold_kpis(silver_df):
    return (
        silver_df.groupBy('status', 'priority')
        .agg(
            F.count('*').alias('ticket_count'),
            F.avg('resolution_minutes').alias('avg_resolution_minutes'),
            F.max('created_date').alias('latest_created_date')
        )
    )
