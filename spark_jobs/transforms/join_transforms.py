"""
spark_jobs/transforms/join_transforms.py
=========================================
Joins cleaned taxi trips with hourly weather data on the ``pickup_hour`` key.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


def join_taxi_weather(taxi_df: DataFrame, weather_df: DataFrame) -> DataFrame:
    """Left-join taxi trips to hourly weather records on pickup hour.

    Parameters
    ----------
    taxi_df:
        Silver taxi DataFrame (must contain ``pickup_hour`` TimestampType).
    weather_df:
        Silver weather DataFrame (must contain ``weather_hour`` TimestampType).

    Returns
    -------
    DataFrame
        Enriched DataFrame with weather columns appended; unmatched trips
        retain ``null`` for weather fields (left join semantics).
    """
    log.info(
        "Joining taxi (%d rows) with weather (%d rows) on pickup_hour",
        taxi_df.count(),
        weather_df.count(),
    )

    joined = taxi_df.join(
        weather_df.withColumnRenamed("weather_hour", "pickup_hour"),
        on="pickup_hour",
        how="left",
    )

    matched = joined.filter(F.col("temperature_2m").isNotNull()).count()
    total = joined.count()
    log.info("join_taxi_weather: %d / %d trips matched to weather data", matched, total)

    return joined


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Add analytical helper columns used by the gold layer.

    Columns added
    -------------
    * ``pickup_date``   – date part of pickup_ts
    * ``pickup_hour_of_day`` – 0–23 integer
    * ``pickup_day_of_week`` – 1 (Monday) … 7 (Sunday)
    * ``is_weekend``    – boolean
    * ``is_precipitation`` – True when precipitation > 0
    * ``speed_mph``     – average trip speed in miles/hour
    """
    df = (
        df.withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour_of_day", F.hour("pickup_ts"))
        .withColumn("pickup_day_of_week", F.dayofweek("pickup_ts"))
        .withColumn("is_weekend", F.col("pickup_day_of_week").isin(1, 7))
        .withColumn(
            "is_precipitation",
            F.when(F.col("precipitation") > 0, True).otherwise(False),
        )
        .withColumn(
            "speed_mph",
            F.when(
                F.col("trip_duration_minutes") > 0,
                F.col("trip_distance") / (F.col("trip_duration_minutes") / 60.0),
            ).otherwise(None),
        )
    )
    return df
