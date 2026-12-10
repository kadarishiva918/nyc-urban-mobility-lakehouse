"""
spark_jobs/transforms/weather_transforms.py
============================================
Pure transformation functions for Open-Meteo weather JSON → silver Parquet.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

log = logging.getLogger(__name__)

# Schema for the hourly weather rows we care about
WEATHER_SCHEMA = StructType(
    [
        StructField("time", StringType(), nullable=False),
        StructField("temperature_2m", DoubleType(), nullable=True),
        StructField("precipitation", DoubleType(), nullable=True),
        StructField("windspeed_10m", DoubleType(), nullable=True),
        StructField("weathercode", IntegerType(), nullable=True),
        StructField("visibility", DoubleType(), nullable=True),
        StructField("snowfall", DoubleType(), nullable=True),
    ]
)


def load_weather_json(
    spark: SparkSession,
    json_path: Path,
) -> DataFrame:
    """Parse the Open-Meteo hourly JSON into a Spark DataFrame.

    The API returns arrays per variable; we pivot them into rows.

    Parameters
    ----------
    spark:
        Active SparkSession.
    json_path:
        Path to the raw JSON file in bronze storage.

    Returns
    -------
    DataFrame
        One row per hour with columns matching ``WEATHER_SCHEMA``.
    """
    log.info("Loading weather JSON from %s", json_path)
    raw: dict = json.loads(json_path.read_text(encoding="utf-8"))
    hourly: dict = raw.get("hourly", {})

    times: list[str] = hourly.get("time", [])
    variables: list[str] = [
        "temperature_2m",
        "precipitation",
        "windspeed_10m",
        "weathercode",
        "visibility",
        "snowfall",
    ]

    rows: list[tuple] = []
    for i, ts in enumerate(times):
        row: list = [ts]
        for var in variables:
            vals = hourly.get(var, [])
            row.append(vals[i] if i < len(vals) else None)
        rows.append(tuple(row))

    return spark.createDataFrame(rows, schema=WEATHER_SCHEMA)


def clean_weather(df: DataFrame) -> DataFrame:
    """Parse timestamps and add a ``weather_hour`` join key.

    Parameters
    ----------
    df:
        Raw weather DataFrame from ``load_weather_json``.

    Returns
    -------
    DataFrame
        Cleaned weather DataFrame with ``weather_hour`` TimestampType column.
    """
    df = df.withColumn(
        "weather_hour",
        F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm"),
    ).drop("time")

    # Fill occasional null temperature readings with forward-fill approximation
    # (Spark doesn't support window forward-fill natively; we use last())
    from pyspark.sql import Window  # noqa: PLC0415

    w = Window.orderBy("weather_hour").rowsBetween(Window.unboundedPreceding, 0)
    for col in [
        "temperature_2m",
        "precipitation",
        "windspeed_10m",
        "visibility",
        "snowfall",
    ]:
        df = df.withColumn(col, F.last(col, ignorenulls=True).over(w))

    return df
