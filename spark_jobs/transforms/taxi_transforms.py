"""
spark_jobs/transforms/taxi_transforms.py
=========================================
Pure transformation functions for NYC TLC yellow-taxi data.

All functions are:
* Side-effect free (return new DataFrames, never mutate in place).
* Independently unit-testable without a full Spark cluster (local[*] suffices).
* Documented with type hints.
"""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

log = logging.getLogger(__name__)


def select_columns(df: DataFrame, columns: list[str]) -> DataFrame:
    """Keep only the specified columns, dropping everything else."""
    available = [c for c in columns if c in df.columns]
    missing = [c for c in columns if c not in df.columns]
    if missing:
        log.warning("Columns missing from source (skipped): %s", missing)
    return df.select(*available)


def cast_numeric_columns(df: DataFrame) -> DataFrame:
    """Ensure numeric columns have the correct Spark types."""
    numeric_double = ["trip_distance", "fare_amount", "tip_amount", "total_amount"]
    numeric_int = ["passenger_count", "PULocationID", "DOLocationID", "payment_type"]

    for col in numeric_double:
        if col in df.columns:
            df = df.withColumn(col, F.col(col).cast(DoubleType()))
    for col in numeric_int:
        if col in df.columns:
            df = df.withColumn(col, F.col(col).cast(IntegerType()))
    return df


def parse_timestamps(df: DataFrame) -> DataFrame:
    """Parse pickup/dropoff strings to TimestampType and derive helper columns."""
    df = (
        df.withColumn(
            "pickup_ts",
            F.to_timestamp("tpep_pickup_datetime"),
        )
        .withColumn(
            "dropoff_ts",
            F.to_timestamp("tpep_dropoff_datetime"),
        )
        .withColumn(
            # Truncate to the hour for joining with hourly weather data
            "pickup_hour",
            F.date_trunc("hour", F.col("pickup_ts")),
        )
        .withColumn(
            "trip_duration_minutes",
            (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0,
        )
    )
    return df


def filter_bad_rows(df: DataFrame, filters: dict[str, Any]) -> DataFrame:
    """Remove rows that violate quality thresholds.

    Parameters
    ----------
    df:
        Input DataFrame after casting and timestamp parsing.
    filters:
        Dictionary matching the ``taxi.filters`` section of pipeline.yaml.

    Returns
    -------
    DataFrame
        Cleaned DataFrame; original row count is logged for observability.
    """
    original_count: int = df.count()

    df = (
        df.filter(
            F.col("trip_distance").between(
                filters["min_trip_distance_miles"],
                filters["max_trip_distance_miles"],
            )
        )
        .filter(
            F.col("fare_amount").between(
                filters["min_fare_amount"],
                filters["max_fare_amount"],
            )
        )
        .filter(
            F.col("passenger_count").between(
                filters["min_passenger_count"],
                filters["max_passenger_count"],
            )
        )
        .filter(F.col("payment_type").isin(filters["valid_payment_types"]))
        # Guard against absurd source timestamps (e.g. pickup year 2002)
        .filter(
            F.year("pickup_ts").between(
                filters.get("min_pickup_year", 2020),
                filters.get("max_pickup_year", 2030),
            )
        )
        # Remove trips with negative or implausible duration
        .filter(F.col("trip_duration_minutes").between(1, 360))
        # Pickup must precede dropoff
        .filter(F.col("pickup_ts") < F.col("dropoff_ts"))
    )

    cleaned_count: int = df.count()
    dropped: int = original_count - cleaned_count
    log.info(
        "filter_bad_rows: kept %d / %d rows (dropped %d = %.1f%%)",
        cleaned_count,
        original_count,
        dropped,
        100.0 * dropped / max(original_count, 1),
    )
    return df


def deduplicate(df: DataFrame) -> DataFrame:
    """Remove exact duplicate rows."""
    before = df.count()
    df = df.dropDuplicates()
    after = df.count()
    log.info("deduplicate: removed %d duplicates", before - after)
    return df


def clean_taxi(df: DataFrame, config: dict[str, Any]) -> DataFrame:
    """Orchestrate the full taxi cleaning pipeline.

    Parameters
    ----------
    df:
        Raw bronze-layer DataFrame.
    config:
        The ``taxi`` section of pipeline.yaml.

    Returns
    -------
    DataFrame
        Silver-quality taxi DataFrame.
    """
    df = select_columns(df, config["keep_columns"])
    df = cast_numeric_columns(df)
    df = parse_timestamps(df)
    df = filter_bad_rows(df, config["filters"])
    df = deduplicate(df)
    return df
