"""
tests/conftest.py
==================
Shared pytest fixtures: a local SparkSession and tiny sample DataFrames
for fast unit tests (no network I/O, no file system, runs in CI).
"""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Create a minimal local SparkSession for testing."""
    return (
        SparkSession.builder.master("local[2]")
        .appName("nyc-taxi-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


# ── Taxi sample data ──────────────────────────────────────────────────────────

RAW_TAXI_SCHEMA = StructType(
    [
        StructField("tpep_pickup_datetime", StringType(), True),
        StructField("tpep_dropoff_datetime", StringType(), True),
        StructField("passenger_count", StringType(), True),
        StructField("trip_distance", StringType(), True),
        StructField("PULocationID", StringType(), True),
        StructField("DOLocationID", StringType(), True),
        StructField("fare_amount", StringType(), True),
        StructField("tip_amount", StringType(), True),
        StructField("total_amount", StringType(), True),
        StructField("payment_type", StringType(), True),
    ]
)

# (pickup, dropoff, pax, dist, PU, DO, fare, tip, total, payment)
_RAW_TAXI_ROWS = [
    # ── Valid rows ──────────────────────────────────────────────────────────
    (
        "2024-01-15 08:00:00",
        "2024-01-15 08:25:00",
        "1",
        "3.2",
        "161",
        "162",
        "15.50",
        "3.00",
        "19.80",
        "1",
    ),
    (
        "2024-01-15 08:30:00",
        "2024-01-15 08:55:00",
        "2",
        "5.1",
        "100",
        "200",
        "22.00",
        "4.00",
        "27.30",
        "2",
    ),
    (
        "2024-01-15 09:00:00",
        "2024-01-15 09:15:00",
        "1",
        "1.0",
        "50",
        "60",
        "10.00",
        "2.00",
        "13.30",
        "1",
    ),
    # ── Invalid: zero distance ─────────────────────────────────────────────
    (
        "2024-01-15 10:00:00",
        "2024-01-15 10:05:00",
        "1",
        "0.0",
        "10",
        "20",
        "5.00",
        "1.00",
        "7.30",
        "1",
    ),
    # ── Invalid: negative fare ─────────────────────────────────────────────
    (
        "2024-01-15 11:00:00",
        "2024-01-15 11:20:00",
        "1",
        "2.0",
        "30",
        "40",
        "-5.00",
        "0.00",
        "-4.00",
        "1",
    ),
    # ── Invalid: too many passengers ──────────────────────────────────────
    (
        "2024-01-15 12:00:00",
        "2024-01-15 12:30:00",
        "9",
        "4.0",
        "70",
        "80",
        "18.00",
        "3.00",
        "22.30",
        "1",
    ),
    # ── Duplicate of first row ─────────────────────────────────────────────
    (
        "2024-01-15 08:00:00",
        "2024-01-15 08:25:00",
        "1",
        "3.2",
        "161",
        "162",
        "15.50",
        "3.00",
        "19.80",
        "1",
    ),
]


@pytest.fixture
def raw_taxi_df(spark: SparkSession):
    """Raw taxi DataFrame mimicking bronze-layer schema (all strings)."""
    return spark.createDataFrame(_RAW_TAXI_ROWS, schema=RAW_TAXI_SCHEMA)


# ── Weather sample data ───────────────────────────────────────────────────────

WEATHER_SCHEMA = StructType(
    [
        StructField("weather_hour", TimestampType(), True),
        StructField("temperature_2m", DoubleType(), True),
        StructField("precipitation", DoubleType(), True),
        StructField("windspeed_10m", DoubleType(), True),
        StructField("weathercode", IntegerType(), True),
        StructField("visibility", DoubleType(), True),
        StructField("snowfall", DoubleType(), True),
    ]
)

_WEATHER_ROWS = [
    # (hour,                  temp,  precip, wind,  code, vis,    snow)
    ("2024-01-15 08:00:00", 2.5, 0.0, 15.0, 0, 10000.0, 0.0),
    ("2024-01-15 09:00:00", 1.8, 1.2, 20.0, 61, 5000.0, 0.0),
    ("2024-01-15 10:00:00", 0.5, 0.0, 10.0, 0, 10000.0, 0.0),
    ("2024-01-15 11:00:00", -1.0, 3.5, 25.0, 63, 3000.0, 0.5),
    ("2024-01-15 12:00:00", -2.0, 0.0, 12.0, 0, 10000.0, 0.0),
]


@pytest.fixture
def weather_df(spark: SparkSession):
    """Silver-quality weather DataFrame for join testing."""
    from datetime import datetime  # noqa: PLC0415

    rows = [
        (datetime.strptime(r[0], "%Y-%m-%d %H:%M:%S"), *r[1:]) for r in _WEATHER_ROWS
    ]
    return spark.createDataFrame(rows, schema=WEATHER_SCHEMA)
