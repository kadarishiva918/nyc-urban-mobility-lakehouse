"""
tests/test_weather_transforms.py
==================================
Unit tests for spark_jobs/transforms/weather_transforms.py.

Covers:
- load_weather_json: correct row count, schema mapping, null handling
- clean_weather: timestamp parsing, weather_hour join key, forward-fill

All tests run against a local SparkSession (no network I/O).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from spark_jobs.transforms.weather_transforms import clean_weather, load_weather_json


# ── Synthetic Open-Meteo JSON payload ────────────────────────────────────────

_SAMPLE_WEATHER_JSON: dict = {
    "latitude": 40.7128,
    "longitude": -74.006,
    "timezone": "America/New_York",
    "hourly": {
        "time": [
            "2024-01-15T00:00",
            "2024-01-15T01:00",
            "2024-01-15T02:00",
            "2024-01-15T03:00",
            "2024-01-15T04:00",
        ],
        "temperature_2m": [2.5, None, 1.8, 1.5, 1.0],
        "precipitation": [0.0, 0.0, 1.2, 3.5, 0.0],
        "windspeed_10m": [15.0, 16.0, 20.0, 25.0, 12.0],
        "weathercode": [0, 0, 61, 63, 0],
        "visibility": [10000.0, 10000.0, 5000.0, 3000.0, 10000.0],
        "snowfall": [0.0, 0.0, 0.0, 0.5, 0.0],
    },
}


@pytest.fixture
def weather_json_path(tmp_path: Path) -> Path:
    """Write the sample JSON to a temp file and return its path."""
    p = tmp_path / "weather_2024-01.json"
    p.write_text(json.dumps(_SAMPLE_WEATHER_JSON), encoding="utf-8")
    return p


# ── Tests for load_weather_json ───────────────────────────────────────────────


class TestLoadWeatherJson:
    def test_row_count_matches_time_entries(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        """One Spark row per time entry in the JSON."""
        df = load_weather_json(spark, weather_json_path)
        assert df.count() == len(_SAMPLE_WEATHER_JSON["hourly"]["time"])

    def test_all_expected_columns_present(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        expected_cols = {
            "time",
            "temperature_2m",
            "precipitation",
            "windspeed_10m",
            "weathercode",
            "visibility",
            "snowfall",
        }
        df = load_weather_json(spark, weather_json_path)
        assert expected_cols.issubset(set(df.columns))

    def test_precipitation_values_match_source(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        df = load_weather_json(spark, weather_json_path)
        precip_values = sorted(
            [r["precipitation"] for r in df.collect() if r["precipitation"] is not None]
        )
        expected = sorted(
            [
                v
                for v in _SAMPLE_WEATHER_JSON["hourly"]["precipitation"]
                if v is not None
            ]
        )
        assert precip_values == expected

    def test_null_temperature_preserved_before_cleaning(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        """load_weather_json should NOT forward-fill — nulls are preserved."""
        df = load_weather_json(spark, weather_json_path)
        null_count = df.filter(F.col("temperature_2m").isNull()).count()
        assert null_count == 1

    def test_empty_json_returns_empty_df(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """An empty hourly block should produce zero rows."""
        empty_json: dict = {"hourly": {"time": []}}
        p = tmp_path / "empty_weather.json"
        p.write_text(json.dumps(empty_json), encoding="utf-8")
        df = load_weather_json(spark, p)
        assert df.count() == 0

    def test_missing_variable_fills_none(
        self, spark: SparkSession, tmp_path: Path
    ) -> None:
        """If a variable array is absent from JSON, column values should be None."""
        partial_json: dict = {
            "hourly": {
                "time": ["2024-01-15T00:00"],
                "temperature_2m": [3.0],
                # precipitation, windspeed_10m, etc. are missing
            }
        }
        p = tmp_path / "partial_weather.json"
        p.write_text(json.dumps(partial_json), encoding="utf-8")
        df = load_weather_json(spark, p)
        row = df.collect()[0]
        assert row["precipitation"] is None
        assert row["windspeed_10m"] is None


# ── Tests for clean_weather ───────────────────────────────────────────────────


class TestCleanWeather:
    def test_weather_hour_column_added(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        """clean_weather should add a TimestampType ``weather_hour`` column."""
        raw = load_weather_json(spark, weather_json_path)
        cleaned = clean_weather(raw)
        assert "weather_hour" in cleaned.columns

    def test_time_column_dropped(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        """The raw ``time`` string column should be removed after cleaning."""
        raw = load_weather_json(spark, weather_json_path)
        cleaned = clean_weather(raw)
        assert "time" not in cleaned.columns

    def test_weather_hour_is_timestamp_type(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        raw = load_weather_json(spark, weather_json_path)
        cleaned = clean_weather(raw)
        schema_map = {f.name: f.dataType for f in cleaned.schema.fields}
        assert isinstance(schema_map["weather_hour"], TimestampType)

    def test_forward_fill_removes_null_temperatures(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        """The null temperature at index 1 should be filled with index 0's value."""
        raw = load_weather_json(spark, weather_json_path)
        cleaned = clean_weather(raw)
        null_temps = cleaned.filter(F.col("temperature_2m").isNull()).count()
        assert null_temps == 0

    def test_row_count_unchanged_after_cleaning(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        """Cleaning should not add or remove rows."""
        raw = load_weather_json(spark, weather_json_path)
        cleaned = clean_weather(raw)
        assert cleaned.count() == raw.count()

    def test_weather_hour_correct_first_value(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        """First weather_hour should parse to 2024-01-15 00:00."""
        from datetime import datetime  # noqa: PLC0415

        raw = load_weather_json(spark, weather_json_path)
        cleaned = clean_weather(raw)
        first = cleaned.orderBy("weather_hour").first()
        assert first["weather_hour"] == datetime(2024, 1, 15, 0, 0, 0)

    def test_no_negative_precipitation_after_cleaning(
        self, spark: SparkSession, weather_json_path: Path
    ) -> None:
        raw = load_weather_json(spark, weather_json_path)
        cleaned = clean_weather(raw)
        neg_precip = cleaned.filter(
            F.col("precipitation").isNotNull() & (F.col("precipitation") < 0)
        )
        assert neg_precip.count() == 0
