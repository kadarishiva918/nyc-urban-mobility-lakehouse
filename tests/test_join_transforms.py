"""
tests/test_join_transforms.py
==============================
Unit tests for spark_jobs/transforms/join_transforms.py.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_jobs.transforms.join_transforms import add_derived_columns, join_taxi_weather
from spark_jobs.transforms.taxi_transforms import clean_taxi


_TAXI_CONFIG = {
    "keep_columns": [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "PULocationID",
        "DOLocationID",
        "fare_amount",
        "tip_amount",
        "total_amount",
        "payment_type",
    ],
    "filters": {
        "min_trip_distance_miles": 0.1,
        "max_trip_distance_miles": 200.0,
        "min_fare_amount": 2.50,
        "max_fare_amount": 5000.0,
        "min_passenger_count": 1,
        "max_passenger_count": 8,
        "valid_payment_types": [1, 2, 3, 4, 5, 6],
    },
}


class TestJoinTaxiWeather:
    def test_join_produces_weather_columns(
        self, raw_taxi_df: DataFrame, weather_df: DataFrame
    ) -> None:
        taxi_clean = clean_taxi(raw_taxi_df, _TAXI_CONFIG)
        result = join_taxi_weather(taxi_clean, weather_df)
        assert "temperature_2m" in result.columns
        assert "precipitation" in result.columns

    def test_left_join_preserves_all_taxi_rows(
        self, raw_taxi_df: DataFrame, weather_df: DataFrame
    ) -> None:
        taxi_clean = clean_taxi(raw_taxi_df, _TAXI_CONFIG)
        result = join_taxi_weather(taxi_clean, weather_df)
        # Left join: result row count == taxi row count
        assert result.count() == taxi_clean.count()

    def test_matching_trips_get_temperature(
        self, raw_taxi_df: DataFrame, weather_df: DataFrame
    ) -> None:
        taxi_clean = clean_taxi(raw_taxi_df, _TAXI_CONFIG)
        result = join_taxi_weather(taxi_clean, weather_df)
        # Trips at 08:xx should match weather at 08:00 → temperature_2m not null
        matched = result.filter(F.hour("pickup_hour") == 8).filter(
            F.col("temperature_2m").isNotNull()
        )
        assert matched.count() > 0


class TestAddDerivedColumns:
    def test_pickup_date_column_added(
        self, raw_taxi_df: DataFrame, weather_df: DataFrame
    ) -> None:
        taxi_clean = clean_taxi(raw_taxi_df, _TAXI_CONFIG)
        joined = join_taxi_weather(taxi_clean, weather_df)
        result = add_derived_columns(joined)
        assert "pickup_date" in result.columns

    def test_is_weekend_is_boolean(
        self, raw_taxi_df: DataFrame, weather_df: DataFrame
    ) -> None:
        taxi_clean = clean_taxi(raw_taxi_df, _TAXI_CONFIG)
        joined = join_taxi_weather(taxi_clean, weather_df)
        result = add_derived_columns(joined)
        assert "is_weekend" in result.columns
        schema_map = {f.name: f.dataType.simpleString() for f in result.schema.fields}
        assert schema_map["is_weekend"] == "boolean"

    def test_speed_mph_non_negative(
        self, raw_taxi_df: DataFrame, weather_df: DataFrame
    ) -> None:
        taxi_clean = clean_taxi(raw_taxi_df, _TAXI_CONFIG)
        joined = join_taxi_weather(taxi_clean, weather_df)
        result = add_derived_columns(joined)
        negative_speed = result.filter(
            F.col("speed_mph").isNotNull() & (F.col("speed_mph") < 0)
        )
        assert negative_speed.count() == 0

    def test_hour_of_day_range(
        self, raw_taxi_df: DataFrame, weather_df: DataFrame
    ) -> None:
        taxi_clean = clean_taxi(raw_taxi_df, _TAXI_CONFIG)
        joined = join_taxi_weather(taxi_clean, weather_df)
        result = add_derived_columns(joined)
        out_of_range = result.filter(
            (F.col("pickup_hour_of_day") < 0) | (F.col("pickup_hour_of_day") > 23)
        )
        assert out_of_range.count() == 0
