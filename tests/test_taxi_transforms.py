"""
tests/test_taxi_transforms.py
==============================
Unit tests for spark_jobs/transforms/taxi_transforms.py.

All tests use the tiny in-memory DataFrame from conftest.py – no file I/O,
no network, fast CI execution.
"""

from __future__ import annotations

from pyspark.sql import DataFrame

from spark_jobs.transforms.taxi_transforms import (
    cast_numeric_columns,
    clean_taxi,
    deduplicate,
    filter_bad_rows,
    parse_timestamps,
    select_columns,
)


class TestSelectColumns:
    def test_keeps_requested_columns(self, raw_taxi_df: DataFrame) -> None:
        cols = ["tpep_pickup_datetime", "fare_amount", "trip_distance"]
        result = select_columns(raw_taxi_df, cols)
        assert result.columns == cols

    def test_ignores_missing_columns(self, raw_taxi_df: DataFrame) -> None:
        cols = ["fare_amount", "nonexistent_col"]
        result = select_columns(raw_taxi_df, cols)
        assert "nonexistent_col" not in result.columns
        assert "fare_amount" in result.columns


class TestCastNumericColumns:
    def test_fare_amount_is_double(self, raw_taxi_df: DataFrame) -> None:
        result = cast_numeric_columns(raw_taxi_df)
        schema_map = {f.name: f.dataType.simpleString() for f in result.schema.fields}
        assert schema_map["fare_amount"] == "double"

    def test_passenger_count_is_int(self, raw_taxi_df: DataFrame) -> None:
        result = cast_numeric_columns(raw_taxi_df)
        schema_map = {f.name: f.dataType.simpleString() for f in result.schema.fields}
        assert schema_map["passenger_count"] == "int"


class TestParseTimestamps:
    def test_pickup_ts_column_added(self, raw_taxi_df: DataFrame) -> None:
        casted = cast_numeric_columns(raw_taxi_df)
        result = parse_timestamps(casted)
        assert "pickup_ts" in result.columns

    def test_pickup_hour_truncated(self, raw_taxi_df: DataFrame) -> None:
        from pyspark.sql import functions as F  # noqa: PLC0415

        casted = cast_numeric_columns(raw_taxi_df)
        result = parse_timestamps(casted)
        # pickup_hour must be on the hour boundary (minute == 0)
        bad = result.filter(F.minute("pickup_hour") != 0)
        assert bad.count() == 0

    def test_trip_duration_positive_for_valid_rows(
        self, raw_taxi_df: DataFrame
    ) -> None:
        from pyspark.sql import functions as F  # noqa: PLC0415

        casted = cast_numeric_columns(raw_taxi_df)
        result = parse_timestamps(casted)
        # At least some rows should have positive duration
        positive = result.filter(F.col("trip_duration_minutes") > 0)
        assert positive.count() > 0


class TestFilterBadRows:
    _FILTERS = {
        "min_trip_distance_miles": 0.1,
        "max_trip_distance_miles": 200.0,
        "min_fare_amount": 2.50,
        "max_fare_amount": 5000.0,
        "min_passenger_count": 1,
        "max_passenger_count": 8,
        "valid_payment_types": [1, 2, 3, 4, 5, 6],
    }

    def _prepared(self, raw_taxi_df: DataFrame) -> DataFrame:
        return parse_timestamps(cast_numeric_columns(raw_taxi_df))

    def test_removes_zero_distance(self, raw_taxi_df: DataFrame) -> None:
        df = self._prepared(raw_taxi_df)
        result = filter_bad_rows(df, self._FILTERS)
        from pyspark.sql import functions as F  # noqa: PLC0415

        assert result.filter(F.col("trip_distance") <= 0).count() == 0

    def test_removes_negative_fare(self, raw_taxi_df: DataFrame) -> None:
        df = self._prepared(raw_taxi_df)
        result = filter_bad_rows(df, self._FILTERS)
        from pyspark.sql import functions as F  # noqa: PLC0415

        assert result.filter(F.col("fare_amount") < 2.50).count() == 0

    def test_removes_too_many_passengers(self, raw_taxi_df: DataFrame) -> None:
        df = self._prepared(raw_taxi_df)
        result = filter_bad_rows(df, self._FILTERS)
        from pyspark.sql import functions as F  # noqa: PLC0415

        assert result.filter(F.col("passenger_count") > 8).count() == 0

    def test_valid_rows_survive(self, raw_taxi_df: DataFrame) -> None:
        df = self._prepared(raw_taxi_df)
        result = filter_bad_rows(df, self._FILTERS)
        # 3 valid rows in sample (first 3), duplicate of row 1 is also valid but dedup later
        assert result.count() >= 3


class TestDeduplicate:
    def test_removes_exact_duplicates(self, raw_taxi_df: DataFrame) -> None:
        # The sample data has one duplicate row
        before = raw_taxi_df.count()
        result = deduplicate(raw_taxi_df)
        assert result.count() < before

    def test_no_false_deduplication(self, raw_taxi_df: DataFrame) -> None:
        # Unique rows should all survive
        unique_before = raw_taxi_df.distinct().count()
        result = deduplicate(raw_taxi_df)
        assert result.count() == unique_before


class TestCleanTaxiPipeline:
    """Integration test: run the full clean_taxi pipeline on sample data."""

    _CONFIG = {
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

    def test_output_has_required_columns(self, raw_taxi_df: DataFrame) -> None:
        result = clean_taxi(raw_taxi_df, self._CONFIG)
        for col in ["pickup_ts", "pickup_hour", "trip_duration_minutes"]:
            assert col in result.columns, f"Missing column: {col}"

    def test_output_row_count_is_reasonable(self, raw_taxi_df: DataFrame) -> None:
        result = clean_taxi(raw_taxi_df, self._CONFIG)
        # 7 raw rows → 3 valid unique rows
        assert 1 <= result.count() <= 7

    def test_no_null_pickup_ts(self, raw_taxi_df: DataFrame) -> None:
        from pyspark.sql import functions as F  # noqa: PLC0415

        result = clean_taxi(raw_taxi_df, self._CONFIG)
        assert result.filter(F.col("pickup_ts").isNull()).count() == 0
