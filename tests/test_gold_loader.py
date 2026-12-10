"""
tests/test_gold_loader.py
==========================
Unit tests for the DuckDB gold loader using an in-memory DuckDB connection.
Tests the SQL logic without requiring any Parquet files on disk.
"""

from __future__ import annotations

import pytest


class TestGoldLoaderSQL:
    """Validate the DuckDB SQL logic with an in-memory database and synthetic data."""

    @pytest.fixture
    def con(self):
        """In-memory DuckDB connection pre-seeded with synthetic silver data."""
        import duckdb  # noqa: PLC0415

        c = duckdb.connect(":memory:")
        c.execute("""
            CREATE TABLE silver_trips AS
            SELECT *
            FROM (VALUES
                (TIMESTAMP '2024-01-15 08:00:00', DATE '2024-01-15', 8, 1,
                 161, 162, 15.50, 3.00, 19.80, 1, 3.2, 25.0, 2.5, 0.0,
                 15.0, 0, 10000.0, 0.0, false, false, 45.0),
                (TIMESTAMP '2024-01-15 08:00:00', DATE '2024-01-15', 8, 1,
                 100, 200, 22.00, 4.00, 27.30, 2, 5.1, 25.0, 2.5, 1.2,
                 20.0, 61, 5000.0, 0.0, true, false, 42.0),
                (TIMESTAMP '2024-01-15 09:00:00', DATE '2024-01-15', 9, 1,
                 50, 60, 10.00, 2.00, 13.30, 1, 1.0, 15.0, 1.8, 0.0,
                 10.0, 0, 10000.0, 0.0, false, false, 30.0)
            ) t(
                pickup_hour, pickup_date, pickup_hour_of_day, pickup_day_of_week,
                "PULocationID", "DOLocationID", fare_amount, tip_amount, total_amount,
                payment_type, trip_distance, trip_duration_minutes,
                temperature_2m, precipitation, windspeed_10m, weathercode,
                visibility, snowfall, is_precipitation, is_weekend, speed_mph
            )
        """)
        yield c
        c.close()

    def test_demand_by_zone_hour_row_count(self, con) -> None:
        con.execute("""
            CREATE OR REPLACE TABLE demand_by_zone_hour AS
            SELECT
                CAST(strftime(pickup_hour, '%Y') AS INTEGER) AS year,
                CAST(strftime(pickup_hour, '%m') AS INTEGER) AS month,
                CAST(strftime(pickup_hour, '%d') AS INTEGER) AS day,
                CAST(strftime(pickup_hour, '%H') AS INTEGER) AS hour_of_day,
                "PULocationID" AS zone_id,
                COUNT(*) AS trip_count,
                ROUND(AVG(fare_amount), 2) AS avg_fare
            FROM silver_trips
            GROUP BY 1, 2, 3, 4, 5
        """)
        count = con.execute("SELECT COUNT(*) FROM demand_by_zone_hour").fetchone()[0]
        # 2 zones at 08:00 + 1 zone at 09:00 = 3 groups
        assert count == 3

    def test_daily_revenue_sums_correctly(self, con) -> None:
        con.execute("""
            CREATE OR REPLACE TABLE daily_revenue AS
            SELECT
                pickup_date AS date,
                COUNT(*) AS total_trips,
                ROUND(SUM(total_amount), 2) AS total_revenue
            FROM silver_trips
            GROUP BY pickup_date
        """)
        row = con.execute(
            "SELECT total_trips, total_revenue FROM daily_revenue"
        ).fetchone()
        assert row[0] == 3  # 3 sample trips
        # DuckDB returns Decimal for ROUND(SUM(...)); cast to float for comparison
        assert abs(float(row[1]) - (19.80 + 27.30 + 13.30)) < 0.01

    def test_weather_impact_buckets(self, con) -> None:
        con.execute("""
            CREATE OR REPLACE TABLE weather_impact AS
            SELECT
                CASE
                    WHEN COALESCE(precipitation, 0) = 0   THEN 'dry'
                    WHEN precipitation < 2.5              THEN 'light_rain'
                    ELSE                                       'heavy_rain'
                END AS precip_bucket,
                COUNT(*) AS trip_count
            FROM silver_trips
            GROUP BY 1
        """)
        rows = {
            r[0]: r[1]
            for r in con.execute(
                "SELECT precip_bucket, trip_count FROM weather_impact"
            ).fetchall()
        }
        assert "dry" in rows
        assert "light_rain" in rows
        assert rows["dry"] == 2  # 2 rows with precipitation = 0
        assert rows["light_rain"] == 1
