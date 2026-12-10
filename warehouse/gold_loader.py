"""
warehouse/gold_loader.py
=========================
Loads silver Parquet into DuckDB and materialises three gold-layer tables:

    1. ``demand_by_zone_hour``  – trip count and avg fare by pickup zone + hour
    2. ``weather_impact``       – average metrics grouped by precipitation bucket
    3. ``daily_revenue``        – daily totals: trips, revenue, avg fare

Design notes
------------
* ``silver_trips`` is a DuckDB VIEW over **all** available silver partitions
  (``trips/**/*.parquet``).  This means every ``load_gold`` run rebuilds the
  full history rather than overwriting gold with a single month's slice.
* Gold tables use ``CREATE OR REPLACE TABLE``, which is still idempotent —
  each run produces the same output given the same silver data.
"""

from __future__ import annotations

import logging
from pathlib import Path

log = logging.getLogger(__name__)


def load_gold_tables(
    year: int,
    month: int,
    silver_path: str,
    duckdb_path: str,
) -> None:
    """Materialise gold DuckDB tables from silver Parquet.

    Parameters
    ----------
    year, month:
        Partition identifiers used to locate silver data.
    silver_path:
        Root silver directory.
    duckdb_path:
        Path to the DuckDB database file.
    """
    import duckdb  # noqa: PLC0415

    # Glob over ALL available silver partitions so the gold tables always
    # represent the complete ingested history, not just the triggered month.
    silver_glob = str(Path(silver_path) / "trips" / "**" / "*.parquet")

    log.info("Connecting to DuckDB at: %s", duckdb_path)
    log.info("Silver glob pattern   : %s", silver_glob)
    Path(duckdb_path).parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(duckdb_path)

    try:
        # Register ALL silver partitions as a view (full history)
        con.execute(f"""
            CREATE OR REPLACE VIEW silver_trips AS
            SELECT * FROM read_parquet('{silver_glob}', union_by_name=true, hive_partitioning=true);
        """)
        n_silver = con.execute("SELECT COUNT(*) FROM silver_trips").fetchone()[0]
        log.info("silver_trips view    : %d total rows across all partitions", n_silver)

        # ── Table 1: demand_by_zone_hour ──────────────────────────────────────
        log.info("Materialising demand_by_zone_hour ...")
        con.execute("""
            CREATE OR REPLACE TABLE demand_by_zone_hour AS
            SELECT
                CAST(strftime(pickup_hour, '%Y') AS INTEGER)   AS year,
                CAST(strftime(pickup_hour, '%m') AS INTEGER)   AS month,
                CAST(strftime(pickup_hour, '%d') AS INTEGER)   AS day,
                CAST(strftime(pickup_hour, '%H') AS INTEGER)   AS hour_of_day,
                PULocationID                                    AS zone_id,
                COUNT(*)                                        AS trip_count,
                ROUND(AVG(fare_amount), 2)                      AS avg_fare,
                ROUND(AVG(trip_distance), 2)                    AS avg_distance,
                ROUND(AVG(trip_duration_minutes), 1)            AS avg_duration_min,
                ROUND(AVG(COALESCE(temperature_2m, 0)), 1)      AS avg_temp_c,
                SUM(CASE WHEN is_precipitation THEN 1 ELSE 0 END)::INTEGER AS rainy_trips
            FROM silver_trips
            GROUP BY 1, 2, 3, 4, 5
            ORDER BY year, month, day, hour_of_day, zone_id;
        """)

        # ── Table 2: weather_impact ────────────────────────────────────────────
        log.info("Materialising weather_impact ...")
        con.execute("""
            CREATE OR REPLACE TABLE weather_impact AS
            SELECT
                CAST(strftime(pickup_hour, '%Y') AS INTEGER)   AS year,
                CAST(strftime(pickup_hour, '%m') AS INTEGER)   AS month,
                CASE
                    WHEN COALESCE(precipitation, 0) = 0        THEN 'dry'
                    WHEN precipitation < 2.5                   THEN 'light_rain'
                    WHEN precipitation < 7.5                   THEN 'moderate_rain'
                    ELSE                                             'heavy_rain'
                END                                             AS precip_bucket,
                CASE
                    WHEN COALESCE(snowfall, 0) > 0             THEN true
                    ELSE                                             false
                END                                             AS is_snow,
                COUNT(*)                                        AS trip_count,
                ROUND(AVG(fare_amount), 2)                      AS avg_fare,
                ROUND(AVG(trip_distance), 2)                    AS avg_distance,
                ROUND(AVG(tip_amount), 2)                       AS avg_tip,
                ROUND(AVG(COALESCE(temperature_2m, 0)), 1)      AS avg_temp_c,
                ROUND(AVG(COALESCE(windspeed_10m, 0)), 1)       AS avg_wind_kmh
            FROM silver_trips
            GROUP BY 1, 2, 3, 4
            ORDER BY year, month, precip_bucket;
        """)

        # ── Table 3: daily_revenue ─────────────────────────────────────────────
        log.info("Materialising daily_revenue ...")
        con.execute("""
            CREATE OR REPLACE TABLE daily_revenue AS
            SELECT
                pickup_date                                     AS date,
                COUNT(*)                                        AS total_trips,
                ROUND(SUM(total_amount), 2)                     AS total_revenue,
                ROUND(AVG(fare_amount), 2)                      AS avg_fare,
                ROUND(AVG(trip_distance), 2)                    AS avg_distance,
                ROUND(SUM(tip_amount), 2)                       AS total_tips,
                BOOL_OR(is_precipitation)                       AS had_precipitation,
                ROUND(AVG(COALESCE(temperature_2m, 0)), 1)      AS avg_temp_c
            FROM silver_trips
            GROUP BY pickup_date
            ORDER BY date;
        """)

        # Verify row counts
        for table in ["demand_by_zone_hour", "weather_impact", "daily_revenue"]:
            count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]  # type: ignore[index]
            log.info("Gold table %-30s → %d rows", table, count)

    finally:
        con.close()

    log.info("Gold load complete for %04d-%02d", year, month)
