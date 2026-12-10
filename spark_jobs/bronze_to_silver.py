"""
spark_jobs/bronze_to_silver.py
================================
Entry point for the bronze→silver PySpark job.

Usage (via Airflow BashOperator or directly):
    python bronze_to_silver.py \\
        --year 2024 --month 1 \\
        --bronze-path /data/bronze \\
        --silver-path /data/silver \\
        --master local[*]

The script:
1. Reads raw taxi Parquet from bronze/taxi/year=YYYY/month=MM/
2. Reads raw weather JSON from bronze/weather/year=YYYY/month=MM/
3. Applies cleaning & join transforms.
4. Writes partitioned Parquet to silver/trips/year=YYYY/month=MM/
   (overwrites existing partition → idempotent).
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# Allow running from project root without installing as a package
sys.path.insert(0, str(Path(__file__).parent.parent))

from spark_jobs.session import get_config, get_spark
from spark_jobs.transforms.join_transforms import add_derived_columns, join_taxi_weather
from spark_jobs.transforms.taxi_transforms import clean_taxi
from spark_jobs.transforms.weather_transforms import clean_weather, load_weather_json
from spark_jobs.transforms.zone_lookup import download_zone_lookup, enrich_zone_names

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze → Silver PySpark job")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument(
        "--bronze-path", required=True, help="Root bronze data directory"
    )
    parser.add_argument(
        "--silver-path", required=True, help="Root silver data directory"
    )
    parser.add_argument("--master", default="local[*]", help="Spark master URL")
    parser.add_argument(
        "--no-zone-lookup",
        action="store_true",
        default=False,
        help="Skip downloading/applying the taxi zone name lookup (useful in CI).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    year, month = args.year, args.month

    log.info("Starting bronze_to_silver for %04d-%02d", year, month)

    spark = get_spark()
    config = get_config()

    # ── 1. Read bronze taxi Parquet ───────────────────────────────────────────
    taxi_bronze_dir = (
        Path(args.bronze_path) / "taxi" / f"year={year:04d}" / f"month={month:02d}"
    )
    log.info("Reading taxi bronze from: %s", taxi_bronze_dir)
    taxi_raw = spark.read.parquet(str(taxi_bronze_dir))

    # ── 2. Read bronze weather JSON ───────────────────────────────────────────
    weather_bronze_dir = (
        Path(args.bronze_path) / "weather" / f"year={year:04d}" / f"month={month:02d}"
    )
    weather_json_path = weather_bronze_dir / f"weather_{year:04d}-{month:02d}.json"
    log.info("Reading weather bronze from: %s", weather_json_path)
    weather_raw = load_weather_json(spark, weather_json_path)

    # ── 3. Clean both datasets ────────────────────────────────────────────────
    taxi_silver = clean_taxi(taxi_raw, config["taxi"])
    weather_silver = clean_weather(weather_raw)

    # ── 4. Join and enrich ────────────────────────────────────────────────────
    enriched = join_taxi_weather(taxi_silver, weather_silver)
    enriched = add_derived_columns(enriched)

    # ── 5. Zone name enrichment (optional) ────────────────────────────────────
    if not args.no_zone_lookup:
        zone_csv = (
            Path(args.bronze_path).parent
            / "data"
            / "reference"
            / "taxi_zone_lookup.csv"
        )
        try:
            download_zone_lookup(dest=zone_csv)
            enriched = enrich_zone_names(enriched, lookup_path=zone_csv)
            log.info("Zone enrichment applied (pickup_zone, pickup_borough, etc.)")
        except Exception as exc:  # noqa: BLE001
            log.warning("Zone enrichment skipped due to error: %s", exc)

    # ── 6. Write silver output (idempotent overwrite) ─────────────────────────
    silver_out_dir = (
        Path(args.silver_path) / "trips" / f"year={year:04d}" / f"month={month:02d}"
    )
    log.info("Writing silver output to: %s", silver_out_dir)
    (
        enriched.coalesce(4)  # Keep file count manageable for local mode
        .write.mode("overwrite")
        .parquet(str(silver_out_dir))
    )

    row_count: int = enriched.count()
    log.info(
        "bronze_to_silver complete: %d rows written to %s",
        row_count,
        silver_out_dir,
    )


if __name__ == "__main__":
    main()
