"""
nyc_urban_mobility_pipeline.py
========================
Monthly Airflow DAG that orchestrates the full NYC Taxi + Weather lakehouse
pipeline:

    ingest_taxi → ingest_weather → bronze_to_silver → quality_checks → load_gold

Design decisions
----------------
* ``schedule="@monthly"`` + ``catchup=True``  → backfill-able by default.
* Every task is idempotent: it overwrites partitioned output paths so a retry
  never produces duplicates.
* All paths / URLs are read from environment variables (no hardcoded strings).
* PySpark jobs are submitted via ``BashOperator`` so they run in the same
  container that already has Java + PySpark installed.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# ── Logger ────────────────────────────────────────────────────────────────────
log = logging.getLogger(__name__)

# ── Path / URL resolution (all from env, never hardcoded) ────────────────────
# Use .get() with sane defaults at module scope so Airflow can parse this file
# during the scheduler's DAG-bag scan even before all env vars are fully loaded.
# Tasks will raise at runtime if a critical var is actually missing.
BRONZE_PATH: str = os.environ.get("DATA_BRONZE_PATH", "/opt/airflow/data/bronze")
SILVER_PATH: str = os.environ.get("DATA_SILVER_PATH", "/opt/airflow/data/silver")
GOLD_PATH: str = os.environ.get("DATA_GOLD_PATH", "/opt/airflow/data/gold")
TLC_BASE_URL: str = os.environ.get(
    "NYC_TLC_BASE_URL", "https://d37ci6vzurychx.cloudfront.net/trip-data"
)
TLC_DATASET: str = os.environ.get("NYC_TLC_DATASET", "yellow_tripdata")
OPEN_METEO_BASE_URL: str = os.environ.get(
    "OPEN_METEO_BASE_URL", "https://archive-api.open-meteo.com/v1/archive"
)
OPEN_METEO_LAT: str = os.environ.get("OPEN_METEO_LATITUDE", "40.7128")
OPEN_METEO_LON: str = os.environ.get("OPEN_METEO_LONGITUDE", "-74.0060")
DUCKDB_PATH: str = os.environ.get(
    "DUCKDB_PATH", "/opt/airflow/warehouse/nyc_lakehouse.duckdb"
)
SPARK_MASTER: str = os.environ.get("SPARK_MASTER", "local[*]")
SLACK_WEBHOOK_URL: str = os.environ.get("SLACK_WEBHOOK_URL", "")

# ── DAG default arguments ─────────────────────────────────────────────────────


def slack_failure_callback(context: dict[str, Any]) -> None:
    """Send a Slack notification when any task fails.

    Activated only when ``SLACK_WEBHOOK_URL`` environment variable is set.
    Falls back to a log warning if Slack is unreachable.
    """
    if not SLACK_WEBHOOK_URL:
        log.warning("SLACK_WEBHOOK_URL is not set — Slack alert suppressed.")
        return

    import json  # noqa: PLC0415

    import requests  # noqa: PLC0415

    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown"
    task_id = task_instance.task_id if task_instance else "unknown"
    logical_date = context.get("logical_date", "unknown")
    log_url = task_instance.log_url if task_instance else "—"

    payload = {
        "text": (
            f":red_circle: *NYC Taxi Pipeline — Task Failed*\n"
            f"• *DAG:* `{dag_id}`\n"
            f"• *Task:* `{task_id}`\n"
            f"• *Logical date:* `{logical_date}`\n"
            f"• <{log_url}|View logs>"
        )
    }
    try:
        resp = requests.post(
            SLACK_WEBHOOK_URL,
            data=json.dumps(payload),
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        resp.raise_for_status()
        log.info("Slack alert sent for failed task: %s.%s", dag_id, task_id)
    except Exception as exc:  # noqa: BLE001
        log.warning("Failed to send Slack alert: %s", exc)


DEFAULT_ARGS: dict = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": slack_failure_callback,
}

# ─────────────────────────────────────────────────────────────────────────────
# Task callables
# ─────────────────────────────────────────────────────────────────────────────


def ingest_taxi(logical_date: datetime, **_: object) -> None:
    """Download NYC TLC yellow-taxi Parquet for the logical month.

    The file is stored at:
        <BRONZE_PATH>/taxi/year=YYYY/month=MM/yellow_tripdata_YYYY-MM.parquet

    Idempotency: re-download overwrites the existing file.

    HTTP 403/404 handling
    ---------------------
    TLC typically publishes data 2-3 months after the end of the logical month.
    If the file is not yet available (HTTP 403 or 404), this task logs a warning
    and raises ``AirflowSkipException`` rather than failing.  This avoids
    cascading upstream_failed states on downstream tasks for months that are
    simply not published yet.
    """
    import requests  # noqa: PLC0415
    from airflow.exceptions import AirflowSkipException  # noqa: PLC0415

    year: int = logical_date.year
    month: int = logical_date.month
    filename: str = f"{TLC_DATASET}_{year:04d}-{month:02d}.parquet"
    url: str = f"{TLC_BASE_URL}/{filename}"

    dest_dir = Path(BRONZE_PATH) / "taxi" / f"year={year:04d}" / f"month={month:02d}"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_path = dest_dir / filename

    log.info("Downloading taxi data: %s → %s", url, dest_path)
    try:
        with requests.get(url, stream=True, timeout=120) as resp:
            if resp.status_code in (403, 404):
                log.warning(
                    "TLC data not yet published for %04d-%02d (HTTP %s). "
                    "Skipping this month — re-run once the file is released.",
                    year,
                    month,
                    resp.status_code,
                )
                # Remove any zero-byte partial file
                if dest_path.exists() and dest_path.stat().st_size == 0:
                    dest_path.unlink()
                raise AirflowSkipException(
                    f"TLC {filename} not yet available (HTTP {resp.status_code})"
                )
            resp.raise_for_status()
            with dest_path.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=8192):
                    fh.write(chunk)
    except AirflowSkipException:
        raise  # Re-raise skip so Airflow marks task as Skipped
    except requests.exceptions.RequestException as exc:
        log.error(
            "Network error downloading taxi data for %04d-%02d: %s", year, month, exc
        )
        raise

    log.info("Taxi data saved (%s bytes): %s", dest_path.stat().st_size, dest_path)


def ingest_weather(logical_date: datetime, **_: object) -> None:
    """Fetch hourly weather for NYC from Open-Meteo archive API.

    Stored at: <BRONZE_PATH>/weather/year=YYYY/month=MM/weather_YYYY-MM.json
    Idempotency: file is always overwritten.
    """
    import json  # noqa: PLC0415

    import requests  # noqa: PLC0415

    year: int = logical_date.year
    month: int = logical_date.month

    # First and last day of the logical month
    start_date = f"{year:04d}-{month:02d}-01"
    # Last day: first day of next month minus one day
    if month == 12:
        end_date = f"{year + 1:04d}-01-01"
    else:
        end_date = f"{year:04d}-{month + 1:02d}-01"

    params: dict = {
        "latitude": OPEN_METEO_LAT,
        "longitude": OPEN_METEO_LON,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": ",".join(
            [
                "temperature_2m",
                "precipitation",
                "windspeed_10m",
                "weathercode",
                "visibility",
                "snowfall",
            ]
        ),
        "timezone": "America/New_York",
    }

    log.info("Fetching weather for %s-%s from Open-Meteo", year, month)
    resp = requests.get(OPEN_METEO_BASE_URL, params=params, timeout=60)
    resp.raise_for_status()

    dest_dir = Path(BRONZE_PATH) / "weather" / f"year={year:04d}" / f"month={month:02d}"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_path = dest_dir / f"weather_{year:04d}-{month:02d}.json"

    dest_path.write_text(json.dumps(resp.json(), indent=2), encoding="utf-8")
    log.info("Weather data saved: %s", dest_path)


def quality_checks(logical_date: datetime, **_: object) -> None:
    """Run Great Expectations validation suite on silver-layer output."""
    import sys  # noqa: PLC0415

    sys.path.insert(0, "/opt/airflow")
    from quality.ge_runner import run_validations  # noqa: PLC0415

    year: int = logical_date.year
    month: int = logical_date.month
    run_validations(year=year, month=month, silver_path=SILVER_PATH)


def load_gold(logical_date: datetime, **_: object) -> None:
    """Materialise DuckDB gold-layer tables from silver Parquet."""
    import sys  # noqa: PLC0415

    sys.path.insert(0, "/opt/airflow")
    from warehouse.gold_loader import load_gold_tables  # noqa: PLC0415

    year: int = logical_date.year
    month: int = logical_date.month
    load_gold_tables(
        year=year,
        month=month,
        silver_path=SILVER_PATH,
        duckdb_path=DUCKDB_PATH,
    )


# ─────────────────────────────────────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="nyc_urban_mobility_pipeline",
    description="Monthly NYC Taxi + Weather lakehouse pipeline",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    # catchup=False + max_active_runs=1: with catchup on, Airflow fires every
    # month since 2024-01 concurrently; several load_gold tasks then collide
    # on the single-writer DuckDB file ("Could not set lock on file").
    # Manual backfills via `airflow dags backfill` still work.
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "urban-mobility", "taxi", "weather"],
) as dag:
    t_ingest_taxi = PythonOperator(
        task_id="ingest_taxi",
        python_callable=ingest_taxi,
    )

    t_ingest_weather = PythonOperator(
        task_id="ingest_weather",
        python_callable=ingest_weather,
    )

    # PySpark job invoked via BashOperator so it runs in the container's JVM
    t_bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=(
            "python /opt/airflow/spark_jobs/bronze_to_silver.py "
            "--year {{ logical_date.year }} "
            "--month {{ logical_date.month }} "
            "--bronze-path $DATA_BRONZE_PATH "
            "--silver-path $DATA_SILVER_PATH "
            "--master $SPARK_MASTER"
        ),
    )

    t_quality_checks = PythonOperator(
        task_id="quality_checks",
        python_callable=quality_checks,
    )

    t_load_gold = PythonOperator(
        task_id="load_gold",
        python_callable=load_gold,
    )

    # ── Task dependencies (linear pipeline) ──────────────────────────────────
    (
        [t_ingest_taxi, t_ingest_weather]
        >> t_bronze_to_silver
        >> t_quality_checks
        >> t_load_gold
    )
