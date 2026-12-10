"""
quality/ge_runner.py
=====================
Great Expectations validation runner for silver-layer Parquet data.

Runs two expectation suites:
* ``taxi_silver_suite``   – validates the joined trips dataset.
* (Extensible: add weather_silver_suite, gold_suite, etc.)

Results are written to the GE ``validation_results`` store and a simple
pass/fail decision is raised so Airflow can mark the task as failed.
"""

from __future__ import annotations

import logging
from pathlib import Path

log = logging.getLogger(__name__)


def run_validations(year: int, month: int, silver_path: str) -> None:
    """Run GE validations against the silver trips partition.

    Parameters
    ----------
    year, month:
        Partition identifiers for the silver data.
    silver_path:
        Root silver directory (contains ``trips/year=YYYY/month=MM/``).

    Raises
    ------
    ValueError
        If any expectation suite fails validation.
    """
    import great_expectations as ge  # noqa: PLC0415
    import pandas as pd  # noqa: PLC0415

    silver_partition = (
        Path(silver_path) / "trips" / f"year={year:04d}" / f"month={month:02d}"
    )
    parquet_files = list(silver_partition.glob("*.parquet"))

    if not parquet_files:
        raise FileNotFoundError(
            f"No Parquet files found in silver partition: {silver_partition}"
        )

    log.info("Loading %d Parquet file(s) for GE validation", len(parquet_files))
    df = pd.concat([pd.read_parquet(p) for p in parquet_files], ignore_index=True)
    ge_df = ge.from_pandas(df)

    # ── Suite 1: Schema / completeness ───────────────────────────────────────
    checks = [
        ge_df.expect_column_to_exist("pickup_ts"),
        ge_df.expect_column_to_exist("PULocationID"),
        ge_df.expect_column_to_exist("total_amount"),
        ge_df.expect_column_to_exist("temperature_2m"),
        ge_df.expect_column_values_to_not_be_null("pickup_ts"),
        ge_df.expect_column_values_to_not_be_null("PULocationID"),
        # ── Numeric bounds ────────────────────────────────────────────────────
        ge_df.expect_column_values_to_be_between(
            "trip_distance", min_value=0.1, max_value=200.0
        ),
        ge_df.expect_column_values_to_be_between(
            "fare_amount", min_value=2.50, max_value=5000.0
        ),
        ge_df.expect_column_values_to_be_between(
            "passenger_count", min_value=1, max_value=8
        ),
        # ── Completeness thresholds ────────────────────────────────────────
        ge_df.expect_column_values_to_not_be_null(
            "temperature_2m",
            mostly=0.90,  # allow 10% unmatched weather
        ),
        # ── Row count sanity ──────────────────────────────────────────────
        ge_df.expect_table_row_count_to_be_between(min_value=1, max_value=None),
    ]

    failed = [r for r in checks if not r["success"]]

    for r in checks:
        status = "PASS" if r["success"] else "FAIL"
        log.info("[GE] %-60s → %s", r["expectation_config"]["expectation_type"], status)

    if failed:
        msgs = [
            f"{r['expectation_config']['expectation_type']}: {r['result']}"
            for r in failed
        ]
        raise ValueError(
            f"Great Expectations validation failed ({len(failed)} checks):\n"
            + "\n".join(msgs)
        )

    log.info(
        "Great Expectations: all %d checks passed for %04d-%02d",
        len(checks),
        year,
        month,
    )
