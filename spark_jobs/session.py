"""
spark_jobs/session.py
=====================
Shared PySpark session factory.  All Spark jobs import ``get_spark()`` rather
than constructing their own SparkSession.
"""

from __future__ import annotations

import logging
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

log = logging.getLogger(__name__)

_CONFIG_PATH = Path(__file__).parent / "config" / "pipeline.yaml"


def _load_config() -> dict[str, Any]:
    """Load pipeline YAML config, expanding environment variable placeholders."""
    with _CONFIG_PATH.open(encoding="utf-8") as fh:
        raw = fh.read()

    # Resolve ${VAR:-default} style placeholders
    import re  # noqa: PLC0415

    def _replace(m: re.Match) -> str:  # type: ignore[type-arg]
        var, _, default = m.group(1).partition(":-")
        return os.environ.get(var, default)

    resolved = re.sub(r"\$\{([^}]+)\}", _replace, raw)
    return yaml.safe_load(resolved)  # type: ignore[return-value]


@lru_cache(maxsize=1)
def get_config() -> dict[str, Any]:
    """Return parsed pipeline config (cached after first call)."""
    return _load_config()


@lru_cache(maxsize=1)
def get_spark() -> SparkSession:
    """Return a (cached) SparkSession configured from pipeline.yaml."""
    cfg = get_config()["spark"]
    log.info("Creating SparkSession: master=%s app=%s", cfg["master"], cfg["app_name"])

    builder = (
        SparkSession.builder.master(cfg["master"])
        .appName(cfg["app_name"])
        .config("spark.driver.memory", cfg["driver_memory"])
        .config("spark.executor.memory", cfg["executor_memory"])
    )
    for key, value in cfg.get("extra_configs", {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(cfg.get("log_level", "WARN"))
    return spark
