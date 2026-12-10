"""
spark_jobs/transforms/zone_lookup.py
======================================
Resolves NYC TLC ``PULocationID`` / ``DOLocationID`` integers to human-readable
borough and zone names using the official NYC TLC taxi-zone CSV.

The lookup file (``taxi_zone_lookup.csv``) is downloaded once and cached
locally.  It is small (~5 KB) and ships with the project under
``data/reference/``.

Usage
-----
    from spark_jobs.transforms.zone_lookup import enrich_zone_names

    df_with_zones = enrich_zone_names(df)
    # New columns: pickup_zone, pickup_borough, dropoff_zone, dropoff_borough
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

log = logging.getLogger(__name__)

# Default location of the pre-downloaded lookup CSV (relative to project root)
_DEFAULT_LOOKUP_PATH = (
    Path(__file__).parent.parent.parent / "data" / "reference" / "taxi_zone_lookup.csv"
)

# NYC TLC official taxi-zone lookup CSV (no authentication required)
_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi+_zone_lookup.csv"


def download_zone_lookup(dest: Path | None = None) -> Path:
    """Download the NYC TLC taxi-zone lookup CSV if not already present.

    Parameters
    ----------
    dest:
        Destination file path.  Defaults to ``data/reference/taxi_zone_lookup.csv``.

    Returns
    -------
    Path
        Path to the downloaded (or already-existing) CSV file.
    """
    import requests  # noqa: PLC0415

    if dest is None:
        dest = _DEFAULT_LOOKUP_PATH

    dest.parent.mkdir(parents=True, exist_ok=True)

    if dest.exists():
        log.info("Zone lookup CSV already present: %s", dest)
        return dest

    log.info("Downloading taxi zone lookup from %s → %s", _LOOKUP_URL, dest)
    resp = requests.get(_LOOKUP_URL, timeout=30)
    resp.raise_for_status()
    dest.write_bytes(resp.content)
    log.info("Zone lookup CSV saved (%d bytes)", dest.stat().st_size)
    return dest


def load_zone_lookup(lookup_path: Path | None = None) -> "dict[int, dict[str, str]]":
    """Load the taxi-zone CSV into a dict keyed by LocationID.

    Returns
    -------
    dict[int, dict[str, str]]
        Mapping of ``LocationID → {zone, borough, service_zone}``.
    """
    import csv  # noqa: PLC0415

    if lookup_path is None:
        lookup_path = _DEFAULT_LOOKUP_PATH

    if not lookup_path.exists():
        log.warning(
            "Zone lookup CSV not found at %s — call download_zone_lookup() first.",
            lookup_path,
        )
        return {}

    result: dict[int, dict[str, str]] = {}
    with lookup_path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            try:
                loc_id = int(row["LocationID"])
                result[loc_id] = {
                    "zone": row.get("Zone", "Unknown"),
                    "borough": row.get("Borough", "Unknown"),
                    "service_zone": row.get("service_zone", "Unknown"),
                }
            except (KeyError, ValueError):
                continue

    log.info("Loaded %d taxi zone records from %s", len(result), lookup_path)
    return result


def enrich_zone_names(
    df: "DataFrame",
    lookup_path: Path | None = None,
    *,
    add_pickup: bool = True,
    add_dropoff: bool = True,
) -> "DataFrame":
    """Append human-readable zone and borough columns to a taxi DataFrame.

    Parameters
    ----------
    df:
        Silver taxi (or joined) DataFrame containing ``PULocationID`` and/or
        ``DOLocationID`` integer columns.
    lookup_path:
        Path to the taxi-zone lookup CSV.  Uses the default reference path if
        not provided.
    add_pickup:
        Whether to join pickup zone / borough columns.
    add_dropoff:
        Whether to join dropoff zone / borough columns.

    Returns
    -------
    DataFrame
        Original DataFrame with up to four new string columns:
        ``pickup_zone``, ``pickup_borough``, ``dropoff_zone``, ``dropoff_borough``.
    """
    from pyspark.sql import functions as F  # noqa: PLC0415
    from pyspark.sql.types import StringType, StructField, StructType  # noqa: PLC0415

    zone_map = load_zone_lookup(lookup_path)

    if not zone_map:
        log.warning("Zone lookup is empty — zone enrichment skipped.")
        if add_pickup:
            df = df.withColumn("pickup_zone", F.lit(None).cast(StringType()))
            df = df.withColumn("pickup_borough", F.lit(None).cast(StringType()))
        if add_dropoff:
            df = df.withColumn("dropoff_zone", F.lit(None).cast(StringType()))
            df = df.withColumn("dropoff_borough", F.lit(None).cast(StringType()))
        return df

    spark = df.sparkSession

    # Build a small broadcast DataFrame from the lookup dict
    schema = StructType(
        [
            StructField(
                "location_id",
                __import__("pyspark.sql.types", fromlist=["IntegerType"]).IntegerType(),
                False,
            ),
            StructField("zone_name", StringType(), True),
            StructField("borough_name", StringType(), True),
        ]
    )
    rows = [
        (loc_id, info["zone"], info["borough"]) for loc_id, info in zone_map.items()
    ]
    zone_df = spark.createDataFrame(rows, schema=schema)

    # Broadcast join is efficient since zone_df is tiny (~265 rows)
    if add_pickup and "PULocationID" in df.columns:
        df = df.join(
            F.broadcast(
                zone_df.withColumnRenamed("zone_name", "pickup_zone")
                .withColumnRenamed("borough_name", "pickup_borough")
                .withColumnRenamed("location_id", "_pu_loc_id")
            ),
            on=F.col("PULocationID") == F.col("_pu_loc_id"),
            how="left",
        ).drop("_pu_loc_id")

    if add_dropoff and "DOLocationID" in df.columns:
        df = df.join(
            F.broadcast(
                zone_df.withColumnRenamed("zone_name", "dropoff_zone")
                .withColumnRenamed("borough_name", "dropoff_borough")
                .withColumnRenamed("location_id", "_do_loc_id")
            ),
            on=F.col("DOLocationID") == F.col("_do_loc_id"),
            how="left",
        ).drop("_do_loc_id")

    return df
