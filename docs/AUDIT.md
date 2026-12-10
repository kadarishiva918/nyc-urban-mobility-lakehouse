# Audit — nyc-urban-mobility-lakehouse
**Date:** 2026-12-10 · **Auditor session:** end-to-end verification (Phases 1–3)

## Environment
- Windows 11 + PowerShell (`.\tasks.ps1`), Docker Desktop (Linux containers, Compose v2)
- Project lives under **OneDrive** (`C:\Users\Shiva Kumar Yadav\OneDrive\Desktop\DE\...`) ⚠️ — see Risks
- Services at audit time: postgres (healthy), airflow-scheduler (healthy), airflow-webserver (healthy), dashboard (Up)
- `airflow dags list-import-errors` → **No data found** ✅
- DAG `nyc_urban_mobility_pipeline` parses and lists (file still named `taxi_weather_pipeline.py` internally)

## What works ✅
| Area | Evidence |
|---|---|
| Stack boots | All 4 services healthy; `/health` 200 |
| Bronze | Taxi Parquet 2024-01…2024-12 present; weather JSON 2024-01…2026-11 present |
| Silver | `trips/year=2024/month=01…12`, plus 2025/2026 partitions written |
| Jan 2024 `bronze_to_silver` | 2,711,988 trips written (only 14 unmatched weather rows); zone enrichment applied (265 zones) |
| Jan 2024 `quality_checks` | All 11 Great Expectations checks PASS |
| Gold (DuckDB) | `demand_by_zone_hour` 2,491,035 rows · `daily_revenue` 980 rows · `weather_impact` 136 rows |
| Idempotency design | Partition-overwrite silver + `CREATE OR REPLACE` gold |

## What is broken ❌
| # | Issue | Root cause | Fix |
|---|---|---|---|
| 1 | **`load_gold` fails: "Could not set lock on file …duckdb"** (Jan, Feb, Apr runs failed; May–Sep orphaned) | `catchup=True` + `max_active_runs=3` → multiple months run `load_gold` concurrently against the single-writer DuckDB file | `catchup=False`, `max_active_runs=1` (manual backfill still available); kill orphaned runs |
| 2 | **Silver lag**: 2025-10+ / 2026 silver partitions exist but taxi bronze stops at 2024-12 | TLC publishes yellow tripdata with a lag; later months likely hit the graceful 403/404 skip, yet silver dirs exist (possibly partial/empty) | Verify partition row counts before claiming coverage; skip-aware DAG handles it |
| 3 | **README badges** point at `your-org/…` placeholder | Never wired to the real repo | Fixed in Phase 5 once repo exists |

## Risks ⚠️
- **OneDrive + Docker bind mounts:** bind-mounted data under OneDrive can be slow, file-locked, or sync-corrupted (`.git` especially). Recommendation: move the project to `C:\dev\nyc-urban-mobility-lakehouse` (outside OneDrive) — done via `git mv`-equivalent rename commands given to the user, **not** done automatically while Docker runs.
- **Memory:** Spark driver+executor 2g each in `local[*]` — fine on this host; window-forward-fill in `clean_weather` forces a single-partition window (slow but works at 744 rows/month weather).
- **Idempotency:** silver overwrite per partition ✅; gold rebuilds from **all** silver partitions every run (view over `trips/**/*.parquet`) — correct but O(history) each run; fine at this scale.
- **Missing tests:** `test_weather_transforms.py` referenced in README/REPORT but check presence; no end-to-end/integration test of `bronze_to_silver.py` CLI; no test for the concurrent-`load_gold` failure mode (now impossible by config).
- **Docker Desktop crash (2026-12-10):** stale `dockerInference` socket took the engine down mid-session (13 failed commands; see REPORT.md Issues I-007). Recovery: `wsl --shutdown`, delete stale socket, disable Docker Model Runner.

## Verdict
Pipeline logic is sound (bronze→silver→GE all pass for Jan 2024). The single blocking defect was the DuckDB lock contention from catchup concurrency — fixed. Remaining work is operational (clean re-run, verify counts/idempotency) and the Phase 4–6 resume upgrades.
