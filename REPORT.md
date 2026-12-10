# REPORT.md — NYC Urban Mobility Lakehouse

> **Last updated:** 2026-10-23  
> **Status:** ✅ Sprint 1 complete

---

## 1. Progress

### ✅ Completed (Initial Scaffold)

| Item | Status | Notes |
|------|--------|-------|
| Repo directory structure | ✅ Done | All 11 top-level dirs created |
| Dockerfile (Airflow + Java + PySpark) | ✅ Done | OpenJDK-17 + PySpark 3.5.1 |
| docker-compose.yml | ✅ Done | Postgres + Airflow + Streamlit |
| `.env.example` | ✅ Done | All config externalised |
| `.gitignore` | ✅ Done | data/ directories excluded |
| `pyproject.toml` (ruff + pytest) | ✅ Done | |
| `requirements.txt` | ✅ Done | All free packages |
| Airflow DAG `taxi_weather_pipeline` | ✅ Done | Monthly, catchup=True, 5 tasks |
| PySpark session factory (`session.py`) | ✅ Done | YAML config + lru_cache |
| Spark config YAML (`pipeline.yaml`) | ✅ Done | All thresholds configurable |
| `taxi_transforms.py` | ✅ Done | 6 composable functions |
| `weather_transforms.py` | ✅ Done | JSON parser + null forward-fill |
| `join_transforms.py` | ✅ Done | Left join + 8 derived columns |
| `bronze_to_silver.py` (CLI entry) | ✅ Done | argparse, idempotent overwrite |
| `ge_runner.py` (Great Expectations) | ✅ Done | 11 expectation checks |
| `gold_loader.py` (DuckDB) | ✅ Done | 3 gold tables, CREATE OR REPLACE |
| Streamlit dashboard (`app.py`) | ✅ Done | 3 tabs + Plotly charts |
| `tests/conftest.py` | ✅ Done | Session-scoped Spark + fixtures |
| `tests/test_taxi_transforms.py` | ✅ Done | 14 unit tests |
| `tests/test_join_transforms.py` | ✅ Done | 7 unit tests |
| `tests/test_gold_loader.py` | ✅ Done | 3 DuckDB SQL tests |
| GitHub Actions CI (`ci.yml`) | ✅ Done | ruff + pytest on push/PR |
| `README.md` | ✅ Done | Mermaid diagram + setup steps |
| `REPORT.md` | ✅ Done | This document |

| `tests/test_weather_transforms.py` | ✅ Done | 13 unit tests (load_weather_json + clean_weather) |
| `zone_lookup.py` (taxi zone enrichment) | ✅ Done | Broadcast join, PU/DO borough + zone name columns |
| Slack failure alerting | ✅ Done | `slack_failure_callback` via SLACK_WEBHOOK_URL env var |
| Streamlit Data Quality tab | ✅ Done | 4th tab shows GE pass/fail per check |
| `Makefile` | ✅ Done | 20 targets: up/down/test/lint/backfill/trigger/duckdb |
| `data/reference/` directory | ✅ Done | Placeholder + `make download-zones` target |

### 🔲 Not Yet Started (Next Milestones)

- [ ] Process real data from NYC TLC (requires Docker environment)
- [ ] Populate Results section in README with actual numbers
- [ ] Add Great Expectations HTML report static file server
- [ ] Upgrade to CeleryExecutor + Redis
- [ ] Delta Lake / Iceberg table format
- [ ] MLflow experiment tracking (fare prediction model)

---

## 2. Decisions

### D-001: LocalExecutor over CeleryExecutor
**Decision:** Use `LocalExecutor` with a single-node setup.  
**Rationale:** The project targets free/local tooling. LocalExecutor is sufficient for sequential monthly jobs and avoids the complexity of Redis + Celery workers. Can be upgraded later by changing `AIRFLOW__CORE__EXECUTOR`.

### D-002: PySpark via BashOperator (not SparkSubmitOperator)
**Decision:** `bronze_to_silver` task uses `BashOperator` calling `python bronze_to_silver.py`.  
**Rationale:** Running Spark in the same container as Airflow is simpler for local mode. `SparkSubmitOperator` requires a Spark standalone cluster connection, which adds infrastructure overhead for no benefit in `local[*]` mode.

### D-003: DuckDB as the gold layer
**Decision:** Use DuckDB instead of a second Parquet directory for the gold layer.  
**Rationale:** DuckDB provides SQL semantics, fast analytical queries, and zero-infrastructure OLAP. It reads Parquet natively, so there is no ETL overhead. The dashboard queries DuckDB directly via the Python client.

### D-004: Open-Meteo for weather data (no API key)
**Decision:** Use `archive-api.open-meteo.com` for historical hourly weather.  
**Rationale:** Completely free, no registration required, provides NYC coordinates, and supports date-range queries that align perfectly with the monthly pipeline schedule.

### D-005: Partition scheme `year=YYYY/month=MM/`
**Decision:** Hive-style partitioning for both bronze and silver layers.  
**Rationale:** Enables partition pruning in Spark and natural alignment with the monthly DAG schedule. Each run writes exactly one partition and overwrites it on retry, guaranteeing idempotency.

### D-006: `lru_cache` on SparkSession and config
**Decision:** Use `functools.lru_cache` on `get_spark()` and `get_config()`.  
**Rationale:** Prevents accidental creation of multiple SparkSessions within a single Python process (e.g., during tests). Thread-safe for the single-threaded test runner.

### D-007: Left join (taxi ← weather)
**Decision:** Use a left join so all taxi trips are preserved even when weather data is missing.  
**Rationale:** The Great Expectations suite allows up to 10% null `temperature_2m` values, preventing false pipeline failures caused by marginal API gaps. Downstream gold SQL uses `COALESCE(precipitation, 0)` to handle nulls gracefully.

---

## 3. Architecture Changes

| Change | Date | Reason |
|--------|------|--------|
| Added Streamlit as a fifth Docker service | 2026-10-15 | Bundling the dashboard in docker-compose avoids a separate deployment step |
| Moved Spark config from Python constants to `pipeline.yaml` | 2026-10-15 | Makes thresholds configurable without code changes; supports env-var overrides |
| Split transform logic into three modules (`taxi_`, `weather_`, `join_`) | 2026-10-15 | Enables isolated unit testing of each concern without triggering full Spark jobs |

---

## 4. Issues

### Open

| ID | Severity | Description | Workaround |
|----|----------|-------------|------------|
| I-001 | Medium | PySpark 3.5.1 + Python 3.11 may emit `FutureWarning` about deprecated Pandas UDF behaviour | Add `PYTHONWARNINGS=ignore` to env |
| I-002 | Low | DuckDB `strftime` function signature differs between versions 0.9.x and 0.10.x | Pinned to `duckdb==0.10.3` in requirements.txt |
| I-003 | Low | Open-Meteo archive API rate-limits aggressive backfills (>6 months simultaneously) | Set `max_active_runs=3` in the DAG |
| I-007 | **High** | **Docker Desktop crash — stale `dockerInference` socket** (2026-12-10): engine unreachable (`open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file`), 13 commands failed across the session. **Root cause:** after a previous Docker Desktop kill/restart, the Model Runner (`dockerInference`) socket file was left stale, blocking the Linux engine from starting. **Fix:** `wsl --shutdown`, delete the stale socket file under `%LOCALAPPDATA%\Docker\run\dockerInference` (and related run-dir sockets), then disable **Docker Model Runner** in Docker Desktop settings (not needed for this project). See README → Troubleshooting. | Resolved 2026-12-10 |
| I-008 | **High** | **`load_gold` DuckDB lock failures** (Jan/Feb/Apr 2024 runs failed; May–Sep orphaned "running"): `IO Error: Could not set lock on file "/opt/airflow/warehouse/nyc_lakehouse.duckdb"`. **Root cause:** `catchup=True` + `max_active_runs=3` ran several months concurrently; all `load_gold` tasks contend for DuckDB's single-writer lock. **Fix:** `catchup=False`, `max_active_runs=1` in the DAG; DAG paused while cleaning up orphaned runs. Manual backfill unaffected. | Resolved 2026-12-10 |

### Resolved

| ID | Resolution |
|----|-----------|
| — | No resolved issues yet (initial scaffold) |

---

## 5. Next Steps

### Short-term (Sprint 2 — now in progress)
1. **Run first pipeline end-to-end** on a single month (e.g., `2024-01-01`) — use `make trigger-month YEAR=2024 MONTH=1`.
2. **Populate Results section** in `README.md` with real trip counts, revenue figures, and weather correlations.
3. **Configure Slack alerting** — set `SLACK_WEBHOOK_URL` in `.env` and verify failure notifications are delivered.

### Medium-term (Sprint 3)
4. **Great Expectations HTML report** — render static HTML validation report and serve from Streamlit or nginx.
5. **CI zone-lookup test** — add `test_zone_lookup.py` using a synthetic CSV fixture (no network I/O).
6. **pytest-xdist** — enable parallel test execution with `-n auto` for faster CI.

### Long-term (Backlog)
7. **Upgrade to CeleryExecutor** + Redis for true parallel task execution across multiple months.
8. **Delta Lake / Iceberg** — replace plain Parquet with a table format for ACID transactions and time-travel.
9. **MLflow experiment tracking** — add a regression model predicting fare amount from weather + zone features.
10. **Infrastructure as Code** — `Makefile` added ✅; `tasks.ps1` added ✅ for Windows parity.

---

## 6. Session Log

### Session 2026-10-23 — Windows PowerShell Task Runner

#### Progress
- Created `tasks.ps1` — a pure-PowerShell task runner that replicates all 25 Makefile targets
- Verified `download-zones` runs cleanly on Windows PowerShell 5.1 (downloaded 12 KB `taxi_zone_lookup.csv`)
- Verified `tasks.ps1` (no args) prints the full help list correctly
- Updated `README.md`: added **Windows (PowerShell)** section with all `tasks.ps1` commands and renamed the existing block to **Linux / macOS**
- Updated project structure listing in README to include `tasks.ps1`
- Appended this session entry to `REPORT.md`

#### Decisions
- **D-008: `tasks.ps1` over `Taskfile.yml`** — Chose a plain PowerShell script (no extra installs) over Taskfile.yml or `just` runner. Works out-of-the-box on Windows PowerShell 5.1 and PS 7 with zero dependencies beyond Docker Desktop.
- All Unicode emoji stripped from the script; plain ASCII `[OK]`, `[!!]`, `[ERR]`, `>>` prefixes used instead — avoids encoding issues in legacy PS 5.1 consoles.

#### Issues
- Initial `tasks.ps1` had garbled Unicode emoji characters causing PowerShell parse errors (`UnexpectedToken`). Fixed by replacing all emoji with plain-ASCII equivalents.
- Docker Desktop was not running during first-run test (`docker info` exited 1); `tasks.ps1 up` correctly detects this and prints a user-friendly message.

#### Next Steps
1. Start Docker Desktop and run `.\\tasks.ps1 up` to bring up the full stack.
2. Run `.\\tasks.ps1 trigger-month -Year 2024 -Month 1` to execute the first pipeline end-to-end.
3. Populate the **Results** section in `README.md` with real trip counts and weather-correlation metrics.

---

### Session 2026-12-10 — Project Rename to nyc-urban-mobility-lakehouse

#### Progress
- Renamed project from "nyc-taxi-weather-lakehouse" to "nyc-urban-mobility-lakehouse" across all files
- Updated `docker-compose.yml` with explicit `name: nyc-urban-mobility-lakehouse` for predictable container/volume names
- Updated DAG ID from `taxi_weather_pipeline` to `nyc_urban_mobility_pipeline` with new tags
- Updated dashboard title to "NYC Urban Mobility Lakehouse"
- Updated `README.md` with new repo URL, clone commands, project structure, and DAG references
- Updated `tasks.ps1`, `Makefile`, `CLAUDE.md`, `.github/workflows/ci.yml`
- Created `CLAUDE.md` with operating rules and project commands
- Grep confirms no old-name references remain in codebase (except internal function `join_taxi_weather` which is intentional)

#### Decisions
- **D-009: Professional, searchable name** — "urban-mobility" is more descriptive and discoverable than "taxi-weather" for recruiters and peers. The repo name, DAG ID, and container names now all align.
- Kept `join_taxi_weather` function name as-is since it's an internal implementation detail (not user-visible) and accurately describes the join operation.

#### Issues
- None introduced by the rename. All references updated consistently.

#### Next Steps
1. Continue with Phase 1 Audit: run `.\tasks.ps1 doctor`, `docker compose ps`, and `airflow dags list-import-errors`.
2. Produce `docs/AUDIT.md` with findings.

---

### Session 2026-12-10 — End-to-End Run & Validation (Phases 1–3)

#### Progress
- **Phase 1 Audit complete** → `docs/AUDIT.md`: all 4 services healthy, no DAG import errors; bronze (2024 taxi, 2024–2026 weather), silver (2024-01…2026-08 partitions), gold DuckDB all populated.
- **Root-caused repeated `load_gold` failures:** DuckDB single-writer lock contention from `catchup=True` + `max_active_runs=3`. Logs for 2024-01 show `bronze_to_silver` ✅ (2,711,988 rows, 14 unmatched weather) and `quality_checks` ✅ (11/11 GE PASS), then `load_gold` ❌ `Could not set lock on file`.
- **Fix applied:** DAG `catchup=False`, `max_active_runs=1`. DAG paused; orphaned May–Sep "running" runs identified for cleanup.
- **Failed-command report (13):** path/quoting in Git Bash (×4), OneDrive online-only placeholders + cloud provider down (×6), port 8080 already allocated (×2), Docker engine killed (×1). Fixes: `/c/` paths, `docker compose down` before up, restart Docker Desktop, wait for `docker info` Server. Full table in session transcript.
- **Docker Desktop crash (I-007):** stale `dockerInference` socket — recovery documented (README Troubleshooting).

#### Decisions
- **D-010: Serialize the DAG, not the data.** Fixed concurrency at the DAG level (1 active run) rather than adding DuckDB retry/locking complexity — monthly batch doesn't need parallelism, and manual backfill still works.

#### Architecture Changes
- DAG: `catchup=False`, `max_active_runs=1` (was True/3).

#### Issues
- I-007 Docker Desktop stale-socket crash — resolved (see Issues table).
- I-008 DuckDB lock contention — resolved by D-010.
- Silver covers 2025–2026 weather months but taxi bronze stops at 2024-12 — verify partition row counts before claiming coverage.

#### Next Steps
1. Clear orphaned runs; unpause; clean re-run of 2024-01 to green; capture row counts (bronze/silver/gold + samples).
2. Idempotency proof: re-trigger 2024-01, identical counts.
3. `pytest` + `ruff` in container; fix failures.
4. Phase 4 upgrades (rejects quarantine, pipeline metrics, dashboard freshness, CI, docs) → Phase 5 GitHub ship → Phase 6 LinkedIn kit.

---

*This report is updated at the end of each sprint. All sections are living documents.*
