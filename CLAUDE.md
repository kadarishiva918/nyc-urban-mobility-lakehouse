# CLAUDE.md — Project Rules for nyc-urban-mobility-lakehouse

> **Read this file at the start of every session.** It contains the operating rules, project commands, and context for this repository.

---

## 📋 Operating Rules

### Tooling & Environment
- **Free-tier tools only.** No paid SaaS, no proprietary formats.
- **Windows + Docker Desktop + PowerShell.** Use `.\tasks.ps1` (no `make` on Windows).
- **Never hardcode secrets.** Use `.env` (gitignored). `.env.example` has placeholders only.
- **Never commit:** `.env`, `data/`, `*.duckdb`, `logs/`, `__pycache__/`.
- **Ask before anything destructive:** docker volume removal, force push, deleting files.

### After EVERY Phase
Append an entry to `REPORT.md` with:
- Progress
- Decisions
- Architecture Changes
- Issues (with root cause)
- Next Steps

---

## 🛠️ Project Commands

### Windows (PowerShell) — `.\tasks.ps1`
```powershell
# ── First-run setup ────────────────────────────────────────────────────────────
.\tasks.ps1 download-zones               # Download taxi zone lookup CSV
.\tasks.ps1 up                           # Build images and start all services

# ── Stack lifecycle ────────────────────────────────────────────────────────────
.\tasks.ps1 down                         # Stop (keep volumes)
.\tasks.ps1 restart                      # Restart without rebuilding
.\tasks.ps1 logs                         # Tail scheduler logs (Ctrl-C to stop)
.\tasks.ps1 ps                           # Show container health

# ── Pipeline operations ────────────────────────────────────────────────────────
.\tasks.ps1 trigger-month -Year 2024 -Month 1   # Trigger Jan 2024
.\tasks.ps1 backfill -Start 2024-01-01 -End 2024-04-01
.\tasks.ps1 unpause                      # Enable the DAG
.\tasks.ps1 dag-state                    # Show recent run states

# ── Testing & linting ──────────────────────────────────────────────────────────
.\tasks.ps1 test                         # pytest inside container
.\tasks.ps1 lint                         # ruff check + format check
.\tasks.ps1 format                       # auto-fix formatting locally

# ── Utility ────────────────────────────────────────────────────────────────────
.\tasks.ps1 duckdb                       # Open DuckDB REPL (SHOW TABLES)
.\tasks.ps1 shell-airflow                # bash in airflow-webserver container

# ── Cleanup ────────────────────────────────────────────────────────────────────
.\tasks.ps1 clean                        # Stop + remove containers and images
.\tasks.ps1 clean-data                   # Delete bronze + silver data (prompts)
```

### Linux / macOS — `make`
```bash
make up                          # Build and start all services
make down                        # Stop (keep volumes)
make logs                        # Tail scheduler logs
make trigger-month YEAR=2024 MONTH=1
make backfill START=2024-01-01 END=2024-04-01
make unpause
make dag-state
make test                        # pytest inside container
make lint                        # ruff check + format check
make format                      # auto-fix formatting locally
make download-zones              # Download taxi zone lookup CSV
make duckdb                      # Open DuckDB REPL (SHOW TABLES)
make shell-airflow               # bash in airflow-webserver container
make clean                       # Stop + remove containers and images
make clean-data                  # Delete bronze + silver data (prompts first)
```

### Docker Compose (Direct)
```bash
docker compose up --build -d
docker compose ps
docker compose logs -f airflow-scheduler
docker compose exec airflow-scheduler airflow dags trigger nyc_urban_mobility_pipeline --exec-date 2024-01-01T00:00:00
docker compose exec airflow-webserver pytest tests/
docker compose exec airflow-webserver ruff check .
```

---

## 🏗️ Architecture Overview

| Layer | Format | Location | Tool |
|-------|--------|----------|------|
| **Bronze** | Parquet + JSON | `data/bronze/` | Python `requests` |
| **Silver** | Parquet (partitioned) | `data/silver/` | PySpark local[*] |
| **Gold** | DuckDB tables | `warehouse/nyc_lakehouse.duckdb` | DuckDB SQL |
| **Dashboard** | Interactive | `http://localhost:8501` | Streamlit + Plotly |

### Pipeline Flow
```
ingest_taxi → ingest_weather → bronze_to_silver → quality_checks → load_gold
    (TLC)       (Open-Meteo)      (PySpark)           (GE)           (DuckDB)
```

### DAG
- **ID:** `nyc_urban_mobility_pipeline`
- **Schedule:** `@monthly`
- **Catchup:** `True`
- **Max active runs:** 3

---

## ⚠️ Known Risks & Mitigations

| Risk | Mitigation |
|------|------------|
| OneDrive path + Docker bind mounts | Do NOT rename/move folder while Docker is running. Stop stack first. |
| Memory limits (6 GB Docker Desktop) | Use `SPARK_DRIVER_MEMORY=2g`, `SPARK_EXECUTOR_MEMORY=2g`. Reduce if OOM. |
| Idempotency | All tasks overwrite partitions; re-run safe. |
| Missing tests | Add tests for weather_transforms, zone_lookup, gold_loader edge cases. |
| TLC data lag | 403/404 handled gracefully via `AirflowSkipException`. |

---

## 📂 Key Files

| File | Purpose |
|------|---------|
| `dags/nyc_urban_mobility_pipeline.py` | Main Airflow DAG |
| `spark_jobs/bronze_to_silver.py` | PySpark CLI entry point |
| `spark_jobs/transforms/` | Pure transform functions (unit-testable) |
| `warehouse/gold_loader.py` | DuckDB gold layer materialiser |
| `quality/ge_runner.py` | Great Expectations validation |
| `dashboard/app.py` | Streamlit dashboard |
| `spark_jobs/config/pipeline.yaml` | Central config (thresholds, Spark) |
| `requirements.txt` | Python dependencies |
| `.env.example` | Env template (never commit `.env`) |

---

## 🔄 Phase Execution Order

1. **Audit** — Read repo, run `.\tasks.ps1 doctor`, `docker compose ps`, `airflow dags list-import-errors`. Produce `docs/AUDIT.md`.
2. **Run end-to-end** — Unpause and trigger for 2024-01. Fix failures, clear & re-run failed tasks only.
3. **Validate** — DuckDB row counts, GE checks pass, idempotency (re-trigger same month), pytest + ruff.
4. **Resume-grade upgrades** — Incremental loads, data quality gate with rejects table, pipeline metrics + dashboard, CI, docs.
5. **Ship to GitHub** — `gh auth`, safety checks, LICENSE, README badges, `git init`, `gh repo create --push`.
6. **LinkedIn kit** — `docs/LINKEDIN.md` with post, resume bullets, interview walkthrough, screenshot list.

---

## 📌 Current Phase

**Phase 1: Audit** — starting now.

---

*Update this file when project conventions change.*