# 🚕 NYC Urban Mobility Lakehouse

> A production-grade, end-to-end data engineering lakehouse that analyses
> how New York City weather conditions affect yellow-taxi demand, fares, and
> tipping behaviour — powered entirely by **free, open-source tools**.

[![CI – Lint & Test](https://github.com/kadarishiva918/nyc-urban-mobility-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/kadarishiva918/nyc-urban-mobility-lakehouse/actions)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/downloads/release/python-311/)
[![Docker](https://img.shields.io/badge/docker-ready-blue.svg)](https://www.docker.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## 🏗️ Architecture

```mermaid
flowchart TD
    subgraph Sources["📡 Data Sources (Free APIs)"]
        TLC["NYC TLC Open Data\n(yellow_tripdata Parquet)"]
        OM["Open-Meteo Archive API\n(hourly weather, no key)"]
    end

    subgraph Orchestration["⚙️ Orchestration — Apache Airflow"]
        direction TB
        T1["ingest_taxi\n(PythonOperator)"]
        T2["ingest_weather\n(PythonOperator)"]
        T3["bronze_to_silver\n(BashOperator → PySpark)"]
        T4["quality_checks\n(PythonOperator → GE)"]
        T5["load_gold\n(PythonOperator → DuckDB)"]
        T1 & T2 --> T3 --> T4 --> T5
    end

    subgraph Bronze["🟤 Bronze Layer\n(data/bronze/)"]
        B1["taxi/year=YYYY/month=MM/\n*.parquet"]
        B2["weather/year=YYYY/month=MM/\nweather_YYYY-MM.json"]
    end

    subgraph Silver["⚪ Silver Layer\n(data/silver/)"]
        S1["trips/year=YYYY/month=MM/\n*.parquet\n(cleaned + joined)"]
    end

    subgraph Gold["🟡 Gold Layer\n(DuckDB)"]
        G1["demand_by_zone_hour"]
        G2["weather_impact"]
        G3["daily_revenue"]
    end

    subgraph Infra["🐳 Docker Compose"]
        AF["Airflow Webserver :8080"]
        SC["Airflow Scheduler"]
        PG["Postgres :5432\n(metadata DB)"]
        DS["Streamlit :8501"]
    end

    subgraph QA["✅ Data Quality"]
        GE["Great Expectations\n(11 expectation checks)"]
    end

    TLC --> T1 --> B1
    OM  --> T2 --> B2
    B1 & B2 --> T3 --> S1
    S1 --> T4 --> GE
    S1 --> T5 --> G1 & G2 & G3
    G1 & G2 & G3 --> DS
```

### Data Flow Summary

| Layer | Format | Location | Tool |
|-------|--------|----------|------|
| **Bronze** | Parquet + JSON | `data/bronze/` | Python `requests` |
| **Silver** | Parquet (partitioned) | `data/silver/` | PySpark local[*] |
| **Gold** | DuckDB tables | `warehouse/nyc_lakehouse.duckdb` | DuckDB SQL |
| **Dashboard** | Interactive | `http://localhost:8501` | Streamlit + Plotly |

---

## 🛠️ Tech Stack (100% Free)

| Tool | Version | Role |
|------|---------|------|
| Apache Airflow | 2.9.3 | Orchestration |
| Apache PySpark | 3.5.1 | Bronze → Silver transforms |
| DuckDB | 0.10.3 | Gold layer analytics |
| Great Expectations | 0.18.19 | Data quality checks |
| Streamlit | 1.35.0 | Analytics dashboard |
| PostgreSQL | 16 | Airflow metadata DB |
| Docker Compose | v2 | Container orchestration |
| pytest | 8.2.2 | Unit testing |
| ruff | 0.4.7 | Linting |
| GitHub Actions | — | CI/CD |

---

## 🚀 Quick Start

### Prerequisites

- Docker Desktop ≥ 4.x with at least **6 GB RAM** allocated
- Docker Compose v2 (`docker compose` command)
- Git

### 1. Clone & Configure

```bash
git clone https://github.com/kadarishiva918/nyc-urban-mobility-lakehouse.git
cd nyc-urban-mobility-lakehouse

# Copy and edit the environment file
cp .env.example .env
```

Generate a Fernet key and update `.env`:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Paste the output as `AIRFLOW__CORE__FERNET_KEY` in `.env`.

### 2. Start the Stack

```bash
docker compose up --build -d
```

Services spin up in this order (handled automatically):

1. **Postgres** – metadata database
2. **airflow-init** – runs `airflow db migrate` and creates the `admin` user
3. **airflow-webserver** – available at http://localhost:8080
4. **airflow-scheduler** – begins scheduling DAGs
5. **dashboard** – Streamlit at http://localhost:8501

> **Default credentials** — Airflow UI: `admin` / `admin`

### 3. Verify Services

```bash
# Check all containers are healthy
docker compose ps

# Tail scheduler logs
docker compose logs -f airflow-scheduler
```

### 4. Trigger the Pipeline

#### Option A – Airflow UI

1. Open http://localhost:8080
2. Find `nyc_urban_mobility_pipeline`
3. Enable the DAG toggle
4. Click **Trigger DAG** → set the logical date you want to process

#### Option B – CLI

```bash
# Trigger a specific month (e.g., January 2024)
docker compose exec airflow-scheduler \
  airflow dags trigger nyc_urban_mobility_pipeline \
  --conf '{}' \
  --exec-date 2024-01-01T00:00:00

# Backfill multiple months
docker compose exec airflow-scheduler \
  airflow dags backfill nyc_urban_mobility_pipeline \
  --start-date 2024-01-01 \
  --end-date 2024-03-01
```

### 5. View the Dashboard

Open http://localhost:8501 after at least one pipeline run completes.

---

## 🧪 Running Tests Locally

```bash
# Create a virtual environment
python -m venv .venv
source .venv/bin/activate        # Linux/macOS
.venv\Scripts\activate           # Windows

# Install dependencies
pip install -r requirements.txt

# Set minimal env vars for tests
export DATA_BRONZE_PATH=/tmp/bronze
export DATA_SILVER_PATH=/tmp/silver
export DATA_GOLD_PATH=/tmp/gold
export NYC_TLC_BASE_URL=https://d37ci6vzurychx.cloudfront.net/trip-data
export NYC_TLC_DATASET=yellow_tripdata
export OPEN_METEO_BASE_URL=https://archive-api.open-meteo.com/v1/archive
export OPEN_METEO_LATITUDE=40.7128
export OPEN_METEO_LONGITUDE=-74.0060
export DUCKDB_PATH=/tmp/test.duckdb
export SPARK_MASTER=local[2]
export SPARK_DRIVER_MEMORY=1g
export SPARK_EXECUTOR_MEMORY=1g

# Run tests
pytest
```

---

## 📁 Project Structure

```
nyc-urban-mobility-lakehouse/
├── .github/
│   └── workflows/
│       └── ci.yml                  # Lint + test CI
├── dags/
│   └── nyc_urban_mobility_pipeline.py    # Main Airflow DAG (+ Slack alerting)
├── spark_jobs/
│   ├── __init__.py
│   ├── session.py                  # SparkSession factory
│   ├── bronze_to_silver.py         # CLI entry point (+ zone enrichment)
│   ├── config/
│   │   └── pipeline.yaml           # All Spark + pipeline config
│   └── transforms/
│       ├── __init__.py
│       ├── taxi_transforms.py      # Taxi cleaning functions
│       ├── weather_transforms.py   # Weather parsing functions
│       ├── join_transforms.py      # Join + derived columns
│       └── zone_lookup.py          # PULocationID → zone/borough names
├── warehouse/
│   ├── __init__.py
│   └── gold_loader.py              # DuckDB gold materialiser
├── quality/
│   ├── __init__.py
│   └── ge_runner.py                # Great Expectations runner
├── dashboard/
│   └── app.py                      # Streamlit dashboard (4 tabs)
├── tests/
│   ├── __init__.py
│   ├── conftest.py                 # SparkSession + sample DataFrames
│   ├── test_taxi_transforms.py     # 14 unit tests
│   ├── test_join_transforms.py     # 7 unit tests
│   ├── test_gold_loader.py         # 3 DuckDB SQL tests
│   └── test_weather_transforms.py  # 13 unit tests (NEW)
├── data/
│   ├── bronze/                     # Raw ingested data (.gitignored)
│   ├── silver/                     # Cleaned Parquet (.gitignored)
│   ├── gold/                       # (reserved, gold is in DuckDB)
│   └── reference/                  # Static lookup files
│       └── taxi_zone_lookup.csv    # NYC TLC zone → name (run download-zones)
├── docs/                           # Additional documentation
├── Makefile                        # Standard developer commands (Linux/CI)
├── tasks.ps1                       # PowerShell task runner (Windows, no make)
├── Dockerfile                      # Airflow + Java + PySpark image
├── docker-compose.yml              # Full stack definition
├── requirements.txt                # Python dependencies
├── pyproject.toml                  # ruff + pytest config
├── .env.example                    # Environment variable template
├── .gitignore
├── README.md
└── REPORT.md
```

---

## 🔄 Idempotency & Backfill

Every task is designed to be safely re-run:

| Task | Idempotency mechanism |
|------|-----------------------|
| `ingest_taxi` | Overwrites `bronze/taxi/year=Y/month=M/` |
| `ingest_weather` | Overwrites `bronze/weather/year=Y/month=M/` |
| `bronze_to_silver` | Spark `mode("overwrite")` on partition |
| `quality_checks` | Read-only; no side effects |
| `load_gold` | `CREATE OR REPLACE TABLE` in DuckDB |

---

## 📊 Results

> *(Populate this section after running your first pipeline)*

### Sample Findings (placeholder)

| Metric | Value |
|--------|-------|
| Months processed | — |
| Total trips analysed | — |
| Data quality pass rate | — |
| Top pickup zone | — |
| Revenue uplift on rainy days | — |

---

## 🔧 Useful Commands

### Windows (PowerShell) — `tasks.ps1`

> No `make` required. `tasks.ps1` replicates every Makefile target.
> If you see an execution-policy error, run once: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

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

> Requires `make` (pre-installed on macOS and most Linux distros).
> All commands below assume the stack is running (`make up`).

```bash
# ── Stack lifecycle ────────────────────────────────────────────────────────────
make up                          # Build and start all services
make down                        # Stop (keep volumes)
make logs                        # Tail scheduler logs

# ── Pipeline operations ────────────────────────────────────────────────────────
make trigger-month YEAR=2024 MONTH=1  # Trigger Jan 2024
make backfill START=2024-01-01 END=2024-04-01
make unpause                     # Enable the DAG
make dag-state                   # Show recent run states

# ── Testing & linting ──────────────────────────────────────────────────────────
make test                        # pytest inside container
make lint                        # ruff check + format check
make format                      # auto-fix formatting locally

# ── Reference data ─────────────────────────────────────────────────────────────
make download-zones              # Download taxi zone lookup CSV

# ── Utility ────────────────────────────────────────────────────────────────────
make duckdb                      # Open DuckDB REPL (SHOW TABLES)
make shell-airflow               # bash in airflow-webserver container

# ── Cleanup ────────────────────────────────────────────────────────────────────
make clean                       # Stop + remove containers and images
make clean-data                  # Delete bronze + silver data (prompts first)
```

---

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feat/your-feature`
3. Run lint + tests: `ruff check . && pytest`
4. Open a pull request

---

## 📄 License

MIT — see [LICENSE](LICENSE) for details.
