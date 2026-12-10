# ==============================================================================
# Makefile — NYC Urban Mobility Lakehouse
# ==============================================================================
# Standard commands for local development. Run `make help` to see all targets.
#
# Prerequisites: Docker Compose v2, Python 3.11+, make
# ==============================================================================

.PHONY: help up down restart build logs ps \
        test lint format check \
        backfill trigger-month \
        duckdb shell-airflow shell-dashboard \
        clean clean-data clean-all

# ── Default target ─────────────────────────────────────────────────────────────
.DEFAULT_GOAL := help

# ── Variables ──────────────────────────────────────────────────────────────────
COMPOSE   := docker compose
AIRFLOW   := $(COMPOSE) exec airflow-webserver
SCHEDULER := $(COMPOSE) exec airflow-scheduler

# Backfill defaults (override on CLI: make backfill START=2024-01-01 END=2024-04-01)
START     ?= 2024-01-01
END       ?= 2024-02-01
YEAR      ?= 2024
MONTH     ?= 1

# ── Help ───────────────────────────────────────────────────────────────────────
help: ## Show this help message
	@echo ""
	@echo "NYC Urban Mobility Lakehouse — available make targets:"
	@echo ""
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)
	@echo ""

# ── Docker Compose lifecycle ───────────────────────────────────────────────────
up: ## Start all services (build if needed)
	$(COMPOSE) up --build -d
	@echo ""
	@echo "  Airflow UI  → http://localhost:8080  (admin / admin)"
	@echo "  Dashboard   → http://localhost:8501"
	@echo ""

down: ## Stop all services (keep volumes)
	$(COMPOSE) down

restart: ## Restart all services without rebuilding
	$(COMPOSE) restart

build: ## Rebuild Docker images without starting
	$(COMPOSE) build

logs: ## Tail scheduler logs (Ctrl-C to exit)
	$(COMPOSE) logs -f airflow-scheduler

ps: ## Show running containers and their health
	$(COMPOSE) ps

# ── Testing & linting ──────────────────────────────────────────────────────────
test: ## Run the full pytest suite (inside the webserver container)
	$(AIRFLOW) pytest tests/ --tb=short -v \
		--cov=spark_jobs --cov=quality --cov=warehouse \
		--cov-report=term-missing

test-local: ## Run tests locally (requires venv active + env vars set)
	pytest tests/ --tb=short -v \
		--cov=spark_jobs --cov=quality --cov=warehouse \
		--cov-report=term-missing

lint: ## Run ruff linter + format check
	$(AIRFLOW) ruff check . --output-format=concise
	$(AIRFLOW) ruff format --check .

lint-local: ## Run ruff locally (requires ruff installed in venv)
	ruff check . --output-format=concise
	ruff format --check .

format: ## Auto-format code with ruff
	ruff format .
	ruff check . --fix

check: lint test ## Run lint + tests (CI equivalent)

# ── Pipeline operations ────────────────────────────────────────────────────────
trigger-month: ## Trigger one month manually (YEAR=2024 MONTH=1)
	$(SCHEDULER) airflow dags trigger nyc_urban_mobility_pipeline \
		--conf '{}' \
		--exec-date $(YEAR)-$(shell printf '%02d' $(MONTH))-01T00:00:00

backfill: ## Backfill a date range (START=2024-01-01 END=2024-04-01)
	$(SCHEDULER) airflow dags backfill nyc_urban_mobility_pipeline \
		--start-date $(START) \
		--end-date $(END)

unpause: ## Enable (unpause) the DAG
	$(SCHEDULER) airflow dags unpause nyc_urban_mobility_pipeline

pause: ## Disable (pause) the DAG
	$(SCHEDULER) airflow dags pause nyc_urban_mobility_pipeline

dag-state: ## Show recent DAG run states
	$(SCHEDULER) airflow dags list-runs -d nyc_urban_mobility_pipeline --state all

# ── Utility shells ─────────────────────────────────────────────────────────────
duckdb: ## Open the DuckDB REPL against the gold database
	$(AIRFLOW) python -c \
		"import duckdb, os; \
		 con = duckdb.connect(os.environ.get('DUCKDB_PATH', '/opt/airflow/warehouse/nyc_lakehouse.duckdb')); \
		 con.sql('SHOW TABLES').show()"

shell-airflow: ## Open a bash shell in the airflow-webserver container
	$(COMPOSE) exec airflow-webserver bash

shell-dashboard: ## Open a bash shell in the dashboard container
	$(COMPOSE) exec dashboard bash

# ── Zone reference data ────────────────────────────────────────────────────────
download-zones: ## Download the NYC TLC taxi-zone lookup CSV
	@mkdir -p data/reference
	curl -fsSL "https://d37ci6vzurychx.cloudfront.net/misc/taxi+_zone_lookup.csv" \
		-o data/reference/taxi_zone_lookup.csv
	@echo "Saved to data/reference/taxi_zone_lookup.csv"

# ── Cleanup ────────────────────────────────────────────────────────────────────
clean: ## Stop containers and remove images/volumes
	$(COMPOSE) down -v --rmi local

clean-data: ## Remove all bronze/silver data (CAUTION: irreversible)
	@read -p "Delete all data/bronze and data/silver? [y/N] " ans && [ "$$ans" = "y" ]
	rm -rf data/bronze data/silver
	@echo "Bronze and silver data removed."

clean-all: clean clean-data ## Full reset: containers + all data
