<#
.SYNOPSIS
    Developer task runner for NYC Urban Mobility Lakehouse.
    Windows PowerShell equivalent of the Makefile - no extra installs required.

.DESCRIPTION
    Replicates every Makefile target as a PowerShell function, dispatched via
    the first positional argument.  Works on Windows PowerShell 5.1 and
    PowerShell 7 with no extra tools beyond Docker Desktop.

.EXAMPLE
    .\tasks.ps1                                # Show help
    .\tasks.ps1 up                             # Start all Docker services
    .\tasks.ps1 down                           # Stop services
    .\tasks.ps1 restart                        # Restart without rebuilding
    .\tasks.ps1 build                          # Rebuild images
    .\tasks.ps1 init                           # Init Airflow DB (first run)
    .\tasks.ps1 logs                           # Tail scheduler logs
    .\tasks.ps1 ps                             # Show container health
    .\tasks.ps1 test                           # pytest inside container
    .\tasks.ps1 lint                           # ruff inside container
    .\tasks.ps1 format                         # auto-format locally
    .\tasks.ps1 check                          # lint + test
    .\tasks.ps1 trigger-month -Year 2024 -Month 1
    .\tasks.ps1 backfill -Start 2024-01-01 -End 2024-04-01
    .\tasks.ps1 unpause
    .\tasks.ps1 pause
    .\tasks.ps1 dag-state
    .\tasks.ps1 duckdb
    .\tasks.ps1 shell-airflow
    .\tasks.ps1 shell-dashboard
    .\tasks.ps1 download-zones
    .\tasks.ps1 clean
    .\tasks.ps1 clean-data
    .\tasks.ps1 clean-all

.NOTES
    If you see an execution-policy error, run once in PowerShell:
        Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
    Then re-run this script normally.
#>

[CmdletBinding(PositionalBinding = $false)]
param(
    [Parameter(Position = 0)]
    [string] $Target = "",

    # trigger-month parameters
    [int]    $Year  = 2024,
    [int]    $Month = 1,

    # backfill parameters
    [string] $Start = "2024-01-01",
    [string] $End   = "2024-02-01"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# ---------------------------------------------------------------------------
# Colour helpers  (plain ASCII, no emoji - safe on PS 5.1 and PS 7)
# ---------------------------------------------------------------------------
function Write-Header { param([string]$msg) Write-Host "" ; Write-Host "  >> $msg" -ForegroundColor Cyan }
function Write-Ok     { param([string]$msg) Write-Host "  [OK]  $msg" -ForegroundColor Green }
function Write-Warn   { param([string]$msg) Write-Host "  [!!]  $msg" -ForegroundColor Yellow }
function Write-Fail   { param([string]$msg) Write-Host "" ; Write-Host "  [ERR] $msg" -ForegroundColor Red ; Write-Host "" }

# ---------------------------------------------------------------------------
# Execute docker / docker-compose and stop on non-zero exit
# ---------------------------------------------------------------------------
function Invoke-Docker {
    param([string[]] $DockerArgs)
    & docker @DockerArgs
    if ($LASTEXITCODE -ne 0) {
        Write-Fail "docker $($DockerArgs -join ' ') -- exit code $LASTEXITCODE"
        exit $LASTEXITCODE
    }
}

function Invoke-Compose {
    param([string[]] $ComposeArgs)
    & docker compose @ComposeArgs
    if ($LASTEXITCODE -ne 0) {
        Write-Fail "docker compose $($ComposeArgs -join ' ') -- exit code $LASTEXITCODE"
        exit $LASTEXITCODE
    }
}

# ---------------------------------------------------------------------------
# Check that Docker Desktop is running before commands that need it
# ---------------------------------------------------------------------------
function Assert-DockerRunning {
    Write-Host "  Checking Docker Desktop ... " -NoNewline
    $output = & docker info 2>&1
    if ($LASTEXITCODE -ne 0) {
        Write-Host "NOT RUNNING" -ForegroundColor Red
        Write-Fail @"
Docker Desktop does not appear to be running.

  Steps to fix:
    1. Open Docker Desktop from the Start Menu.
    2. Wait until the whale icon in the system tray stops animating.
    3. Re-run this command.
"@
        exit 1
    }
    Write-Host "running." -ForegroundColor Green
}

# ---------------------------------------------------------------------------
# Project root = directory containing this script
# ---------------------------------------------------------------------------
$ProjectRoot = $PSScriptRoot
if (-not $ProjectRoot -or $ProjectRoot -eq "") {
    $ProjectRoot = (Get-Location).Path
}

# ===========================================================================
#  TARGET FUNCTIONS
# ===========================================================================

function Target-Help {
    Write-Host ""
    Write-Host "  NYC Urban Mobility Lakehouse -- tasks.ps1 targets" -ForegroundColor Cyan
    Write-Host "  (PowerShell equivalent of Makefile -- no 'make' required on Windows)" -ForegroundColor DarkGray
    Write-Host ""

    $rows = @(
        "  {0,-20}  {1}" -f "help",            "Show this help message",
        "  {0,-20}  {1}" -f "up",              "Build images and start all Docker services",
        "  {0,-20}  {1}" -f "down",            "Stop all services (keep volumes)",
        "  {0,-20}  {1}" -f "restart",         "Restart all services without rebuilding",
        "  {0,-20}  {1}" -f "build",           "Rebuild Docker images without starting",
        "  {0,-20}  {1}" -f "init",            "Init Airflow DB + admin user (first run only)",
        "  {0,-20}  {1}" -f "logs",            "Tail airflow-scheduler logs (Ctrl-C to stop)",
        "  {0,-20}  {1}" -f "ps",              "Show running containers and their health",
        "  {0,-20}  {1}" -f "test",            "Run pytest inside airflow-webserver container",
        "  {0,-20}  {1}" -f "test-local",      "Run pytest locally (requires venv active)",
        "  {0,-20}  {1}" -f "lint",            "Run ruff linter + format check inside container",
        "  {0,-20}  {1}" -f "lint-local",      "Run ruff locally (requires ruff in venv)",
        "  {0,-20}  {1}" -f "format",          "Auto-format code with ruff (local)",
        "  {0,-20}  {1}" -f "check",           "Run lint + test (CI equivalent)",
        "  {0,-20}  {1}" -f "trigger-month",   "Trigger one month  e.g. -Year 2024 -Month 1",
        "  {0,-20}  {1}" -f "backfill",        "Backfill range  e.g. -Start 2024-01-01 -End 2024-04-01",
        "  {0,-20}  {1}" -f "unpause",         "Unpause (enable) the DAG",
        "  {0,-20}  {1}" -f "pause",           "Pause (disable) the DAG",
        "  {0,-20}  {1}" -f "dag-state",       "Show recent DAG run states",
        "  {0,-20}  {1}" -f "duckdb",          "Open DuckDB REPL (SHOW TABLES)",
        "  {0,-20}  {1}" -f "shell-airflow",   "Open bash shell in airflow-webserver container",
        "  {0,-20}  {1}" -f "shell-dashboard", "Open bash shell in dashboard container",
        "  {0,-20}  {1}" -f "download-zones",  "Download NYC TLC taxi-zone lookup CSV",
        "  {0,-20}  {1}" -f "clean",           "Stop containers + remove images/volumes (prompts)",
        "  {0,-20}  {1}" -f "clean-data",      "Delete bronze + silver data (prompts)",
        "  {0,-20}  {1}" -f "clean-all",       "Full reset: containers + all data (prompts)"
    )

    $targets = @(
        @{ Name = "help";            Desc = "Show this help message" }
        @{ Name = "up";              Desc = "Build images and start all Docker services" }
        @{ Name = "down";            Desc = "Stop all services (keep volumes)" }
        @{ Name = "restart";         Desc = "Restart all services without rebuilding" }
        @{ Name = "build";           Desc = "Rebuild Docker images without starting" }
        @{ Name = "init";            Desc = "Init Airflow DB + admin user (first run only)" }
        @{ Name = "logs";            Desc = "Tail airflow-scheduler logs (Ctrl-C to stop)" }
        @{ Name = "ps";              Desc = "Show running containers and their health" }
        @{ Name = "test";            Desc = "Run pytest inside airflow-webserver container" }
        @{ Name = "test-local";      Desc = "Run pytest locally (requires venv active)" }
        @{ Name = "lint";            Desc = "Run ruff linter + format check inside container" }
        @{ Name = "lint-local";      Desc = "Run ruff locally (requires ruff in venv)" }
        @{ Name = "format";          Desc = "Auto-format code with ruff (local)" }
        @{ Name = "check";           Desc = "Run lint + test (CI equivalent)" }
        @{ Name = "trigger-month";   Desc = "Trigger one month  e.g. -Year 2024 -Month 1" }
        @{ Name = "backfill";        Desc = "Backfill range  e.g. -Start 2024-01-01 -End 2024-04-01" }
        @{ Name = "unpause";         Desc = "Unpause (enable) the DAG" }
        @{ Name = "pause";           Desc = "Pause (disable) the DAG" }
        @{ Name = "dag-state";       Desc = "Show recent DAG run states" }
        @{ Name = "duckdb";          Desc = "Open DuckDB REPL (SHOW TABLES)" }
        @{ Name = "shell-airflow";   Desc = "Open bash shell in airflow-webserver container" }
        @{ Name = "shell-dashboard"; Desc = "Open bash shell in dashboard container" }
        @{ Name = "download-zones";  Desc = "Download NYC TLC taxi-zone lookup CSV" }
        @{ Name = "clean";           Desc = "Stop containers + remove images/volumes (prompts)" }
        @{ Name = "clean-data";      Desc = "Delete bronze + silver data (prompts)" }
        @{ Name = "clean-all";       Desc = "Full reset: containers + all data (prompts)" }
    )

    foreach ($t in $targets) {
        $line = "  " + $t.Name.PadRight(20) + "  " + $t.Desc
        Write-Host $line
    }

    Write-Host ""
    Write-Host "  Examples:" -ForegroundColor Yellow
    Write-Host "    .\tasks.ps1 up"
    Write-Host "    .\tasks.ps1 trigger-month -Year 2024 -Month 1"
    Write-Host "    .\tasks.ps1 backfill -Start 2024-01-01 -End 2024-04-01"
    Write-Host ""
}

# ---- Stack lifecycle --------------------------------------------------------

function Target-Build {
    Assert-DockerRunning
    Write-Header "Rebuilding Docker images (no start)..."
    Invoke-Compose @("build")
    Write-Ok "Images rebuilt."
}

function Target-Init {
    Assert-DockerRunning
    Write-Header "Initialising Airflow (db migrate + admin user)..."
    Invoke-Compose @("run", "--rm", "airflow-init")
    Write-Ok "Airflow initialised.  Run '.\tasks.ps1 up' to start all services."
}

function Target-Up {
    Assert-DockerRunning
    Write-Header "Starting all services (builds images if needed)..."
    Invoke-Compose @("up", "--build", "-d")
    Write-Host ""
    Write-Ok "Stack is up."
    Write-Host ""
    Write-Host "    Airflow UI  ->  http://localhost:8080  (admin / admin)" -ForegroundColor Yellow
    Write-Host "    Dashboard   ->  http://localhost:8501" -ForegroundColor Yellow
    Write-Host ""
}

function Target-Down {
    Write-Header "Stopping all services (volumes preserved)..."
    Invoke-Compose @("down")
    Write-Ok "Stack stopped."
}

function Target-Restart {
    Write-Header "Restarting all services..."
    Invoke-Compose @("restart")
    Write-Ok "Services restarted."
}

function Target-Logs {
    Write-Header "Tailing airflow-scheduler logs (press Ctrl-C to stop)..."
    # Not using Invoke-Compose here -- Ctrl-C exit code is expected
    & docker compose logs -f airflow-scheduler
}

function Target-Ps {
    Invoke-Compose @("ps")
}

# ---- Testing & linting ------------------------------------------------------

function Target-Test {
    Write-Header "Running pytest inside airflow-webserver..."
    Invoke-Compose @(
        "exec", "airflow-webserver",
        "pytest", "tests/", "--tb=short", "-v",
        "--cov=spark_jobs", "--cov=quality", "--cov=warehouse",
        "--cov-report=term-missing"
    )
    Write-Ok "Tests complete."
}

function Target-TestLocal {
    Write-Header "Running pytest locally..."
    & pytest tests/ --tb=short -v --cov=spark_jobs --cov=quality --cov=warehouse --cov-report=term-missing
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    Write-Ok "Tests complete."
}

function Target-Lint {
    Write-Header "Running ruff inside airflow-webserver..."
    Invoke-Compose @("exec", "airflow-webserver", "ruff", "check", ".", "--output-format=concise")
    Invoke-Compose @("exec", "airflow-webserver", "ruff", "format", "--check", ".")
    Write-Ok "Lint clean."
}

function Target-LintLocal {
    Write-Header "Running ruff locally..."
    & ruff check . --output-format=concise
    & ruff format --check .
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    Write-Ok "Lint clean."
}

function Target-Format {
    Write-Header "Auto-formatting code with ruff (local)..."
    & ruff format .
    & ruff check . --fix
    Write-Ok "Formatting applied."
}

function Target-Check {
    Target-Lint
    Target-Test
}

# ---- Pipeline operations ----------------------------------------------------

function Target-TriggerMonth {
    param([int]$Y, [int]$M)
    $monthPadded = "{0:D2}" -f $M
    $execDate    = "$Y-$monthPadded-01T00:00:00"
    Write-Header "Triggering nyc_urban_mobility_pipeline for $Y-$monthPadded ..."
    Invoke-Compose @(
        "exec", "airflow-scheduler",
        "airflow", "dags", "trigger", "nyc_urban_mobility_pipeline",
        "--conf", "{}",
        "--exec-date", $execDate
    )
    Write-Ok "DAG run triggered for $execDate."
}

function Target-Backfill {
    param([string]$S, [string]$E)
    Write-Header "Backfilling nyc_urban_mobility_pipeline from $S to $E ..."
    Invoke-Compose @(
        "exec", "airflow-scheduler",
        "airflow", "dags", "backfill", "nyc_urban_mobility_pipeline",
        "--start-date", $S,
        "--end-date",   $E
    )
    Write-Ok "Backfill submitted."
}

function Target-Unpause {
    Write-Header "Unpausing DAG..."
    Invoke-Compose @("exec", "airflow-scheduler", "airflow", "dags", "unpause", "nyc_urban_mobility_pipeline")
    Write-Ok "DAG unpaused."
}

function Target-Pause {
    Write-Header "Pausing DAG..."
    Invoke-Compose @("exec", "airflow-scheduler", "airflow", "dags", "pause", "nyc_urban_mobility_pipeline")
    Write-Ok "DAG paused."
}

function Target-DagState {
    Invoke-Compose @(
        "exec", "airflow-scheduler",
        "airflow", "dags", "list-runs",
        "-d", "nyc_urban_mobility_pipeline",
        "--state", "all"
    )
}

# ---- Utility shells ---------------------------------------------------------

function Target-DuckDB {
    Write-Header "Opening DuckDB REPL..."
    $pySnippet = "import duckdb, os; con = duckdb.connect(os.environ.get('DUCKDB_PATH', '/opt/airflow/warehouse/nyc_lakehouse.duckdb')); con.sql('SHOW TABLES').show()"
    Invoke-Compose @("exec", "airflow-webserver", "python", "-c", $pySnippet)
}

function Target-ShellAirflow {
    Write-Header "Opening bash shell in airflow-webserver..."
    & docker compose exec airflow-webserver bash
}

function Target-ShellDashboard {
    Write-Header "Opening bash shell in dashboard container..."
    & docker compose exec dashboard bash
}

# ---- Zone reference data ----------------------------------------------------

function Target-DownloadZones {
    $refDir  = Join-Path $ProjectRoot "data\reference"
    $csvPath = Join-Path $refDir "taxi_zone_lookup.csv"
    $url     = "https://d37ci6vzurychx.cloudfront.net/misc/taxi+_zone_lookup.csv"

    if (Test-Path $csvPath) {
        $sizeKB = [math]::Round((Get-Item $csvPath).Length / 1KB, 1)
        Write-Ok "taxi_zone_lookup.csv already present ($sizeKB KB) -- skipping download."
        Write-Host "    Path: $csvPath" -ForegroundColor DarkGray
        return
    }

    if (-not (Test-Path $refDir)) {
        New-Item -ItemType Directory -Path $refDir -Force | Out-Null
        Write-Ok "Created directory: $refDir"
    }

    Write-Header "Downloading NYC TLC taxi-zone lookup CSV..."
    Write-Host "    URL : $url" -ForegroundColor DarkGray
    Write-Host "    Dest: $csvPath" -ForegroundColor DarkGray

    try {
        # Invoke-WebRequest is built-in to PowerShell 3+ -- no curl/wget needed
        Invoke-WebRequest -Uri $url -OutFile $csvPath -UseBasicParsing -TimeoutSec 60
    } catch {
        Write-Fail "Download failed: $_"
        # Remove partial file if it exists
        if (Test-Path $csvPath) { Remove-Item $csvPath -Force }
        exit 1
    }

    $sizeKB = [math]::Round((Get-Item $csvPath).Length / 1KB, 1)
    Write-Ok "Saved taxi_zone_lookup.csv ($sizeKB KB) to data\reference\"
}

# ---- Cleanup ----------------------------------------------------------------

function Target-Clean {
    Write-Warn "This will remove all containers, volumes, and locally-built images."
    $confirm = Read-Host "  Continue? [y/N]"
    if ($confirm -notmatch "^[Yy]$") {
        Write-Host "  Aborted." -ForegroundColor DarkGray
        return
    }
    Invoke-Compose @("down", "-v", "--rmi", "local")
    Write-Ok "Containers, volumes, and local images removed."
}

function Target-CleanData {
    $bronzePath = Join-Path $ProjectRoot "data\bronze"
    $silverPath = Join-Path $ProjectRoot "data\silver"
    Write-Warn "This will PERMANENTLY delete:"
    Write-Host "    $bronzePath" -ForegroundColor DarkGray
    Write-Host "    $silverPath" -ForegroundColor DarkGray
    $confirm = Read-Host "  Delete bronze + silver data? [y/N]"
    if ($confirm -notmatch "^[Yy]$") {
        Write-Host "  Aborted." -ForegroundColor DarkGray
        return
    }
    foreach ($p in @($bronzePath, $silverPath)) {
        if (Test-Path $p) {
            Remove-Item $p -Recurse -Force
            Write-Ok "Removed: $p"
        } else {
            Write-Host "  (not found, skipping): $p" -ForegroundColor DarkGray
        }
    }
    Write-Ok "Bronze and silver data removed."
}

function Target-CleanAll {
    Target-Clean
    Target-CleanData
}

# ===========================================================================
#  DISPATCHER
# ===========================================================================

switch ($Target.ToLower().Trim()) {
    ""                { Target-Help }
    "help"            { Target-Help }
    "build"           { Target-Build }
    "init"            { Target-Init }
    "up"              { Target-Up }
    "down"            { Target-Down }
    "restart"         { Target-Restart }
    "logs"            { Target-Logs }
    "ps"              { Target-Ps }
    "test"            { Target-Test }
    "test-local"      { Target-TestLocal }
    "lint"            { Target-Lint }
    "lint-local"      { Target-LintLocal }
    "format"          { Target-Format }
    "check"           { Target-Check }
    "trigger-month"   { Target-TriggerMonth -Y $Year -M $Month }
    "backfill"        { Target-Backfill -S $Start -E $End }
    "unpause"         { Target-Unpause }
    "pause"           { Target-Pause }
    "dag-state"       { Target-DagState }
    "duckdb"          { Target-DuckDB }
    "shell-airflow"   { Target-ShellAirflow }
    "shell-dashboard" { Target-ShellDashboard }
    "download-zones"  { Target-DownloadZones }
    "clean"           { Target-Clean }
    "clean-data"      { Target-CleanData }
    "clean-all"       { Target-CleanAll }
    default {
        Write-Fail "Unknown target: '$Target'  --  run '.\tasks.ps1' to see all targets."
        exit 1
    }
}
