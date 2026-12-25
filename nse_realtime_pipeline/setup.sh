#!/usr/bin/env bash
# Setup script for NSE real-time pipeline on a new system.
# Usage:
#   ./setup.sh [SOURCE_DATA_DIR]
# If SOURCE_DATA_DIR is given, its contents (CSVs, Parquets, .compacted, nse.duckdb)
# are copied into ./data without overwriting existing files.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

echo "=== NSE real-time pipeline setup ==="
echo "Project: $PROJECT_DIR"

# 1. Python version check
if ! command -v python3 >/dev/null 2>&1; then
    echo "ERROR: python3 not found" >&2
    exit 1
fi
PY_VERSION=$(python3 -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
echo "Python $PY_VERSION detected"

# 2. Virtual environment
if [ ! -d ".venv" ]; then
    python3 -m venv .venv
    echo "Created .venv"
fi
source .venv/bin/activate

# 3. Dependencies (pipeline core)
pip install --upgrade pip
pip install -r requirements.txt
echo "Dependencies installed"

# 4. Directories
mkdir -p data logs Airflow/dags
echo "Created data/, logs/, Airflow/dags/"

# 5. Copy DAGs into Airflow/dags
cp dags/*.py Airflow/dags/
cp airflow_runner.py Airflow/dags/ 2>/dev/null || true
echo "Copied DAGs to Airflow/dags/"

# 6. Migrate data if source provided
SOURCE="${1:-}"
if [ -n "$SOURCE" ]; then
    if [ ! -d "$SOURCE" ]; then
        echo "ERROR: source data dir not found: $SOURCE" >&2
        exit 1
    fi
    echo "Migrating data from $SOURCE ..."
    python3 migrate_data.py --source "$SOURCE" --target "$PROJECT_DIR/data"
fi

# 7. Verify
python3 -c "import config, fetcher, storage, market_calendar, main, db; print('Import OK')"
python3 -c "import db; db.ensure_table(); db.ensure_fundamentals_table(); db.ensure_market_depth_table(); print('DuckDB schema ready (ohlcv, stock_fundamentals, market_depth)'); print('DuckDB rows:', db.row_count())"

echo "=== Setup complete ==="
echo "Airflow (recommended): export AIRFLOW_HOME=\"$PROJECT_DIR/Airflow\" && airflow db migrate && airflow standalone"
echo "Manual (alternative): source .venv/bin/activate && python main.py --test-once"
