#!/usr/bin/env bash
# Setup script for NSE real-time pipeline on a new system.
# Usage:
#   ./setup.sh [SOURCE_DATA_DIR]
# If SOURCE_DATA_DIR is given, its contents (CSVs, Parquets, .compacted, nse.duckdb)
# are copied into ./data without overwriting existing files.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

AIRFLOW_HOME="${AIRFLOW_HOME:-$PROJECT_DIR/Airflow}"
VENV_DIR="${VENV_DIR:-$PROJECT_DIR/venv}"

echo "=== NSE real-time pipeline setup ==="
echo "Project: $PROJECT_DIR"

# 1. Python version check
PYTHON="${PYTHON:-}"
if [ -z "$PYTHON" ]; then
    if [ -x "$VENV_DIR/bin/python" ]; then
        PYTHON="$VENV_DIR/bin/python"
    elif command -v python3.11 >/dev/null 2>&1; then
        PYTHON="python3.11"
    elif [ -n "${VIRTUAL_ENV:-}" ] && [ -x "$VIRTUAL_ENV/bin/python" ]; then
        PYTHON="$VIRTUAL_ENV/bin/python"
    else
        PYTHON="python3"
    fi
fi
if ! command -v "$PYTHON" >/dev/null 2>&1; then
    echo "ERROR: $PYTHON not found" >&2
    exit 1
fi
if ! "$PYTHON" -c 'import sys; sys.exit(sys.version_info < (3, 11))'; then
    if [ "$PYTHON" = "python3" ] && command -v python3.11 >/dev/null 2>&1; then
        PYTHON="python3.11"
    else
        PY_VERSION=$("$PYTHON" -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
        echo "ERROR: Python 3.11 or newer is required; $PYTHON is $PY_VERSION." >&2
        exit 1
    fi
fi
PY_VERSION=$("$PYTHON" -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
echo "Python $PY_VERSION detected"

# 2. Virtual environment
if [ ! -d "$VENV_DIR" ]; then
    "$PYTHON" -m venv "$VENV_DIR"
    echo "Created $VENV_DIR"
fi
source "$VENV_DIR/bin/activate"
if ! python -c 'import sys; sys.exit(sys.version_info < (3, 11))'; then
    echo "ERROR: $VENV_DIR uses Python older than 3.11. Recreate it with Python 3.11 or newer." >&2
    exit 1
fi

# 3. Dependencies (pipeline core + Airflow)
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -r requirements-airflow.txt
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
    python migrate_data.py --source "$SOURCE" --target "$PROJECT_DIR/data"
fi

# 7. Initialize Airflow's default local SQLite metadata database
export AIRFLOW_HOME

# 8. Initialize Airflow metadata DB
echo "Initializing Airflow metadata database (may take a minute)..."
airflow db migrate

# 9. Verify DuckDB schema
python -c "import config, fetcher, storage, market_calendar, main, db; print('Import OK')"
python -c "import db; db.ensure_table(); db.ensure_fundamentals_table(); db.ensure_market_depth_table(); print('DuckDB schema ready (ohlcv, stock_fundamentals, market_depth)'); print('DuckDB rows:', db.row_count())"

echo "=== Setup complete ==="
echo "Run: source venv/bin/activate && AIRFLOW_HOME=\"$AIRFLOW_HOME\" airflow standalone"
echo "DAGs are in $PROJECT_DIR/Airflow/dags/"
