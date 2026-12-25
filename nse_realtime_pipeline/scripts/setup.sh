#!/usr/bin/env bash
# Setup script for NSE real-time pipeline on a new system.
# Usage:
#   ./scripts/setup.sh [SOURCE_DATA_DIR] [MYSQL_ROOT_PASSWORD]
# If SOURCE_DATA_DIR is given, its contents (CSVs, Parquets, .compacted, nse.duckdb)
# are copied into ./data without overwriting existing files.
# If MYSQL_ROOT_PASSWORD is given, it is used to configure MySQL (default: root).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_DIR"

MYSQL_ROOT_PW="${2:-root}"
MYSQL_USER="airflow"
MYSQL_DB="airflow"
MYSQL_PW="airflow"
VENV_DIR="${VENV_DIR:-$PROJECT_DIR/venv}"
AIRFLOW_HOME="${AIRFLOW_HOME:-$VENV_DIR/Airflow}"
AIRFLOW_CFG="$AIRFLOW_HOME/airflow.cfg"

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
if [ ! -d "$VENV_DIR" ]; then
    python3 -m venv "$VENV_DIR"
    echo "Created $VENV_DIR"
fi
source "$VENV_DIR/bin/activate"

# 3. Dependencies (pipeline core)
pip install --upgrade pip
pip install -r requirements.txt
echo "Dependencies installed"

# 3b. Install MySQL client dev headers (needed for mysqlclient Python package)
if command -v apt-get >/dev/null 2>&1; then
    sudo apt-get install -y default-libmysqlclient-dev build-essential 2>/dev/null || \
    sudo apt-get install -y libmysqlclient-dev build-essential 2>/dev/null || true
elif command -v yum >/dev/null 2>&1; then
    sudo yum install -y mysql-devel gcc 2>/dev/null || true
elif command -v dnf >/dev/null 2>&1; then
    sudo dnf install -y mysql-devel gcc 2>/dev/null || true
fi

# 3c. Install Airflow + MySQL client
pip install "apache-airflow[mysql]" mysqlclient 2>/dev/null || {
    echo "WARNING: mysqlclient failed to build (needs MySQL client dev headers). Airflow will use SQLite by default."
}
echo "Airflow installed"

# 4. Directories
mkdir -p data logs "$AIRFLOW_HOME/dags"
echo "Created data/, logs/, $AIRFLOW_HOME/dags/"

# 5. Copy DAGs into Airflow/dags
cp dags/*.py "$AIRFLOW_HOME/dags/"
echo "Copied DAGs to $AIRFLOW_HOME/dags/"

# 6. Migrate data if source provided
SOURCE="${1:-}"
if [ -n "$SOURCE" ]; then
    if [ ! -d "$SOURCE" ]; then
        echo "ERROR: source data dir not found: $SOURCE" >&2
        exit 1
    fi
    echo "Migrating data from $SOURCE ..."
    python src/migrate_data.py --source "$SOURCE" --target "$PROJECT_DIR/data"
fi

# 7. Install MySQL server if not present
if ! command -v mysqld >/dev/null 2>&1 && ! command -v mysql >/dev/null 2>&1; then
    echo "Installing MySQL server..."
    if command -v apt-get >/dev/null 2>&1; then
        sudo apt-get update -y
        sudo apt-get install -y mysql-server
    elif command -v yum >/dev/null 2>&1; then
        sudo yum install -y mysql-server
    elif command -v dnf >/dev/null 2>&1; then
        sudo dnf install -y mysql-server
    else
        echo "WARNING: No supported package manager found. Please install MySQL manually." >&2
    fi
else
    echo "MySQL server already installed"
fi

# 8. Start and enable MySQL service
echo "Starting MySQL service..."
sudo service mysql start 2>/dev/null || sudo systemctl start mysql 2>/dev/null || true
sleep 3

for i in $(seq 1 30); do
    if mysqladmin ping --silent 2>/dev/null; then
        echo "MySQL is ready"
        break
    fi
    echo "Waiting for MySQL... ($i/30)"
    sleep 2
done

if ! mysqladmin ping --silent 2>/dev/null; then
    echo "WARNING: MySQL did not become ready. Start it manually and re-run setup." >&2
fi

# 9. Set root password if not already set
if ! mysql -uroot -e "SELECT 1" >/dev/null 2>&1; then
    echo "Setting MySQL root password..."
    mysql -uroot -e "ALTER USER 'root'@'localhost' IDENTIFIED BY '$MYSQL_ROOT_PW'; FLUSH PRIVILEGES;" 2>/dev/null || \
    mysql -uroot -e "SET PASSWORD FOR 'root'@'localhost' = PASSWORD('$MYSQL_ROOT_PW'); FLUSH PRIVILEGES;" 2>/dev/null || true
fi

# 10. Create airflow database and user
if mysqladmin ping --silent 2>/dev/null; then
    echo "Creating MySQL database '$MYSQL_DB' and user '$MYSQL_USER'..."
    mysql -uroot -p"$MYSQL_ROOT_PW" -e "
CREATE DATABASE IF NOT EXISTS \`$MYSQL_DB\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS '$MYSQL_USER'@'%' IDENTIFIED BY '$MYSQL_PW';
GRANT ALL PRIVILEGES ON \`$MYSQL_DB\`.* TO '$MYSQL_USER'@'%';
FLUSH PRIVILEGES;
" 2>/dev/null || echo "WARNING: Could not configure MySQL. Run manually."
fi

# 11. Initialize Airflow config
export AIRFLOW_HOME
export AIRFLOW_CFG="$AIRFLOW_HOME/airflow.cfg"
airflow config init 2>/dev/null || true

# 12. Configure sql_alchemy_conn: MySQL only if reachable, else SQLite
if [ -f "$AIRFLOW_CFG" ]; then
    if mysqladmin ping --silent 2>/dev/null; then
        python3 - <<'PY'
import configparser
from pathlib import Path
import os
cfg_path = Path(os.environ["AIRFLOW_CFG"])
cfg = configparser.ConfigParser()
cfg.read(cfg_path)
cfg["database"]["sql_alchemy_conn"] = "mysql+mysqldb://airflow:airflow@localhost:3306/airflow"
with cfg_path.open("w") as fh:
    cfg.write(fh)
print(f"Set sql_alchemy_conn to MySQL in {cfg_path}")
PY
    else
        python3 - <<'PY'
import configparser
from pathlib import Path
import os
cfg_path = Path(os.environ["AIRFLOW_CFG"])
cfg = configparser.ConfigParser()
cfg.read(cfg_path)
cfg["database"]["sql_alchemy_conn"] = "sqlite:///" + str(Path(os.environ["AIRFLOW_HOME"]) / "airflow.db")
with cfg_path.open("w") as fh:
    cfg.write(fh)
print(f"WARNING: MySQL not reachable; fell back to SQLite metadata DB in {cfg_path}")
PY
    fi
else
    echo "WARNING: airflow.cfg not found at $AIRFLOW_CFG. Run 'airflow config init' then set [database] sql_alchemy_conn."
fi

# 13. Initialize Airflow metadata DB
echo "Initializing Airflow metadata database (may take a minute)..."
airflow db migrate 2>/dev/null || echo "WARNING: airflow db migrate failed. Run manually after MySQL is ready."

# 14. Verify (config.py is at project root; src/ modules imported via PYTHONPATH)
PYTHONPATH="$PROJECT_DIR" python -c "import config; from src import fetcher, storage, market_calendar, db; print('Import OK')"
PYTHONPATH="$PROJECT_DIR" python -c "from src import db; db.ensure_table(); db.ensure_fundamentals_table(); db.ensure_market_depth_table(); print('DuckDB schema ready (ohlcv, stock_fundamentals, market_depth)'); print('DuckDB rows:', db.row_count())"

echo "=== Setup complete ==="
echo "Metadata backend: $(grep -A1 '^\[database\]' "$AIRFLOW_CFG" | grep sql_alchemy_conn | cut -d= -f2 | xargs)"
echo "Run: source $VENV_DIR/bin/activate && AIRFLOW_HOME=\"$AIRFLOW_HOME\" airflow standalone"
echo "DAGs are in $AIRFLOW_HOME/dags/"
