#!/usr/bin/env bash
# Set up MySQL as Airflow's metadata store for the NSE pipeline.
# Usage:
#   ./setup_airflow_mysql.sh [MYSQL_ROOT_PASSWORD]
# Creates an 'airflow' database and user, configures airflow.cfg.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

MYSQL_ROOT_PW="${1:-root}"
MYSQL_USER="airflow"
MYSQL_DB="airflow"
MYSQL_PW="airflow"
AIRFLOW_HOME="${AIRFLOW_HOME:-$PROJECT_DIR/Airflow}"
AIRFLOW_CFG="$AIRFLOW_HOME/airflow.cfg"

echo "=== Airflow MySQL metadata store setup ==="
echo "Project: $PROJECT_DIR"
echo "Airflow home: $AIRFLOW_HOME"

# 1. Ensure Airflow venv exists
if [ ! -d "$PROJECT_DIR/.venv" ]; then
    echo "Creating Python virtual environment..."
    python3 -m venv "$PROJECT_DIR/.venv"
fi
source "$PROJECT_DIR/.venv/bin/activate"

# 2. Install Airflow + MySQL client
pip install --upgrade pip
pip install -r requirements.txt
pip install "apache-airflow[mysql]" mysqlclient
echo "Airflow + MySQL client installed"

# 3. Start MySQL if not running (best-effort)
if ! mysqladmin ping --silent 2>/dev/null; then
    echo "Attempting to start MySQL service..."
    (sudo service mysql start 2>/dev/null || sudo systemctl start mysql 2>/dev/null || true) &
fi
sleep 2

# 4. Create database + user
mysql -uroot -p"$MYSQL_ROOT_PW" -e "
CREATE DATABASE IF NOT EXISTS $MYSQL_DB CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS '$MYSQL_USER'@'%' IDENTIFIED BY '$MYSQL_PW';
GRANT ALL PRIVILEGES ON $MYSQL_DB.* TO '$MYSQL_USER'@'%';
FLUSH PRIVILEGES;
" 2>/dev/null || {
    echo "WARNING: Could not configure MySQL automatically. Please run manually:"
    echo "  mysql -uroot -p\"$MYSQL_ROOT_PW\" -e \"CREATE DATABASE $MYSQL_DB; CREATE USER '$MYSQL_USER'@'%' IDENTIFIED BY '$MYSQL_PW'; GRANT ALL PRIVILEGES ON $MYSQL_DB.* TO '$MYSQL_USER'@'%'; FLUSH PRIVILEGES;\""
}

# 5. Initialize Airflow config
export AIRFLOW_HOME
airflow config init 2>/dev/null || true

# 6. Configure sql_alchemy_conn to MySQL
if [ -f "$AIRFLOW_CFG" ]; then
    python3 - <<'PY'
import configparser
from pathlib import Path
cfg_path = Path("$AIRFLOW_CFG")
cfg = configparser.ConfigParser()
cfg.read(cfg_path)
cfg["database"]["sql_alchemy_conn"] = "mysql+mysqldb://airflow:airflow@localhost:3306/airflow"
with cfg_path.open("w") as fh:
    cfg.write(fh)
print(f"Set sql_alchemy_conn to MySQL in {cfg_path}")
PY
else
    echo "airflow.cfg not found at $AIRFLOW_CFG. Run 'airflow config init' then set [database] sql_alchemy_conn."
fi

# 7. Initialize Airflow metadata DB
echo "Initializing Airflow metadata database (may take a minute)..."
airflow db migrate

echo "=== MySQL setup complete ==="
echo "Run: airflow standalone"
echo "DAGs are in $PROJECT_DIR/Airflow/dags/"
