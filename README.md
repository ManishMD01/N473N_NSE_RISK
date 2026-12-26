# NSE Real-Time 1-Minute Data Pipeline

A lightweight, zero-cost Python pipeline that polls NSE intraday data through the
unofficial `yfinance` endpoints and stores each day's bars in local CSV files and
compacted Parquet files. No brokerage account, API key, or paid data subscription
is required.

## Features

- Polls the configured watchlist in one `yf.download` batch every 60 seconds.
- Active only during NSE hours: 09:15-15:30 IST, Monday-Friday, with optional
  holiday dates in `config.py`.
- Retries failed batches with exponential backoff and jitter, with extra delay for
  HTTP 429 / rate-limit responses.
- Normalizes yfinance MultiIndex columns for single-symbol and multi-symbol responses.
- Extracts the latest completed 1-minute bar per symbol and appends it to a daily
  combined CSV (`data/YYYY-MM-DD/NSE_Stock_Data_DDMMYYYY.csv`) with deduplication
  against existing `(symbol, timestamp)` pairs, and upserts the same rows into a
  DuckDB database (`data/nse.duckdb`, table `ohlcv`) when `DB_ENABLED=True`.
- Optionally fetches bid/ask prices and quantities from NSEIndia via NSEPython
  (`USE_NSEPYTHON=True`) and appends `bid_price`, `ask_price`, `bid_qty`, `ask_qty`,
  `last_traded_qty` to each row.
- Validates the latest bar before writing and logs skipped/empty symbols.
- Compacts and deduplicates each day's combined CSV into a Snappy-compressed
  combined Parquet file (`data/YYYY-MM-DD/NSE_Stock_Data_DDMMYYYY.parquet`) after
  15:30 IST, using `drop_duplicates(keep="last")` and chronological sorting.
- Computes daily per-symbol statistics from the 1-minute bars when
  `STATISTICS_ENABLED=True` (`data/YYYY-MM-DD/NSE_Stock_Statistics_DDMMYYYY.csv`
  and `.parquet`): daily open/high/low/close, total volume, VWAP, percent change,
  and bar count.
- Fetches fundamental/company data per symbol when `FUNDAMENTALS_ENABLED=True`
  (`data/YYYY-MM-DD/NSE_Stock_Fundamentals_DDMMYYYY.csv` and `.parquet`, and the
  `stock_fundamentals` DuckDB table): PE ratio, market cap, sector/industry,
  company description, financials (yearly + quarterly), shareholding pattern, and
  more (see table below).
- When `REMOVE_LEGACY_FILES=True` (default), existing per-symbol CSVs are migrated
  into the combined CSV on first write/compaction and then removed, along with any
  per-symbol Parquet files, so the system holds one combined CSV + one combined
  Parquet per day instead of many per-symbol files.
- Logs to the console and a rotating `logs/pipeline.log`, including fetch duration,
  rows written, compaction statistics, and skipped symbols.
- Handles SIGINT/SIGTERM gracefully and runs a single-cycle `--test-once` mode.

## Requirements

- Python 3.11+
- `yfinance`, `pandas`, `pyarrow`, `pytz`, and `requests` (see `requirements.txt`)

## Setup

```bash
cd nse_realtime_pipeline
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Run

Airflow is the recommended execution path. Manual `python main.py` is available as
an alternative for smoke tests / one-off runs — do not run both at the same time
(storage deduplication makes reruns safe, but concurrent writers cause races).

### Airflow (recommended)

```bash
cd nse_realtime_pipeline
source venv/bin/activate
export AIRFLOW_HOME="$PWD/venv/Airflow"
./scripts/setup.sh                         # installs deps, copies DAGs, initializes DuckDB & MySQL metadata store
airflow standalone
```

Four DAGs run automatically during market hours (Mon–Fri):

- `nse_intraday` — runs every minute 09:00–15:59 IST; skips outside market hours;
  fetches and stores the latest completed bar. Raises on failure.
- `nse_market_depth` — runs hourly (every hour on the hour); fetches bid/ask/qty
  quotes from NSEIndia via NSEPython and stores them in the `market_depth` DuckDB
  table. Raises on failure.
- `nse_eod_compact` — runs at 15:31 IST; first fetches the completed 15:29 bar
  (`allow_partial`), then compacts the day's CSV into Parquet, then computes daily
  per-symbol statistics, then computes fundamentals per symbol. Raises on failure.
- `nse_gdrive_upload` — runs at 16:00 IST as a **separate, independent DAG**;
  uploads the day's generated CSV/Parquet/DuckDB files to Google Drive. Supports
  manual triggers with a `trading_date` conf for backfilling missed days.

DAGs live in `dags/` and are copied into `venv/Airflow/dags/` by `scripts/setup.sh`. The DAGs
auto-detect the project directory whether placed in `<project>/dags/` or
`<project>/venv/Airflow/dags/`. The DAGs reuse the same `config.py` / storage code and
cover the full flow (intraday polling + market depth + final 15:29 fetch +
compaction + Drive upload), so the long-running `python main.py` service is not
needed when using Airflow.

### Airflow metadata database vs pipeline data store

**Do not use DuckDB as Airflow's metadata store.** Airflow officially supports only
PostgreSQL or MySQL for production metadata, or SQLite for local/single-machine use (`sql_alchemy_conn`).
DuckDB is an embedded analytical database and cannot handle Airflow's concurrent
metadata writes from the scheduler, webserver, and workers.

| Purpose | Database | Configuration |
|---------|----------|---------------|
| Airflow metadata (DAGs, tasks, connections, variables) | SQLite by default; PostgreSQL or MySQL for production | `sql_alchemy_conn` in `airflow.cfg` |
| Pipeline data (OHLCV, market depth, fundamentals, stats) | DuckDB (`data/nse.duckdb`) | Accessed directly via `db.py` |

For MySQL:

```ini
# airflow.cfg
[database]
sql_alchemy_conn = mysql+mysqldb://airflow:airflow@localhost:3306/airflow
```

For PostgreSQL:

```ini
# airflow.cfg
[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@localhost:5432/airflow
```

Then run `airflow db migrate` to create the Airflow metadata schema. This is
completely separate from our `data/nse.duckdb` pipeline data store.

`./scripts/setup.sh` initializes Airflow's metadata database and runs `airflow db migrate`. It uses MySQL
(`mysql+mysqldb://airflow:airflow@localhost:3306/airflow`) when a MySQL server is reachable and
configured; if MySQL is not running or the `mysqlclient` build is unavailable it falls back to SQLite
(`venv/Airflow/airflow.db`) so Airflow can start on a local/single-machine setup. For a multi-user
or production Airflow deployment, configure PostgreSQL or MySQL manually using one of the connection
examples above before running the scheduler and workers.

### Manual (alternative, not recommended for production)

Normal operation (market hours only, automatic end-of-day compaction):

```bash
python main.py
```

Single fetch-and-save cycle regardless of the current IST time, useful for an
immediate smoke test:

```bash
python main.py --test-once
```

Manually compact today's CSVs to Parquet and exit:

```bash
python main.py --compact
```

The pipeline writes to `data/` and `logs/` relative to the project directory.
Run one instance at a time so daily files are not written concurrently.

Storage behavior is controlled in `config.py`:

| Setting | Default | Effect |
| --- | --- | --- |
| `COMBINED_FILES` | `True` | Write one daily combined CSV for all symbols instead of one CSV per symbol |
| `combined_csv_name(trading_date)` | `NSE_Stock_Data_DDMMYYYY.csv` | Function returning the combined daily CSV filename |
| `combined_parquet_name(trading_date)` | `NSE_Stock_Data_DDMMYYYY.parquet` | Function returning the combined daily Parquet filename |
| `REMOVE_LEGACY_FILES` | `True` | Migrate existing per-symbol CSVs into the combined file and remove them plus any per-symbol Parquet files |
| `DB_ENABLED` | `True` | Also upsert each written bar into a DuckDB database (`data/nse.duckdb`, table `ohlcv`) for SQL analytics |
| `DB_FILE_NAME` | `"nse.duckdb"` | Filename of the DuckDB database under `data/` |
| `USE_NSEPYTHON` | `True` | Fetch bid/ask/qty from NSEIndia via NSEPython for each bar |
| `NSEPYTHON_DELAY_SECONDS` | `1.0` | Delay (seconds) between NSEPython symbol requests to avoid rate limiting |
| `STATISTICS_ENABLED` | `True` | Compute daily per-symbol statistics from 1-minute bars after compaction |
| `statistics_csv_name(trading_date)` | `NSE_Stock_Statistics_DDMMYYYY.csv` | Function returning the statistics CSV filename |
| `statistics_parquet_name(trading_date)` | `NSE_Stock_Statistics_DDMMYYYY.parquet` | Function returning the statistics Parquet filename |
| `FUNDAMENTALS_ENABLED` | `True` | Fetch fundamental/company data per symbol after market close |
| `FUNDAMENTALS_FILE_NAME` | `"NSE_Stock_Fundamentals"` | Base name for fundamentals CSV/Parquet files |
| `FUNDAMENTALS_DB_TABLE` | `"stock_fundamentals"` | DuckDB table name for fundamentals |
| `fundamentals_csv_name(trading_date)` | `NSE_Stock_Fundamentals_DDMMYYYY.csv` | Function returning the fundamentals CSV filename |
| `fundamentals_parquet_name(trading_date)` | `NSE_Stock_Fundamentals_DDMMYYYY.parquet` | Function returning the fundamentals Parquet filename |
| `MARKET_DEPTH_ENABLED` | `True` | Fetch bid/ask/qty market depth from NSEIndia via NSEPython (hourly Airflow DAG `nse_market_depth`) |
| `MARKET_DEPTH_INTERVAL_MINUTES` | `60` | Interval in minutes between market depth captures (Airflow DAG schedule) |
| `MARKET_DEPTH_COLUMNS` | `["timestamp", "symbol", "bid_price", "ask_price", "bid_qty", "ask_qty", "last_traded_qty", "ingested_at_ist"]` | Column names for market depth CSV/Parquet/DuckDB table |
| `GDRIVE_ENABLED` | `False` | Upload the day's CSV/Parquet/DuckDB to Google Drive after compaction |
| `GDRIVE_FOLDER_ID` | `None` | Target Google Drive folder ID |
| `GDRIVE_CREDENTIALS_FILE` | `None` | Path to a Google service-account JSON key file |

## Data Layout

Combined daily files (default, `COMBINED_FILES=True`):

```text
data/
  2026-12-24/
    NSE_Stock_Data_24122026.csv
    NSE_Stock_Data_24122026.parquet
    NSE_Stock_MarketDepth_24122026.csv
    NSE_Stock_MarketDepth_24122026.parquet
    NSE_Stock_Statistics_24122026.csv
    NSE_Stock_Statistics_24122026.parquet
    NSE_Stock_Fundamentals_24122026.csv
    NSE_Stock_Fundamentals_24122026.parquet
  nse.duckdb
  .compacted/
    2026-12-24.done
logs/
  pipeline.log
```

Per-symbol files (`COMBINED_FILES=False`):

```text
data/
  2026-12-24/
    RELIANCE.NS.csv
    RELIANCE.NS.parquet
    ...
  .compacted/
    2026-12-24.done
```

CSV files are the raw append-only daily archive. Parquet files are derived,
compacted views and can be regenerated with `python main.py --compact`.
CSV files are intentionally retained after compaction.

CSV columns:

| Column | Description |
| --- | --- |
| `timestamp` | Bar start time in IST (ISO 8601 with offset) |
| `symbol` | NSE symbol, including the `.NS` exchange suffix |
| `open`, `high`, `low`, `close` | 1-minute OHLC prices |
| `volume` | 1-minute traded volume |
| `ingested_at_ist` | UTC->IST timestamp when the row was appended |

Parquet files use the same columns and schema, with `timestamp` stored as an
IST-aware timestamp.

Statistics columns (`NSE_Stock_Statistics_DDMMYYYY.csv/parquet`):

| Column | Description |
| --- | --- |
| `symbol` | NSE symbol with `.NS` suffix |
| `date` | Trading date (ISO 8601) |
| `open` | First bar's open of the day |
| `high` | Maximum high across all 1-minute bars |
| `low` | Minimum low across all 1-minute bars |
| `close` | Last bar's close of the day |
| `volume` | Sum of all 1-minute volumes |
| `vwap` | Volume-weighted average price |
| `pct_change` | Percent change from first open to last close |
| `bars_count` | Number of 1-minute bars for the symbol |

Fundamentals columns (`NSE_Stock_Fundamentals_DDMMYYYY.csv/parquet`, DuckDB table
`stock_fundamentals`):

| Column | Description |
| --- | --- |
| `report_date` | Date the fundamentals were reported/fetched (ISO 8601) |
| `symbol` | NSE symbol with `.NS` suffix |
| `company_name` | Company long name |
| `sector` | GICS sector |
| `industry` | GICS industry |
| `about_company` | Long business summary / About company |
| `website` | Company website URL |
| `exchange` | Exchange (e.g. NSE) |
| `currency` | Currency (e.g. INR) |
| `market_cap` | Market capitalization |
| `pe_ratio` | Trailing P/E ratio |
| `forward_pe` | Forward P/E ratio |
| `pb_ratio` | Price-to-book ratio |
| `dividend_yield` | Dividend yield |
| `eps` | Trailing EPS |
| `forward_eps` | Forward EPS |
| `book_value` | Book value per share |
| `roe` | Return on equity |
| `roa` | Return on assets |
| `debt_to_equity` | Debt-to-equity ratio |
| `current_ratio` | Current ratio |
| `quick_ratio` | Quick ratio |
| `gross_margin` | Gross margin |
| `operating_margin` | Operating margin |
| `profit_margin` | Profit margin |
| `revenue_growth` | Revenue growth |
| `earnings_growth` | Earnings growth |
| `shares_outstanding` | Shares outstanding |
| `float_shares` | Float shares |
| `held_by_insiders` | % held by insiders |
| `held_by_institutions` | % held by institutions |
| `financials_yearly` | Yearly financials (serialized) |
| `financials_quarterly` | Quarterly financials (serialized) |
| `major_holders` | Major holders (serialized) |
| `institutional_holders` | Institutional holders (serialized) |
| `fetched_at_ist` | When fundamentals were fetched (IST) |

Market depth columns (`NSE_Stock_MarketDepth_DDMMYYYY.csv/parquet`, DuckDB table
`market_depth`):

| Column | Description |
| --- | --- |
| `timestamp` | Capture time in IST (ISO 8601 with offset) |
| `symbol` | NSE symbol with `.NS` suffix |
| `bid_price` | Best bid price from NSEIndia order book |
| `ask_price` | Best ask price from NSEIndia order book |
| `bid_qty` | Best bid quantity from NSEIndia order book |
| `ask_qty` | Best ask quantity from NSEIndia order book |
| `last_traded_qty` | Last traded quantity / total traded volume |
| `ingested_at_ist` | When the row was ingested (IST) |

## Behavior Details

- Outside market hours the loop makes no routine network requests and wakes once
  per minute to check for the open, close, or compaction state. A process that
  was running through the close makes one final fetch after 15:30 to capture the
  completed 15:29 bar before compaction; a process started after the close only
  compacts.
- The latest completed bar is strictly the last bar whose start time is before the
  current minute boundary. The current, still-forming minute is not written.
- `--test-once` bypasses market-hours and completed-bar restrictions so it can be
  run at any time; it writes the newest available bar for each symbol, using that
  bar's trading date directory.
- Appends read and validate the existing CSV, normalize column order if needed,
  and skip any bar already present. If an existing CSV has missing or extra
  columns, the pipeline logs an error and skips appending that symbol instead of
  corrupting it. Compaction re-sorts and deduplicates with `keep="last"`.
- A `.compacted/YYYY-MM-DD.done` marker prevents repeated end-of-day compaction.
  `--compact` forces a compaction run.
- If a batch contains some unusable symbols, those symbols are logged and skipped;
  the rest are stored normally. If every symbol fails, the batch is retried.
- The default watchlist is the top 10 Nifty stocks. `config.py` is the single
  place to change it; any NSE `.NS` symbols can be used, including a full
  Nifty 50 list, without changing the fetching or storage code.

## Google Drive backup setup

Set these in `config.py` before enabling Drive uploads:

| Setting | Example |
| --- | --- |
| `GDRIVE_ENABLED` | `True` |
| `GDRIVE_FOLDER_ID` | `"1AbC_...xyz"` (the folder ID from the Drive URL) |
| `GDRIVE_CREDENTIALS_FILE` | `"/path/to/service-account-key.json"` |

Create a service account in Google Cloud Console, download its JSON key, and share
the target Drive folder with the service account email (Editor role). Drive upload
runs in the independent `nse_gdrive_upload` DAG at 16:00 IST, so it can back up
files even if the data-collection machine is down. Uploads are idempotent:
re-running re-uploads/updates same-name files rather than duplicating them.

## Setup and Migration

Fresh install on a new system:

```bash
cd nse_realtime_pipeline
chmod +x scripts/setup.sh
./scripts/setup.sh
```

Migrate an existing `data/` directory (CSVs, Parquets, `.compacted` markers, DuckDB) without
overwriting:

```bash
./scripts/setup.sh /path/to/old/data
# or directly:
PYTHONPATH=. python src/migrate_data.py --source /path/to/old/data --target ./data
```

The migration copies missing files and verifies DuckDB row counts and per-day CSV sets; use
`--force` to overwrite. `nse.duckdb` is a single file and can also be copied manually.

## Directory Layout

```text
nse_realtime_pipeline/
├── config.py                  # All pipeline configuration
├── main.py                    # Pipeline entry point (run: python main.py)
├── requirements.txt           # Core pipeline dependencies
├── requirements-airflow.txt   # Airflow dependencies
├── ruff.toml                  # Ruff lint configuration
├── .gitignore
├── scripts/
│   ├── setup.sh               # One-command setup (deps, MySQL, Airflow, DuckDB)
│   └── commit_data.sh          # Commit generated data to GitHub (one-shot or --watch)
├── src/
│   ├── __init__.py
│   ├── airflow_runner.py      # Airflow task entry points
│   ├── db.py                  # DuckDB persistence layer
│   ├── fetcher.py             # yfinance data fetching
│   ├── fundamentals.py        # Stock fundamentals
│   ├── gdrive.py              # Google Drive backup
│   ├── market_calendar.py     # NSE market hours/calendar
│   ├── migrate_data.py        # Legacy data migration
│   ├── nse_quote.py           # NSEIndia market depth quotes
│   ├── statistics.py          # Daily statistics computation
│   └── storage.py             # CSV/Parquet combined storage
├── dags/                      # Airflow DAGs
│   ├── nse_eod_compact_dag.py
│   ├── nse_gdrive_upload_dag.py
│   ├── nse_intraday_dag.py
│   └── nse_market_depth_dag.py
├── venv/                      # Virtual environment (gitignored)
│   └── Airflow/                # Airflow home (created by setup.sh, gitignored)
│       ├── airflow.cfg         # Configured by setup.sh (MySQL metadata)
│       └── dags/               # DAGs copied here by setup.sh
├── data/                       # Daily CSV/Parquet output (created at runtime)
├── logs/                       # Rotating pipeline.log (created at runtime)
```

## Operational Notes

- `yfinance` is an unofficial, community-maintained interface to Yahoo Finance
  endpoints. It can change, rate-limit, or become unavailable without notice. The
  pipeline is designed to survive transient failures with retries and to continue
  on the next poll.
- NSE market holidays are not fetched. Add dates to `NSE_HOLIDAYS` in `config.py`
  if you need them observed.
- For long-running deployment, use a process supervisor such as systemd or a
  container restart policy. Keep the process running across market days; daily
  directories and compaction markers are created automatically.
- This project is for educational/personal data collection. Respect the data
  source's terms, rate limits, and your exchange's regulations.
