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
- Validates the latest bar before writing and logs skipped/empty symbols.
- Compacts and deduplicates each day's combined CSV into a Snappy-compressed
  combined Parquet file (`data/YYYY-MM-DD/NSE_Stock_Data_DDMMYYYY.parquet`) after
  15:30 IST, using `drop_duplicates(keep="last")` and chronological sorting.
- When `REMOVE_LEGACY_FILES=True` (default), existing per-symbol CSVs are migrated
  into the combined CSV on first write/compaction and then removed, along with any
  per-symbol Parquet files, so the system holds one combined CSV + one combined
  Parquet per day instead of many per-symbol files.
- Logs to the console and a rotating `logs/pipeline.log`, including fetch duration,
  rows written, compaction statistics, and skipped symbols.
- Handles SIGINT/SIGTERM gracefully and runs a single-cycle `--test-once` mode.

## Requirements

- Python 3.10+
- `yfinance`, `pandas`, `pyarrow`, `pytz`, and `requests` (see `requirements.txt`)

## Setup

```bash
cd nse_realtime_pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run

For standalone operation without Airflow (Airflow is the recommended execution path):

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

## Configuration

Storage behavior is controlled in `config.py`:

| Setting | Default | Effect |
| --- | --- | --- |
| `COMBINED_FILES` | `True` | Write one daily combined CSV for all symbols instead of one CSV per symbol |
| `combined_csv_name(trading_date)` | `NSE_Stock_Data_DDMMYYYY.csv` | Function returning the combined daily CSV filename |
| `combined_parquet_name(trading_date)` | `NSE_Stock_Data_DDMMYYYY.parquet` | Function returning the combined daily Parquet filename |
| `REMOVE_LEGACY_FILES` | `True` | Migrate existing per-symbol CSVs into the combined file and remove them plus any per-symbol Parquet files |
| `DB_ENABLED` | `True` | Also upsert each written bar into a DuckDB database (`data/nse.duckdb`, table `ohlcv`) for SQL analytics |
| `DB_FILE_NAME` | `"nse.duckdb"` | Filename of the DuckDB database under `data/` |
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

## Apache Airflow (recommended execution path)

For failure visibility in the Airflow UI, two DAGs are provided in `dags/`:

- `nse_intraday` — runs every minute 09:00–15:59 IST, Mon–Fri; skips outside
  market hours; fetches and stores the latest completed bar. Raises on failure.
- `nse_eod_compact` — runs at 15:31 IST, Mon–Fri; first fetches the completed
  15:29 bar (allow_partial), then compacts the day's CSV into Parquet, then
  uploads the generated files to Google Drive (if `GDRIVE_ENABLED=True`). Raises
  on failure.

Install Airflow separately (heavy dependency):

```bash
pip install -r requirements-airflow.txt
export AIRFLOW_HOME=/path/to/airflow
airflow db migrate
cp -r dags "$AIRFLOW_HOME/dags"
airflow standalone
```

Set `PYTHONPATH` to the project directory so the DAGs can import `airflow_runner`.
The DAGs reuse the same `config.py` / storage code and cover the full flow
(intraday polling + final 15:29 fetch + compaction + Drive upload), so the
long-running `python main.py` service is not needed when using Airflow. Do not
run both at the same time (storage deduplication makes reruns safe, but
concurrent writers cause races).

### Google Drive backup setup

Set these in `config.py` before enabling Drive uploads:

| Setting | Example |
| --- | --- |
| `GDRIVE_ENABLED` | `True` |
| `GDRIVE_FOLDER_ID` | `"1AbC_...xyz"` (the folder ID from the Drive URL) |
| `GDRIVE_CREDENTIALS_FILE` | `"/path/to/service-account-key.json"` |

Create a service account in Google Cloud Console, download its JSON key, and share
the target Drive folder with the service account email (Editor role). Drive upload
is the last task of `nse_eod_compact`, so only final generated files go to Drive.
Uploads are idempotent: re-running re-uploads/updates same-name files rather than
duplicating them.

## Setup and Migration

Fresh install on a new system:

```bash
cd nse_realtime_pipeline
chmod +x setup.sh
./setup.sh
```

Migrate an existing `data/` directory (CSVs, Parquets, `.compacted` markers, DuckDB) without
overwriting:

```bash
./setup.sh /path/to/old/data
# or directly:
python migrate_data.py --source /path/to/old/data --target ./data
```

The migration copies missing files and verifies DuckDB row counts and per-day CSV sets; use
`--force` to overwrite. `nse.duckdb` is a single file and can also be copied manually.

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