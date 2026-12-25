from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

DATA_DIR = BASE_DIR / "data"
LOG_DIR = BASE_DIR / "logs"

SYMBOLS = [
    "RELIANCE.NS",
    "TCS.NS",
    "HDFCBANK.NS",
    "ICICIBANK.NS",
    "INFY.NS",
    "BHARTIARTL.NS",
    "SBIN.NS",
    "LICI.NS",
    "ITC.NS",
    "LT.NS",
]

TIMEZONE = "Asia/Kolkata"

MARKET_OPEN_TIME = "09:15"
MARKET_CLOSE_TIME = "15:30"

POLL_INTERVAL_SECONDS = 60

DOWNLOAD_PERIOD = "1d"
DOWNLOAD_INTERVAL = "1m"
DOWNLOAD_GROUP_BY = "ticker"
DOWNLOAD_THREADS = True
DOWNLOAD_TIMEOUT_SECONDS = 30

MAX_FETCH_ATTEMPTS = 3
RETRY_BASE_DELAY_SECONDS = 2.0
RETRY_MAX_DELAY_SECONDS = 30.0

CSV_COLUMNS = [
    "timestamp",
    "symbol",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "ingested_at_ist",
]

MARKET_DEPTH_ENABLED = True
MARKET_DEPTH_FILE_NAME = "NSE_Stock_MarketDepth"
MARKET_DEPTH_DB_TABLE = "market_depth"
MARKET_DEPTH_INTERVAL_MINUTES = 60

MARKET_DEPTH_COLUMNS = [
    "timestamp",
    "symbol",
    "bid_price",
    "ask_price",
    "bid_qty",
    "ask_qty",
    "last_traded_qty",
    "ingested_at_ist",
]

def market_depth_csv_name(trading_date):
    return f"{MARKET_DEPTH_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def market_depth_parquet_name(trading_date):
    return f"{MARKET_DEPTH_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

USE_NSEPYTHON = True
NSEPYTHON_DELAY_SECONDS = 1.0

COMBINED_FILES = True
COMBINED_FILE_NAME = "NSE_Stock_Data"

def combined_csv_name(trading_date):
    return f"{COMBINED_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def combined_parquet_name(trading_date):
    return f"{COMBINED_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

REMOVE_LEGACY_FILES = True

DB_ENABLED = True
DB_FILE_NAME = "nse.duckdb"

GDRIVE_ENABLED = False
GDRIVE_FOLDER_ID = None
GDRIVE_CREDENTIALS_FILE = None

STATISTICS_ENABLED = True
STATISTICS_FILE_NAME = "NSE_Stock_Statistics"

def statistics_csv_name(trading_date):
    return f"{STATISTICS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def statistics_parquet_name(trading_date):
    return f"{STATISTICS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

FUNDAMENTALS_ENABLED = True
FUNDAMENTALS_FILE_NAME = "NSE_Stock_Fundamentals"
FUNDAMENTALS_DB_TABLE = "stock_fundamentals"

def fundamentals_csv_name(trading_date):
    return f"{FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def fundamentals_parquet_name(trading_date):
    return f"{FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

PARQUET_COMPRESSION = "snappy"

LOG_FILE = LOG_DIR / "pipeline.log"
LOG_MAX_BYTES = 5 * 1024 * 1024
LOG_BACKUP_COUNT = 5

NSE_HOLIDAYS = frozenset()