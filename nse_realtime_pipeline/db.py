import duckdb

import config


def db_path():
    return config.DATA_DIR / config.DB_FILE_NAME


def _connect():
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path()))


def ensure_table():
    conn = _connect()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ohlcv (
            timestamp TIMESTAMPTZ,
            symbol VARCHAR,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            volume DOUBLE,
            ingested_at_ist TIMESTAMPTZ,
            PRIMARY KEY (symbol, timestamp)
        )
        """
    )
    conn.close()


def upsert_rows(frame):
    if frame is None or frame.empty:
        return 0
    conn = None
    try:
        ensure_table()
        conn = _connect()
        conn.register("incoming", frame)
        conn.execute(
            """
            INSERT OR REPLACE INTO ohlcv
            (timestamp, symbol, open, high, low, close, volume, ingested_at_ist)
            SELECT
                CAST(timestamp AS TIMESTAMPTZ),
                symbol,
                open, high, low, close, volume,
                CAST(ingested_at_ist AS TIMESTAMPTZ)
            FROM incoming
            """
        )
        conn.unregister("incoming")
        if conn is not None:
            conn.close()
        return len(frame)
    except Exception:
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:
                import logging

                logging.getLogger("nse_pipeline").debug("DuckDB close failed: %s", exc)
        raise


def row_count():
    try:
        conn = _connect()
        count = conn.execute("SELECT COUNT(*) FROM ohlcv").fetchone()[0]
        conn.close()
        return int(count)
    except Exception:
        return 0
