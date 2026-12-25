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


def ensure_market_depth_table():
    conn = _connect()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS market_depth (
            timestamp TIMESTAMPTZ,
            symbol VARCHAR,
            bid_price DOUBLE,
            ask_price DOUBLE,
            bid_qty DOUBLE,
            ask_qty DOUBLE,
            last_traded_qty DOUBLE,
            ingested_at_ist TIMESTAMPTZ,
            PRIMARY KEY (symbol, timestamp)
        )
        """
    )
    conn.close()


def ensure_fundamentals_table():
    conn = _connect()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS stock_fundamentals (
            report_date DATE,
            symbol VARCHAR,
            company_name VARCHAR,
            sector VARCHAR,
            industry VARCHAR,
            about_company TEXT,
            website VARCHAR,
            exchange VARCHAR,
            currency VARCHAR,
            market_cap DOUBLE,
            pe_ratio DOUBLE,
            forward_pe DOUBLE,
            pb_ratio DOUBLE,
            dividend_yield DOUBLE,
            eps DOUBLE,
            forward_eps DOUBLE,
            book_value DOUBLE,
            roe DOUBLE,
            roa DOUBLE,
            debt_to_equity DOUBLE,
            current_ratio DOUBLE,
            quick_ratio DOUBLE,
            gross_margin DOUBLE,
            operating_margin DOUBLE,
            profit_margin DOUBLE,
            revenue_growth DOUBLE,
            earnings_growth DOUBLE,
            shares_outstanding DOUBLE,
            float_shares DOUBLE,
            held_by_insiders DOUBLE,
            held_by_institutions DOUBLE,
            financials_yearly VARCHAR,
            financials_quarterly VARCHAR,
            major_holders VARCHAR,
            institutional_holders VARCHAR,
            fetched_at_ist TIMESTAMPTZ,
            PRIMARY KEY (symbol, report_date)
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


def upsert_market_depth(frame):
    if frame is None or frame.empty:
        return 0
    conn = None
    try:
        ensure_market_depth_table()
        conn = _connect()
        conn.register("incoming", frame)
        conn.execute(
            """
            INSERT OR REPLACE INTO market_depth
            (timestamp, symbol, bid_price, ask_price, bid_qty, ask_qty,
             last_traded_qty, ingested_at_ist)
            SELECT
                CAST(timestamp AS TIMESTAMPTZ),
                symbol,
                bid_price, ask_price, bid_qty, ask_qty,
                last_traded_qty,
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


def upsert_fundamentals(frame):
    if frame is None or frame.empty:
        return 0
    conn = None
    try:
        ensure_fundamentals_table()
        conn = _connect()
        conn.register("incoming", frame)
        conn.execute(
            """
            INSERT OR REPLACE INTO stock_fundamentals
            (report_date, symbol, company_name, sector, industry, about_company,
             website, exchange, currency, market_cap, pe_ratio, forward_pe, pb_ratio,
             dividend_yield, eps, forward_eps, book_value, roe, roa,
             debt_to_equity, current_ratio, quick_ratio, gross_margin,
             operating_margin, profit_margin, revenue_growth, earnings_growth,
             shares_outstanding, float_shares, held_by_insiders,
             held_by_institutions, financials_yearly, financials_quarterly,
             major_holders, institutional_holders, fetched_at_ist)
            SELECT
                CAST(report_date AS DATE),
                symbol,
                company_name, sector, industry, about_company,
                website, exchange, currency,
                market_cap, pe_ratio, forward_pe, pb_ratio,
                dividend_yield, eps, forward_eps, book_value, roe, roa,
                debt_to_equity, current_ratio, quick_ratio, gross_margin,
                operating_margin, profit_margin, revenue_growth, earnings_growth,
                shares_outstanding, float_shares, held_by_insiders,
                held_by_institutions,
                financials_yearly, financials_quarterly,
                major_holders, institutional_holders,
                CAST(fetched_at_ist AS TIMESTAMPTZ)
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


def row_count(table="ohlcv"):
    try:
        conn = _connect()
        count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        conn.close()
        return int(count)
    except Exception:
        return 0
