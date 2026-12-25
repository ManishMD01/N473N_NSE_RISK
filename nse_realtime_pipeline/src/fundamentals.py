import math

import pandas as pd
import yfinance as yf

import config


def _safe_float(value):
    try:
        if value is None:
            return math.nan
        f = float(value)
        return f if math.isfinite(f) else math.nan
    except (TypeError, ValueError):
        return math.nan


def _safe_str(value):
    if value is None:
        return ""
    try:
        s = str(value).strip()
        return s if s else ""
    except Exception:
        return ""


def fetch_fundamentals(symbol, logger):
    """Fetch fundamental/company data for a single symbol via yfinance Ticker."""
    try:
        ticker = yf.Ticker(symbol)
        info = ticker.info or {}

        holders = {}
        try:
            major = ticker.major_holders
            if major is not None and not major.empty:
                holders["major_holders"] = major.to_dict("records")
        except Exception as exc:
            logger.warning("Failed to fetch major holders for %s: %s", symbol, exc)

        inst = {}
        try:
            institutional = ticker.institutional_holders
            if institutional is not None and not institutional.empty:
                inst["institutional_holders"] = institutional.to_dict("records")
        except Exception as exc:
            logger.warning("Failed to fetch institutional holders for %s: %s", symbol, exc)

        financials_yearly = {}
        try:
            fin = ticker.financials
            if fin is not None and not fin.empty:
                financials_yearly = fin.to_dict()
        except Exception as exc:
            logger.warning("Failed to fetch yearly financials for %s: %s", symbol, exc)

        financials_quarterly = {}
        try:
            qfin = ticker.quarterly_financials
            if qfin is not None and not qfin.empty:
                financials_quarterly = qfin.to_dict()
        except Exception as exc:
            logger.warning("Failed to fetch quarterly financials for %s: %s", symbol, exc)

        row = {
            "symbol": symbol,
            "company_name": _safe_str(info.get("longName") or info.get("shortName")),
            "sector": _safe_str(info.get("sector")),
            "industry": _safe_str(info.get("industry")),
            "about_company": _safe_str(info.get("longBusinessSummary")),
            "website": _safe_str(info.get("website")),
            "exchange": _safe_str(info.get("exchange")),
            "currency": _safe_str(info.get("currency")),
            "market_cap": _safe_float(info.get("marketCap")),
            "pe_ratio": _safe_float(info.get("trailingPE")),
            "forward_pe": _safe_float(info.get("forwardPE")),
            "pb_ratio": _safe_float(info.get("priceToBook")),
            "dividend_yield": _safe_float(info.get("dividendYield")),
            "eps": _safe_float(info.get("trailingEps")),
            "forward_eps": _safe_float(info.get("forwardEps")),
            "book_value": _safe_float(info.get("bookValue")),
            "roe": _safe_float(info.get("returnOnEquity")),
            "roa": _safe_float(info.get("returnOnAssets")),
            "debt_to_equity": _safe_float(info.get("debtToEquity")),
            "current_ratio": _safe_float(info.get("currentRatio")),
            "quick_ratio": _safe_float(info.get("quickRatio")),
            "gross_margin": _safe_float(info.get("grossMargins")),
            "operating_margin": _safe_float(info.get("operatingMargins")),
            "profit_margin": _safe_float(info.get("profitMargins")),
            "revenue_growth": _safe_float(info.get("revenueGrowth")),
            "earnings_growth": _safe_float(info.get("earningsGrowth")),
            "shares_outstanding": _safe_float(info.get("sharesOutstanding")),
            "float_shares": _safe_float(info.get("floatShares")),
            "held_by_insiders": _safe_float(info.get("heldPercentInsiders")),
            "held_by_institutions": _safe_float(info.get("heldPercentInstitutions")),
            "financials_yearly": str(financials_yearly) if financials_yearly else "",
            "financials_quarterly": str(financials_quarterly) if financials_quarterly else "",
            "major_holders": str(holders.get("major_holders")) if holders.get("major_holders") else "",
            "institutional_holders": str(inst.get("institutional_holders")) if inst.get("institutional_holders") else "",
        }
        return row
    except Exception as exc:
        logger.error("Failed to fetch fundamentals for %s: %s", symbol, exc)
        return None


def fetch_all_fundamentals(symbols, logger):
    rows = []
    for symbol in symbols:
        row = fetch_fundamentals(symbol, logger)
        if row is not None:
            rows.append(row)
    return rows


def fundamentals_dataframe(rows):
    columns = [
        "symbol", "company_name", "sector", "industry", "about_company", "website",
        "exchange", "currency", "market_cap", "pe_ratio", "forward_pe", "pb_ratio",
        "dividend_yield", "eps", "forward_eps", "book_value", "roe", "roa",
        "debt_to_equity", "current_ratio", "quick_ratio", "gross_margin",
        "operating_margin", "profit_margin", "revenue_growth", "earnings_growth",
        "shares_outstanding", "float_shares", "held_by_insiders",
        "held_by_institutions", "financials_yearly", "financials_quarterly",
        "major_holders", "institutional_holders",
    ]
    frame = pd.DataFrame(rows, columns=columns)
    frame["report_date"] = pd.Timestamp.now(tz="Asia/Kolkata").date()
    frame = frame[["report_date", "symbol"] + columns]
    return frame


def fundamentals_csv_name(trading_date):
    return f"{config.FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"


def fundamentals_parquet_name(trading_date):
    return f"{config.FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"


def save_fundamentals(frame, trading_date, logger):
    """Save fundamentals frame to CSV, Parquet, and DuckDB."""
    date_dir = config.DATA_DIR / trading_date.isoformat()
    date_dir.mkdir(parents=True, exist_ok=True)

    csv_path = date_dir / fundamentals_csv_name(trading_date)
    parquet_path = date_dir / fundamentals_parquet_name(trading_date)

    try:
        frame.to_csv(csv_path, index=False)
        frame.to_parquet(parquet_path, index=False, compression=config.PARQUET_COMPRESSION)
    except Exception as exc:
        logger.error("Failed to write fundamentals CSV/Parquet for %s: %s", trading_date.isoformat(), exc)
        return False

    try:
        import db
        db.upsert_fundamentals(frame)
    except Exception as exc:
        logger.error("Failed to upsert fundamentals to DuckDB for %s: %s", trading_date.isoformat(), exc)
        return False

    logger.info(
        "Saved fundamentals for %s: %d symbol(s) -> %s",
        trading_date.isoformat(),
        len(frame),
        csv_path.name,
    )
    return True


def compute_and_store_fundamentals(symbols, trading_date, logger):
    """Fetch fundamentals for all symbols and persist to CSV/Parquet/DuckDB."""
    rows = fetch_all_fundamentals(symbols, logger)
    if not rows:
        logger.warning("No fundamentals fetched for %s", trading_date.isoformat())
        return False
    frame = fundamentals_dataframe(rows)
    frame["fetched_at_ist"] = pd.Timestamp.now(tz="Asia/Kolkata")
    return save_fundamentals(frame, trading_date, logger)
