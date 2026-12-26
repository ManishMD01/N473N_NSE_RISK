"""Airflow task entry points for the NSE pipeline.

Called by the DAGs in dags/. Each function returns None on success and
raises on failure so Airflow marks the task failed.
"""
import logging
import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

import config
from src import fetcher, market_calendar, storage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nse_airflow")


def run_intraday_cycle():
    now = market_calendar.now_ist()
    if not market_calendar.is_market_open(now):
        logger.info("Market closed at %s; skipping intraday cycle", now.isoformat())
        return
    bars = fetcher.fetch_symbols(config.SYMBOLS, logger)
    if not bars:
        raise RuntimeError("No usable bars fetched")
    written = storage.save_latest_bars(
        bars,
        trading_date=now.date(),
        now_ist=now,
        allow_partial=False,
        logger=logger,
    )
    total = sum(written.values())
    logger.info("Intraday cycle wrote %d row(s)", total)


def run_final_fetch():
    """Fetch the completed 15:29 bar after market close, before compaction."""
    now = market_calendar.now_ist()
    today = now.date()
    bars = fetcher.fetch_symbols(config.SYMBOLS, logger)
    if not bars:
        raise RuntimeError("No usable bars fetched for final fetch")
    written = storage.save_latest_bars(
        bars,
        trading_date=today,
        now_ist=now,
        allow_partial=True,
        logger=logger,
    )
    total = sum(written.values())
    logger.info("Final post-close fetch wrote %d row(s)", total)


def run_eod_compact():
    today = market_calendar.now_ist().date()
    ok = storage.compact_day(today, logger)
    if not ok:
        raise RuntimeError(f"Compaction failed for {today.isoformat()}")
    logger.info("Compaction complete for %s", today.isoformat())


def compute_statistics():
    if not config.STATISTICS_ENABLED:
        logger.info("STATISTICS_ENABLED is False; skipping statistics")
        return
    try:
        from src import statistics as stats_module
    except Exception as exc:
        raise RuntimeError(f"Cannot import statistics module: {exc}")
    today = market_calendar.now_ist().date()
    ok = stats_module.compute_daily_statistics(today, logger)
    if not ok:
        raise RuntimeError(f"Statistics computation failed for {today.isoformat()}")
    logger.info("Statistics complete for %s", today.isoformat())


def compute_fundamentals():
    if not config.FUNDAMENTALS_ENABLED:
        logger.info("FUNDAMENTALS_ENABLED is False; skipping fundamentals")
        return
    try:
        from src import fundamentals
    except Exception as exc:
        raise RuntimeError(f"Cannot import fundamentals module: {exc}")
    today = market_calendar.now_ist().date()
    ok = fundamentals.compute_and_store_fundamentals(config.SYMBOLS, today, logger)
    if not ok:
        raise RuntimeError(f"Fundamentals computation failed for {today.isoformat()}")
    logger.info("Fundamentals complete for %s", today.isoformat())


def compute_market_depth():
    if not config.MARKET_DEPTH_ENABLED:
        logger.info("MARKET_DEPTH_ENABLED is False; skipping market depth")
        return
    try:
        from src import nse_quote
    except Exception as exc:
        raise RuntimeError(f"Cannot import nse_quote module: {exc}")
    try:
        from src import db
    except Exception as exc:
        raise RuntimeError(f"Cannot import db module: {exc}")
    today = market_calendar.now_ist().date()
    quotes = nse_quote.fetch_all_quotes(config.SYMBOLS, logger)
    if not quotes:
        raise RuntimeError(f"No market depth quotes fetched for {today.isoformat()}")
    now_ist = market_calendar.now_ist()
    rows = []
    for symbol, q in quotes.items():
        rows.append({
            "timestamp": now_ist.isoformat(),
            "symbol": symbol,
            "bid_price": q.get("bid_price"),
            "ask_price": q.get("ask_price"),
            "bid_qty": q.get("bid_qty"),
            "ask_qty": q.get("ask_qty"),
            "last_traded_qty": q.get("last_traded_qty"),
            "ingested_at_ist": now_ist.isoformat(),
        })
    import pandas as pd
    frame = pd.DataFrame(rows, columns=config.MARKET_DEPTH_COLUMNS)

    # Append to a per-day CSV for backup/portability
    date_dir = config.DATA_DIR / today.isoformat()
    date_dir.mkdir(parents=True, exist_ok=True)
    csv_path = date_dir / config.market_depth_csv_name(today)
    if csv_path.exists() and csv_path.stat().st_size > 0:
        try:
            existing = pd.read_csv(csv_path)
            keys = set(zip(existing["timestamp"].astype(str), existing["symbol"].astype(str)))
            frame = frame[~frame.apply(lambda r: (str(r["timestamp"]), str(r["symbol"])) in keys, axis=1)]
        except Exception:
            pass
    if not frame.empty:
        frame.to_csv(csv_path, mode="a", header=not csv_path.exists() or csv_path.stat().st_size == 0, index=False)

    ok = db.upsert_market_depth(frame if not frame.empty else pd.DataFrame(rows, columns=config.MARKET_DEPTH_COLUMNS))
    if ok == 0:
        raise RuntimeError(f"Market depth upsert failed for {today.isoformat()}")
    logger.info("Market depth complete for %s: %d row(s)", today.isoformat(), ok)


def upload_day_to_gdrive(trading_date=None):
    if not config.GDRIVE_ENABLED:
        logger.info("GDRIVE_ENABLED is False; skipping Drive upload")
        return
    try:
        from src import gdrive
    except Exception as exc:
        raise RuntimeError(f"Cannot import gdrive module: {exc}")
    today = trading_date or market_calendar.now_ist().date()
    uploaded = gdrive.upload_day(today)
    if not uploaded:
        logger.warning("No files uploaded to Drive for %s", today.isoformat())
    else:
        for name, file_id, status in uploaded:
            logger.info("Drive %s: %s -> %s", status, name, file_id)
