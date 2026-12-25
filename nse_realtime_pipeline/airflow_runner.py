"""Airflow task entry points for the NSE pipeline.

Called by the DAGs in dags/. Each function returns None on success and
raises on failure so Airflow marks the task failed.
"""
import logging
import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_DIR))

import config
import fetcher
import market_calendar
import storage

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
        import statistics as stats_module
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
        import fundamentals
    except Exception as exc:
        raise RuntimeError(f"Cannot import fundamentals module: {exc}")
    today = market_calendar.now_ist().date()
    ok = fundamentals.compute_and_store_fundamentals(config.SYMBOLS, today, logger)
    if not ok:
        raise RuntimeError(f"Fundamentals computation failed for {today.isoformat()}")
    logger.info("Fundamentals complete for %s", today.isoformat())


def upload_day_to_gdrive(trading_date=None):
    if not config.GDRIVE_ENABLED:
        logger.info("GDRIVE_ENABLED is False; skipping Drive upload")
        return
    try:
        import gdrive
    except Exception as exc:
        raise RuntimeError(f"Cannot import gdrive module: {exc}")
    today = trading_date or market_calendar.now_ist().date()
    uploaded = gdrive.upload_day(today)
    if not uploaded:
        logger.warning("No files uploaded to Drive for %s", today.isoformat())
    else:
        for name, file_id, status in uploaded:
            logger.info("Drive %s: %s -> %s", status, name, file_id)
