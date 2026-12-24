import argparse
import logging
import signal
import sys
import threading
from logging.handlers import RotatingFileHandler

import config
import fetcher
import market_calendar
import storage


def setup_logging():
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("nse_pipeline")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S%z",
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)

    file_handler = RotatingFileHandler(
        config.LOG_FILE,
        maxBytes=config.LOG_MAX_BYTES,
        backupCount=config.LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)
    return logger


def _compact_today(logger):
    today = market_calendar.now_ist().date()
    if storage.is_compacted(today):
        logger.info("Compaction already complete for %s", today.isoformat())
        return True
    return storage.compact_day(today, logger)


def _run_cycle(logger):
    bars = fetcher.fetch_symbols(config.SYMBOLS, logger)
    if not bars:
        logger.warning("No usable bars fetched; skipping storage write")
        return

    now = market_calendar.now_ist()
    written = storage.save_latest_bars(
        bars,
        trading_date=now.date(),
        now_ist=now,
        allow_partial=False,
        logger=logger,
    )
    total = sum(written.values())
    new_symbols = sum(1 for count in written.values() if count > 0)
    skipped = [symbol for symbol, count in written.items() if count == 0]

    logger.info(
        "Storage write complete: %d row(s) across %d symbol(s)",
        total,
        new_symbols,
    )
    if skipped:
        logger.info("Symbols with no new completed bar: %s", ", ".join(skipped))


def run_pipeline(logger):
    stop = threading.Event()

    def handle_signal(signum, _frame):
        logger.info("Received signal %s; requesting shutdown", signum)
        stop.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    logger.info(
        "NSE real-time pipeline started: %d symbols, poll interval %ds",
        len(config.SYMBOLS),
        config.POLL_INTERVAL_SECONDS,
    )

    saw_market_open_today = False
    final_fetch_attempted = False
    last_seen_day = None

    while not stop.is_set():
        now = market_calendar.now_ist()
        today = now.date()

        if last_seen_day != today:
            last_seen_day = today
            saw_market_open_today = False
            final_fetch_attempted = False

        if market_calendar.is_market_open(now):
            saw_market_open_today = True
            try:
                _run_cycle(logger)
            except Exception:
                logger.exception("Unexpected error during fetch cycle")

        now = market_calendar.now_ist()
        today = now.date()

        if now.time() >= market_calendar.MARKET_CLOSE and not storage.is_compacted(today):
            if saw_market_open_today and not final_fetch_attempted:
                final_fetch_attempted = True
                logger.info("Market closed; fetching the final completed bar before compaction")
                try:
                    _run_cycle(logger)
                except Exception:
                    logger.exception("Final post-close fetch failed")
                now = market_calendar.now_ist()
                today = now.date()
            try:
                _compact_today(logger)
            except Exception:
                logger.exception("End-of-day compaction failed")

        stop.wait(market_calendar.time_to_next_minute(now))

    if market_calendar.now_ist().time() >= market_calendar.MARKET_CLOSE:
        try:
            _compact_today(logger)
        except Exception:
            logger.exception("End-of-day compaction failed during shutdown")

    logger.info("Pipeline stopped")


def run_test_once(logger):
    logger.info("Test mode: running a single fetch-and-save cycle outside market-hours checks")
    bars = fetcher.fetch_symbols(config.SYMBOLS, logger)
    if not bars:
        logger.error("Test fetch returned no usable data")
        return 1

    now = market_calendar.now_ist()
    written = storage.save_latest_bars(
        bars,
        trading_date=None,
        now_ist=now,
        allow_partial=True,
        logger=logger,
    )
    total = sum(written.values())
    if total == 0:
        logger.info(
            "Test cycle complete: fetch succeeded but no new rows were written "
            "(bars may already be present or stale)"
        )
    else:
        logger.info("Test cycle complete: %d row(s) written", total)
    return 0


def main():
    parser = argparse.ArgumentParser(
        description="Collect NSE 1-minute OHLCV data into daily CSV and Parquet files.",
    )
    parser.add_argument(
        "--test-once",
        action="store_true",
        help="Run one fetch-and-save cycle regardless of current IST market hours and exit",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Compact today's CSV files into Parquet and exit",
    )
    args = parser.parse_args()

    logger = setup_logging()

    if args.compact:
        today = market_calendar.now_ist().date()
        try:
            return 0 if storage.compact_day(today, logger) else 1
        except Exception:
            logger.exception("Manual compaction failed")
            return 1

    if args.test_once:
        return run_test_once(logger)

    try:
        run_pipeline(logger)
    except KeyboardInterrupt:
        logger.info("Interrupted; shutting down")
    return 0


if __name__ == "__main__":
    sys.exit(main())