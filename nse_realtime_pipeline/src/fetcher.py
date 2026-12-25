import random
import time

import pandas as pd
import yfinance as yf

import config
from src import market_calendar


class FetchError(Exception):
    pass


def _detect_ticker_level(columns, symbols):
    symbol_set = set(symbols)
    for level in range(columns.nlevels):
        if set(columns.get_level_values(level)) & symbol_set:
            return level
    return None


def _clean_frame(frame, symbol, logger):
    if frame is None or frame.empty:
        logger.warning("Skipped %s: empty response from provider", symbol)
        return None

    frame = frame.copy()
    if not isinstance(frame.index, pd.DatetimeIndex):
        parsed = pd.to_datetime(frame.index, errors="coerce")
        if parsed.isna().all():
            logger.warning("Skipped %s: invalid timestamps", symbol)
            return None
        frame.index = parsed

    if frame.index.tz is None:
        frame.index = frame.index.tz_localize(
            market_calendar.TZ,
            ambiguous="NaT",
            nonexistent="shift_forward",
        )
    else:
        frame.index = frame.index.tz_convert(market_calendar.TZ)
    frame.index.name = "timestamp"

    canonical = {}
    for column in frame.columns:
        lowered = str(column).strip().lower()
        if lowered == "open" and "Open" not in canonical:
            canonical["Open"] = column
        elif lowered == "high" and "High" not in canonical:
            canonical["High"] = column
        elif lowered == "low" and "Low" not in canonical:
            canonical["Low"] = column
        elif lowered == "close" and "Close" not in canonical:
            canonical["Close"] = column
        elif lowered == "volume" and "Volume" not in canonical:
            canonical["Volume"] = column

    if "Close" not in canonical:
        for column in frame.columns:
            if str(column).strip().lower() == "adj close":
                canonical["Close"] = column
                break

    required = ["Open", "High", "Low", "Close", "Volume"]
    if any(name not in canonical for name in required):
        logger.warning("Skipped %s: missing OHLCV columns", symbol)
        return None

    rename = {canonical[name]: name for name in required}
    clean = frame.rename(columns=rename)[required].copy()
    clean = clean.apply(pd.to_numeric, errors="coerce")
    clean = clean.dropna(subset=required)
    clean = clean[clean["Close"] > 0]
    clean = clean[clean["Volume"] >= 0]
    clean = clean[~clean.index.duplicated(keep="last")]
    clean = clean.sort_index()

    if clean.empty:
        logger.warning("Skipped %s: no valid OHLCV rows", symbol)
        return None
    return clean


def _split_tickers(frame, symbols, logger):
    result = {}

    if isinstance(frame.columns, pd.MultiIndex):
        ticker_level = _detect_ticker_level(frame.columns, symbols)
        if ticker_level is None:
            logger.error("Unrecognized MultiIndex columns from provider: %s", frame.columns.tolist()[:8])
            return result

        available = set(frame.columns.get_level_values(ticker_level))
        for symbol in symbols:
            if symbol not in available:
                logger.warning("Skipped %s: no data returned by provider", symbol)
                continue
            try:
                if ticker_level == 0:
                    symbol_frame = frame[symbol]
                else:
                    symbol_frame = frame.xs(symbol, axis=1, level=ticker_level)
            except KeyError:
                logger.warning("Skipped %s: missing ticker block", symbol)
                continue
            cleaned = _clean_frame(symbol_frame, symbol, logger)
            if cleaned is not None and not cleaned.empty:
                result[symbol] = cleaned
        return result

    if len(symbols) != 1:
        logger.error("Expected MultiIndex columns for %d symbols, got flat columns", len(symbols))
        return result

    cleaned = _clean_frame(frame, symbols[0], logger)
    if cleaned is not None:
        result[symbols[0]] = cleaned
    return result


def fetch_symbols(symbols, logger):
    unique_symbols = list(dict.fromkeys(symbols))
    if not unique_symbols:
        logger.warning("Watchlist is empty")
        return {}

    last_error = None

    for attempt in range(1, config.MAX_FETCH_ATTEMPTS + 1):
        started = time.perf_counter()
        try:
            frame = yf.download(
                tickers=unique_symbols,
                period=config.DOWNLOAD_PERIOD,
                interval=config.DOWNLOAD_INTERVAL,
                group_by=config.DOWNLOAD_GROUP_BY,
                threads=config.DOWNLOAD_THREADS,
                progress=False,
                auto_adjust=False,
                actions=False,
                timeout=config.DOWNLOAD_TIMEOUT_SECONDS,
            )
            elapsed = time.perf_counter() - started

            if frame is None or frame.empty:
                raise FetchError("empty response from provider")

            result = _split_tickers(frame, unique_symbols, logger)
            if not result:
                raise FetchError("response contained no usable symbols")

            rows = sum(len(symbol_frame) for symbol_frame in result.values())
            logger.info(
                "Batch fetch completed in %.2fs: %d/%d symbols, %d rows",
                elapsed,
                len(result),
                len(unique_symbols),
                rows,
            )
            return result
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Fetch attempt %d/%d failed after %.2fs: %s",
                attempt,
                config.MAX_FETCH_ATTEMPTS,
                time.perf_counter() - started,
                exc,
            )
            if attempt < config.MAX_FETCH_ATTEMPTS:
                delay = min(
                    config.RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)),
                    config.RETRY_MAX_DELAY_SECONDS,
                )
                lowered = str(exc).lower()
                if "429" in lowered or "too many requests" in lowered:
                    delay *= 2
                delay = min(delay, config.RETRY_MAX_DELAY_SECONDS) + random.uniform(0, 0.5)
                logger.info("Retrying batch in %.1fs", delay)
                time.sleep(delay)

    logger.error("Batch fetch failed after %d attempts: %s", config.MAX_FETCH_ATTEMPTS, last_error)
    return {}