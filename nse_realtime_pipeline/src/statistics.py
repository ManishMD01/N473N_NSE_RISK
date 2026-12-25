import math

import pandas as pd

import config
from src import market_calendar


def statistics_csv_name(trading_date):
    return f"NSE_Stock_Statistics_{trading_date.strftime('%d%m%Y')}.csv"


def statistics_parquet_name(trading_date):
    return f"NSE_Stock_Statistics_{trading_date.strftime('%d%m%Y')}.parquet"


def compute_daily_statistics(trading_date, logger):
    date_dir = config.DATA_DIR / trading_date.isoformat()
    combined_name = config.combined_csv_name(trading_date)
    combined_path = date_dir / combined_name

    if not combined_path.exists() or combined_path.stat().st_size == 0:
        logger.warning("No combined CSV for %s; skipping statistics", trading_date.isoformat())
        return False

    try:
        frame = pd.read_csv(combined_path)
        missing = [c for c in config.CSV_COLUMNS if c not in frame.columns]
        if missing:
            logger.error("Cannot compute statistics for %s: missing columns %s", trading_date.isoformat(), missing)
            return False

        frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True, errors="coerce", format="mixed")
        frame = frame.dropna(subset=["timestamp", "symbol", "open", "high", "low", "close", "volume"])
        frame["timestamp"] = frame["timestamp"].dt.tz_convert(market_calendar.TZ)

        stats = []
        for symbol, group in frame.groupby("symbol", sort=True):
            group = group.sort_values("timestamp")
            if group.empty:
                continue
            first_open = float(group["open"].iloc[0])
            last_close = float(group["close"].iloc[-1])
            day_high = float(group["high"].max())
            day_low = float(group["low"].min())
            total_volume = float(group["volume"].sum())
            vwap = float((group["close"] * group["volume"]).sum() / total_volume) if total_volume > 0 else math.nan
            pct_change = float((last_close - first_open) / first_open * 100.0) if first_open > 0 else math.nan

            stats.append({
                "symbol": symbol,
                "date": trading_date.isoformat(),
                "open": first_open,
                "high": day_high,
                "low": day_low,
                "close": last_close,
                "volume": total_volume,
                "vwap": vwap,
                "pct_change": pct_change,
                "bars_count": len(group),
            })

        if not stats:
            logger.warning("No statistic rows computed for %s", trading_date.isoformat())
            return False

        stats_frame = pd.DataFrame(stats, columns=[
            "symbol", "date", "open", "high", "low", "close", "volume", "vwap", "pct_change", "bars_count",
        ])

        stats_csv_path = date_dir / statistics_csv_name(trading_date)
        stats_parquet_path = date_dir / statistics_parquet_name(trading_date)

        stats_frame.to_csv(stats_csv_path, index=False)
        stats_frame.to_parquet(stats_parquet_path, index=False, compression=config.PARQUET_COMPRESSION)

        logger.info(
            "Computed statistics for %s: %d symbol(s) -> %s",
            trading_date.isoformat(),
            len(stats_frame),
            stats_csv_path.name,
        )
        return True
    except Exception as exc:
        logger.error("Failed to compute statistics for %s: %s", trading_date.isoformat(), exc)
        return False
