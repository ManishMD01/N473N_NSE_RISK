import math
import time
from datetime import datetime

import pandas as pd

import config
from src import market_calendar


def _build_row(symbol, frame, bar_timestamp, ingested_at, logger):
    try:
        values = {
            name: float(frame[name].iloc[-1])
            for name in ("Open", "High", "Low", "Close", "Volume")
        }
    except (KeyError, IndexError, TypeError, ValueError):
        logger.warning("Skipped %s: incomplete latest bar", symbol)
        return None

    if not all(math.isfinite(value) for value in values.values()):
        logger.warning("Skipped %s: non-finite values in latest bar", symbol)
        return None
    if values["Close"] <= 0 or values["Volume"] < 0:
        logger.warning("Skipped %s: invalid close or volume in latest bar", symbol)
        return None
    if min(values["Open"], values["High"], values["Low"]) <= 0:
        logger.warning("Skipped %s: invalid price in latest bar", symbol)
        return None
    if values["High"] < values["Low"]:
        logger.warning("Skipped %s: high below low in latest bar", symbol)
        return None

    row = pd.DataFrame(
        [
            {
                "timestamp": bar_timestamp.isoformat(),
                "symbol": symbol,
                "open": values["Open"],
                "high": values["High"],
                "low": values["Low"],
                "close": values["Close"],
                "volume": values["Volume"],
                "ingested_at_ist": ingested_at.isoformat(),
            }
        ],
        columns=config.CSV_COLUMNS,
    )
    return row


def _display_path(path):
    try:
        return path.relative_to(config.BASE_DIR)
    except ValueError:
        return path


def _read_existing_frame(path, logger):
    if not path.exists() or path.stat().st_size == 0:
        return None

    try:
        frame = pd.read_csv(path)
    except Exception as exc:
        logger.error("Cannot read existing CSV %s: %s", path, exc)
        return None

    actual_columns = set(frame.columns)
    expected_columns = set(config.CSV_COLUMNS)
    missing = expected_columns - actual_columns
    extra = actual_columns - expected_columns
    if missing or extra:
        logger.error(
            "Existing CSV %s does not match the schema (missing=%s, extra=%s); refusing to append",
            path,
            sorted(missing),
            sorted(extra),
        )
        return None

    if list(frame.columns) != config.CSV_COLUMNS:
        frame = frame[config.CSV_COLUMNS]
        temp_path = path.with_name(path.name + ".tmp")
        try:
            frame.to_csv(temp_path, index=False)
            temp_path.replace(path)
        except Exception as exc:
            logger.error("Failed to normalize columns in %s: %s", path, exc)
            temp_path.unlink(missing_ok=True)
            return None
        logger.warning("Normalized column order in %s", path)

    return frame


def _existing_timestamps(frame, logger):
    parsed = pd.to_datetime(
        frame["timestamp"], utc=True, errors="coerce", format="mixed"
    )
    if parsed.isna().all():
        logger.error("Existing CSV contains no valid timestamps")
        return None
    epoch = pd.Timestamp("1970-01-01", tz="UTC")
    seconds = (parsed.dropna() - epoch).dt.total_seconds()
    return {int(value) for value in seconds}


def _existing_keys(frame, logger):
    parsed = pd.to_datetime(
        frame["timestamp"], utc=True, errors="coerce", format="mixed"
    )
    if parsed.isna().all():
        logger.error("Existing CSV contains no valid timestamps")
        return None
    valid = parsed.notna()
    epoch = pd.Timestamp("1970-01-01", tz="UTC")
    seconds = (parsed[valid] - epoch).dt.total_seconds()
    symbols = frame.loc[valid, "symbol"].astype(str)
    return {(str(symbol), int(value)) for symbol, value in zip(symbols, seconds)}


def _atomic_write_csv(frame, path, logger):
    temp_path = path.with_name(path.name + ".tmp")
    try:
        frame.to_csv(temp_path, index=False)
        temp_path.replace(path)
    except Exception:
        temp_path.unlink(missing_ok=True)
        raise


def _legacy_csv_paths(date_dir, combined_name):
    if not date_dir.exists():
        return []
    return sorted(
        path
        for path in date_dir.glob("*.csv")
        if path.name != combined_name
    )


def _row_keys(frame, logger):
    parsed = pd.to_datetime(
        frame["timestamp"], utc=True, errors="coerce", format="mixed"
    )
    valid = parsed.notna()
    epoch = pd.Timestamp("1970-01-01", tz="UTC")
    seconds = (parsed[valid] - epoch).dt.total_seconds()
    symbols = frame.loc[valid, "symbol"].astype(str)
    return {(str(symbol), int(value)) for symbol, value in zip(symbols, seconds)}


def _merge_legacy_frames(trading_date, logger):
    date_dir = config.DATA_DIR / trading_date.isoformat()
    combined_name = config.combined_csv_name(trading_date)
    legacy = _legacy_csv_paths(date_dir, combined_name)
    if not legacy:
        return True

    combined = date_dir / combined_name
    existing = None
    if combined.exists() and combined.stat().st_size > 0:
        existing = _read_existing_frame(combined, logger)
        if existing is None:
            logger.error(
                "Existing combined CSV %s is unreadable or has an invalid schema; refusing to merge legacy files",
                combined,
            )
            return False

    frames = []
    removable = []
    failed = []
    for path in legacy:
        frame = _read_existing_frame(path, logger)
        if frame is None:
            failed.append(path.name)
            continue
        frames.append(frame)
        removable.append(path)

    if frames:
        legacy_keys = set()
        for frame in frames:
            legacy_keys |= _row_keys(frame, logger)

        existing_keys = _row_keys(existing, logger) if existing is not None else None
        if existing_keys is not None and legacy_keys and legacy_keys <= existing_keys:
            if config.REMOVE_LEGACY_FILES:
                if failed:
                    logger.error(
                        "Not removing %d unreadable legacy CSV file(s) for %s: %s",
                        len(failed),
                        trading_date.isoformat(),
                        ", ".join(failed),
                    )
                else:
                    for path in removable:
                        try:
                            path.unlink()
                        except OSError as exc:
                            logger.error("Failed to remove legacy CSV %s: %s", path, exc)
            return True

        merged = pd.concat(
            frames + ([existing] if existing is not None else []),
            ignore_index=True,
        )
        merged["timestamp"] = pd.to_datetime(
            merged["timestamp"],
            utc=True,
            errors="coerce",
            format="mixed",
        )
        valid = merged["timestamp"].notna()
        merged = merged.loc[valid].copy()
        merged["timestamp"] = merged["timestamp"].dt.tz_convert(market_calendar.TZ)
        merged = merged.sort_values(["timestamp", "symbol"], kind="mergesort")
        merged = merged.drop_duplicates(subset=["symbol", "timestamp"], keep="last")
        merged = merged[config.CSV_COLUMNS]
        merged["timestamp"] = merged["timestamp"].map(lambda value: value.isoformat())
        try:
            _atomic_write_csv(merged, combined, logger)
        except Exception as exc:
            logger.error("Failed to write combined CSV %s: %s", combined, exc)
            return False
        logger.info(
            "Migrated %d legacy CSV row(s) for %s into %s",
            sum(len(frame) for frame in frames),
            trading_date.isoformat(),
            combined.name,
        )

    if config.REMOVE_LEGACY_FILES:
        if failed:
            logger.error(
                "Not removing %d unreadable legacy CSV file(s) for %s: %s",
                len(failed),
                trading_date.isoformat(),
                ", ".join(failed),
            )
        else:
            for path in removable:
                try:
                    path.unlink()
                except OSError as exc:
                    logger.error("Failed to remove legacy CSV %s: %s", path, exc)
    return True


def _append_row(symbol, row, bar_timestamp, trading_date, logger):
    date_dir = config.DATA_DIR / trading_date.isoformat()
    path = date_dir / f"{symbol}.csv"

    existing = None
    if path.exists() and path.stat().st_size > 0:
        existing = _read_existing_frame(path, logger)
        if existing is None:
            return 0
        timestamps = _existing_timestamps(existing, logger)
        if timestamps is None:
            return 0
        if int(bar_timestamp.timestamp()) in timestamps:
            logger.info("Skipped %s: bar %s already present", symbol, bar_timestamp.isoformat())
            return 0

    date_dir.mkdir(parents=True, exist_ok=True)
    row.to_csv(
        path,
        mode="a",
        header=not path.exists() or path.stat().st_size == 0,
        index=False,
    )
    if config.DB_ENABLED:
        try:
            import db

            db.upsert_rows(row)
        except Exception as exc:
            logger.error("Failed to write %s to DuckDB: %s", symbol, exc)
    logger.info(
        "Wrote %s bar %s to %s",
        symbol,
        bar_timestamp.isoformat(),
        _display_path(path),
    )
    return 1


def _append_combined(rows, trading_date, logger):
    date_dir = config.DATA_DIR / trading_date.isoformat()
    date_dir.mkdir(parents=True, exist_ok=True)
    if not _merge_legacy_frames(trading_date, logger):
        return {symbol: 0 for symbol in rows}

    path = date_dir / config.combined_csv_name(trading_date)
    keys = set()
    if path.exists() and path.stat().st_size > 0:
        existing = _read_existing_frame(path, logger)
        if existing is None:
            logger.error(
                "Combined CSV %s has an invalid schema; refusing to append",
                path,
            )
            return {symbol: 0 for symbol in rows}
        keys = _existing_keys(existing, logger)
        if keys is None:
            return {symbol: 0 for symbol in rows}

    counts = {symbol: 0 for symbol in rows}
    new_rows = []
    for symbol, (row, bar_timestamp) in rows.items():
        key = (symbol, int(bar_timestamp.timestamp()))
        if key in keys:
            logger.info(
                "Skipped %s: bar %s already present",
                symbol,
                bar_timestamp.isoformat(),
            )
            continue
        keys.add(key)
        counts[symbol] = 1
        new_rows.append(row)

    if not new_rows:
        return counts

    batch = pd.concat(new_rows, ignore_index=True)[config.CSV_COLUMNS]
    try:
        batch.to_csv(
            path,
            mode="a",
            header=not path.exists() or path.stat().st_size == 0,
            index=False,
        )
    except Exception as exc:
        logger.error(
            "Failed to append %d row(s) to %s: %s",
            len(new_rows),
            path,
            exc,
        )
        return {symbol: 0 for symbol in rows}

    if config.DB_ENABLED:
        try:
            import db

            db.upsert_rows(batch)
        except Exception as exc:
            logger.error("Failed to write %d row(s) to DuckDB: %s", len(new_rows), exc)

    logger.info(
        "Wrote %d bar(s) to %s",
        sum(counts.values()),
        _display_path(path),
    )
    return counts


def save_latest_bars(frames, trading_date, now_ist, allow_partial, logger):
    ingested_at = market_calendar.now_ist()
    results = {}
    pending = {}

    for symbol, frame in frames.items():
        if frame is None or frame.empty:
            logger.info("Skipped %s: no data", symbol)
            results[symbol] = 0
            continue

        minute_cutoff = now_ist.replace(second=0, microsecond=0)
        complete = frame[frame.index < minute_cutoff]

        if complete.empty and not allow_partial:
            logger.info("Skipped %s: no completed 1-minute bar yet", symbol)
            results[symbol] = 0
            continue

        source = complete if not complete.empty else frame.tail(1)
        bar_timestamp = source.index[-1]
        bar_date = bar_timestamp.date()

        if trading_date is not None and bar_date != trading_date:
            logger.warning(
                "Skipped %s: latest bar %s is outside %s",
                symbol,
                bar_timestamp.isoformat(),
                trading_date.isoformat(),
            )
            results[symbol] = 0
            continue

        row = _build_row(
            symbol,
            source,
            bar_timestamp,
            ingested_at,
            logger,
        )
        if row is None:
            results[symbol] = 0
            continue

        target_date = trading_date or bar_date
        pending.setdefault(target_date, {})[symbol] = (row, bar_timestamp)

    for date, rows in pending.items():
        if config.COMBINED_FILES:
            counts = _append_combined(rows, date, logger)
        else:
            counts = {
                symbol: _append_row(symbol, row, bar_timestamp, date, logger)
                for symbol, (row, bar_timestamp) in rows.items()
            }
        results.update(counts)

    return results


def _mark_compacted(trading_date):
    marker_dir = config.DATA_DIR / ".compacted"
    marker_dir.mkdir(parents=True, exist_ok=True)
    marker = marker_dir / f"{trading_date.isoformat()}.done"
    marker.write_text(datetime.now(market_calendar.TZ).isoformat(), encoding="utf-8")


def is_compacted(trading_date):
    marker = config.DATA_DIR / ".compacted" / f"{trading_date.isoformat()}.done"
    return marker.exists()


def compact_day(trading_date, logger):
    started = time.perf_counter()
    date_dir = config.DATA_DIR / trading_date.isoformat()
    csv_paths = sorted(date_dir.glob("*.csv")) if date_dir.exists() else []

    if not csv_paths:
        logger.info("No CSV files to compact for %s", trading_date.isoformat())
        _mark_compacted(trading_date)
        return True

    if config.COMBINED_FILES:
        if not _merge_legacy_frames(trading_date, logger):
            logger.error(
                "Compaction for %s aborted: legacy CSV merge failed",
                trading_date.isoformat(),
            )
            return False

        combined_name = config.combined_csv_name(trading_date)
        parquet_name = config.combined_parquet_name(trading_date)
        combined = date_dir / combined_name
        parquet_path = date_dir / parquet_name
        if not combined.exists() or combined.stat().st_size == 0:
            logger.error("No combined CSV to compact for %s", trading_date.isoformat())
            return False

        try:
            frame = pd.read_csv(combined)
            missing = [
                column for column in config.CSV_COLUMNS if column not in frame.columns
            ]
            if missing:
                raise ValueError(f"missing columns {missing}")

            frame["timestamp"] = pd.to_datetime(
                frame["timestamp"],
                utc=True,
                errors="coerce",
                format="mixed",
            )
            frame = frame.dropna(
                subset=["timestamp", "symbol", "open", "high", "low", "close", "volume"]
            )
            frame["timestamp"] = frame["timestamp"].dt.tz_convert(market_calendar.TZ)
            frame = frame.sort_values(["timestamp", "symbol"], kind="mergesort")

            before = len(frame)
            frame = frame.drop_duplicates(subset=["symbol", "timestamp"], keep="last")
            duplicates_removed = before - len(frame)
            frame = frame[config.CSV_COLUMNS]

            frame.to_parquet(
                parquet_path,
                index=False,
                compression=config.PARQUET_COMPRESSION,
            )
            if config.REMOVE_LEGACY_FILES:
                for path in _legacy_csv_paths(date_dir, combined_name):
                    try:
                        path.unlink()
                    except OSError as exc:
                        logger.error("Failed to remove legacy CSV %s: %s", path, exc)
                for legacy_parquet in sorted(date_dir.glob("*.parquet")):
                    if legacy_parquet.name != parquet_name:
                        try:
                            legacy_parquet.unlink()
                        except OSError as exc:
                            logger.error(
                                "Failed to remove legacy Parquet %s: %s",
                                legacy_parquet,
                                exc,
                            )

            _mark_compacted(trading_date)
            logger.info(
                "End-of-day compaction complete for %s: %d rows (%d duplicates removed) -> %s in %.2fs",
                trading_date.isoformat(),
                len(frame),
                duplicates_removed,
                parquet_path.name,
                time.perf_counter() - started,
            )
            return True
        except Exception as exc:
            logger.error(
                "Failed to compact %s for %s: %s",
                combined.name,
                trading_date.isoformat(),
                exc,
            )
            return False

    total_rows = 0
    duplicates_removed = 0
    failures = 0

    for csv_path in csv_paths:
        symbol = csv_path.stem
        parquet_path = date_dir / f"{symbol}.parquet"
        try:
            frame = pd.read_csv(csv_path)
            missing = [column for column in config.CSV_COLUMNS if column not in frame.columns]
            if missing:
                logger.error(
                    "Cannot compact %s: missing columns %s",
                    csv_path.name,
                    missing,
                )
                failures += 1
                continue

            frame["timestamp"] = pd.to_datetime(
                frame["timestamp"],
                utc=True,
                errors="coerce",
                format="mixed",
            )
            frame = frame.dropna(
                subset=["timestamp", "symbol", "open", "high", "low", "close", "volume"]
            )
            frame["timestamp"] = frame["timestamp"].dt.tz_convert(market_calendar.TZ)
            frame = frame.sort_values("timestamp", kind="mergesort")

            before = len(frame)
            frame = frame.drop_duplicates(subset=["timestamp"], keep="last")
            duplicates_removed += before - len(frame)
            frame = frame[config.CSV_COLUMNS]

            frame.to_parquet(
                parquet_path,
                index=False,
                compression=config.PARQUET_COMPRESSION,
            )
            total_rows += len(frame)
            logger.info(
                "Compacted %s: %d rows (%d duplicates removed) -> %s",
                symbol,
                len(frame),
                before - len(frame),
                parquet_path.name,
            )
        except Exception as exc:
            logger.error("Failed to compact %s: %s", csv_path.name, exc)
            failures += 1

    duration = time.perf_counter() - started

    if failures == 0:
        _mark_compacted(trading_date)
        logger.info(
            "End-of-day compaction complete for %s: %d symbols, %d rows, %d duplicates removed in %.2fs",
            trading_date.isoformat(),
            len(csv_paths),
            total_rows,
            duplicates_removed,
            duration,
        )
        return True

    logger.error(
        "Compaction for %s finished with %d failure(s)",
        trading_date.isoformat(),
        failures,
    )
    return False