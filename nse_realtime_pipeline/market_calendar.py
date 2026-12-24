from datetime import datetime, timedelta

import pytz

from config import (
    MARKET_CLOSE_TIME,
    MARKET_OPEN_TIME,
    NSE_HOLIDAYS,
    TIMEZONE,
)

TZ = pytz.timezone(TIMEZONE)
MARKET_OPEN = datetime.strptime(MARKET_OPEN_TIME, "%H:%M").time()
MARKET_CLOSE = datetime.strptime(MARKET_CLOSE_TIME, "%H:%M").time()


def now_ist():
    return datetime.now(TZ)


def is_weekday(moment):
    return moment.weekday() < 5


def is_holiday(moment):
    return moment.date() in NSE_HOLIDAYS


def is_market_hours(moment):
    local = moment.astimezone(TZ) if moment.tzinfo else TZ.localize(moment)
    return (
        is_weekday(local)
        and not is_holiday(local)
        and MARKET_OPEN <= local.time() < MARKET_CLOSE
    )


def is_market_open(moment):
    return is_market_hours(moment)


def is_trading_day(moment):
    local = moment.astimezone(TZ) if moment.tzinfo else TZ.localize(moment)
    return is_weekday(local) and not is_holiday(local)


def seconds_until_market_open(moment):
    local = moment.astimezone(TZ) if moment.tzinfo else TZ.localize(moment)
    if is_market_open(local):
        return 0.0
    for offset in range(15):
        candidate_day = local.date() + timedelta(days=offset)
        candidate = TZ.localize(datetime.combine(candidate_day, MARKET_OPEN))
        if candidate <= local:
            continue
        if is_weekday(candidate) and not is_holiday(candidate):
            return (candidate - local).total_seconds()
    return max(
        0.0,
        (
            TZ.localize(datetime.combine(local.date() + timedelta(days=1), MARKET_OPEN))
            - local
        ).total_seconds(),
    )


def next_market_open(moment):
    local = moment.astimezone(TZ) if moment.tzinfo else TZ.localize(moment)
    seconds = seconds_until_market_open(local)
    return local + timedelta(seconds=seconds)


def time_to_next_minute(moment):
    local = moment.astimezone(TZ) if moment.tzinfo else TZ.localize(moment)
    next_minute = local.replace(second=0, microsecond=0) + timedelta(minutes=1)
    return max(1.0, (next_minute - local).total_seconds())