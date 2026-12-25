import time

import config

try:
    from nsepython import nse_eq
except Exception:
    nse_eq = None


def _symbol_to_nse(symbol):
    """Convert 'RELIANCE.NS' -> 'RELIANCE' for NSEIndia lookup."""
    if symbol.endswith(".NS"):
        return symbol[:-3]
    return symbol


def fetch_quote(symbol, logger):
    """Fetch bid/ask/qty snapshot for a single symbol via NSEPython.

    Returns a dict with keys bid_price, ask_price, bid_qty, ask_qty,
    last_traded_qty, or None on failure.
    """
    if nse_eq is None:
        logger.warning("NSEPython not available; cannot fetch quote for %s", symbol)
        return None

    nse_symbol = _symbol_to_nse(symbol)
    try:
        data = nse_eq(nse_symbol)
        if not data or not isinstance(data, dict):
            logger.warning("NSEPython returned no data for %s", symbol)
            return None

        # NSEIndia market depth fields (buy/sell order book)
        buy_price1 = data.get("buyPrice1")
        sell_price1 = data.get("sellPrice1")
        buy_qty1 = data.get("buyQuantity1")
        sell_qty1 = data.get("sellQuantity1")
        last_qty = data.get("quantityTraded") or data.get("totalTradedVolume")

        return {
            "symbol": symbol,
            "bid_price": float(buy_price1) if buy_price1 is not None else None,
            "ask_price": float(sell_price1) if sell_price1 is not None else None,
            "bid_qty": float(buy_qty1) if buy_qty1 is not None else None,
            "ask_qty": float(sell_qty1) if sell_qty1 is not None else None,
            "last_traded_qty": float(last_qty) if last_qty is not None else None,
        }
    except Exception as exc:
        logger.error("NSEPython quote failed for %s: %s", symbol, exc)
        return None


def fetch_all_quotes(symbols, logger):
    """Fetch quotes for all symbols with a small delay between requests."""
    results = {}
    for i, symbol in enumerate(symbols):
        if i > 0:
            time.sleep(config.NSEPYTHON_DELAY_SECONDS)
        quote = fetch_quote(symbol, logger)
        if quote is not None:
            results[symbol] = quote
    return results
