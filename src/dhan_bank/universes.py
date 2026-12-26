"""Nifty 50 and major NSE index universes."""

from dhan_bank.config import InstrumentSpec

NIFTY_50_SYMBOLS: tuple[str, ...] = (
    "ADANIENT", "ADANIPORTS", "APOLLOHOSP", "ASIANPAINT", "AXISBANK",
    "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV", "BEL", "BPCL",
    "BHARTIARTL", "BRITANNIA", "CIPLA", "COALINDIA", "DRREDDY",
    "EICHERMOT", "GRASIM", "HCLTECH", "HDFCBANK", "HDFCLIFE",
    "HEROMOTOCO", "HINDALCO", "HINDUNILVR", "ICICIBANK", "INDUSINDBK",
    "INFY", "ITC", "JSWSTEEL", "KOTAKBANK", "LT",
    "M&M", "MARUTI", "NESTLEIND", "NTPC", "ONGC",
    "POWERGRID", "RELIANCE", "SBILIFE", "SHRIRAMFIN", "SBIN",
    "SUNPHARMA", "TCS", "TATACONSUM", "TATAMOTORS", "TATASTEEL",
    "TECHM", "TITAN", "TRENT", "ULTRACEMCO", "WIPRO",
)

MAJOR_INDICES: tuple[InstrumentSpec, ...] = (
    InstrumentSpec("NIFTY 50", "13", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY BANK", "25", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("INDIA VIX", "21", "IDX_I", "INDEX", "indices"),
)


def get_nifty50_universe() -> list[InstrumentSpec]:
    equities = [
        InstrumentSpec(sym, "", "NSE_EQ", "EQUITY", "equities")
        for sym in NIFTY_50_SYMBOLS
    ]
    return equities + list(MAJOR_INDICES)
