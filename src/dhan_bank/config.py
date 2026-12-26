"""Non-sensitive configuration, constants, and pilot universe definitions."""

from dataclasses import dataclass
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
UTC = ZoneInfo("UTC")

DHAN_BASE_URL = "https://api.dhan.co/v2"
DAILY_ENDPOINT = "/charts/historical"
INTRADAY_ENDPOINT = "/charts/intraday"

# Conservative client-side rate limit (Dhan ceiling is 5 req/sec, 100k/day)
DEFAULT_RATE_LIMIT_PER_SEC = 3.0
INTRADAY_MAX_DAYS_PER_REQUEST = 90
INTRADAY_MAX_LOOKBACK_YEARS = 5

SUPPORTED_RESAMPLE_TIMEFRAMES = ("2m", "3m", "5m", "10m", "15m", "30m", "1h", "1W", "1M")


@dataclass(frozen=True)
class InstrumentSpec:
    symbol: str
    security_id: str
    exchange_segment: str
    instrument: str
    asset_class: str  # "equities" | "indices"


# Pilot universe (Phase D2) — security IDs verified against Dhan Instrument Master before D2 run
PILOT_UNIVERSE: tuple[InstrumentSpec, ...] = (
    InstrumentSpec("RELIANCE", "2885", "NSE_EQ", "EQUITY", "equities"),
    InstrumentSpec("TCS", "11536", "NSE_EQ", "EQUITY", "equities"),
    InstrumentSpec("HDFCBANK", "1333", "NSE_EQ", "EQUITY", "equities"),
    InstrumentSpec("INFY", "1594", "NSE_EQ", "EQUITY", "equities"),
    InstrumentSpec("ICICIBANK", "4963", "NSE_EQ", "EQUITY", "equities"),
    InstrumentSpec("NIFTY 50", "13", "IDX_I", "INDEX", "indices"),
)
