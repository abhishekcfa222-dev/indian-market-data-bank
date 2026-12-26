"""Free NSE historical OHLCV client via yfinance (zero cost, no API key required)."""

from __future__ import annotations

from datetime import date
import polars as pl
import yfinance as yf

from dhan_bank.config import InstrumentSpec

_YF_SYMBOL_MAP = {
    "NIFTY 50": "^NSEI",
    "NIFTY BANK": "^NSEBANK",
    "INDIA VIX": "^INDIAVIX",
    "NIFTY 500": "^CRSLDX",
    "NIFTY IT": "^CNXIT",
    "NIFTY PHARMA": "^CNXPHARMA",
    "NIFTY AUTO": "^CNXAUTO",
    "NIFTY FMCG": "^CNXFMCG",
    "NIFTY METAL": "^CNXMETAL",
    "NIFTY REALTY": "^CNXREALTY",
    "NIFTY ENERGY": "^CNXENERGY",
    "NIFTY FIN SERVICE": "^CNXFIN",
    "NIFTY PSU BANK": "^CNXPSUBANK",
    "NIFTY MEDIA": "^CNXMEDIA",
}


def to_yf_ticker(spec: InstrumentSpec) -> str:
    if spec.symbol in _YF_SYMBOL_MAP:
        return _YF_SYMBOL_MAP[spec.symbol]
    if spec.exchange_segment == "NSE_EQ":
        return f"{spec.symbol}.NS"
    return spec.symbol


class NSEFreeClient:
    """Zero-cost historical OHLCV fetcher for NSE equities and indices."""

    def fetch_daily(self, spec: InstrumentSpec, from_date: date, to_date: date) -> pl.DataFrame:
        ticker = to_yf_ticker(spec)
        pdf = yf.download(
            ticker,
            start=from_date.isoformat(),
            end=to_date.isoformat(),
            interval="1d",
            progress=False,
            auto_adjust=True,
        )
        if pdf.empty:
            return pl.DataFrame()
        pdf = pdf.reset_index()
        # Flatten MultiIndex columns if present
        if hasattr(pdf.columns, "levels"):
            pdf.columns = [c[0] if isinstance(c, tuple) else c for c in pdf.columns]
        return pl.DataFrame(
            {
                "symbol": [spec.symbol] * len(pdf),
                "timestamp": pl.Series(pdf["Date"]).cast(pl.Datetime("us", "UTC")),
                "open": pl.Series(pdf["Open"], dtype=pl.Float64),
                "high": pl.Series(pdf["High"], dtype=pl.Float64),
                "low": pl.Series(pdf["Low"], dtype=pl.Float64),
                "close": pl.Series(pdf["Close"], dtype=pl.Float64),
                "volume": pl.Series(pdf["Volume"].fillna(0).astype("int64"), dtype=pl.Int64),
                "open_interest": [0] * len(pdf),
            }
        ).sort("timestamp")
