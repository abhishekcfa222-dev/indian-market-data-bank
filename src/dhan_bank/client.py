"""Read-only DhanHQ Historical Data API v2 client with rate limiting and retries."""

from __future__ import annotations

import os
import time
from datetime import date, timedelta
from typing import Any

import httpx
import polars as pl

from dhan_bank.config import (
    DAILY_ENDPOINT,
    DEFAULT_RATE_LIMIT_PER_SEC,
    DHAN_BASE_URL,
    INTRADAY_ENDPOINT,
    INTRADAY_MAX_DAYS_PER_REQUEST,
    InstrumentSpec,
)


class RateLimiter:
    """Simple deterministic token-bucket rate limiter."""

    def __init__(self, calls_per_second: float = DEFAULT_RATE_LIMIT_PER_SEC) -> None:
        self.min_interval = 1.0 / calls_per_second
        self._last_call = 0.0

    def wait(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_call
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_call = time.monotonic()


class DhanHistoricalClient:
    """Strictly read-only historical OHLCV client. No order/trading endpoints."""

    def __init__(
        self,
        access_token: str | None = None,
        rate_limit_per_sec: float = DEFAULT_RATE_LIMIT_PER_SEC,
        timeout: float = 30.0,
        max_retries: int = 4,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        token = access_token or os.environ.get("DHAN_ACCESS_TOKEN_V4") or os.environ.get("DHAN_ACCESS_TOKEN_V3") or os.environ.get("DHAN_ACCESS_TOKEN_V2") or os.environ.get("DHAN_ACCESS_TOKEN", "")
        if not token:
            raise ValueError("DHAN_ACCESS_TOKEN must be provided via env or argument.")
        self._headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "access-token": token,
        }
        self._rate_limiter = RateLimiter(rate_limit_per_sec)
        self._max_retries = max_retries
        self._client = httpx.Client(
            base_url=DHAN_BASE_URL,
            timeout=timeout,
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> DhanHistoricalClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _post_with_retry(self, endpoint: str, payload: dict[str, Any]) -> dict[str, Any]:
        backoff = 1.0
        for attempt in range(self._max_retries + 1):
            self._rate_limiter.wait()
            resp = self._client.post(endpoint, headers=self._headers, json=payload)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code in (429, 500, 502, 503, 504) and attempt < self._max_retries:
                time.sleep(backoff)
                backoff *= 2.0
                continue
            resp.raise_for_status()
        raise RuntimeError(f"Exhausted retries for {endpoint}")

    @staticmethod
    def _to_dataframe(data: dict[str, Any], symbol: str) -> pl.DataFrame:
        timestamps = data.get("timestamp", [])
        if not timestamps:
            return pl.DataFrame(
                schema={
                    "symbol": pl.Utf8,
                    "timestamp": pl.Datetime("us", "UTC"),
                    "open": pl.Float64,
                    "high": pl.Float64,
                    "low": pl.Float64,
                    "close": pl.Float64,
                    "volume": pl.Int64,
                    "open_interest": pl.Int64,
                }
            )
        oi = data.get("open_interest") or [0] * len(timestamps)
        return pl.DataFrame(
            {
                "symbol": [symbol] * len(timestamps),
                "timestamp": pl.from_epoch(pl.Series(timestamps, dtype=pl.Float64).cast(pl.Int64), time_unit="s").dt.replace_time_zone("UTC").dt.cast_time_unit("us"),
                "open": pl.Series(data["open"], dtype=pl.Float64),
                "high": pl.Series(data["high"], dtype=pl.Float64),
                "low": pl.Series(data["low"], dtype=pl.Float64),
                "close": pl.Series(data["close"], dtype=pl.Float64),
                "volume": pl.Series(data["volume"], dtype=pl.Float64).cast(pl.Int64),
                "open_interest": pl.Series(oi, dtype=pl.Float64).cast(pl.Int64),
            }
        )

    def fetch_daily(self, spec: InstrumentSpec, from_date: date, to_date: date) -> pl.DataFrame:
        payload = {
            "securityId": spec.security_id,
            "exchangeSegment": spec.exchange_segment,
            "instrument": spec.instrument,
            "expiryCode": 0,
            "oi": "false",
            "fromDate": from_date.isoformat(),
            "toDate": to_date.isoformat(),
        }
        data = self._post_with_retry(DAILY_ENDPOINT, payload)
        return self._to_dataframe(data, spec.symbol)

    def fetch_intraday_1m(self, spec: InstrumentSpec, from_date: date, to_date: date) -> pl.DataFrame:
        """Fetch 1-minute candles in <=90-day chunks."""
        frames: list[pl.DataFrame] = []
        cursor = from_date
        while cursor < to_date:
            chunk_end = min(cursor + timedelta(days=INTRADAY_MAX_DAYS_PER_REQUEST), to_date)
            payload = {
                "securityId": spec.security_id,
                "exchangeSegment": spec.exchange_segment,
                "instrument": spec.instrument,
                "interval": "1",
                "oi": "false",
                "fromDate": f"{cursor.isoformat()} 09:15:00",
                "toDate": f"{chunk_end.isoformat()} 15:30:00",
            }
            data = self._post_with_retry(INTRADAY_ENDPOINT, payload)
            df = self._to_dataframe(data, spec.symbol)
            if df.height > 0:
                frames.append(df)
            cursor = chunk_end
        if not frames:
            return self._to_dataframe({}, spec.symbol)
        return pl.concat(frames).unique(subset=["symbol", "timestamp"]).sort("timestamp")
