"""Deterministic 1-minute to higher-timeframe resampler & daily reconciliation."""

from __future__ import annotations

import polars as pl

from dhan_bank.config import SUPPORTED_RESAMPLE_TIMEFRAMES


_POLARS_EVERY_MAP = {
    "2m": "2m",
    "3m": "3m",
    "5m": "5m",
    "10m": "10m",
    "15m": "15m",
    "30m": "30m",
    "1h": "1h",
    "1W": "1w",
    "1M": "1mo",
}


def resample_ohlcv(df_1m: pl.DataFrame, timeframe: str) -> pl.DataFrame:
    """Resample validated 1-minute OHLCV data to a target timeframe in Asia/Kolkata."""
    if timeframe not in SUPPORTED_RESAMPLE_TIMEFRAMES:
        raise ValueError(f"Unsupported timeframe '{timeframe}'. Choose from {SUPPORTED_RESAMPLE_TIMEFRAMES}")
    if df_1m.is_empty():
        return df_1m

    every = _POLARS_EVERY_MAP[timeframe]
    return (
        df_1m.sort("timestamp")
        .with_columns(pl.col("timestamp").dt.convert_time_zone("Asia/Kolkata"))
        .group_by_dynamic("timestamp", every=every, group_by="symbol", closed="left", label="left")
        .agg(
            [
                pl.col("open").first().alias("open"),
                pl.col("high").max().alias("high"),
                pl.col("low").min().alias("low"),
                pl.col("close").last().alias("close"),
                pl.col("volume").sum().alias("volume"),
                pl.col("open_interest").last().alias("open_interest"),
            ]
        )
        .with_columns(pl.col("timestamp").dt.convert_time_zone("UTC"))
        .sort(["symbol", "timestamp"])
    )


def reconcile_daily_vs_intraday(df_daily: pl.DataFrame, df_1m: pl.DataFrame) -> pl.DataFrame:
    """Compare independently sourced daily candles against aggregated 1-minute candles."""
    agg_daily = (
        df_1m.with_columns(pl.col("timestamp").dt.convert_time_zone("Asia/Kolkata").dt.date().alias("trade_date"))
        .group_by(["symbol", "trade_date"])
        .agg(
            [
                pl.col("open").first().alias("agg_open"),
                pl.col("high").max().alias("agg_high"),
                pl.col("low").min().alias("agg_low"),
                pl.col("close").last().alias("agg_close"),
                pl.col("volume").sum().alias("agg_volume"),
            ]
        )
    )
    daily = df_daily.with_columns(
        pl.col("timestamp").dt.convert_time_zone("Asia/Kolkata").dt.date().alias("trade_date")
    )
    return daily.join(agg_daily, on=["symbol", "trade_date"], how="inner").with_columns(
        (pl.col("close") - pl.col("agg_close")).abs().alias("close_diff")
    )
