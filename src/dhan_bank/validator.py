"""Deterministic OHLCV data integrity validation (never silently mutates raw data)."""

from __future__ import annotations

from dataclasses import dataclass, field
import polars as pl


@dataclass
class ValidationReport:
    symbol: str
    row_count: int
    duplicate_timestamps: int = 0
    non_positive_prices: int = 0
    invalid_ohlc_bars: int = 0
    negative_volume: int = 0
    extreme_moves: int = 0
    passed: bool = True
    notes: list[str] = field(default_factory=list)


def validate_ohlcv(df: pl.DataFrame, symbol: str, extreme_move_pct: float = 0.25) -> ValidationReport:
    """Validate OHLCV DataFrame without modifying or dropping observations."""
    if df.is_empty():
        return ValidationReport(symbol=symbol, row_count=0, passed=True, notes=["Empty dataset"])

    dups = df.height - df.select("timestamp").n_unique()
    non_pos = df.filter(
        (pl.col("open") <= 0)
        | (pl.col("high") <= 0)
        | (pl.col("low") <= 0)
        | (pl.col("close") <= 0)
    ).height
    invalid_ohlc = df.filter(
        (pl.col("high") < pl.col("low"))
        | (pl.col("high") < pl.col("open"))
        | (pl.col("high") < pl.col("close"))
        | (pl.col("low") > pl.col("open"))
        | (pl.col("low") > pl.col("close"))
    ).height
    neg_vol = df.filter(pl.col("volume") < 0).height

    sorted_df = df.sort("timestamp")
    returns = sorted_df.select((pl.col("close") / pl.col("close").shift(1) - 1.0).abs().alias("abs_ret"))
    extreme = returns.filter(pl.col("abs_ret") > extreme_move_pct).height

    passed = (dups == 0) and (non_pos == 0) and (invalid_ohlc == 0) and (neg_vol == 0)
    notes: list[str] = []
    if extreme > 0:
        notes.append(f"{extreme} bars with >{extreme_move_pct:.0%} move flagged for review (retained).")

    return ValidationReport(
        symbol=symbol,
        row_count=df.height,
        duplicate_timestamps=dups,
        non_positive_prices=non_pos,
        invalid_ohlc_bars=invalid_ohlc,
        negative_volume=neg_vol,
        extreme_moves=extreme,
        passed=passed,
        notes=notes,
    )
