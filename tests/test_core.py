"""Unit tests for dhan_bank using synthetic fixtures (zero credentials required)."""

from datetime import date, datetime, timezone
from pathlib import Path
import httpx
import polars as pl

from dhan_bank.checkpoint import CheckpointManager
from dhan_bank.client import DhanHistoricalClient
from dhan_bank.config import InstrumentSpec
from dhan_bank.resample import reconcile_daily_vs_intraday, resample_ohlcv
from dhan_bank.storage import sha256_file, write_parquet_zstd
from dhan_bank.validator import validate_ohlcv


def _sample_1m_df() -> pl.DataFrame:
    # 09:15 to 09:19 IST = 03:45 to 03:49 UTC
    ts = [
        datetime(2026, 1, 2, 3, 45, tzinfo=timezone.utc),
        datetime(2026, 1, 2, 3, 46, tzinfo=timezone.utc),
        datetime(2026, 1, 2, 3, 47, tzinfo=timezone.utc),
        datetime(2026, 1, 2, 3, 48, tzinfo=timezone.utc),
        datetime(2026, 1, 2, 3, 49, tzinfo=timezone.utc),
    ]
    return pl.DataFrame(
        {
            "symbol": ["RELIANCE"] * 5,
            "timestamp": ts,
            "open": [100.0, 101.0, 102.0, 101.5, 103.0],
            "high": [101.5, 102.5, 103.0, 103.5, 104.0],
            "low": [99.5, 100.5, 101.0, 101.0, 102.5],
            "close": [101.0, 102.0, 101.5, 103.0, 103.5],
            "volume": [1000, 1200, 800, 1500, 2000],
            "open_interest": [0, 0, 0, 0, 0],
        }
    )


def test_validator_passes_clean_data() -> None:
    df = _sample_1m_df()
    report = validate_ohlcv(df, "RELIANCE")
    assert report.passed is True
    assert report.row_count == 5
    assert report.duplicate_timestamps == 0
    assert report.invalid_ohlc_bars == 0


def test_validator_flags_invalid_ohlc_without_mutating() -> None:
    df = _sample_1m_df().with_columns(
        pl.when(pl.col("open") == 100.0).then(90.0).otherwise(pl.col("high")).alias("high")
    )
    report = validate_ohlcv(df, "RELIANCE")
    assert report.passed is False
    assert report.invalid_ohlc_bars == 1
    assert df.height == 5


def test_resample_5m_and_reconcile() -> None:
    df_1m = _sample_1m_df()
    df_5m = resample_ohlcv(df_1m, "5m")
    assert df_5m.height == 1
    row = df_5m.row(0, named=True)
    assert row["open"] == 100.0
    assert row["high"] == 104.0
    assert row["low"] == 99.5
    assert row["close"] == 103.5
    assert row["volume"] == 6500

    df_daily = pl.DataFrame(
        {
            "symbol": ["RELIANCE"],
            "timestamp": [datetime(2026, 1, 2, 3, 45, tzinfo=timezone.utc)],
            "open": [100.0],
            "high": [104.0],
            "low": [99.5],
            "close": [103.5],
            "volume": [6500],
            "open_interest": [0],
        }
    )
    rec = reconcile_daily_vs_intraday(df_daily, df_1m)
    assert rec.height == 1
    assert rec["close_diff"][0] == 0.0


def test_parquet_zstd_and_checkpoint(tmp_path: Path) -> None:
    df = _sample_1m_df()
    pq_path = tmp_path / "test.parquet"
    digest = write_parquet_zstd(df, pq_path)
    assert pq_path.exists()
    assert digest == sha256_file(pq_path)

    ckpt = CheckpointManager(tmp_path / "checkpoints.json")
    assert ckpt.is_done("RELIANCE:daily") is False
    ckpt.mark_done("RELIANCE:daily", {"sha256": digest})
    assert ckpt.is_done("RELIANCE:daily") is True


def test_dhan_client_mock_transport() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "open": [100.0, 101.0],
                "high": [102.0, 103.0],
                "low": [99.0, 100.0],
                "close": [101.0, 102.5],
                "volume": [1000, 1500],
                "timestamp": [1767325500, 1767411900],
                "open_interest": [0, 0],
            },
        )

    transport = httpx.MockTransport(handler)
    spec = InstrumentSpec("RELIANCE", "2885", "NSE_EQ", "EQUITY", "equities")
    with DhanHistoricalClient(access_token="dummy-test-token", rate_limit_per_sec=100.0, transport=transport) as client:
        df = client.fetch_daily(spec, date(2026, 1, 1), date(2026, 1, 5))
    assert df.height == 2
    assert df["symbol"].to_list() == ["RELIANCE", "RELIANCE"]
