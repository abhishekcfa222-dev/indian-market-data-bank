"""Full Nifty 500 + Indices 5-year 1-minute OHLCV downloader via DhanHQ."""

from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

import httpx
import polars as pl
from huggingface_hub import HfApi

from dhan_bank.checkpoint import CheckpointManager
from dhan_bank.client import DhanHistoricalClient
from dhan_bank.config import INTRADAY_MAX_LOOKBACK_YEARS, InstrumentSpec
from dhan_bank.storage import HFBucketStorage, write_parquet_zstd
from dhan_bank.validator import validate_ohlcv

SCRIP_MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"


def load_dhan_universe(symbols_file: Path = Path("configs/nifty500_symbols.txt")) -> list[InstrumentSpec]:
    target_syms = {s.strip() for s in symbols_file.read_text(encoding="utf-8").splitlines() if s.strip()}
    resp = httpx.get(SCRIP_MASTER_URL, timeout=60.0, follow_redirects=True)
    resp.raise_for_status()
    df = pl.read_csv(resp.content, ignore_errors=True)

    eq_df = df.filter(
        (pl.col("SEM_EXM_EXCH_ID") == "NSE")
        & (pl.col("SEM_SEGMENT") == "E")
        & (pl.col("SEM_SERIES") == "EQ")
        & (pl.col("SEM_TRADING_SYMBOL").is_in(list(target_syms)))
    ).select(["SEM_TRADING_SYMBOL", "SEM_SMST_SECURITY_ID"]).unique(subset=["SEM_TRADING_SYMBOL"])

    specs = [
        InstrumentSpec(row["SEM_TRADING_SYMBOL"], str(row["SEM_SMST_SECURITY_ID"]), "NSE_EQ", "EQUITY", "equities")
        for row in eq_df.iter_rows(named=True)
    ]

    indices = [
        InstrumentSpec("NIFTY 50", "13", "IDX_I", "INDEX", "indices"),
        InstrumentSpec("NIFTY BANK", "25", "IDX_I", "INDEX", "indices"),
        InstrumentSpec("INDIA VIX", "21", "IDX_I", "INDEX", "indices"),
        InstrumentSpec("NIFTY FIN SERVICE", "27", "IDX_I", "INDEX", "indices"),
        InstrumentSpec("NIFTY MIDCAP SELECT", "442", "IDX_I", "INDEX", "indices"),
    ]
    return specs + indices


def run_dhan_1m_all(
    bucket_id: str = "Lokiatomic1/indian-market-data",
    scratch_dir: Path = Path("/home/antigravity/indian-market-data-bank/tmp/dhan_1m_all"),
) -> None:
    hf_token = os.environ["HF_TOKEN"]
    api = HfApi(token=hf_token)
    storage = HFBucketStorage(bucket_id=bucket_id, token=hf_token)
    ckpt = CheckpointManager(scratch_dir / "checkpoints.json")

    existing_paths = {
        getattr(f, "path", "")
        for f in api.list_bucket_tree(bucket_id, recursive=True)
        if getattr(f, "type", "") == "file"
    }

    universe = load_dhan_universe()
    print(f"Mapped {len(universe)} instruments from Dhan Scrip Master.")

    today = date.today()
    start = today - timedelta(days=365 * INTRADAY_MAX_LOOKBACK_YEARS)
    succeeded = 0
    skipped = 0
    failed: list[str] = []

    with DhanHistoricalClient(access_token=os.environ.get("DHAN_ACCESS_TOKEN_V5") or None) as client:
        for i, spec in enumerate(universe, 1):
            remote_pq = f"raw/dhan/{spec.asset_class}/1minute/symbol={spec.symbol}/data.parquet"
            key = f"{spec.symbol}:1minute:dhan"
            if ckpt.is_done(key) or remote_pq in existing_paths:
                skipped += 1
                if not ckpt.is_done(key):
                    ckpt.mark_done(key, {"status": "already_in_bucket"})
                continue
            try:
                df = client.fetch_intraday_1m(spec, start, today)
                if df.is_empty():
                    failed.append(spec.symbol)
                    continue
                rep = validate_ohlcv(df, spec.symbol)
                local_pq = scratch_dir / f"{spec.symbol}_1m.parquet"
                digest = write_parquet_zstd(df, local_pq)
                storage.upload_and_verify(local_pq, remote_pq, delete_local=True)
                ckpt.mark_done(key, {"rows": rep.row_count, "passed": rep.passed, "sha256": digest})
                succeeded += 1
                if i % 10 == 0 or spec.asset_class == "indices":
                    print(f"[{i}/{len(universe)}] [{spec.symbol}] 1m rows={rep.row_count} uploaded")
            except Exception as exc:
                failed.append(spec.symbol)
                print(f"[{i}/{len(universe)}] [{spec.symbol}] ERROR: {exc}")

    print(f"\nDhan 1m Summary: {succeeded} uploaded, {skipped} skipped, {len(failed)} failed")


if __name__ == "__main__":
    run_dhan_1m_all()
