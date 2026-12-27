"""DhanHQ Futures (all F&O stocks + NIFTY/BANKNIFTY) & Options (NIFTY/BANKNIFTY) downloader."""

from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

import httpx
import polars as pl
from huggingface_hub import HfApi

from dhan_bank.checkpoint import CheckpointManager
from dhan_bank.client import DhanHistoricalClient
from dhan_bank.config import InstrumentSpec
from dhan_bank.storage import HFBucketStorage, write_parquet_zstd
from dhan_bank.validator import validate_ohlcv

SCRIP_MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"


def load_fno_universe() -> tuple[list[InstrumentSpec], list[InstrumentSpec]]:
    resp = httpx.get(SCRIP_MASTER_URL, timeout=60.0, follow_redirects=True)
    resp.raise_for_status()
    df = pl.read_csv(resp.content, ignore_errors=True)

    # 1. Near-month Futures (1 per underlying)
    fut_df = (
        df.filter(
            (pl.col("SEM_EXM_EXCH_ID") == "NSE")
            & (pl.col("SEM_SEGMENT") == "D")
            & (pl.col("SEM_INSTRUMENT_NAME").is_in(["FUTIDX", "FUTSTK"]))
        )
        .sort("SEM_EXPIRY_DATE")
        .unique(subset=["SEM_TRADING_SYMBOL"], keep="first")
    )
    futures = [
        InstrumentSpec(
            symbol=str(r["SEM_TRADING_SYMBOL"]),
            security_id=str(r["SEM_SMST_SECURITY_ID"]),
            exchange_segment="NSE_FNO",
            instrument=str(r["SEM_INSTRUMENT_NAME"]),
            asset_class="futures",
        )
        for r in fut_df.iter_rows(named=True)
    ]

    # 2. Active Options for NIFTY and BANKNIFTY (nearest expiry)
    opt_df = df.filter(
        (pl.col("SEM_EXM_EXCH_ID") == "NSE")
        & (pl.col("SEM_SEGMENT") == "D")
        & (pl.col("SEM_INSTRUMENT_NAME") == "OPTIDX")
        & (pl.col("SEM_TRADING_SYMBOL").str.starts_with("NIFTY-") | pl.col("SEM_TRADING_SYMBOL").str.starts_with("BANKNIFTY-"))
    )
    if not opt_df.is_empty():
        nearest_exp = opt_df["SEM_EXPIRY_DATE"].min()
        opt_df = opt_df.filter(pl.col("SEM_EXPIRY_DATE") == nearest_exp)
    options = [
        InstrumentSpec(
            symbol=str(r["SEM_TRADING_SYMBOL"]),
            security_id=str(r["SEM_SMST_SECURITY_ID"]),
            exchange_segment="NSE_FNO",
            instrument="OPTIDX",
            asset_class="options",
        )
        for r in opt_df.iter_rows(named=True)
    ]
    return futures, options


def run_fno(
    bucket_id: str = "Lokiatomic1/indian-market-data",
    scratch_dir: Path = Path("/home/antigravity/indian-market-data-bank/tmp/fno"),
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

    futures, options = load_fno_universe()
    print(f"Loaded F&O universe: {len(futures)} futures, {len(options)} NIFTY/BANKNIFTY options (nearest expiry).")

    today = date.today()
    start_1m = today - timedelta(days=90)
    all_specs = futures + options
    uploaded = 0

    with DhanHistoricalClient(access_token=os.environ.get("DHAN_ACCESS_TOKEN_V5") or None) as client:
        for i, spec in enumerate(all_specs, 1):
            remote_pq = f"raw/dhan/{spec.asset_class}/1minute/symbol={spec.symbol}/data.parquet"
            key = f"{spec.symbol}:1m:fno"
            if ckpt.is_done(key) or remote_pq in existing_paths:
                continue
            try:
                df = client.fetch_intraday_1m(spec, start_1m, today)
                if df.is_empty():
                    continue
                rep = validate_ohlcv(df, spec.symbol)
                local_pq = scratch_dir / f"{spec.symbol}_1m.parquet"
                digest = write_parquet_zstd(df, local_pq)
                storage.upload_and_verify(local_pq, remote_pq, delete_local=True)
                ckpt.mark_done(key, {"rows": rep.row_count, "sha256": digest})
                uploaded += 1
                if i % 20 == 0:
                    print(f"[{i}/{len(all_specs)}] [{spec.symbol}] rows={rep.row_count} uploaded")
            except Exception as exc:
                print(f"[{i}/{len(all_specs)}] [{spec.symbol}] ERROR: {exc}")

    print(f"F&O Run Complete: {uploaded} newly uploaded.")


if __name__ == "__main__":
    run_fno()
