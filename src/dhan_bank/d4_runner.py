"""Phase D4 Runner: Nifty 500 + NIFTYBEES + sectoral indices + coverage catalog."""

from __future__ import annotations

import json
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
from huggingface_hub import HfApi

from dhan_bank.checkpoint import CheckpointManager
from dhan_bank.config import InstrumentSpec
from dhan_bank.nse_client import NSEFreeClient
from dhan_bank.storage import HFBucketStorage, write_parquet_zstd
from dhan_bank.validator import validate_ohlcv

SECTORAL_AND_BENCHMARK_INDICES: tuple[InstrumentSpec, ...] = (
    InstrumentSpec("NIFTY 50", "13", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY BANK", "25", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("INDIA VIX", "21", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY 500", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY IT", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY PHARMA", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY AUTO", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY FMCG", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY METAL", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY REALTY", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY ENERGY", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY FIN SERVICE", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY PSU BANK", "", "IDX_I", "INDEX", "indices"),
    InstrumentSpec("NIFTY MEDIA", "", "IDX_I", "INDEX", "indices"),
)


def build_d4_universe(symbols_file: Path = Path("configs/nifty500_symbols.txt")) -> list[InstrumentSpec]:
    syms = [line.strip() for line in symbols_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    if "NIFTYBEES" not in syms:
        syms.append("NIFTYBEES")
    equities = [InstrumentSpec(s, "", "NSE_EQ", "EQUITY", "equities") for s in syms]
    return equities + list(SECTORAL_AND_BENCHMARK_INDICES)


def run_d4(
    bucket_id: str = "Lokiatomic1/indian-market-data",
    scratch_dir: Path = Path("/home/antigravity/indian-market-data-bank/tmp/d4"),
) -> None:
    hf_token = os.environ["HF_TOKEN"]
    api = HfApi(token=hf_token)
    storage = HFBucketStorage(bucket_id=bucket_id, token=hf_token)
    ckpt = CheckpointManager(scratch_dir / "checkpoints.json")
    client = NSEFreeClient()

    # Discover already-uploaded paths in HF bucket so we skip them
    existing_paths = {
        getattr(f, "path", "")
        for f in api.list_bucket_tree(bucket_id, recursive=True)
        if getattr(f, "type", "") == "file"
    }

    today = date.today()
    daily_start = date(1995, 1, 1)
    universe = build_d4_universe()

    succeeded = 0
    skipped_existing = 0
    failed: list[str] = []

    for i, spec in enumerate(universe, 1):
        remote_pq = f"raw/{spec.asset_class}/daily/symbol={spec.symbol}/data.parquet"
        key = f"{spec.symbol}:daily:nse"

        if ckpt.is_done(key) or remote_pq in existing_paths:
            skipped_existing += 1
            if not ckpt.is_done(key):
                ckpt.mark_done(key, {"source": "yfinance", "status": "already_in_bucket"})
            continue

        df = client.fetch_daily(spec, daily_start, today)
        if df.is_empty():
            time.sleep(2.0)
            df = client.fetch_daily(spec, daily_start, today)

        if df.is_empty():
            failed.append(spec.symbol)
            print(f"[{i}/{len(universe)}] [{spec.symbol}] EMPTY — skipped")
            continue

        rep = validate_ohlcv(df, spec.symbol)
        local_pq = scratch_dir / f"{spec.symbol}_daily.parquet"
        digest = write_parquet_zstd(df, local_pq)
        storage.upload_and_verify(local_pq, remote_pq, delete_local=True)
        ckpt.mark_done(
            key,
            {
                "symbol": spec.symbol,
                "asset_class": spec.asset_class,
                "source": "Yahoo Finance (yfinance)",
                "rows": rep.row_count,
                "start_date": str(df["timestamp"].min().date()),
                "end_date": str(df["timestamp"].max().date()),
                "passed": rep.passed,
                "extreme_moves": rep.extreme_moves,
                "sha256": digest,
            },
        )
        succeeded += 1
        if i % 25 == 0 or spec.asset_class == "indices" or spec.symbol == "NIFTYBEES":
            print(f"[{i}/{len(universe)}] [{spec.symbol}] rows={rep.row_count} passed={rep.passed} uploaded")

    # Build & upload coverage catalog
    ckpt_data = json.loads((scratch_dir / "checkpoints.json").read_text(encoding="utf-8"))
    catalog_rows = [
        {
            "key": k,
            "symbol": v.get("symbol", k.split(":")[0]),
            "asset_class": v.get("asset_class", "unknown"),
            "source": v.get("source", "Yahoo Finance (yfinance)"),
            "rows": int(v.get("rows", 0) or 0),
            "start_date": v.get("start_date", ""),
            "end_date": v.get("end_date", ""),
            "passed": bool(v.get("passed", True)),
            "extreme_moves": int(v.get("extreme_moves", 0) or 0),
            "sha256": v.get("sha256", ""),
        }
        for k, v in ckpt_data.items()
    ]
    if catalog_rows:
        cat_df = pl.DataFrame(catalog_rows)
        cat_pq = scratch_dir / "coverage_report.parquet"
        write_parquet_zstd(cat_df, cat_pq)
        storage.upload_and_verify(cat_pq, "catalog/coverage_report.parquet", delete_local=True)

    manifest = {
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "bucket_id": bucket_id,
        "universe_size": len(universe),
        "newly_uploaded": succeeded,
        "skipped_existing": skipped_existing,
        "failed_count": len(failed),
        "failed_symbols": failed,
        "source": "Yahoo Finance (yfinance, auto_adjust=True)",
        "note": "All original observations preserved; anomalies flagged in validator without mutation.",
    }
    manifest_path = scratch_dir / "dataset_manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    storage.upload_and_verify(manifest_path, "catalog/dataset_manifest.json", delete_local=True)

    print(f"\nPhase D4 Summary: {succeeded} newly uploaded, {skipped_existing} skipped (already in bucket), {len(failed)} failed")


if __name__ == "__main__":
    run_d4()
