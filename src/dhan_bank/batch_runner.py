"""Phase D3 Batch Runner: Nifty 50 + major indices -> ZSTD Parquet -> HF Bucket."""

from __future__ import annotations

import os
import time
from datetime import date
from pathlib import Path

from dhan_bank.checkpoint import CheckpointManager
from dhan_bank.nse_client import NSEFreeClient
from dhan_bank.storage import HFBucketStorage, write_parquet_zstd
from dhan_bank.universes import get_nifty50_universe
from dhan_bank.validator import validate_ohlcv


def run_batch(
    bucket_id: str = "Lokiatomic1/indian-market-data",
    scratch_dir: Path = Path("/home/antigravity/indian-market-data-bank/tmp/d3"),
) -> None:
    hf_token = os.environ["HF_TOKEN"]
    storage = HFBucketStorage(bucket_id=bucket_id, token=hf_token)
    ckpt = CheckpointManager(scratch_dir / "checkpoints.json")
    client = NSEFreeClient()

    today = date.today()
    daily_start = date(1995, 1, 1)
    universe = get_nifty50_universe()

    succeeded = 0
    failed: list[str] = []

    for i, spec in enumerate(universe, 1):
        key = f"{spec.symbol}:daily:nse"
        if ckpt.is_done(key):
            succeeded += 1
            continue

        df = client.fetch_daily(spec, daily_start, today)
        if df.is_empty():
            # Retry once after brief pause
            time.sleep(2.0)
            df = client.fetch_daily(spec, daily_start, today)

        if df.is_empty():
            print(f"[{i}/{len(universe)}] [{spec.symbol}] EMPTY — skipped (will retry next run)")
            failed.append(spec.symbol)
            continue

        rep = validate_ohlcv(df, spec.symbol)
        local_pq = scratch_dir / f"{spec.symbol}_daily.parquet"
        digest = write_parquet_zstd(df, local_pq)
        remote_pq = f"raw/{spec.asset_class}/daily/symbol={spec.symbol}/data.parquet"
        storage.upload_and_verify(local_pq, remote_pq, delete_local=True)
        ckpt.mark_done(key, {"rows": rep.row_count, "sha256": digest, "passed": rep.passed})
        succeeded += 1
        print(f"[{i}/{len(universe)}] [{spec.symbol}] rows={rep.row_count} passed={rep.passed} uploaded")

    print(f"\nPhase D3 Summary: {succeeded}/{len(universe)} succeeded, {len(failed)} failed: {failed}")


if __name__ == "__main__":
    run_batch()
