"""Phase D2 Pilot Runner: 6 instruments, daily OHLCV, validate, Parquet ZSTD, HF Bucket."""

from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

from huggingface_hub import HfApi

from dhan_bank.access import MarketDataBank
from dhan_bank.checkpoint import CheckpointManager
from dhan_bank.config import PILOT_UNIVERSE
from dhan_bank.nse_client import NSEFreeClient
from dhan_bank.storage import HFBucketStorage, write_parquet_zstd
from dhan_bank.validator import validate_ohlcv


def run_pilot(bucket_id: str, scratch_dir: Path = Path("/home/antigravity/indian-market-data-bank/tmp/pilot")) -> None:
    hf_token = os.environ["HF_TOKEN"]
    api = HfApi(token=hf_token)
    api.create_bucket(bucket_id=bucket_id, private=True, exist_ok=True)
    print(f"Private HF Storage Bucket ready: {bucket_id}")

    storage = HFBucketStorage(bucket_id=bucket_id, token=hf_token)
    ckpt = CheckpointManager(scratch_dir / "checkpoints.json")

    today = date.today()
    daily_start = date(1995, 1, 1)
    client = NSEFreeClient()

    for spec in PILOT_UNIVERSE:
        daily_key = f"{spec.symbol}:daily:nse"
        if not ckpt.is_done(daily_key):
            df_daily = client.fetch_daily(spec, daily_start, today)
            rep = validate_ohlcv(df_daily, spec.symbol)
            print(f"[{spec.symbol}] daily rows={rep.row_count} passed={rep.passed} notes={rep.notes}")
            local_pq = scratch_dir / f"{spec.symbol}_daily.parquet"
            digest = write_parquet_zstd(df_daily, local_pq)
            remote_pq = f"raw/{spec.asset_class}/daily/symbol={spec.symbol}/data.parquet"
            storage.upload_and_verify(local_pq, remote_pq, delete_local=True)
            ckpt.mark_done(daily_key, {"rows": rep.row_count, "sha256": digest})

    # Verify selective remote DuckDB query
    bank = MarketDataBank(bucket_id=bucket_id, hf_token=hf_token)
    sample = bank.get_ohlcv("RELIANCE", asset_class="equities", timeframe="daily", start_date=today - timedelta(days=30))
    print(f"DuckDB remote query check (RELIANCE last 30d daily): {sample.height} rows")
    bank.close()


if __name__ == "__main__":
    run_pilot("Lokiatomic1/indian-market-data")
