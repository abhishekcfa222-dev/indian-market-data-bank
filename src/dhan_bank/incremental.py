"""Phase D5: Incremental daily updater (NSE Bhavcopy + Yahoo Finance)."""

from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

from dhan_bank.bhavcopy_client import fetch_udiff_bhavcopy
from dhan_bank.storage import HFBucketStorage, write_parquet_zstd


def update_nse_bhavcopies(
    days_back: int = 7,
    bucket_id: str = "Lokiatomic1/indian-market-data",
    scratch_dir: Path = Path("/home/antigravity/indian-market-data-bank/tmp/bhavcopy"),
) -> int:
    """Download recent official NSE UDiFF bhavcopies and upload to raw/nse_bhavcopy/daily/."""
    hf_token = os.environ["HF_TOKEN"]
    storage = HFBucketStorage(bucket_id=bucket_id, token=hf_token)

    today = date.today()
    uploaded = 0
    for offset in range(days_back, -1, -1):
        d = today - timedelta(days=offset)
        if d.weekday() >= 5:  # Skip Sat/Sun
            continue
        df = fetch_udiff_bhavcopy(d)
        if df.is_empty():
            continue
        local_pq = scratch_dir / f"bhavcopy_{d.isoformat()}.parquet"
        write_parquet_zstd(df, local_pq)
        remote_pq = f"raw/nse_bhavcopy/daily/year={d.year}/date={d.isoformat()}/data.parquet"
        storage.upload_and_verify(local_pq, remote_pq, delete_local=True)
        uploaded += 1
        print(f"[Bhavcopy {d.isoformat()}] rows={df.height} uploaded")
    return uploaded


if __name__ == "__main__":
    update_nse_bhavcopies(days_back=14)
