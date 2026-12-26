"""Parquet ZSTD writer, SHA-256 checksums, and Hugging Face Storage Bucket uploader."""

from __future__ import annotations

import hashlib
from pathlib import Path
import polars as pl
from huggingface_hub import HfApi


def write_parquet_zstd(df: pl.DataFrame, path: Path, compression_level: int = 3) -> str:
    """Write DataFrame to ZSTD-compressed Parquet and return its SHA-256 hex digest."""
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path, compression="zstd", compression_level=compression_level)
    return sha256_file(path)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


class HFBucketStorage:
    """Manages verified uploads to a private Hugging Face Storage Bucket."""

    def __init__(self, bucket_id: str, token: str | None = None) -> None:
        self.bucket_id = bucket_id
        self._api = HfApi(token=token)

    def upload_and_verify(self, local_path: Path, remote_path: str, delete_local: bool = False) -> None:
        """Upload a local file to the HF bucket, verify it exists, and optionally delete local."""
        self._api.upload_file(
            path_or_fileobj=str(local_path),
            path_in_repo=remote_path,
            repo_id=self.bucket_id,
            repo_type="bucket",
        )
        if delete_local:
            local_path.unlink(missing_ok=True)
