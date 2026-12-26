"""Reusable DuckDB-backed selective remote Parquet access library."""

from __future__ import annotations

from datetime import date
from typing import Sequence
import duckdb
import polars as pl

from dhan_bank.config import SUPPORTED_RESAMPLE_TIMEFRAMES
from dhan_bank.resample import resample_ohlcv


class MarketDataBank:
    """Query historical Indian market data selectively from a private HF Storage Bucket."""

    def __init__(self, bucket_id: str, hf_token: str | None = None) -> None:
        self.bucket_id = bucket_id
        self._con = duckdb.connect()
        if hf_token:
            self._con.execute(
                "CREATE OR REPLACE SECRET hf_secret (TYPE HUGGINGFACE, TOKEN ?);",
                [hf_token],
            )

    def close(self) -> None:
        self._con.close()

    def get_ohlcv(
        self,
        symbol: str,
        asset_class: str = "equities",
        timeframe: str = "daily",
        start_date: date | None = None,
        end_date: date | None = None,
        columns: Sequence[str] | None = None,
    ) -> pl.DataFrame:
        """Selectively query Parquet partitions from hf://buckets/<bucket_id>/..."""
        base_tf = "1minute" if timeframe in SUPPORTED_RESAMPLE_TIMEFRAMES else timeframe
        col_sql = ", ".join(columns) if columns else "*"
        uri = f"hf://buckets/{self.bucket_id}/raw/{asset_class}/{base_tf}/symbol={symbol}/**/*.parquet"

        where_clauses = []
        params: list[str] = []
        if start_date:
            where_clauses.append("timestamp >= ?")
            params.append(start_date.isoformat())
        if end_date:
            where_clauses.append("timestamp < ?")
            params.append(end_date.isoformat())

        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
        query = f"SELECT {col_sql} FROM read_parquet('{uri}') {where_sql} ORDER BY timestamp"
        df = pl.from_arrow(self._con.execute(query, params).to_arrow_table())

        if timeframe in SUPPORTED_RESAMPLE_TIMEFRAMES:
            return resample_ohlcv(df, timeframe)
        return df
