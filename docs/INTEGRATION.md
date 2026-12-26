# Integration Guide: `Backtestor` & `Quant_Workspace`

This repository is completely independent of `Backtestor` and `Quant_Workspace`.
Downstream applications should use a **read-only** `HF_TOKEN` and query the private Hugging Face Storage Bucket (`Lokiatomic1/indian-market-data`) selectively via DuckDB without downloading the entire database.

## 1. Install
```bash
pip install git+https://github.com/abhishekcfa222-dev/indian-market-data-bank.git
```

## 2. Query Daily OHLCV (Polars DataFrame)
```python
import os
from datetime import date
from dhan_bank.access import MarketDataBank

bank = MarketDataBank(
    bucket_id="Lokiatomic1/indian-market-data",
    hf_token=os.environ["HF_READ_TOKEN"],
)

df = bank.get_ohlcv(
    symbol="RELIANCE",
    asset_class="equities",
    timeframe="daily",
    start_date=date(2020, 1, 1),
    end_date=date(2026, 12, 26),
)
bank.close()
```

## 3. Query Official NSE Bhavcopies (Zero Survivorship Bias)
```python
import duckdb, os

con = duckdb.connect()
con.execute("CREATE OR REPLACE SECRET hf_secret (TYPE HUGGINGFACE, TOKEN ?);", [os.environ["HF_READ_TOKEN"]])
df = con.execute("""
    SELECT TckrSymb, SctySrs, OpnPric, HghPric, LwPric, ClsPric, TtlTradgVol
    FROM read_parquet('hf://buckets/Lokiatomic1/indian-market-data/raw/nse_bhavcopy/daily/**/*.parquet')
    WHERE TradDt = '2026-12-24' AND SctySrs = 'EQ'
""").df()
```
