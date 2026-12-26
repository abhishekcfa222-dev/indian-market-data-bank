# Indian Market Data Bank

A permanent, reusable, private historical Indian financial market database built with:
- **Data Provider:** DhanHQ Historical Data API v2 (read-only historical endpoints)
- **Storage:** Private Hugging Face Storage Bucket (`hf://buckets/...`)
- **Format:** Apache Parquet with ZSTD compression
- **Processing & Querying:** Polars + DuckDB
- **Code & Catalogs:** Private GitHub repository (zero market data committed)

## Security Rules
- Never commit `.env`, tokens, or `.parquet` data files to Git.
- Only historical data endpoints (`/v2/charts/historical`, `/v2/charts/intraday`) are implemented. No order/trading/fund endpoints exist in this codebase.
- Use a **write-scoped** HF token for ingestion and a **read-only** HF token for downstream research apps.

## Quick Start (Development)
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest
```
