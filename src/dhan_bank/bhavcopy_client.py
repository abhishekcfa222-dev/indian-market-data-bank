"""Official NSE Bhavcopy downloader (UDiFF >= 2024-01-02 and Legacy < 2024-07-08)."""

from __future__ import annotations

import io
import zipfile
from datetime import date
import httpx
import polars as pl


_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
    "Accept": "*/*",
}


def fetch_udiff_bhavcopy(trade_date: date, timeout: float = 20.0) -> pl.DataFrame:
    """Fetch official NSE UDiFF CM Bhavcopy for a given trading date (returns empty DF on 404/holiday)."""
    ymd = trade_date.strftime("%Y%m%d")
    url = f"https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{ymd}_F_0000.csv.zip"
    resp = httpx.get(url, headers=_HEADERS, timeout=timeout, follow_redirects=True)
    if resp.status_code == 404:
        return pl.DataFrame()
    resp.raise_for_status()

    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        csv_name = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
        with zf.open(csv_name) as f:
            df = pl.read_csv(f.read(), ignore_errors=True)

    return df
