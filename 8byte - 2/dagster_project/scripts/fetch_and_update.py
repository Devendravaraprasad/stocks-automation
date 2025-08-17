import os
import json
import time
import logging
from datetime import datetime
from typing import Dict, Any

import requests
import psycopg2
from psycopg2.extras import execute_values
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from dateutil import parser as dateparser

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

API_KEY = os.environ["ALPHA_VANTAGE_API_KEY"]
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "AAPL,MSFT").split(",") if s.strip()]

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "stocks")
DB_USER = os.getenv("DB_USER", "stockuser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "stockpass")

ALPHA_URL = "https://www.alphavantage.co/query"  # TIME_SERIES_DAILY

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS stocks_daily (
  symbol TEXT NOT NULL,
  ts DATE NOT NULL,
  open NUMERIC,
  high NUMERIC,
  low NUMERIC,
  close NUMERIC,
  volume BIGINT,
  source TEXT,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (symbol, ts)
);
"""

UPSERT_SQL = """
INSERT INTO stocks_daily (symbol, ts, open, high, low, close, volume, source, ingested_at)
VALUES %s
ON CONFLICT (symbol, ts) DO UPDATE SET
  open = EXCLUDED.open,
  high = EXCLUDED.high,
  low = EXCLUDED.low,
  close = EXCLUDED.close,
  volume = EXCLUDED.volume,
  source = EXCLUDED.source,
  ingested_at = NOW();
"""

def get_conn():
    return psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD
    )

def ensure_schema():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(CREATE_SQL)
        conn.commit()

@retry(
    reraise=True,
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=1, max=30),
    retry=retry_if_exception_type((requests.RequestException,))
)
def fetch_daily(symbol: str) -> Dict[str, Any]:
    params = {
        "function": "TIME_SERIES_DAILY",
        "symbol": symbol,
        "apikey": API_KEY,
    }
    resp = requests.get(ALPHA_URL, params=params, timeout=20)
    if resp.status_code != 200:
        raise requests.RequestException(f"HTTP {resp.status_code}")
    data = resp.json()

    # Handle API throttling/notes/errors gracefully
    if "Note" in data:
        # Rate-limited: back off via retry
        raise requests.RequestException(f"Rate limited: {data['Note']}")
    if "Error Message" in data:
        logging.warning(f"Alpha Vantage error for {symbol}: {data['Error Message']}")
        return {}

    ts_key = "Time Series (Daily)"
    if ts_key not in data:
        logging.warning(f"Missing time series for {symbol}: keys={list(data.keys())}")
        return {}

    return data[ts_key]

def to_rows(symbol: str, series: Dict[str, Any]):
    rows = []
    for d, v in series.items():
        try:
            ts = dateparser.parse(d).date()
            open_ = safe_num(v.get("1. open"))
            high_ = safe_num(v.get("2. high"))
            low_  = safe_num(v.get("3. low"))
            close_= safe_num(v.get("4. close"))
            vol   = safe_int(v.get("5. volume"))
            rows.append((symbol, ts, open_, high_, low_, close_, vol, "alpha_vantage"))
        except Exception as ex:
            logging.warning(f"Skipping row for {symbol} {d}: {ex}")
    return rows

def safe_num(x):
    if x is None or x == "" or str(x).lower() == "null":
        return None
    try:
        return float(x)
    except Exception:
        return None

def safe_int(x):
    if x is None or x == "" or str(x).lower() == "null":
        return None
    try:
        return int(x)
    except Exception:
        try:
            return int(float(x))
        except Exception:
            return None

def upsert_rows(rows):
    if not rows:
        return 0
    with get_conn() as conn, conn.cursor() as cur:
        execute_values(cur, UPSERT_SQL, rows, template="(%s,%s,%s,%s,%s,%s,%s,%s,NOW())")
        conn.commit()
        return len(rows)

def main():
    ensure_schema()
    total = 0
    for sym in SYMBOLS:
        try:
            series = fetch_daily(sym)
            if not series:
                logging.info(f"No data for {sym}, skipping.")
                continue
            rows = to_rows(sym, series)
            upserted = upsert_rows(rows)
            total += upserted
            logging.info(f"Upserted {upserted} rows for {sym}")
            time.sleep(12)  # be nice to the free API (Alpha Vantage limits)
        except Exception as e:
            logging.exception(f"Failure processing {sym}: {e}")
    logging.info(f"Done. Total rows upserted: {total}")

if __name__ == "__main__":
    main()
