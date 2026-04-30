"""
extract.py — Data Extraction Layer
====================================
Pulls cryptocurrency market data from the CoinGecko public API.
No API key required for the free tier (rate limit: 10-50 calls/min).

CoinGecko API docs: https://www.coingecko.com/en/api/documentation
"""

import time
import logging
from typing import List, Dict, Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

# ─── Constants ────────────────────────────────────────────────────────────────

COINGECKO_BASE_URL = "https://api.coingecko.com/api/v3"
DEFAULT_TIMEOUT = 30       # seconds
MAX_COINS_PER_PAGE = 250   # CoinGecko maximum
RATE_LIMIT_SLEEP = 1.5     # seconds between paginated requests


# ─── HTTP Session with Retry Logic ────────────────────────────────────────────

def _build_session() -> requests.Session:
    """
    Build a requests.Session with automatic retry on transient errors.

    Retries on:
      - HTTP 429 (rate limited)
      - HTTP 500, 502, 503, 504 (server errors)
      - Connection errors / timeouts
    """
    session = requests.Session()
    retry_strategy = Retry(
        total=5,
        backoff_factor=2,                       # 1s, 2s, 4s, 8s, 16s
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.headers.update({"User-Agent": "etl-pipeline-airflow/1.0"})
    return session


# ─── Core Extraction Functions ────────────────────────────────────────────────

def extract_crypto_data(
    coins: int = 100,
    vs_currency: str = "usd",
    execution_date: str = None,
) -> List[Dict[str, Any]]:
    """
    Fetch top N cryptocurrencies by market cap from CoinGecko.

    Args:
        coins:           Number of coins to fetch (max 250 per page).
        vs_currency:     Target currency (e.g. 'usd', 'eur', 'gbp').
        execution_date:  Airflow execution date string (for logging/metadata).

    Returns:
        List of raw coin dicts straight from the API.

    Raises:
        RuntimeError: If the API returns an unexpected status or empty payload.
    """
    session = _build_session()
    all_coins: List[Dict[str, Any]] = []
    page = 1
    remaining = coins

    logger.info(
        f"Starting CoinGecko extraction | coins={coins} "
        f"vs_currency={vs_currency} date={execution_date}"
    )

    while remaining > 0:
        per_page = min(remaining, MAX_COINS_PER_PAGE)

        params = {
            "vs_currency": vs_currency,
            "order": "market_cap_desc",
            "per_page": per_page,
            "page": page,
            "sparkline": True,
            "price_change_percentage": "1h,24h,7d,30d",
            "locale": "en",
        }

        url = f"{COINGECKO_BASE_URL}/coins/markets"
        logger.info(f"Fetching page {page} ({per_page} coins)…")

        response = session.get(url, params=params, timeout=DEFAULT_TIMEOUT)

        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", 60))
            retry_after = max(retry_after, 30)
            logger.warning(f"Rate limited — sleeping {retry_after}s")
            time.sleep(retry_after)
            continue

        response.raise_for_status()

        page_data = response.json()
        if not page_data:
            logger.warning(f"Empty response on page {page} — stopping early")
            break

        # Attach extraction metadata to each record
        for record in page_data:
            record["_extracted_at"] = execution_date
            record["_source"] = "coingecko_markets_v3"

        all_coins.extend(page_data)
        logger.info(f"  → Got {len(page_data)} records (total: {len(all_coins)})")

        remaining -= len(page_data)
        page += 1

        if remaining > 0:
            time.sleep(RATE_LIMIT_SLEEP)   # Be polite to the API

    if not all_coins:
        raise RuntimeError("Extraction returned 0 records — aborting pipeline")

    logger.info(f"Extraction complete: {len(all_coins)} coins fetched")
    return all_coins


def fetch_global_market_data() -> Dict[str, Any]:
    """
    Fetch global crypto market stats (total market cap, BTC dominance, etc.)
    Used as enrichment data during the transform step.
    """
    session = _build_session()
    url = f"{COINGECKO_BASE_URL}/global"

    response = session.get(url, timeout=DEFAULT_TIMEOUT)
    response.raise_for_status()

    return response.json().get("data", {})
