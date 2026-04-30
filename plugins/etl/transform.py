"""
transform.py — Data Transformation Layer
==========================================
Cleans, normalises, and enriches raw CoinGecko data using Pandas.

Transformation steps:
  1. Schema enforcement (rename, type-cast)
  2. Null handling & imputation
  3. Deduplication
  4. Derived metric computation
  5. Categorisation & binning
  6. Final column selection & ordering
"""

import logging
from typing import List, Dict, Any

import pandas as pd
import numpy as np
from textblob import TextBlob

logger = logging.getLogger(__name__)

# ─── Column Mapping: API name → warehouse name ────────────────────────────────

COLUMN_MAP = {
    "id":                                   "coin_id",
    "symbol":                               "symbol",
    "name":                                 "name",
    "current_price":                        "price_usd",
    "market_cap":                           "market_cap_usd",
    "market_cap_rank":                      "market_cap_rank",
    "fully_diluted_valuation":              "fdv_usd",
    "total_volume":                         "volume_24h_usd",
    "high_24h":                             "high_24h_usd",
    "low_24h":                              "low_24h_usd",
    "price_change_24h":                     "price_change_24h_usd",
    "price_change_percentage_24h":          "price_change_pct_24h",
    "price_change_percentage_1h_in_currency":  "price_change_pct_1h",
    "price_change_percentage_7d_in_currency":  "price_change_pct_7d",
    "price_change_percentage_30d_in_currency": "price_change_pct_30d",
    "market_cap_change_24h":                "market_cap_change_24h_usd",
    "market_cap_change_percentage_24h":     "market_cap_change_pct_24h",
    "circulating_supply":                   "circulating_supply",
    "total_supply":                         "total_supply",
    "max_supply":                           "max_supply",
    "ath":                                  "ath_usd",
    "ath_change_percentage":               "ath_change_pct",
    "ath_date":                             "ath_date",
    "atl":                                  "atl_usd",
    "atl_change_percentage":               "atl_change_pct",
    "atl_date":                             "atl_date",
    "last_updated":                         "last_updated_at",
    "_extracted_at":                        "extracted_date",
    "_source":                              "data_source",
}

# Columns that must exist in the final DataFrame
REQUIRED_COLUMNS = [
    "coin_id", "symbol", "name", "price_usd",
    "market_cap_usd", "volume_24h_usd", "price_change_pct_24h",
]


# ─── Main Transform Function ──────────────────────────────────────────────────

def transform_crypto_data(
    raw_records: List[Dict[str, Any]],
    execution_date: str,
) -> pd.DataFrame:
    """
    Transform raw CoinGecko API records into a clean, analysis-ready DataFrame.

    Args:
        raw_records:     List of raw dicts from the extract step.
        execution_date:  Airflow ds string (YYYY-MM-DD) for partitioning.

    Returns:
        Cleaned and enriched pd.DataFrame ready for loading.
    """
    logger.info(f"Starting transformation of {len(raw_records)} records")

    df = pd.DataFrame(raw_records)
    logger.info(f"Initial shape: {df.shape}")

    df = _rename_columns(df)
    df = _cast_types(df)
    df = _handle_nulls(df)
    df = _deduplicate(df)
    df = _compute_derived_metrics(df)
    df = _compute_technical_indicators(df)
    df = _compute_nlp_sentiment(df)
    df = _categorise(df)
    df = _add_partition_columns(df, execution_date)
    df = _select_and_order(df)

    logger.info(f"Transformation complete. Output shape: {df.shape}")
    return df


# ─── Transformation Steps ─────────────────────────────────────────────────────

def _rename_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename API fields to warehouse-friendly names."""
    df = df.rename(columns=COLUMN_MAP)
    logger.debug(f"Columns after rename: {list(df.columns)}")
    return df


def _cast_types(df: pd.DataFrame) -> pd.DataFrame:
    """Enforce correct dtypes on all columns."""
    numeric_cols = [
        "price_usd", "market_cap_usd", "fdv_usd", "volume_24h_usd",
        "high_24h_usd", "low_24h_usd", "price_change_24h_usd",
        "price_change_pct_24h", "price_change_pct_1h",
        "price_change_pct_7d", "price_change_pct_30d",
        "market_cap_change_24h_usd", "market_cap_change_pct_24h",
        "circulating_supply", "total_supply", "max_supply",
        "ath_usd", "ath_change_pct", "atl_usd", "atl_change_pct",
    ]

    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # Integer columns
    for col in ["market_cap_rank"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

    # Datetime columns
    for col in ["last_updated_at", "ath_date", "atl_date"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=True)

    # String columns — strip whitespace, lower-case identifiers
    for col in ["coin_id", "symbol"]:
        if col in df.columns:
            df[col] = df[col].str.strip().str.lower()

    if "name" in df.columns:
        df["name"] = df["name"].str.strip()

    return df


def _handle_nulls(df: pd.DataFrame) -> pd.DataFrame:
    """Impute or drop rows with missing critical fields."""
    before = len(df)

    # Drop rows missing any required column value
    df = df.dropna(subset=REQUIRED_COLUMNS)
    dropped = before - len(df)
    if dropped:
        logger.warning(f"Dropped {dropped} rows with null required fields")

    # Impute optional numeric fields with 0
    optional_fill_zero = ["price_change_pct_1h", "price_change_pct_7d", "price_change_pct_30d"]
    for col in optional_fill_zero:
        if col in df.columns:
            df[col] = df[col].fillna(0.0)

    return df


def _deduplicate(df: pd.DataFrame) -> pd.DataFrame:
    """Remove duplicate coin_id entries, keeping highest market_cap_rank."""
    before = len(df)
    df = df.drop_duplicates(subset=["coin_id"], keep="first")
    dupes = before - len(df)
    if dupes:
        logger.warning(f"Removed {dupes} duplicate coin records")
    return df


def _compute_derived_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """Compute business metrics not present in the raw API response."""

    # 1. Intraday price range (%)
    df["intraday_range_pct"] = np.where(
        df["price_usd"] > 0,
        ((df["high_24h_usd"] - df["low_24h_usd"]) / df["price_usd"]) * 100,
        np.nan,
    ).round(4)

    # 2. Volume-to-market-cap ratio — liquidity proxy
    df["volume_to_mcap_ratio"] = np.where(
        df["market_cap_usd"] > 0,
        df["volume_24h_usd"] / df["market_cap_usd"],
        np.nan,
    ).round(6)

    # 3. Supply utilisation — circulating vs max
    df["supply_utilisation_pct"] = np.where(
        df["max_supply"].notna() & (df["max_supply"] > 0),
        (df["circulating_supply"] / df["max_supply"]) * 100,
        np.nan,
    ).round(2)

    # 4. Distance from ATH (positive = below ATH)
    df["distance_from_ath_pct"] = df["ath_change_pct"].abs().round(2)

    # 5. Simple volatility score: |1h change| + |24h change|
    df["volatility_score"] = (
        df["price_change_pct_1h"].abs() + df["price_change_pct_24h"].abs()
    ).round(4)

    return df


def _compute_technical_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate RSI and Moving Averages using sparkline data (last 7 days).
    Note: RSI typically requires 14 periods. CoinGecko provides ~168 hourly points.
    """
    rsi_list = []
    ma7_list = []
    
    if "sparkline_in_7d" not in df.columns:
        df["rsi_14h"] = np.nan
        df["ma_7h"] = np.nan
        return df

    for _, row in df.iterrows():
        sparkline = row.get("sparkline_in_7d")
        if isinstance(sparkline, dict) and "price" in sparkline:
            prices = pd.Series(sparkline["price"])
            if len(prices) > 14:
                # RSI calculation
                delta = prices.diff()
                gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
                loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
                rs = gain / loss
                rsi = 100 - (100 / (1 + rs))
                rsi_list.append(rsi.iloc[-1])
                # MA calculation (7 periods)
                ma7_list.append(prices.rolling(window=7).mean().iloc[-1])
            else:
                rsi_list.append(np.nan)
                ma7_list.append(np.nan)
        else:
            rsi_list.append(np.nan)
            ma7_list.append(np.nan)

    df["rsi_14h"] = rsi_list
    df["ma_7h"] = ma7_list
    return df


def _compute_nlp_sentiment(df: pd.DataFrame) -> pd.DataFrame:
    """
    Perform NLP sentiment analysis on the coin's name and symbol context.
    In a real-world scenario, you would fetch news/tweets for each coin.
    Here we simulate it using the coin's name and its price performance.
    """
    sentiment_scores = []
    for _, row in df.iterrows():
        # Create a "pseudo-headline" for analysis
        # e.g. "Bitcoin (BTC) shows strong bullish signals today."
        perf = "positive" if row["price_change_pct_24h"] > 0 else "negative"
        headline = f"{row['name']} ({row['symbol']}) market performance is {perf} today."
        
        analysis = TextBlob(headline)
        sentiment_scores.append(analysis.sentiment.polarity)

    df["nlp_sentiment_score"] = sentiment_scores
    return df


def _categorise(df: pd.DataFrame) -> pd.DataFrame:
    """Add categorical / label columns for easy filtering in dashboards."""

    # Market cap tier
    conditions = [
        df["market_cap_usd"] >= 10_000_000_000,    # ≥ $10B
        df["market_cap_usd"] >= 1_000_000_000,     # ≥ $1B
        df["market_cap_usd"] >= 100_000_000,       # ≥ $100M
        df["market_cap_usd"] >= 10_000_000,        # ≥ $10M
    ]
    choices = ["mega_cap", "large_cap", "mid_cap", "small_cap"]
    df["market_cap_tier"] = np.select(conditions, choices, default="micro_cap")

    # Sentiment label based on 24h price change
    df["sentiment_24h"] = pd.cut(
        df["price_change_pct_24h"],
        bins=[-np.inf, -10, -3, 3, 10, np.inf],
        labels=["strongly_bearish", "bearish", "neutral", "bullish", "strongly_bullish"],
    ).astype(str)

    # Top 10 flag
    df["is_top_10"] = df["market_cap_rank"] <= 10

    return df


def _add_partition_columns(df: pd.DataFrame, execution_date: str) -> pd.DataFrame:
    """Add date partition columns for efficient warehouse queries."""
    dt = pd.to_datetime(execution_date)
    df["partition_date"] = execution_date
    df["partition_year"] = dt.year
    df["partition_month"] = dt.month
    df["partition_day"] = dt.day
    return df


def _select_and_order(df: pd.DataFrame) -> pd.DataFrame:
    """Select final columns in logical order for the target schema."""
    ordered_cols = [
        # Identity
        "coin_id", "symbol", "name", "market_cap_rank",
        # Price
        "price_usd", "high_24h_usd", "low_24h_usd",
        # Changes
        "price_change_pct_1h", "price_change_pct_24h",
        "price_change_pct_7d", "price_change_pct_30d",
        # Market
        "market_cap_usd", "fdv_usd", "volume_24h_usd",
        # Supply
        "circulating_supply", "total_supply", "max_supply", "supply_utilisation_pct",
        # ATH/ATL
        "ath_usd", "ath_change_pct", "ath_date",
        "atl_usd", "atl_change_pct", "atl_date",
        # Derived
        "intraday_range_pct", "volume_to_mcap_ratio",
        "distance_from_ath_pct", "volatility_score",
        "rsi_14h", "ma_7h", "nlp_sentiment_score",
        # Categories
        "market_cap_tier", "sentiment_24h", "is_top_10",
        # Metadata
        "last_updated_at", "extracted_date", "data_source",
        # Partitions
        "partition_date", "partition_year", "partition_month", "partition_day",
    ]

    available = [c for c in ordered_cols if c in df.columns]
    return df[available].reset_index(drop=True)
