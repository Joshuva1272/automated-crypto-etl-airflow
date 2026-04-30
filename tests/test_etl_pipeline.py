"""
tests/test_etl_pipeline.py
============================
Unit tests for all three ETL layers.
Run with: pytest tests/ -v
"""

import pytest
import sqlite3
import tempfile
import os
from unittest.mock import patch, MagicMock

# Add plugins to path
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'plugins'))

from etl.transform import transform_crypto_data
from etl.validate import validate_data
from etl.load import load_to_database


# ─── Fixtures ─────────────────────────────────────────────────────────────────

SAMPLE_RAW_RECORDS = [
    {
        "id": "bitcoin",
        "symbol": "btc",
        "name": "Bitcoin",
        "current_price": 65000.0,
        "market_cap": 1_270_000_000_000,
        "market_cap_rank": 1,
        "fully_diluted_valuation": 1_365_000_000_000,
        "total_volume": 25_000_000_000,
        "high_24h": 66500.0,
        "low_24h": 63000.0,
        "price_change_24h": 1200.0,
        "price_change_percentage_24h": 1.88,
        "price_change_percentage_1h_in_currency": 0.12,
        "price_change_percentage_7d_in_currency": 5.3,
        "price_change_percentage_30d_in_currency": 12.5,
        "market_cap_change_24h": 23_000_000_000,
        "market_cap_change_percentage_24h": 1.85,
        "circulating_supply": 19_700_000,
        "total_supply": 21_000_000,
        "max_supply": 21_000_000,
        "ath": 73_800.0,
        "ath_change_percentage": -11.9,
        "ath_date": "2024-03-14T07:10:36.635Z",
        "atl": 67.81,
        "atl_change_percentage": 95740.5,
        "atl_date": "2013-07-06T00:00:00.000Z",
        "last_updated": "2024-11-15T10:00:00.000Z",
        "_extracted_at": "2024-11-15",
        "_source": "coingecko_markets_v3",
    },
    {
        "id": "ethereum",
        "symbol": "eth",
        "name": "Ethereum",
        "current_price": 3400.0,
        "market_cap": 408_000_000_000,
        "market_cap_rank": 2,
        "fully_diluted_valuation": None,
        "total_volume": 15_000_000_000,
        "high_24h": 3500.0,
        "low_24h": 3300.0,
        "price_change_24h": -50.0,
        "price_change_percentage_24h": -1.45,
        "price_change_percentage_1h_in_currency": -0.3,
        "price_change_percentage_7d_in_currency": 2.1,
        "price_change_percentage_30d_in_currency": -5.2,
        "market_cap_change_24h": -5_900_000_000,
        "market_cap_change_percentage_24h": -1.42,
        "circulating_supply": 120_000_000,
        "total_supply": 120_000_000,
        "max_supply": None,
        "ath": 4878.26,
        "ath_change_percentage": -30.3,
        "ath_date": "2021-11-10T14:24:19.604Z",
        "atl": 0.432979,
        "atl_change_percentage": 785000.0,
        "atl_date": "2015-10-20T00:00:00.000Z",
        "last_updated": "2024-11-15T10:00:00.000Z",
        "_extracted_at": "2024-11-15",
        "_source": "coingecko_markets_v3",
    },
]


# ─── Transform Tests ──────────────────────────────────────────────────────────

class TestTransform:
    def test_basic_transform(self):
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        assert len(df) == 2
        assert "price_usd" in df.columns
        assert "market_cap_usd" in df.columns

    def test_column_rename(self):
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        assert "coin_id" in df.columns
        assert "id" not in df.columns

    def test_derived_metrics_computed(self):
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        assert "intraday_range_pct" in df.columns
        assert "volume_to_mcap_ratio" in df.columns
        assert "volatility_score" in df.columns

    def test_market_cap_tier(self):
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        btc_row = df[df["coin_id"] == "bitcoin"].iloc[0]
        assert btc_row["market_cap_tier"] == "mega_cap"

    def test_partition_columns(self):
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        assert df["partition_date"].iloc[0] == "2024-11-15"
        assert df["partition_year"].iloc[0] == 2024
        assert df["partition_month"].iloc[0] == 11

    def test_null_handling_optional_fields(self):
        """Records with null optional fields should not be dropped."""
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        assert len(df) == 2   # Both records survive

    def test_deduplication(self):
        """Duplicate coin_ids should be removed."""
        duped = SAMPLE_RAW_RECORDS + [SAMPLE_RAW_RECORDS[0]]
        df = transform_crypto_data(duped, "2024-11-15")
        assert len(df) == 2

    def test_is_top_10_flag(self):
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        assert df[df["coin_id"] == "bitcoin"]["is_top_10"].iloc[0] == True


# ─── Validate Tests ───────────────────────────────────────────────────────────

class TestValidate:
    def test_raw_passes_valid_data(self):
        result = validate_data(SAMPLE_RAW_RECORDS, stage="raw")
        assert result["passed"] is True

    def test_raw_fails_empty_dataset(self):
        result = validate_data([], stage="raw")
        assert result["passed"] is False
        assert "0 records" in result["errors"][0]

    def test_raw_fails_missing_fields(self):
        bad_records = [{"id": "test"}]   # Missing current_price, market_cap etc.
        result = validate_data(bad_records, stage="raw")
        assert result["passed"] is False

    def test_transformed_passes(self):
        import pandas as pd
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        records = df.to_dict(orient="records")
        result = validate_data(records, stage="transformed")
        assert result["passed"] is True

    def test_stats_populated(self):
        result = validate_data(SAMPLE_RAW_RECORDS, stage="raw")
        assert "record_count" in result["stats"]
        assert result["stats"]["record_count"] == 2


# ─── Load Tests ───────────────────────────────────────────────────────────────

class TestLoad:
    def test_load_to_sqlite(self, tmp_path):
        db_path = tmp_path / "test.db"
        db_url = f"sqlite:///{db_path}"

        import pandas as pd
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        records = df.to_dict(orient="records")

        rows = load_to_database(records, "2024-11-15", db_url=db_url)
        assert rows == 2

    def test_load_is_idempotent(self, tmp_path):
        """Running the load twice for the same date should not create duplicates."""
        db_path = tmp_path / "test.db"
        db_url = f"sqlite:///{db_path}"

        import pandas as pd
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        records = df.to_dict(orient="records")

        load_to_database(records, "2024-11-15", db_url=db_url)
        rows = load_to_database(records, "2024-11-15", db_url=db_url)
        assert rows == 2   # Still 2, not 4

    def test_load_empty_records(self, tmp_path):
        db_path = tmp_path / "test.db"
        db_url = f"sqlite:///{db_path}"
        rows = load_to_database([], "2024-11-15", db_url=db_url)
        assert rows == 0


# ─── Integration Test ─────────────────────────────────────────────────────────

class TestEndToEnd:
    def test_full_pipeline_flow(self, tmp_path):
        """Integration: raw → validate → transform → validate → load → verify."""
        db_url = f"sqlite:///{tmp_path / 'e2e.db'}"

        # Validate raw
        raw_report = validate_data(SAMPLE_RAW_RECORDS, stage="raw")
        assert raw_report["passed"]

        # Transform
        import pandas as pd
        df = transform_crypto_data(SAMPLE_RAW_RECORDS, "2024-11-15")
        records = df.to_dict(orient="records")

        # Validate transformed
        transformed_report = validate_data(records, stage="transformed")
        assert transformed_report["passed"]

        # Load
        rows = load_to_database(records, "2024-11-15", db_url=db_url)
        assert rows == len(SAMPLE_RAW_RECORDS)
