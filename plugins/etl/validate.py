"""
validate.py — Data Quality Validation Layer
=============================================
Runs schema and business-rule checks at two pipeline checkpoints:

  Stage "raw"         — after extraction, before transformation
  Stage "transformed" — after transformation, before loading

Validation failures raise ValueError → Airflow marks task as Failed → triggers retry
"""

import logging
from typing import List, Dict, Any
import pandas as pd
import great_expectations as gx

logger = logging.getLogger(__name__)


# ─── Validation Rules ─────────────────────────────────────────────────────────

RAW_REQUIRED_FIELDS = [
    "id", "symbol", "name", "current_price",
    "market_cap", "total_volume",
]

TRANSFORMED_REQUIRED_FIELDS = [
    "coin_id", "symbol", "name", "price_usd",
    "market_cap_usd", "volume_24h_usd",
]

# Maximum percentage of records allowed to have null in each field
NULL_THRESHOLDS = {
    "raw": {
        "current_price": 0.0,    # No nulls allowed in price
        "market_cap": 0.1,       # Up to 10% nulls OK
    },
    "transformed": {
        "price_usd": 0.0,
        "market_cap_usd": 0.05,
    },
}


# ─── Main Validation Function ─────────────────────────────────────────────────

def validate_data(
    records: List[Dict[str, Any]],
    stage: str = "raw",
) -> Dict[str, Any]:
    """
    Run all validation checks for the given pipeline stage.

    Args:
        records:  List of record dicts to validate.
        stage:    "raw" or "transformed"

    Returns:
        {
            "passed": bool,
            "summary": str,
            "errors": list[str],
            "warnings": list[str],
            "stats": dict,
        }
    """
    errors = []
    warnings = []
    stats = {}

    logger.info(f"Running {stage} validation on {len(records)} records")

    # 1. Not empty
    if not records:
        return {
            "passed": False,
            "summary": "FAIL: Empty dataset",
            "errors": ["Dataset contains 0 records"],
            "warnings": [],
            "stats": {},
        }

    stats["record_count"] = len(records)

    # 2. Required fields present in schema
    _check_required_fields(records, stage, errors)

    # 3. Null rate checks
    _check_null_rates(records, stage, errors, warnings, stats)

    # 4. Business rule checks
    if stage == "transformed":
        _check_business_rules(records, errors, warnings, stats)
        # 5. Advanced GX Validation
        gx_report = validate_with_gx(pd.DataFrame(records))
        if not gx_report["success"]:
            errors.append(f"GX Validation Failed: {gx_report['summary']}")
        stats["gx_report"] = gx_report
    else:
        _check_raw_business_rules(records, errors, warnings, stats)

    passed = len(errors) == 0
    summary = (
        f"{'PASS' if passed else 'FAIL'}: {len(errors)} error(s), "
        f"{len(warnings)} warning(s) | {stats['record_count']} records"
    )

    if errors:
        for e in errors:
            logger.error(f"  ✗ {e}")
    if warnings:
        for w in warnings:
            logger.warning(f"  ⚠ {w}")

    logger.info(f"Validation {summary}")

    return {
        "passed": passed,
        "summary": summary,
        "errors": errors,
        "warnings": warnings,
        "stats": stats,
    }


# ─── Check Functions ──────────────────────────────────────────────────────────

def _check_required_fields(records, stage, errors):
    """Ensure all required fields exist as keys in at least the first record."""
    required = RAW_REQUIRED_FIELDS if stage == "raw" else TRANSFORMED_REQUIRED_FIELDS
    sample = records[0]

    missing = [f for f in required if f not in sample]
    if missing:
        errors.append(f"Missing required fields: {missing}")


def _check_null_rates(records, stage, errors, warnings, stats):
    """Check the null/None rate for sensitive fields."""
    thresholds = NULL_THRESHOLDS.get(stage, {})
    n = len(records)

    for field, max_null_rate in thresholds.items():
        null_count = sum(1 for r in records if r.get(field) is None)
        null_rate = null_count / n
        stats[f"null_rate_{field}"] = round(null_rate, 4)

        if null_rate > max_null_rate:
            msg = f"Field '{field}' null rate {null_rate:.1%} exceeds threshold {max_null_rate:.1%}"
            if max_null_rate == 0.0:
                errors.append(msg)
            else:
                warnings.append(msg)


def _check_raw_business_rules(records, errors, warnings, stats):
    """Business rules for raw API data."""
    prices = [r.get("current_price") for r in records if r.get("current_price") is not None]

    if prices:
        negative = sum(1 for p in prices if p < 0)
        if negative:
            errors.append(f"{negative} records have negative price")

        stats["min_price"] = min(prices)
        stats["max_price"] = max(prices)

    # Check for duplicate IDs
    ids = [r.get("id") for r in records]
    dupe_count = len(ids) - len(set(ids))
    if dupe_count:
        warnings.append(f"{dupe_count} duplicate coin IDs in raw data")
    stats["duplicate_ids"] = dupe_count


def _check_business_rules(records, errors, warnings, stats):
    """Business rules for transformed data."""

    # Price sanity
    prices = [r.get("price_usd") for r in records if r.get("price_usd") is not None]
    if prices:
        negative = sum(1 for p in prices if p <= 0)
        if negative:
            errors.append(f"{negative} records have price_usd <= 0")
        stats["min_price_usd"] = min(prices)
        stats["max_price_usd"] = max(prices)

    # Market cap sanity
    mcaps = [r.get("market_cap_usd") for r in records if r.get("market_cap_usd") is not None]
    if mcaps:
        negative_mcap = sum(1 for m in mcaps if m < 0)
        if negative_mcap:
            errors.append(f"{negative_mcap} records have negative market_cap_usd")

    # Required categorical values
    valid_tiers = {"mega_cap", "large_cap", "mid_cap", "small_cap", "micro_cap"}
    invalid_tier_count = sum(
        1 for r in records if r.get("market_cap_tier") not in valid_tiers
    )
    if invalid_tier_count:
        warnings.append(f"{invalid_tier_count} records have unrecognised market_cap_tier")

    # Uniqueness
    ids = [r.get("coin_id") for r in records]
    dupe_count = len(ids) - len(set(ids))
    if dupe_count:
        errors.append(f"{dupe_count} duplicate coin_id values after transformation")

    stats["unique_coins"] = len(set(ids))


def validate_with_gx(df: pd.DataFrame) -> Dict[str, Any]:
    """
    Run advanced validation using Great Expectations.
    """
    # Create a GX data context (in-memory)
    context = gx.get_context()
    
    # Create a validator
    validator = context.sources.add_pandas("my_datasource").add_dataframe_asset("my_asset").get_batch_list_from_iterator([df])[0].get_validator()
    
    # Define expectations
    validator.expect_column_values_to_not_be_null("coin_id")
    validator.expect_column_values_to_be_between("price_usd", min_value=0, max_value=2000000)
    validator.expect_column_values_to_be_in_set("market_cap_tier", ["mega_cap", "large_cap", "mid_cap", "small_cap", "micro_cap"])
    validator.expect_column_values_to_be_between("rsi_14h", min_value=0, max_value=100)
    
    # Run validation
    results = validator.validate()
    
    return {
        "success": results.success,
        "summary": f"{results.statistics['evaluated_expectations']} expectations run, {results.statistics['unsuccessful_expectations']} failed",
        "results": results.to_json_dict()
    }
