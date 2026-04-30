"""
load.py — Data Loading Layer
==============================
Loads transformed records into SQLite (development) or PostgreSQL (production).

Uses SQLAlchemy for database abstraction — swap the DATABASE_URL env var
to switch between backends with zero code changes.

Loading strategy: UPSERT (insert or replace on conflict)
  - Idempotent: safe to re-run the same date multiple times
  - Partition-aware: old data for a given date is replaced, not appended
"""

import logging
from typing import List, Dict, Any

import pandas as pd
from sqlalchemy import create_engine, text, inspect
from sqlalchemy.exc import SQLAlchemyError

logger = logging.getLogger(__name__)

# ─── Target Schema ────────────────────────────────────────────────────────────

# SQL to create the target table if it doesn't exist
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS crypto_market_daily (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    coin_id                 TEXT        NOT NULL,
    symbol                  TEXT        NOT NULL,
    name                    TEXT        NOT NULL,
    market_cap_rank         INTEGER,
    price_usd               REAL,
    high_24h_usd            REAL,
    low_24h_usd             REAL,
    price_change_pct_1h     REAL,
    price_change_pct_24h    REAL,
    price_change_pct_7d     REAL,
    price_change_pct_30d    REAL,
    market_cap_usd          REAL,
    fdv_usd                 REAL,
    volume_24h_usd          REAL,
    circulating_supply      REAL,
    total_supply            REAL,
    max_supply              REAL,
    supply_utilisation_pct  REAL,
    ath_usd                 REAL,
    ath_change_pct          REAL,
    ath_date                TEXT,
    atl_usd                 REAL,
    atl_change_pct          REAL,
    atl_date                TEXT,
    intraday_range_pct      REAL,
    volume_to_mcap_ratio    REAL,
    distance_from_ath_pct   REAL,
    volatility_score        REAL,
    rsi_14h                 REAL,
    ma_7h                   REAL,
    nlp_sentiment_score     REAL,
    market_cap_tier         TEXT,
    sentiment_24h           TEXT,
    is_top_10               INTEGER,    -- SQLite stores booleans as 0/1
    last_updated_at         TEXT,
    extracted_date          TEXT,
    data_source             TEXT,
    partition_date          TEXT        NOT NULL,
    partition_year          INTEGER,
    partition_month         INTEGER,
    partition_day           INTEGER,
    loaded_at               TIMESTAMP   DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(coin_id, partition_date)    -- Ensures idempotent loads
);
"""

# Partition-scoped delete for idempotent reload
DELETE_PARTITION_SQL = """
DELETE FROM crypto_market_daily
WHERE partition_date = :partition_date;
"""


# ─── Main Load Function ───────────────────────────────────────────────────────

def load_to_database(
    records: List[Dict[str, Any]],
    execution_date: str,
    db_url: str = "sqlite:////opt/airflow/data/crypto.db",
) -> int:
    """
    Load transformed records into the target database.

    Uses a DELETE + INSERT pattern within a transaction to ensure
    each pipeline run is idempotent — safe to re-run for the same date.

    Args:
        records:        List of dicts (output of transform step).
        execution_date: Airflow ds string (YYYY-MM-DD partition key).
        db_url:         SQLAlchemy connection URL.

    Returns:
        Number of rows successfully written.

    Raises:
        SQLAlchemyError: On any database error (triggers Airflow retry).
    """
    if not records:
        logger.warning("No records to load — skipping database write")
        return 0

    engine = _get_engine(db_url)
    df = pd.DataFrame(records)

    logger.info(
        f"Loading {len(df)} records for partition_date={execution_date} "
        f"into {_safe_url(db_url)}"
    )

    try:
        with engine.begin() as conn:   # begin() auto-commits or rolls back
            # 1. Ensure table exists
            _ensure_schema(conn)

            # 2. Delete existing data for this partition (idempotency)
            result = conn.execute(
                text(DELETE_PARTITION_SQL),
                {"partition_date": execution_date},
            )
            if result.rowcount:
                logger.info(f"Deleted {result.rowcount} existing rows for {execution_date}")

            # 3. Insert new records
            _insert_records(conn, df)

        # 4. Verify load
        rows_loaded = _verify_load(engine, execution_date)
        logger.info(f"Load verified: {rows_loaded} rows in DB for {execution_date}")
        return rows_loaded

    except SQLAlchemyError as e:
        logger.error(f"Database error during load: {e}")
        raise


# ─── Helper Functions ─────────────────────────────────────────────────────────

def _get_engine(db_url: str):
    """Create SQLAlchemy engine with appropriate settings."""
    kwargs = {}
    if db_url.startswith("sqlite"):
        # SQLite needs this for thread safety in Airflow workers
        kwargs["connect_args"] = {"check_same_thread": False}
    elif db_url.startswith("postgresql"):
        kwargs["pool_size"] = 5
        kwargs["pool_timeout"] = 30

    return create_engine(db_url, **kwargs)


def _ensure_schema(conn) -> None:
    """Create the target table if it doesn't exist."""
    conn.execute(text(CREATE_TABLE_SQL))
    logger.debug("Schema check complete")


def _insert_records(conn, df: pd.DataFrame) -> None:
    """
    Write DataFrame to the target table using Pandas to_sql.
    'append' mode because we already deleted the partition above.
    """
    # Sanitise: convert datetime cols to ISO strings for SQLite compatibility
    for col in df.select_dtypes(include=["datetime64[ns, UTC]", "datetime64[ns]"]).columns:
        df[col] = df[col].dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    # Convert booleans to int for SQLite
    for col in df.select_dtypes(include=["bool"]).columns:
        df[col] = df[col].astype(int)

    df.to_sql(
        name="crypto_market_daily",
        con=conn,
        if_exists="append",
        index=False,
        method="multi",     # Batch insert for performance
        chunksize=500,
    )


def _verify_load(engine, partition_date: str) -> int:
    """Count rows in the target partition to verify the load succeeded."""
    with engine.connect() as conn:
        result = conn.execute(
            text("SELECT COUNT(*) FROM crypto_market_daily WHERE partition_date = :d"),
            {"d": partition_date},
        )
        return result.scalar()


def _safe_url(db_url: str) -> str:
    """Mask credentials in DB URL for safe logging."""
    if "@" in db_url:
        # postgresql://user:password@host/db → postgresql://***@host/db
        scheme = db_url.split("://")[0]
        rest = db_url.split("@", 1)[1]
        return f"{scheme}://***@{rest}"
    return db_url
