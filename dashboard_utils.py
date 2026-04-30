import os
import sqlite3
from datetime import datetime

import numpy as np
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///data/crypto.db")


@st.cache_data(ttl=300)
def load_data(latest_only=True):
    try:
        if DATABASE_URL.startswith("sqlite:///"):
            path = DATABASE_URL.replace("sqlite:///", "").replace("/opt/airflow/", "")

            if not os.path.exists(path):
                path = "data/crypto.db"

            if not os.path.exists(path):
                return None

            conn = sqlite3.connect(path)
        else:
            engine = create_engine(DATABASE_URL)
            conn = engine.connect()

        query = """
            SELECT *
            FROM crypto_market_daily
            ORDER BY market_cap_rank ASC
        """

        df = pd.read_sql(query, conn)
        conn.close()

        if df.empty:
            return df

        df = clean_dashboard_data(df)

        if latest_only:
            df = keep_latest_snapshot(df)

        return df

    except Exception as e:
        st.error(f"Database connection error: {e}")
        return None


def keep_latest_snapshot(df):
    if "partition_date" in df.columns and df["partition_date"].notna().any():
        latest_partition = df["partition_date"].max()
        df = df[df["partition_date"] == latest_partition].copy()

    if "loaded_at" in df.columns:
        df = df.sort_values("loaded_at", ascending=False)

    if "coin_id" in df.columns:
        df = df.drop_duplicates(subset=["coin_id"], keep="first")
    elif "symbol" in df.columns:
        df = df.drop_duplicates(subset=["symbol"], keep="first")
    elif "name" in df.columns:
        df = df.drop_duplicates(subset=["name"], keep="first")

    return df.sort_values("market_cap_rank").reset_index(drop=True)


def clean_dashboard_data(df):
    numeric_columns = [
        "price_usd",
        "market_cap_usd",
        "total_volume_usd",
        "price_change_pct_24h",
        "volatility_score",
        "rsi_14h",
        "ma_7h",
        "nlp_sentiment_score",
        "high_24h",
        "low_24h",
        "market_cap_rank",
    ]

    for col in numeric_columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    if "symbol" in df.columns:
        df["symbol"] = df["symbol"].astype(str).str.upper()

    if "loaded_at" in df.columns:
        df["loaded_at"] = pd.to_datetime(df["loaded_at"], errors="coerce")

    if "partition_date" in df.columns:
        df["partition_date"] = pd.to_datetime(df["partition_date"], errors="coerce").dt.date

    df["risk_score"] = df.apply(calculate_risk_score, axis=1)
    df["risk_level"] = df["risk_score"].apply(assign_risk_level)
    df["technical_signal"] = df.apply(generate_technical_signal, axis=1)
    df["market_summary"] = df.apply(generate_market_summary, axis=1)

    return df


def apply_custom_css():
    st.markdown(
        """
        <style>
        .block-container {
            padding-top: 2rem;
            padding-bottom: 2rem;
            max-width: 1500px;
        }

        h1, h2, h3 {
            letter-spacing: -0.02em;
        }

        .hero-section {
            padding: 2.25rem;
            border-radius: 18px;
            background: linear-gradient(135deg, #0f172a 0%, #111827 60%, #1e293b 100%);
            border: 1px solid #334155;
            margin-bottom: 1.75rem;
        }

        .hero-section h1 {
            color: #ffffff;
            font-size: 2.4rem;
            margin-bottom: 0.4rem;
        }

        .hero-section p {
            color: #cbd5e1;
            font-size: 1rem;
            margin-bottom: 0;
            max-width: 900px;
        }

        .stMetric {
            background-color: #111827;
            padding: 18px;
            border-radius: 16px;
            border: 1px solid #334155;
            box-shadow: 0 8px 24px rgba(0,0,0,0.18);
        }

        div[data-testid="stMetricLabel"] {
            color: #cbd5e1;
            font-size: 0.9rem;
        }

        div[data-testid="stMetricValue"] {
            color: #f8fafc;
            font-size: 1.8rem;
        }

        .feature-grid {
            display: grid;
            grid-template-columns: repeat(2, minmax(0, 1fr));
            gap: 1rem;
            margin-top: 1rem;
        }

        .feature-card {
            background-color: #111827;
            border: 1px solid #334155;
            border-radius: 16px;
            padding: 1.25rem;
        }

        .feature-card h3 {
            color: #ffffff;
            margin-bottom: 0.5rem;
        }

        .feature-card p {
            color: #cbd5e1;
        }

        .insight-box {
            background-color: #111827;
            border-left: 4px solid #64748b;
            padding: 1rem;
            border-radius: 12px;
            margin-bottom: 1rem;
            border-top: 1px solid #334155;
            border-right: 1px solid #334155;
            border-bottom: 1px solid #334155;
        }

        .section-divider {
            margin-top: 2rem;
            margin-bottom: 2rem;
            border-top: 1px solid #334155;
        }

        [data-testid="stSidebar"] {
            background-color: #111827;
        }

        [data-testid="stSidebar"] * {
            color: #e5e7eb;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def format_currency(value):
    if pd.isna(value):
        return "N/A"

    value = float(value)

    if abs(value) >= 1_000_000_000_000:
        return f"${value / 1_000_000_000_000:.2f}T"
    if abs(value) >= 1_000_000_000:
        return f"${value / 1_000_000_000:.2f}B"
    if abs(value) >= 1_000_000:
        return f"${value / 1_000_000:.2f}M"
    if abs(value) >= 1_000:
        return f"${value / 1_000:.2f}K"

    return f"${value:,.2f}"


def calculate_risk_score(row):
    score = 0

    volatility = row.get("volatility_score", 0)
    price_change = abs(row.get("price_change_pct_24h", 0))
    rsi = row.get("rsi_14h", 50)
    sentiment = row.get("nlp_sentiment_score", 0)

    if pd.notna(volatility):
        score += min(float(volatility) * 2, 35)

    if pd.notna(price_change):
        score += min(float(price_change) * 2, 30)

    if pd.notna(rsi):
        if rsi < 30 or rsi > 70:
            score += 20
        else:
            score += 8

    if pd.notna(sentiment):
        if sentiment < -0.2:
            score += 15
        elif sentiment > 0.2:
            score += 5
        else:
            score += 8

    return round(min(score, 100), 2)


def assign_risk_level(score):
    if score < 35:
        return "Low"
    if score < 70:
        return "Medium"
    return "High"


def generate_technical_signal(row):
    rsi = row.get("rsi_14h", np.nan)
    price_change = row.get("price_change_pct_24h", np.nan)
    sentiment = row.get("nlp_sentiment_score", np.nan)

    bullish_points = 0
    bearish_points = 0

    if pd.notna(rsi):
        if rsi < 30:
            bullish_points += 1
        elif rsi > 70:
            bearish_points += 1

    if pd.notna(price_change):
        if price_change > 3:
            bullish_points += 1
        elif price_change < -3:
            bearish_points += 1

    if pd.notna(sentiment):
        if sentiment > 0.15:
            bullish_points += 1
        elif sentiment < -0.15:
            bearish_points += 1

    if bullish_points > bearish_points:
        return "Bullish"
    if bearish_points > bullish_points:
        return "Bearish"
    return "Neutral"


def generate_market_summary(row):
    name = row.get("name", "This asset")
    signal = row.get("technical_signal", "Neutral")
    risk = row.get("risk_level", "Medium")

    if signal == "Bullish":
        return f"{name} is showing positive short-term momentum with a {risk.lower()} risk profile."
    if signal == "Bearish":
        return f"{name} is showing downside pressure with a {risk.lower()} risk profile."

    return f"{name} is currently moving in a relatively neutral range with a {risk.lower()} risk profile."


def get_platform_summary(df):
    total_market_cap = df["market_cap_usd"].sum() if "market_cap_usd" in df.columns else 0
    avg_24h_change = df["price_change_pct_24h"].mean() if "price_change_pct_24h" in df.columns else 0
    avg_risk_score = df["risk_score"].mean() if "risk_score" in df.columns else 0

    if "loaded_at" in df.columns and df["loaded_at"].notna().any():
        last_updated = df["loaded_at"].max().strftime("%Y-%m-%d %H:%M:%S UTC")
    else:
        last_updated = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    top_gainers = df.sort_values("price_change_pct_24h", ascending=False).head(10)
    top_losers = df.sort_values("price_change_pct_24h", ascending=True).head(10)

    return {
        "total_assets": len(df),
        "total_market_cap": total_market_cap,
        "avg_24h_change": avg_24h_change,
        "avg_risk_score": avg_risk_score,
        "last_updated": last_updated,
        "top_gainers": top_gainers,
        "top_losers": top_losers,
    }


def get_quality_summary(df):
    total_records = len(df)
    duplicate_coins = df["coin_id"].duplicated().sum() if "coin_id" in df.columns else 0
    missing_price = df["price_usd"].isna().sum() if "price_usd" in df.columns else 0
    missing_market_cap = df["market_cap_usd"].isna().sum() if "market_cap_usd" in df.columns else 0

    freshness_status = "OK"

    if "loaded_at" in df.columns and df["loaded_at"].notna().any():
        hours_old = (
            pd.Timestamp.utcnow().tz_localize(None)
            - df["loaded_at"].max().tz_localize(None)
        ).total_seconds() / 3600

        if hours_old > 48:
            freshness_status = "Stale"
    else:
        freshness_status = "Unknown"

    return pd.DataFrame(
        {
            "Metric": [
                "Total Records",
                "Duplicate Assets",
                "Missing Prices",
                "Missing Market Caps",
                "Freshness Status",
            ],
            "Value": [
                total_records,
                duplicate_coins,
                missing_price,
                missing_market_cap,
                freshness_status,
            ],
            "Status": [
                "Passed" if total_records > 0 else "Failed",
                "Passed" if duplicate_coins == 0 else "Review",
                "Passed" if missing_price == 0 else "Review",
                "Passed" if missing_market_cap == 0 else "Review",
                "Passed" if freshness_status == "OK" else "Review",
            ],
        }
    )