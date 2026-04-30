import os

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard_utils import apply_custom_css, get_quality_summary, load_data

st.set_page_config(page_title="Pipeline Health", page_icon="🏥", layout="wide")
apply_custom_css()

st.title("🏥 Pipeline Health & Data Quality")
st.caption("Operational monitoring for database status, ETL freshness, validation health, and data integrity.")
st.markdown("---")

df = load_data()

database_exists = os.path.exists("data/crypto.db")

col1, col2, col3, col4 = st.columns(4)

if database_exists:
    col1.metric("Database Status", "Online")
else:
    col1.metric("Database Status", "Missing")

if df is not None and not df.empty:
    total_records = len(df)
    unique_assets = df["coin_id"].nunique() if "coin_id" in df.columns else len(df)

    if "loaded_at" in df.columns and df["loaded_at"].notna().any():
        last_load = df["loaded_at"].max()
        freshness_hours = (
            pd.Timestamp.utcnow().tz_localize(None) - last_load.tz_localize(None)
        ).total_seconds() / 3600
    else:
        last_load = None
        freshness_hours = None

    col2.metric("Total Records", total_records)
    col3.metric("Unique Assets", unique_assets)
    col4.metric(
        "Data Freshness",
        f"{freshness_hours:.1f} hrs old" if freshness_hours is not None else "Unknown",
    )
else:
    col2.metric("Total Records", "0")
    col3.metric("Unique Assets", "0")
    col4.metric("Data Freshness", "Unknown")

st.markdown("---")

if df is None or df.empty:
    st.warning("⚠️ No data found. Please run the Airflow DAG first.")
else:
    st.subheader("🕒 Latest Refresh")

    if last_load is not None:
        st.success(f"Last Data Refresh: {last_load.strftime('%Y-%m-%d %H:%M:%S UTC')}")
    else:
        st.warning("No valid `loaded_at` timestamp found.")

    st.markdown("---")

    st.subheader("✅ Data Quality Summary")

    quality_df = get_quality_summary(df)

    st.dataframe(
        quality_df,
        use_container_width=True,
        hide_index=True,
    )

    st.markdown("---")

    st.subheader("📊 Validation Scorecard")

    duplicate_count = df["coin_id"].duplicated().sum() if "coin_id" in df.columns else 0
    missing_price = df["price_usd"].isna().sum() if "price_usd" in df.columns else 0
    missing_market_cap = df["market_cap_usd"].isna().sum() if "market_cap_usd" in df.columns else 0
    invalid_prices = (df["price_usd"] <= 0).sum() if "price_usd" in df.columns else 0

    checks = pd.DataFrame(
        {
            "Check": [
                "Database file exists",
                "Records available",
                "No duplicate coin IDs",
                "No missing prices",
                "No missing market caps",
                "No invalid prices",
            ],
            "Result": [
                database_exists,
                len(df) > 0,
                duplicate_count == 0,
                missing_price == 0,
                missing_market_cap == 0,
                invalid_prices == 0,
            ],
        }
    )

    checks["Status"] = checks["Result"].apply(lambda x: "✅ Passed" if x else "❌ Failed")

    passed = checks["Result"].sum()
    total = len(checks)
    success_rate = passed / total * 100

    col1, col2, col3 = st.columns(3)
    col1.metric("Checks Run", total)
    col2.metric("Checks Passed", int(passed))
    col3.metric("Success Rate", f"{success_rate:.1f}%")

    st.dataframe(
        checks[["Check", "Status"]],
        use_container_width=True,
        hide_index=True,
    )

    st.markdown("---")

    st.subheader("📦 Partition Monitoring")

    if "partition_date" in df.columns:
        partitions = df.groupby("partition_date").size().reset_index(name="record_count")

        fig_partition = px.bar(
            partitions,
            x="partition_date",
            y="record_count",
            title="Records Loaded by Partition Date",
        )
        fig_partition.update_layout(height=460)
        st.plotly_chart(fig_partition, use_container_width=True)
    else:
        st.info("No partition_date column found.")

    st.markdown("---")

    st.subheader("🧪 Column Completeness")

    completeness = pd.DataFrame(
        {
            "Column": df.columns,
            "Missing Values": [df[col].isna().sum() for col in df.columns],
            "Completeness %": [round((1 - df[col].isna().mean()) * 100, 2) for col in df.columns],
        }
    ).sort_values("Completeness %")

    fig_complete = px.bar(
        completeness,
        x="Column",
        y="Completeness %",
        title="Column Completeness Percentage",
    )
    fig_complete.update_layout(height=520)
    st.plotly_chart(fig_complete, use_container_width=True)

    st.dataframe(
        completeness,
        use_container_width=True,
        hide_index=True,
    )