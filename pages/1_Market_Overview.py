import streamlit as st
import plotly.express as px

from dashboard_utils import apply_custom_css, format_currency, get_platform_summary, load_data

st.set_page_config(page_title="Market Overview", page_icon="MO", layout="wide")
apply_custom_css()

st.title("Market Overview")
st.caption("Executive-level view of asset coverage, market cap distribution, price movement, risk, and technical direction.")
st.markdown("---")

df = load_data()

if df is None or df.empty:
    st.warning("No data found. Please run the Airflow DAG first.")
else:
    market_tiers = sorted(df["market_cap_tier"].dropna().unique()) if "market_cap_tier" in df.columns else []
    signals = sorted(df["technical_signal"].dropna().unique()) if "technical_signal" in df.columns else []
    risk_levels = sorted(df["risk_level"].dropna().unique()) if "risk_level" in df.columns else []

    st.sidebar.header("Filters")

    selected_tiers = st.sidebar.multiselect(
        "Market Cap Tier",
        options=market_tiers,
        default=market_tiers,
    )

    selected_signals = st.sidebar.multiselect(
        "Technical Signal",
        options=signals,
        default=signals,
    )

    selected_risks = st.sidebar.multiselect(
        "Risk Level",
        options=risk_levels,
        default=risk_levels,
    )

    filtered_df = df.copy()

    if selected_tiers:
        filtered_df = filtered_df[filtered_df["market_cap_tier"].isin(selected_tiers)]

    if selected_signals:
        filtered_df = filtered_df[filtered_df["technical_signal"].isin(selected_signals)]

    if selected_risks:
        filtered_df = filtered_df[filtered_df["risk_level"].isin(selected_risks)]

    summary = get_platform_summary(filtered_df)

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Assets Shown", summary["total_assets"])
    col2.metric("Total Market Cap", format_currency(summary["total_market_cap"]))
    col3.metric("Average 24h Change", f"{summary['avg_24h_change']:.2f}%")
    col4.metric("Average Risk Score", f"{summary['avg_risk_score']:.2f}/100")

    st.markdown("---")

    col_left, col_right = st.columns([2, 1])

    with col_left:
        st.subheader("Market Cap Distribution")

        fig = px.treemap(
            filtered_df.head(50),
            path=["name"],
            values="market_cap_usd",
            color="price_change_pct_24h",
            hover_data=["symbol", "price_usd", "market_cap_tier", "risk_level"],
            color_continuous_scale="RdYlGn",
            title="Top Assets by Market Capitalization",
        )
        fig.update_layout(height=540)
        st.plotly_chart(fig, use_container_width=True)

    with col_right:
        st.subheader("Technical Signal Breakdown")

        signal_counts = filtered_df["technical_signal"].value_counts().reset_index()
        signal_counts.columns = ["Signal", "Count"]

        fig_signal = px.pie(
            signal_counts,
            values="Count",
            names="Signal",
            hole=0.45,
            title="Signal Distribution",
        )
        fig_signal.update_layout(height=540)
        st.plotly_chart(fig_signal, use_container_width=True)

    st.markdown("---")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Top Gainers")
        gainers = filtered_df.sort_values("price_change_pct_24h", ascending=False).head(15)
        st.dataframe(
            gainers[
                [
                    "market_cap_rank",
                    "name",
                    "symbol",
                    "price_usd",
                    "price_change_pct_24h",
                    "technical_signal",
                    "risk_level",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    with col2:
        st.subheader("Top Losers")
        losers = filtered_df.sort_values("price_change_pct_24h", ascending=True).head(15)
        st.dataframe(
            losers[
                [
                    "market_cap_rank",
                    "name",
                    "symbol",
                    "price_usd",
                    "price_change_pct_24h",
                    "technical_signal",
                    "risk_level",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    st.markdown("---")

    st.subheader("Market Risk Map")

    fig_risk = px.scatter(
        filtered_df,
        x="price_change_pct_24h",
        y="volatility_score",
        size="market_cap_usd",
        color="risk_level",
        hover_name="name",
        hover_data=["symbol", "price_usd", "technical_signal"],
        title="24h Price Movement vs Volatility",
    )
    fig_risk.update_layout(height=540)
    st.plotly_chart(fig_risk, use_container_width=True)

    st.markdown("---")

    st.subheader("Full Market Intelligence Table")

    display_columns = [
        "market_cap_rank",
        "name",
        "symbol",
        "price_usd",
        "market_cap_usd",
        "total_volume_usd",
        "price_change_pct_24h",
        "volatility_score",
        "market_cap_tier",
        "technical_signal",
        "risk_score",
        "risk_level",
        "market_summary",
    ]

    available_columns = [col for col in display_columns if col in filtered_df.columns]

    st.dataframe(
        filtered_df[available_columns],
        use_container_width=True,
        hide_index=True,
    )