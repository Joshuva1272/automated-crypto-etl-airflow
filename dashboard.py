import streamlit as st

from dashboard_utils import apply_custom_css, format_currency, get_platform_summary, load_data

st.set_page_config(
    page_title="CryptoPulse Intelligence Platform",
    page_icon="CP",
    layout="wide",
)

apply_custom_css()

st.markdown(
    """
    <div class="hero-section">
        <h1>CryptoPulse Intelligence Platform</h1>
        <p>
        A production-ready crypto market intelligence platform combining automated ETL,
        market analytics, technical indicators, sentiment intelligence, risk scoring,
        and pipeline monitoring in one unified interface.
        </p>
    </div>
    """,
    unsafe_allow_html=True,
)

df = load_data()

if df is None or df.empty:
    st.error("Database not found or no records available. Please run the Airflow ETL pipeline first.")
    st.info("Expected database path: data/crypto.db")
else:
    summary = get_platform_summary(df)

    st.success("Connected to Data Warehouse")
    st.caption(f"Latest data refresh: {summary['last_updated']}")

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Tracked Assets", summary["total_assets"])
    col2.metric("Total Market Cap", format_currency(summary["total_market_cap"]))
    col3.metric("Average 24h Change", f"{summary['avg_24h_change']:.2f}%")
    col4.metric("Average Risk Score", f"{summary['avg_risk_score']:.2f}/100")

    st.markdown("---")

    st.subheader("Market Snapshot")

    col_left, col_right = st.columns(2)

    with col_left:
        st.markdown("#### Top Gainers")
        st.dataframe(
            summary["top_gainers"][
                ["market_cap_rank", "name", "symbol", "price_usd", "price_change_pct_24h", "risk_level"]
            ],
            use_container_width=True,
            hide_index=True,
        )

    with col_right:
        st.markdown("#### Top Losers")
        st.dataframe(
            summary["top_losers"][
                ["market_cap_rank", "name", "symbol", "price_usd", "price_change_pct_24h", "risk_level"]
            ],
            use_container_width=True,
            hide_index=True,
        )

    st.markdown("---")

    st.subheader("Platform Modules")

    st.markdown(
        """
        <div class="feature-grid">
            <div class="feature-card">
                <h3>Market Overview</h3>
                <p>Monitor total market performance, asset tiers, gainers, losers, dominance, and volatility distribution.</p>
            </div>
            <div class="feature-card">
                <h3>Technical Analysis</h3>
                <p>Analyze RSI, moving averages, price movement, volatility, momentum, and automated market signals.</p>
            </div>
            <div class="feature-card">
                <h3>Sentiment Intelligence</h3>
                <p>Evaluate sentiment scores, market direction, bullish and bearish asset behavior, and risk context.</p>
            </div>
            <div class="feature-card">
                <h3>Pipeline Health</h3>
                <p>Track database freshness, record integrity, duplicates, missing values, partitions, and ETL quality.</p>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.markdown("---")

    st.subheader("Product Roadmap")
    st.markdown(
        """
        - Portfolio watchlists and saved asset groups
        - Price, volatility, and sentiment alerting
        - PostgreSQL deployment mode
        - Historical trend analysis
        - Authentication and admin access
        - API service layer for external integrations
        - Machine learning based movement classification
        """
    )

st.sidebar.success("Select a platform module.")