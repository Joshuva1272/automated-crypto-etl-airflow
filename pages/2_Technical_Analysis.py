import streamlit as st
import plotly.express as px
import plotly.graph_objects as go

from dashboard_utils import apply_custom_css, format_currency, load_data

st.set_page_config(page_title="Technical Analysis", page_icon="TA", layout="wide")
apply_custom_css()

st.title("Technical Analysis")
st.caption("Asset-level technical signals, RSI interpretation, volatility, moving averages, and market comparison.")
st.markdown("---")

df = load_data()

if df is None or df.empty:
    st.warning("No data found. Please run the Airflow DAG first.")
else:
    coin_list = df["name"].dropna().sort_values().tolist()
    selected_coin = st.selectbox("Select an Asset for Deep Analysis", options=coin_list)

    coin_data = df[df["name"] == selected_coin].iloc[0]

    st.subheader(f"{coin_data['name']} ({coin_data['symbol']}) Technical Profile")

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Current Price", format_currency(coin_data["price_usd"]))
    col2.metric("24h Change", f"{coin_data['price_change_pct_24h']:.2f}%")
    col3.metric("RSI 14h", f"{coin_data['rsi_14h']:.2f}")
    col4.metric("Signal", coin_data["technical_signal"])

    col_left, col_right = st.columns([1, 1])

    with col_left:
        st.subheader("RSI Gauge")

        fig_rsi = go.Figure(
            go.Indicator(
                mode="gauge+number",
                value=float(coin_data["rsi_14h"]),
                title={"text": "RSI 14h"},
                gauge={
                    "axis": {"range": [0, 100]},
                    "steps": [
                        {"range": [0, 30], "color": "#93c5fd"},
                        {"range": [30, 70], "color": "#374151"},
                        {"range": [70, 100], "color": "#fca5a5"},
                    ],
                    "threshold": {
                        "line": {"color": "#ef4444", "width": 4},
                        "thickness": 0.75,
                        "value": float(coin_data["rsi_14h"]),
                    },
                },
            )
        )
        fig_rsi.update_layout(height=420)
        st.plotly_chart(fig_rsi, use_container_width=True)

    with col_right:
        st.subheader("Technical Summary")

        st.markdown(
            f"""
            <div class="insight-box">
                <h4>{coin_data['technical_signal']} Signal</h4>
                <p>{coin_data['market_summary']}</p>
                <p><strong>Risk Level:</strong> {coin_data['risk_level']} | 
                <strong>Risk Score:</strong> {coin_data['risk_score']}/100</p>
            </div>
            """,
            unsafe_allow_html=True,
        )

        st.markdown("#### Interpretation Guide")
        st.markdown(
            """
            - RSI below 30: asset may be oversold
            - RSI between 30 and 70: neutral trading zone
            - RSI above 70: asset may be overbought
            - High volatility with negative price movement suggests higher downside risk
            """
        )

    st.markdown("---")

    st.subheader("Technical Comparison Across Market")

    fig_scatter = px.scatter(
        df,
        x="rsi_14h",
        y="price_change_pct_24h",
        size="market_cap_usd",
        color="technical_signal",
        hover_name="name",
        hover_data=["symbol", "risk_level", "volatility_score"],
        title="RSI vs 24h Price Change",
    )
    fig_scatter.update_layout(height=540)
    st.plotly_chart(fig_scatter, use_container_width=True)

    st.markdown("---")

    st.subheader("Most Volatile Assets")

    volatile_df = df.sort_values("volatility_score", ascending=False).head(20)

    fig_volatility = px.bar(
        volatile_df,
        x="name",
        y="volatility_score",
        color="risk_level",
        hover_data=["symbol", "price_change_pct_24h", "technical_signal"],
        title="Top Assets by Volatility Score",
    )
    fig_volatility.update_layout(height=520)
    st.plotly_chart(fig_volatility, use_container_width=True)

    st.markdown("---")

    st.subheader("Technical Indicator Table")

    columns = [
        "market_cap_rank",
        "name",
        "symbol",
        "price_usd",
        "price_change_pct_24h",
        "rsi_14h",
        "ma_7h",
        "volatility_score",
        "technical_signal",
        "risk_score",
        "risk_level",
    ]

    available_columns = [col for col in columns if col in df.columns]

    st.dataframe(
        df[available_columns].sort_values("market_cap_rank"),
        use_container_width=True,
        hide_index=True,
    )