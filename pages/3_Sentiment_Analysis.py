import streamlit as st
import plotly.express as px

from dashboard_utils import apply_custom_css, load_data

st.set_page_config(page_title="Sentiment Intelligence", page_icon="🧠", layout="wide")
apply_custom_css()

st.title("🧠 Sentiment Intelligence")
st.caption("NLP-style sentiment scoring, bullish/bearish classification, volatility relationship, and risk context.")
st.markdown("---")

df = load_data()

if df is None or df.empty:
    st.warning("⚠️ No data found. Please run the Airflow DAG first.")
else:
    col1, col2, col3, col4 = st.columns(4)

    avg_sentiment = df["nlp_sentiment_score"].mean()
    bullish_count = (df["technical_signal"] == "Bullish").sum()
    bearish_count = (df["technical_signal"] == "Bearish").sum()
    neutral_count = (df["technical_signal"] == "Neutral").sum()

    col1.metric("Average Sentiment", f"{avg_sentiment:.3f}")
    col2.metric("Bullish Assets", bullish_count)
    col3.metric("Bearish Assets", bearish_count)
    col4.metric("Neutral Assets", neutral_count)

    st.markdown("---")

    col_left, col_right = st.columns([2, 1])

    with col_left:
        st.subheader("📊 Sentiment Score Distribution")

        fig_hist = px.histogram(
            df,
            x="nlp_sentiment_score",
            nbins=25,
            color="technical_signal",
            title="Distribution of NLP Sentiment Scores",
        )
        fig_hist.update_layout(height=500)
        st.plotly_chart(fig_hist, use_container_width=True)

    with col_right:
        st.subheader("🧭 Sentiment Categories")

        signal_counts = df["technical_signal"].value_counts().reset_index()
        signal_counts.columns = ["Signal", "Count"]

        fig_pie = px.pie(
            signal_counts,
            values="Count",
            names="Signal",
            hole=0.45,
            title="Bullish vs Bearish vs Neutral",
        )
        fig_pie.update_layout(height=500)
        st.plotly_chart(fig_pie, use_container_width=True)

    st.markdown("---")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("🚀 Top 10 Bullish Sentiment Assets")

        top_bullish = df.sort_values("nlp_sentiment_score", ascending=False).head(10)

        st.dataframe(
            top_bullish[
                [
                    "market_cap_rank",
                    "name",
                    "symbol",
                    "nlp_sentiment_score",
                    "price_change_pct_24h",
                    "technical_signal",
                    "risk_level",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    with col2:
        st.subheader("📉 Top 10 Bearish Sentiment Assets")

        top_bearish = df.sort_values("nlp_sentiment_score", ascending=True).head(10)

        st.dataframe(
            top_bearish[
                [
                    "market_cap_rank",
                    "name",
                    "symbol",
                    "nlp_sentiment_score",
                    "price_change_pct_24h",
                    "technical_signal",
                    "risk_level",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    st.markdown("---")

    st.subheader("🔥 Sentiment vs Volatility Risk Map")

    fig_heat = px.density_heatmap(
        df,
        x="nlp_sentiment_score",
        y="volatility_score",
        marginal_x="histogram",
        marginal_y="histogram",
        title="Relationship Between Sentiment and Volatility",
    )
    fig_heat.update_layout(height=560)
    st.plotly_chart(fig_heat, use_container_width=True)

    st.markdown("---")

    st.subheader("🧠 Generated Market Commentary")

    commentary_df = df.sort_values("market_cap_rank").head(15)

    for _, row in commentary_df.iterrows():
        st.markdown(
            f"""
            <div class="insight-box">
                <h4>{row['name']} ({row['symbol']})</h4>
                <p>{row['market_summary']}</p>
                <p>
                    <strong>Sentiment Score:</strong> {row['nlp_sentiment_score']:.3f} |
                    <strong>Signal:</strong> {row['technical_signal']} |
                    <strong>Risk:</strong> {row['risk_level']}
                </p>
            </div>
            """,
            unsafe_allow_html=True,
        )