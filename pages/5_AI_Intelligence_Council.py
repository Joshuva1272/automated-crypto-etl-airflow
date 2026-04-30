import json
import time
from datetime import datetime

import pandas as pd
import requests
import streamlit as st

from dashboard_utils import apply_custom_css, format_currency, load_data

st.set_page_config(
    page_title="AI Intelligence Council",
    page_icon="AI",
    layout="wide",
)

apply_custom_css()

st.title("AI Intelligence Council")
st.caption(
    "Bring your own API keys, register multiple LLM connections, assign models to council agents, "
    "and generate a dedicated market intelligence report from live crypto data."
)

st.markdown("---")

df = load_data()

if df is None or df.empty:
    st.warning("No data found. Please run the Airflow DAG first.")
    st.stop()


# -----------------------------
# Provider API Calls
# -----------------------------

def call_openai_compatible(api_url, api_key, model, prompt):
    response = requests.post(
        api_url,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        json={
            "model": model,
            "messages": [
                {
                    "role": "system",
                    "content": "You are a professional crypto market intelligence analyst.",
                },
                {
                    "role": "user",
                    "content": prompt,
                },
            ],
            "temperature": 0.3,
        },
        timeout=120,
    )

    response.raise_for_status()
    return response.json()["choices"][0]["message"]["content"]


def call_anthropic(api_key, model, prompt):
    response = requests.post(
        "https://api.anthropic.com/v1/messages",
        headers={
            "x-api-key": api_key,
            "anthropic-version": "2023-06-01",
            "Content-Type": "application/json",
        },
        json={
            "model": model,
            "max_tokens": 2000,
            "temperature": 0.3,
            "messages": [
                {
                    "role": "user",
                    "content": prompt,
                }
            ],
        },
        timeout=120,
    )

    response.raise_for_status()
    return response.json()["content"][0]["text"]


def call_gemini(api_key, model, prompt):
    response = requests.post(
        f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
        headers={
            "x-goog-api-key": api_key,
            "Content-Type": "application/json",
        },
        json={
            "contents": [
                {
                    "parts": [
                        {
                            "text": prompt,
                        }
                    ]
                }
            ],
            "generationConfig": {
                "temperature": 0.3,
            },
        },
        timeout=120,
    )

    response.raise_for_status()

    data = response.json()

    if "candidates" not in data or not data["candidates"]:
        raise ValueError(f"No Gemini response returned: {data}")

    return data["candidates"][0]["content"]["parts"][0]["text"]


def run_llm_connection(connection, prompt):
    provider = connection["provider"]
    api_key = connection["api_key"]
    model = connection["model"]

    if provider == "OpenAI":
        return call_openai_compatible(
            api_url="https://api.openai.com/v1/chat/completions",
            api_key=api_key,
            model=model,
            prompt=prompt,
        )

    if provider == "Groq":
        return call_openai_compatible(
            api_url="https://api.groq.com/openai/v1/chat/completions",
            api_key=api_key,
            model=model,
            prompt=prompt,
        )

    if provider == "OpenRouter":
        return call_openai_compatible(
            api_url="https://openrouter.ai/api/v1/chat/completions",
            api_key=api_key,
            model=model,
            prompt=prompt,
        )

    if provider == "Anthropic":
        return call_anthropic(
            api_key=api_key,
            model=model,
            prompt=prompt,
        )

    if provider == "Gemini":
        return call_gemini(
            api_key=api_key,
            model=model,
            prompt=prompt,
        )

    raise ValueError("Unsupported provider selected.")


# -----------------------------
# Prompt Helpers
# -----------------------------

def prepare_asset_context(selected_assets_df):
    rows = []

    for _, row in selected_assets_df.iterrows():
        rows.append(
            {
                "rank": int(row.get("market_cap_rank", 0)) if pd.notna(row.get("market_cap_rank", 0)) else None,
                "name": row.get("name", "Unknown"),
                "symbol": row.get("symbol", "N/A"),
                "price_usd": float(row.get("price_usd", 0)) if pd.notna(row.get("price_usd", 0)) else None,
                "market_cap_usd": float(row.get("market_cap_usd", 0)) if pd.notna(row.get("market_cap_usd", 0)) else None,
                "volume_usd": float(row.get("total_volume_usd", 0)) if pd.notna(row.get("total_volume_usd", 0)) else None,
                "price_change_pct_24h": float(row.get("price_change_pct_24h", 0)) if pd.notna(row.get("price_change_pct_24h", 0)) else None,
                "volatility_score": float(row.get("volatility_score", 0)) if pd.notna(row.get("volatility_score", 0)) else None,
                "rsi_14h": float(row.get("rsi_14h", 0)) if pd.notna(row.get("rsi_14h", 0)) else None,
                "ma_7h": float(row.get("ma_7h", 0)) if pd.notna(row.get("ma_7h", 0)) else None,
                "sentiment_score": float(row.get("nlp_sentiment_score", 0)) if pd.notna(row.get("nlp_sentiment_score", 0)) else None,
                "technical_signal": row.get("technical_signal", "Neutral"),
                "risk_score": float(row.get("risk_score", 0)) if pd.notna(row.get("risk_score", 0)) else None,
                "risk_level": row.get("risk_level", "Unknown"),
            }
        )

    return json.dumps(rows, indent=2)


def build_agent_prompt(agent_role, analysis_mode, asset_context, user_question):
    return f"""
You are a professional crypto market intelligence analyst.

Council role:
{agent_role}

Analysis mode:
{analysis_mode}

Crypto market data:
{asset_context}

Customer request:
{user_question}

Rules:
- Analyse only the data provided.
- Do not invent missing values.
- Do not provide direct financial advice.
- Explain uncertainty clearly.
- Use a professional, product-ready tone.
- Keep your response structured and practical.

Required structure:
1. Key observations
2. Risk interpretation
3. Strengths
4. Weaknesses
5. Final judgement
"""


def build_consensus_prompt(agent_outputs, analysis_mode, asset_context):
    return f"""
You are the final AI council moderator.

Review all council outputs and generate one final customer-ready intelligence report.

Analysis mode:
{analysis_mode}

Original data:
{asset_context}

Council outputs:
{json.dumps(agent_outputs, indent=2)}

Create the final report with:
1. Executive summary
2. Areas of agreement
3. Areas of disagreement
4. Strongest assets
5. Weakest assets
6. Main risks
7. Final council judgement
8. Confidence score from 0 to 100

Do not provide direct financial advice.
"""


# -----------------------------
# Session State
# -----------------------------

if "llm_connections" not in st.session_state:
    st.session_state.llm_connections = []

if "last_council_outputs" not in st.session_state:
    st.session_state.last_council_outputs = []

if "last_consensus" not in st.session_state:
    st.session_state.last_consensus = ""


# -----------------------------
# Step 1: Customer API Connections
# -----------------------------

st.subheader("Step 1: Register Your LLM API Connections")

st.info(
    "Customers can paste their own API keys here. Keys are used only during the active Streamlit session "
    "and are not stored in the database."
)

with st.container(border=True):
    connection_name = st.text_input(
        "Connection Name",
        placeholder="Example: My Gemini Pro Key, Client OpenAI Key, Research Groq Key",
    )

    provider = st.selectbox(
        "Provider",
        ["OpenAI", "Anthropic", "Gemini", "Groq", "OpenRouter"],
    )

    api_key = st.text_input(
        "API Key",
        type="password",
        placeholder="Paste API key here",
    )

    model = st.text_input(
        "Model Name",
        placeholder=(
            "Examples: gpt-4o-mini, claude-3-5-haiku-latest, "
            "gemini-2.5-flash, llama-3.1-8b-instant, openai/gpt-4o-mini"
        ),
    )

    add_connection = st.button("Add LLM Connection", use_container_width=True)

    if add_connection:
        if not connection_name.strip():
            st.error("Please enter a connection name.")
        elif not api_key.strip():
            st.error("Please paste an API key.")
        elif not model.strip():
            st.error("Please enter the exact model name you want to use.")
        else:
            st.session_state.llm_connections.append(
                {
                    "name": connection_name.strip(),
                    "provider": provider,
                    "api_key": api_key.strip(),
                    "model": model.strip(),
                }
            )
            st.success(f"Connection added: {connection_name.strip()}")

if st.session_state.llm_connections:
    st.markdown("### Active LLM Connections")

    connection_display = []

    for index, connection in enumerate(st.session_state.llm_connections):
        connection_display.append(
            {
                "ID": index + 1,
                "Connection Name": connection["name"],
                "Provider": connection["provider"],
                "Model": connection["model"],
                "API Key Status": "Provided",
            }
        )

    st.dataframe(
        pd.DataFrame(connection_display),
        use_container_width=True,
        hide_index=True,
    )

    remove_index = st.number_input(
        "Remove connection by ID",
        min_value=1,
        max_value=len(st.session_state.llm_connections),
        value=1,
        step=1,
    )

    if st.button("Remove Selected Connection", use_container_width=True):
        removed = st.session_state.llm_connections.pop(remove_index - 1)
        st.warning(f"Removed connection: {removed['name']}")
        st.rerun()
else:
    st.warning("No LLM connections added yet.")

st.markdown("---")


# -----------------------------
# Step 2: Analysis Setup
# -----------------------------

st.subheader("Step 2: Select Analysis Setup")

analysis_mode = st.selectbox(
    "Analysis Mode",
    [
        "Executive Market Summary",
        "Risk Analysis",
        "Technical Analysis",
        "Sentiment Analysis",
        "Asset Comparison",
        "Portfolio Review",
        "Unusual Market Behaviour Detection",
        "Launch-Ready Investor Report",
    ],
)

asset_limit = st.slider(
    "Maximum Assets to Include",
    min_value=3,
    max_value=50,
    value=10,
    step=1,
)

available_assets = df["name"].dropna().sort_values().tolist()

selected_assets = st.multiselect(
    "Select Assets for AI Analysis",
    options=available_assets,
    default=available_assets[: min(asset_limit, len(available_assets))],
)

selected_assets = selected_assets[:asset_limit]

selected_df = df[df["name"].isin(selected_assets)].copy()

if selected_df.empty:
    st.warning("Please select at least one asset.")
    st.stop()

display_columns = [
    "market_cap_rank",
    "name",
    "symbol",
    "price_usd",
    "market_cap_usd",
    "total_volume_usd",
    "price_change_pct_24h",
    "volatility_score",
    "rsi_14h",
    "ma_7h",
    "nlp_sentiment_score",
    "technical_signal",
    "risk_score",
    "risk_level",
]

available_columns = [col for col in display_columns if col in selected_df.columns]

st.markdown("### Selected Market Data")

st.dataframe(
    selected_df[available_columns],
    use_container_width=True,
    hide_index=True,
)

col1, col2, col3, col4 = st.columns(4)
col1.metric("Selected Assets", len(selected_df))
col2.metric("Total Market Cap", format_currency(selected_df["market_cap_usd"].sum()))
col3.metric("Average 24h Change", f"{selected_df['price_change_pct_24h'].mean():.2f}%")
col4.metric("Average Risk Score", f"{selected_df['risk_score'].mean():.2f}/100")

st.markdown("---")


# -----------------------------
# Step 3: Assign Agents to Connections
# -----------------------------

st.subheader("Step 3: Assign Council Agents to LLM Connections")

default_agents = [
    "Technical Analyst",
    "Risk Analyst",
    "Sentiment Analyst",
    "Skeptical Reviewer",
    "Executive Advisor",
]

agent_roles = st.multiselect(
    "Select Council Agents",
    options=[
        "Technical Analyst",
        "Risk Analyst",
        "Sentiment Analyst",
        "Skeptical Reviewer",
        "Executive Advisor",
        "Portfolio Strategist",
        "Market Volatility Specialist",
        "Compliance Reviewer",
        "Customer-Facing Report Writer",
    ],
    default=default_agents,
)

connection_labels = [
    f"{idx + 1}. {connection['name']} | {connection['provider']} | {connection['model']}"
    for idx, connection in enumerate(st.session_state.llm_connections)
]

agent_connection_map = {}

if not st.session_state.llm_connections:
    st.warning("Add at least one LLM connection before assigning council agents.")
else:
    for agent in agent_roles:
        selected_connection_label = st.selectbox(
            f"Model connection for {agent}",
            options=connection_labels,
            key=f"connection_for_{agent}",
        )

        selected_index = connection_labels.index(selected_connection_label)
        agent_connection_map[agent] = st.session_state.llm_connections[selected_index]

st.markdown("---")


# -----------------------------
# Step 4: Customer Request
# -----------------------------

st.subheader("Step 4: Enter Customer Analysis Request")

user_question = st.text_area(
    "Analysis Request",
    value=(
        "Analyse the selected crypto assets using the available market, technical, sentiment, "
        "and risk data. Identify the strongest and weakest assets, explain the main risks, "
        "and produce a professional final judgement."
    ),
    height=140,
)

st.markdown("---")


# -----------------------------
# Step 5: Run Council
# -----------------------------

run_button = st.button("Run AI Intelligence Council", use_container_width=True)

if run_button:
    if not st.session_state.llm_connections:
        st.error("Please add at least one LLM API connection first.")
        st.stop()

    if not agent_roles:
        st.error("Please select at least one council agent.")
        st.stop()

    asset_context = prepare_asset_context(selected_df)
    council_outputs = []

    with st.status("Running AI Intelligence Council...", expanded=True) as status:
        for agent_role in agent_roles:
            connection = agent_connection_map[agent_role]

            st.write(
                f"Running {agent_role} using {connection['name']} "
                f"({connection['provider']} | {connection['model']})"
            )

            prompt = build_agent_prompt(
                agent_role=agent_role,
                analysis_mode=analysis_mode,
                asset_context=asset_context,
                user_question=user_question,
            )

            try:
                started_at = time.time()

                output = run_llm_connection(
                    connection=connection,
                    prompt=prompt,
                )

                elapsed = round(time.time() - started_at, 2)

                council_outputs.append(
                    {
                        "agent_role": agent_role,
                        "connection_name": connection["name"],
                        "provider": connection["provider"],
                        "model": connection["model"],
                        "runtime_seconds": elapsed,
                        "status": "Success",
                        "output": output,
                    }
                )

            except Exception as e:
                council_outputs.append(
                    {
                        "agent_role": agent_role,
                        "connection_name": connection["name"],
                        "provider": connection["provider"],
                        "model": connection["model"],
                        "runtime_seconds": None,
                        "status": "Failed",
                        "output": f"Error: {e}",
                    }
                )

        status.update(label="Council analysis complete.", state="complete", expanded=False)

    st.session_state.last_council_outputs = council_outputs

    st.markdown("---")
    st.subheader("Individual Council Responses")

    for item in council_outputs:
        with st.expander(
            f"{item['agent_role']} | {item['connection_name']} | {item['provider']} | {item['model']}",
            expanded=item["status"] == "Failed",
        ):
            st.caption(f"Status: {item['status']}")

            if item["runtime_seconds"] is not None:
                st.caption(f"Runtime: {item['runtime_seconds']} seconds")

            st.markdown(item["output"])

    st.markdown("---")
    st.subheader("Final Council Consensus")

    successful_outputs = [
        output for output in council_outputs if output["status"] == "Success"
    ]

    if not successful_outputs:
        st.error("No successful council responses were generated. Please check the API keys and model names.")
        st.stop()

    consensus_options = [
        f"{idx + 1}. {connection['name']} | {connection['provider']} | {connection['model']}"
        for idx, connection in enumerate(st.session_state.llm_connections)
    ]

    consensus_connection_label = st.selectbox(
        "Select the LLM connection to generate the final consensus",
        options=consensus_options,
    )

    consensus_index = consensus_options.index(consensus_connection_label)
    consensus_connection = st.session_state.llm_connections[consensus_index]

    consensus_prompt = build_consensus_prompt(
        agent_outputs=successful_outputs,
        analysis_mode=analysis_mode,
        asset_context=asset_context,
    )

    try:
        with st.spinner(
            f"Generating final consensus using {consensus_connection['name']}..."
        ):
            final_consensus = run_llm_connection(
                connection=consensus_connection,
                prompt=consensus_prompt,
            )

        st.session_state.last_consensus = final_consensus

        st.markdown(final_consensus)

        report_markdown = f"""
# AI Intelligence Council Report

Generated: {datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")}

## Analysis Mode
{analysis_mode}

## Selected Assets
{", ".join(selected_assets)}

## Final Consensus
{final_consensus}

## Individual Council Outputs
"""

        for item in council_outputs:
            report_markdown += f"""

### {item["agent_role"]} | {item["connection_name"]} | {item["provider"]} | {item["model"]}

Status: {item["status"]}

{item["output"]}
"""

        st.download_button(
            label="Download Council Report",
            data=report_markdown,
            file_name="ai_intelligence_council_report.md",
            mime="text/markdown",
            use_container_width=True,
        )

    except Exception as e:
        st.error(f"Final consensus generation failed: {e}")