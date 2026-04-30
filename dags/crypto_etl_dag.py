"""
Crypto Market ETL Pipeline DAG
================================
Extracts cryptocurrency market data from CoinGecko API,
transforms it with Pandas, and loads into SQLite/PostgreSQL.

Schedule: Daily at 8:00 AM UTC
"""

from datetime import datetime, timedelta
import logging
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.hooks.base import BaseHook

# Import our ETL modules
import sys
sys.path.insert(0, '/opt/airflow/plugins')
from etl.extract import extract_crypto_data
from etl.transform import transform_crypto_data
from etl.load import load_to_database
from etl.validate import validate_data

logger = logging.getLogger(__name__)

# ─── Default Arguments ────────────────────────────────────────────────────────

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email": ["alerts@yourcompany.com"],          # Change to your email
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

# ─── DAG Definition ───────────────────────────────────────────────────────────

dag = DAG(
    dag_id="crypto_market_etl",
    default_args=default_args,
    description="Daily ETL pipeline: CoinGecko API → Pandas transform → Database",
    schedule_interval="0 8 * * *",       # Every day at 8:00 AM UTC
    catchup=False,
    max_active_runs=1,
    tags=["etl", "crypto", "production"],
    doc_md="""
    ## Crypto Market ETL Pipeline

    ### What does this DAG do?
    1. **Extract** — Fetches top 100 cryptocurrencies from CoinGecko API
    2. **Validate Raw** — Checks schema and completeness of raw data
    3. **Transform** — Cleans, normalises, and enriches data using Pandas
    4. **Validate Transformed** — Business-rule checks before loading
    5. **Load** — Writes to SQLite (dev) or PostgreSQL (prod)
    6. **Alert on failure** — Sends email if any task fails

    ### Key Metrics Tracked
    - Price (USD), 24h change %, market cap, volume
    - Derived: volatility score, market dominance %
    """,
)

# ─── Task Functions ───────────────────────────────────────────────────────────

def run_extract(**context):
    """Extract task: pull data from CoinGecko API."""
    execution_date = context["ds"]
    logger.info(f"Starting extraction for {execution_date}")

    raw_data = extract_crypto_data(
        coins=100,
        vs_currency="usd",
        execution_date=execution_date,
    )

    # Push to XCom so downstream tasks can access it
    context["task_instance"].xcom_push(key="raw_data", value=raw_data)
    logger.info(f"Extracted {len(raw_data)} records")
    return f"Extracted {len(raw_data)} records"


def run_validate_raw(**context):
    """Validate raw data schema and nulls before transformation."""
    raw_data = context["task_instance"].xcom_pull(
        task_ids="extract", key="raw_data"
    )
    report = validate_data(raw_data, stage="raw")
    if not report["passed"]:
        raise ValueError(f"Raw data validation failed: {report['errors']}")
    logger.info(f"Raw validation passed: {report['summary']}")
    return report["summary"]


def run_transform(**context):
    """Transform task: clean and enrich with Pandas."""
    raw_data = context["task_instance"].xcom_pull(
        task_ids="extract", key="raw_data"
    )
    execution_date = context["ds"]

    transformed_df = transform_crypto_data(raw_data, execution_date)


    # Serialize for XCom (convert DataFrame → list of dicts)
    records = transformed_df.to_dict(orient="records")

    # JSON-safe serialization for XCom (Pandas Timestamps are not serializable)
    for record in records:
        for key, value in record.items():
            if isinstance(value, pd.Timestamp):
                record[key] = value.isoformat()

    context["task_instance"].xcom_push(key="transformed_data", value=records)
    logger.info(f"Transformed {len(records)} records")
    return f"Transformed {len(records)} records"


def run_validate_transformed(**context):
    """Validate business rules on transformed data."""
    records = context["task_instance"].xcom_pull(
        task_ids="transform", key="transformed_data"
    )
    report = validate_data(records, stage="transformed")
    if not report["passed"]:
        raise ValueError(f"Transformed validation failed: {report['errors']}")
    logger.info(f"Transformed validation passed: {report['summary']}")
    return report["summary"]


def run_load(**context):
    """Load task: write transformed data to database."""
    records = context["task_instance"].xcom_pull(
        task_ids="transform", key="transformed_data"
    )
    execution_date = context["ds"]

    db_url = Variable.get("DATABASE_URL", default_var="sqlite:////opt/airflow/data/crypto.db")

    rows_loaded = load_to_database(records, execution_date, db_url=db_url)
    logger.info(f"Loaded {rows_loaded} rows into database")
    return f"Loaded {rows_loaded} rows"


def run_data_quality_check(**context):
    """Run formal Great Expectations checks."""
    records = context["task_instance"].xcom_pull(
        task_ids="transform", key="transformed_data"
    )
    # We re-run the validation logic which now includes GX
    report = validate_data(records, stage="transformed")
    if not report["passed"]:
        raise ValueError(f"Data Quality Check Failed: {report['errors']}")
    logger.info(f"DQ Check Passed: {report['summary']}")
    return report["summary"]


# ─── Task Definitions ─────────────────────────────────────────────────────────

t_extract = PythonOperator(
    task_id="extract",
    python_callable=run_extract,
    dag=dag,
    doc_md="Fetches top 100 coins from CoinGecko public API.",
)

t_validate_raw = PythonOperator(
    task_id="validate_raw",
    python_callable=run_validate_raw,
    dag=dag,
    doc_md="Schema check: required fields present, no critical nulls.",
)

t_transform = PythonOperator(
    task_id="transform",
    python_callable=run_transform,
    dag=dag,
    doc_md="Pandas pipeline: clean → normalise → enrich → type-cast.",
)

t_validate_transformed = PythonOperator(
    task_id="validate_transformed",
    python_callable=run_validate_transformed,
    dag=dag,
    doc_md="Business rules: price > 0, market cap > 0, dedup check.",
)

t_load = PythonOperator(
    task_id="load",
    python_callable=run_load,
    dag=dag,
    doc_md="Upsert records into SQLite (dev) or PostgreSQL (prod).",
)

t_data_quality = PythonOperator(
    task_id="data_quality_check",
    python_callable=run_data_quality_check,
    dag=dag,
    doc_md="Production-grade validation using Great Expectations.",
)

# Bonus: failure alert email
t_failure_alert = EmailOperator(
    task_id="failure_alert",
    to=["alerts@yourcompany.com"],
    subject="[AIRFLOW ALERT] crypto_market_etl FAILED — {{ ds }}",
    html_content="""
    <h3>🚨 DAG Failure Alert</h3>
    <p><strong>DAG:</strong> crypto_market_etl</p>
    <p><strong>Run date:</strong> {{ ds }}</p>
    <p><strong>Failed task:</strong> Check the Airflow UI for details.</p>
    <p><a href="{{ conf.get('webserver', 'base_url') }}/tree?dag_id=crypto_market_etl">
       Open in Airflow UI →</a></p>
    """,
    trigger_rule=TriggerRule.ONE_FAILED,  # Only runs if something upstream failed
    dag=dag,
)

# Slack failure alert
t_slack_alert = SlackWebhookOperator(
    task_id="slack_alert",
    slack_webhook_conn_id="slack_webhook", # You'll need to create this Connection in Airflow UI
    message="""
    :red_circle: *Airflow DAG Failed*
    *DAG:* crypto_market_etl
    *Task:* Check logs for details
    *Run ID:* {{ run_id }}
    *Link:* <{{ conf.get('webserver', 'base_url') }}/dags/crypto_market_etl/grid?run_id={{ run_id }}|View in Airflow>
    """,
    trigger_rule=TriggerRule.ONE_FAILED,
    dag=dag,
)

# ─── Task Dependencies (Pipeline Order) ───────────────────────────────────────

t_extract >> t_validate_raw >> t_transform >> t_validate_transformed >> t_data_quality >> t_load
[t_extract, t_validate_raw, t_transform, t_validate_transformed, t_data_quality, t_load] >> [t_failure_alert, t_slack_alert]
