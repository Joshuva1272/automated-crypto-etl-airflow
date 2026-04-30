# etl-pipeline-airflow 🚀

> **Production-grade daily ETL pipeline** — CoinGecko API → Pandas → SQLite/PostgreSQL  
> Orchestrated with Apache Airflow, containerised with Docker.

---

## Table of Contents

1. [What is Apache Airflow?](#what-is-apache-airflow)
2. [Why Airflow Matters for Production Data Teams](#why-airflow-matters)
3. [Pipeline Architecture](#pipeline-architecture)
4. [Project Structure](#project-structure)
5. [Quick Start](#quick-start)
6. [DAG Walkthrough](#dag-walkthrough)
7. [Configuration](#configuration)
8. [Failure Alerts](#failure-alerts)
9. [Running Tests](#running-tests)
10. [Switching to PostgreSQL](#switching-to-postgresql)
11. [Key Concepts Demonstrated](#key-concepts-demonstrated)

---

## What is Apache Airflow?

**Apache Airflow** is an open-source platform for programmatically authoring, scheduling, and monitoring data workflows. It was created at Airbnb in 2014 and is now a top-level Apache Software Foundation project used by thousands of companies worldwide.

### The Core Idea

In Airflow, you define workflows as **DAGs (Directed Acyclic Graphs)** — Python code that describes:

- **What** tasks to run
- **In what order** (dependencies between tasks)
- **When** to run them (schedule: cron syntax, or intervals)
- **What to do** when they fail (retries, alerts)

```
extract → validate_raw → transform → validate_transformed → load
                ↘                            ↘               ↘
                              failure_alert (triggers on any failure)
```

### Key Airflow Components

| Component       | Role                                                                 |
|----------------|----------------------------------------------------------------------|
| **Scheduler**   | Watches the clock; triggers DAG runs on schedule                    |
| **Webserver**   | Provides the browser UI for monitoring and triggering runs          |
| **Worker**      | Executes individual tasks                                            |
| **Metadata DB** | Stores DAG definitions, task states, logs (Postgres in production)  |
| **DAG**         | Your pipeline definition — a Python file                            |
| **Operator**    | A task type: `PythonOperator`, `BashOperator`, `EmailOperator`, ... |
| **XCom**        | Cross-task communication: tasks can pass data to downstream tasks   |

---

## Why Airflow Matters for Production Data Teams

### The Problem with Cron Jobs

Most teams start ETL pipelines as cron jobs. Cron works — until it doesn't:

| Problem                     | Cron                          | Airflow                                  |
|----------------------------|-------------------------------|------------------------------------------|
| Task failed at 3 AM        | You find out from users       | Alert fires immediately; task auto-retries |
| Which run caused bad data? | Dig through server logs       | Click the run in the UI, see every log line |
| Task B depends on Task A   | Sleep hacks or cronjob timing | Explicit dependency: `A >> B`            |
| Backfill 30 days of data   | Write a bash loop (good luck) | `airflow dags backfill -s 2024-01-01`    |
| Pass data between steps    | Temp files, race conditions   | XCom: typed, logged, inspectable        |

### What Production Teams Get with Airflow

1. **Observability** — Every task run is logged. You can see success/failure at a glance from the UI.
2. **Retry logic** — Transient API failures or DB blips don't break your pipeline permanently.
3. **Dependency management** — Tasks only run when their upstream dependencies succeed.
4. **Backfill** — Reprocess historical data without writing one-off scripts.
5. **Scalability** — Move from `LocalExecutor` to `CeleryExecutor` or `KubernetesExecutor` to run thousands of parallel tasks.
6. **Ecosystem** — 80+ provider packages: Snowflake, BigQuery, dbt, Spark, Kubernetes, Slack, PagerDuty...

---

## Pipeline Architecture

```mermaid
graph TD
    subgraph "External API"
        CG[CoinGecko API]
    end

    subgraph "Airflow Pipeline (Docker)"
        T1[Extract Task]
        T2[Validate Raw Task]
        T3[Transform Task]
        T4[Validate Transformed Task]
        T5[Load Task]
        T6[Failure Alert]
    end

    subgraph "Data Storage"
        DB[(SQLite / Postgres)]
    end

    subgraph "Visualization (Multi-page)"
        ST[Streamlit Dashboard]
        PG1[Market Overview]
        PG2[Technical Analysis]
        PG3[Sentiment & NLP]
        PG4[Pipeline Health]
        ST --> PG1
        ST --> PG2
        ST --> PG3
        ST --> PG4
    end

    CG --> T1
    T1 --> T2
    T2 --> T3
    T3 --> T4
    T4 --> T5
    T5 --> DB
    DB --> ST
    
    T1 -.-> T6
    T2 -.-> T6
    T3 -.-> T6
    T4 -.-> T6
    T5 -.-> T6
```

### Data Flow

```
Raw API Response
    ↓  (extract.py)
List[Dict] with 40+ fields per coin
    ↓  (validate.py — stage="raw")
Schema + null rate checks
    ↓  (transform.py)
Cleaned DataFrame:
  • Renamed columns (snake_case warehouse names)
  • Type-cast (numeric, datetime, string)
  • Nulls imputed or rows dropped
  • Derived metrics: volatility_score, intraday_range_pct, volume_to_mcap_ratio
  • Technical Indicators: RSI (14h), Moving Average (7h)
  • NLP Sentiment: Natural Language Processing scores via TextBlob
  • Categories: market_cap_tier, sentiment_24h
  • Partition columns added
    ↓  (validate.py — stage="transformed")
Schema + null rate + Great Expectations validation
    ↓  (load.py)
Database table: crypto_market_daily
  • DELETE existing rows for this partition (idempotency)
  • Batch INSERT all records
  • Verify row count
```

---

## Project Structure

```
etl-pipeline-airflow/
├── dags/
│   └── crypto_etl_dag.py          # Main DAG definition
├── plugins/
│   └── etl/
│       ├── __init__.py
│       ├── extract.py             # CoinGecko API client
│       ├── transform.py           # Pandas transformation pipeline
│       ├── validate.py            # Data quality checks
│       └── load.py                # SQLAlchemy database loader
├── tests/
│   └── test_etl_pipeline.py       # Unit + integration tests (pytest)
├── data/                          # SQLite database files (gitignored)
├── logs/                          # Airflow task logs (gitignored)
├── docker-compose.yml             # Full Airflow stack
├── requirements.txt
└── README.md
```

---

## Quick Start

### Option A: Docker (Recommended)

**Prerequisites:** Docker Desktop installed and running.

```bash
# 1. Clone the repo
git clone https://github.com/yourusername/etl-pipeline-airflow.git
cd etl-pipeline-airflow

# 2. Set your user ID (required on Linux/Mac)
echo "AIRFLOW_UID=$(id -u)" > .env

# 3. Create the data directory
mkdir -p data logs

# 4. Initialise the database (first time only)
docker compose up airflow-init

# 5. Start all services
docker compose up -d

# 6. Open the Airflow UI
open http://localhost:8080
# Username: admin  |  Password: admin
```

**Trigger a manual run:**

1. In the UI, find `crypto_market_etl`
2. Toggle it ON (unpause)
3. Click ▶ (Trigger DAG)
4. Watch tasks turn green in the Graph view

---

### Option B: Local Python (No Docker)

```bash
# 1. Create virtual environment
python -m venv venv
source venv/bin/activate    # Windows: venv\Scripts\activate

# 2. Install Airflow with constraints (important!)
AIRFLOW_VERSION=2.9.1
PYTHON_VERSION=$(python --version | cut -d " " -f 2 | cut -d "." -f 1-2)
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# 3. Install project dependencies
pip install -r requirements.txt

# 4. Initialise Airflow
export AIRFLOW_HOME=$(pwd)
airflow db migrate
airflow users create \
    --username admin --password admin \
    --firstname Air --lastname Flow \
    --role Admin --email admin@example.com

# 5. Start services (two terminals)
airflow scheduler &
airflow webserver --port 8080

# 6. Open http://localhost:8080
```

---

## DAG Walkthrough

### Task 1: `extract`

```python
t_extract = PythonOperator(
    task_id="extract",
    python_callable=run_extract,
    dag=dag,
)
```

- Calls `extract_crypto_data(coins=100, vs_currency="usd")`
- Uses a `requests.Session` with exponential backoff retry (handles 429 rate limits gracefully)
- Pushes raw records to **XCom** under key `"raw_data"`

### Task 2: `validate_raw`

Pulls `raw_data` from XCom, checks:
- All required API fields are present
- `current_price` has 0% null rate
- No duplicate coin IDs

Raises `ValueError` on failure → Airflow marks task Failed → triggers retry.

### Task 3: `transform`

Pandas pipeline:
1. Rename 30+ API fields to warehouse names
2. Type-cast to numeric, datetime, string
3. Drop rows missing critical fields
4. Compute derived metrics (volatility score, liquidity ratio, etc.)
5. Assign categories (market cap tier, 24h sentiment)
6. Add partition columns

### Task 4: `validate_transformed`

Business rules:
- `price_usd > 0` for all records
- `market_cap_usd >= 0` for all records
- No duplicate `coin_id` values
- Valid `market_cap_tier` values

### Task 5: `load`

```python
# Idempotent load pattern:
DELETE FROM crypto_market_daily WHERE partition_date = '2024-11-15';
INSERT INTO crypto_market_daily SELECT ...;
```

Safe to re-run — running the same date twice always results in exactly N rows, never 2N.

### Task 6: `failure_alert` (Bonus)

```python
t_failure_alert = EmailOperator(
    task_id="failure_alert",
    trigger_rule=TriggerRule.ONE_FAILED,   # ← Only runs if something failed
    ...
)
```

Uses `TriggerRule.ONE_FAILED` — Airflow's built-in mechanism for conditional task execution.

---

## Configuration

### Airflow Variables

Set these in the UI (Admin → Variables) or via CLI:

| Variable       | Default                              | Description                |
|---------------|--------------------------------------|----------------------------|
| `DATABASE_URL` | `sqlite:////opt/airflow/data/crypto.db` | SQLAlchemy connection URL |

### Environment Variables (`.env`)

```bash
AIRFLOW_UID=50000                      # Your local user ID
AIRFLOW_SMTP_USER=you@gmail.com        # For email alerts
AIRFLOW_SMTP_PASSWORD=your-app-password
```

---

## Failure Alerts

Failure alerts are configured via `EmailOperator` with `TriggerRule.ONE_FAILED`.

To enable real email delivery:

1. Set SMTP env vars (see above)
2. Update `to=["alerts@yourcompany.com"]` in the DAG
3. For Gmail, use an [App Password](https://support.google.com/accounts/answer/185833)

The alert email includes:
- Which DAG failed
- The execution date
- A direct link to the Airflow UI run

---

## Running Tests

```bash
# Install test dependencies
pip install pytest pytest-mock

# Run all tests
pytest tests/ -v

# Run a specific test class
pytest tests/test_etl_pipeline.py::TestTransform -v

# Run integration test only
pytest tests/test_etl_pipeline.py::TestEndToEnd -v
```

Test coverage:
- ✅ Column rename and type casting
- ✅ Derived metric computation
- ✅ Null handling and deduplication
- ✅ Raw data validation (pass + fail cases)
- ✅ Transformed data validation
- ✅ Database load with row count verification
- ✅ Idempotency (load same date twice → no duplicates)
- ✅ Full end-to-end pipeline flow

---

## Switching to PostgreSQL

1. Spin up a Postgres instance (Docker, RDS, etc.)
2. Set the Airflow Variable `DATABASE_URL`:
   ```
   postgresql+psycopg2://user:password@host:5432/crypto_db
   ```
3. The `CREATE TABLE IF NOT EXISTS` DDL in `load.py` will auto-create the table.
4. For PostgreSQL the UPSERT can be upgraded to a true `INSERT ... ON CONFLICT DO UPDATE` using `sqlalchemy.dialects.postgresql.insert` — see comments in `load.py`.

No other code changes required.

---

## Key Concepts Demonstrated

| Concept | Where |
|---------|-------|
| DAG definition & scheduling | `dags/crypto_etl_dag.py` |
| PythonOperator | All 5 main tasks |
| XCom (inter-task data passing) | extract → validate_raw → transform |
| Retries & backoff | `default_args`, `_build_session()` |
| Failure alert with TriggerRule | `failure_alert` task |
| EmailOperator | `failure_alert` task |
| Data validation layer | `plugins/etl/validate.py` |
| Idempotent loads | `plugins/etl/load.py` — DELETE + INSERT |
| Multi-backend support | SQLite (dev) / PostgreSQL (prod) |
| Pandas transformation pipeline | `plugins/etl/transform.py` |
| Pytest unit + integration tests | `tests/test_etl_pipeline.py` |
| Docker Compose Airflow stack | `docker-compose.yml` |

---

---

## 🚀 Scaling to Production

To move this from a single-node setup to a high-scale production environment:

1. **Orchestration**: Migrate from `LocalExecutor` to `KubernetesExecutor` to run each task in its own isolated pod.
2. **Storage**: Replace SQLite with a managed Data Warehouse like **Snowflake** or **Google BigQuery**.
3. **Processing**: For millions of records, replace the Pandas `transform` task with a **PySpark** job running on an EMR/Dataproc cluster.
4. **Data Quality**: Implement **Great Expectations** or **SODA** for advanced statistical data validation.
5. **Monitoring**: Integrate with **Datadog** or **Grafana** using the Airflow StatsD exporter to track pipeline latency and success rates.

---

*Built to demonstrate production ETL practices for the modern data stack.*
