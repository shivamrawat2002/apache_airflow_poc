from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import logging
import time

# ── Import helpers ────────────────────────────────────────────────────────────
from etl_helpers import (
    transform_dataset,
    validate_dataset,
    simulate_db_insert,
    build_slack_message,
    build_summary_log,
)

# ── Default arguments ─────────────────────────────────────────────────────────
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# ── DAG definition ────────────────────────────────────────────────────────────
dag = DAG(
    dag_id='etl_data_pipeline',
    default_args=default_args,
    description='POC ETL pipeline: Extract → Transform → Validate → Load → Notify',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['poc', 'etl'],
)


# ── Task functions ────────────────────────────────────────────────────────────

def extract(**context):
    """Extract raw data from source (simulated)."""
    logging.info("Starting data extraction from source DB...")
    time.sleep(2)  # simulate I/O

    raw_data = [
        {"id": 1, "name": "  Alice ", "age": 30,  "salary": "50000",   "email": "alice@example.com"},
        {"id": 2, "name": "BOB",      "age": -1,  "salary": "60000",   "email": "bob@example.com"},
        {"id": 3, "name": "Charlie",  "age": 25,  "salary": "invalid", "email": "charlie@example.com"},
        {"id": 4, "name": "Diana",    "age": 28,  "salary": "55000",   "email": "diana@example.com"},
        {"id": 5, "name": "",         "age": 35,  "salary": "70000",   "email": ""},
    ]

    context['ti'].xcom_push(key='raw_data', value=raw_data)
    logging.info(f"Extracted {len(raw_data)} records successfully.")
    return len(raw_data)


def transform(**context):
    """Clean and transform extracted records using etl_helpers."""
    logging.info("Starting data transformation...")

    raw_data = context['ti'].xcom_pull(key='raw_data', task_ids='extract')

    transformed = transform_dataset(raw_data)

    context['ti'].xcom_push(key='transformed_data', value=transformed)
    logging.info(f"Transformation complete. {len(transformed)} records ready.")
    return len(transformed)


def validate(**context):
    """Run data quality checks using etl_helpers."""
    logging.info("Running validation checks...")

    data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')

    summary = validate_dataset(data)

    if summary['failed'] > 0:
        logging.error(f"Validation failed: {summary['errors']}")
        raise ValueError(f"Data quality check failed: {summary['errors']}")

    logging.info(f"All {summary['passed']} records passed validation.")
    context['ti'].xcom_push(key='validated_count', value=summary['passed'])


def load(**context):
    """Load validated data into warehouse using etl_helpers."""
    logging.info("Loading data into warehouse...")
    time.sleep(1)

    data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')

    result = simulate_db_insert(data, table='employees')

    if result['failed_ids']:
        logging.warning(f"Failed to insert ids: {result['failed_ids']}")

    logging.info(f"Successfully loaded {result['inserted']} records into warehouse.")
    context['ti'].xcom_push(key='loaded_count', value=result['inserted'])
    context['ti'].xcom_push(key='failed_ids', value=result['failed_ids'])


def notify(**context):
    """Send pipeline completion notification using etl_helpers."""
    loaded    = context['ti'].xcom_pull(key='loaded_count',   task_ids='load')
    failed    = len(context['ti'].xcom_pull(key='failed_ids', task_ids='load') or [])
    validated = context['ti'].xcom_pull(key='validated_count', task_ids='validate')

    # Plain text summary to logs
    summary = build_summary_log(context, loaded, validated)
    logging.info(summary)

    # Slack-formatted message (hook up SlackOperator in production)
    slack_msg = build_slack_message(context['ds'], loaded, failed)
    logging.info(f"Slack message:\n{slack_msg}")

    return slack_msg


# ── Task definitions ──────────────────────────────────────────────────────────

t_extract = PythonOperator(
    task_id='extract',
    python_callable=extract,
    dag=dag,
)

t_transform = PythonOperator(
    task_id='transform',
    python_callable=transform,
    dag=dag,
)

t_validate = PythonOperator(
    task_id='validate',
    python_callable=validate,
    dag=dag,
)

t_load = PythonOperator(
    task_id='load',
    python_callable=load,
    dag=dag,
)

t_notify = PythonOperator(
    task_id='notify',
    python_callable=notify,
    dag=dag,
)

# ── Task dependencies ─────────────────────────────────────────────────────────
t_extract >> t_transform >> t_validate >> t_load >> t_notify