"""
StreamLens - Apache Airflow DAG
═══════════════════════════════════════════════════════════════════════════════
DAG id   : streamlens_pipeline
Schedule : @daily  (the DummyJSON source is a static demo dataset, so polling
           it more often would only re-load identical data)

    ingest_api_data           API → raw_data/<batch>/
          │
    extract_raw_data          raw JSON → flat tables (+ registers the run)
          │
    validate_data             valid / rejected split, rejected rows stored
          │
    transform_data            e-commerce derivations
          │
    load_to_database          upsert into PostgreSQL (one transaction)
          │
    run_data_quality_checks   post-load cross-table checks (critical → fail)
          │
    refresh_analytics         refresh dashboard materialized views, mark run success
          │
    cleanup_staging           always runs (trigger_rule=all_done)

    report_pipeline_failure   runs only if any task failed, so the DAG run is
                              marked failed even though cleanup succeeded

Every task is a thin wrapper around a `step_*` function in etl/etl_pipeline.py —
the same functions the standalone runner uses.  No ETL logic lives here.

Setup: point Airflow at this folder and tell it where the project lives
    export STREAMLENS_HOME=/path/to/StreamLens
    export AIRFLOW__CORE__DAGS_FOLDER=$STREAMLENS_HOME/airflow/dags
(see docs/setup.md).
"""

import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum

PROJECT_ROOT = Path(os.getenv("STREAMLENS_HOME", Path(__file__).resolve().parents[2]))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

try:                                    # Airflow 3.x
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.sdk import DAG
except ImportError:                     # Airflow 2.x
    from airflow import DAG
    from airflow.operators.python import PythonOperator


# ── Task callables (project imports are lazy to keep DAG parsing fast) ──────

def _run_id(context) -> str:
    from etl.etl_pipeline import sanitize_run_id
    return sanitize_run_id(context["run_id"])


def ingest_api_data(**context):
    from etl.etl_pipeline import step_ingest
    return step_ingest()                                   # XCom: raw batch directory


def extract_raw_data(**context):
    from etl.etl_pipeline import step_extract
    batch_dir = context["ti"].xcom_pull(task_ids="ingest_api_data")
    return step_extract(_run_id(context), batch_dir, trigger_type="airflow")


def validate_data(**context):
    from etl.etl_pipeline import step_validate
    raw_batch = context["ti"].xcom_pull(task_ids="extract_raw_data")["raw_batch"]
    return step_validate(_run_id(context), raw_batch)


def transform_data(**context):
    from etl.etl_pipeline import step_transform
    return step_transform(_run_id(context))


def load_to_database(**context):
    from etl.etl_pipeline import step_load
    return step_load(_run_id(context))


def run_data_quality_checks(**context):
    from etl.etl_pipeline import step_quality_checks
    return step_quality_checks(_run_id(context))


def refresh_analytics_views(**context):
    from etl.etl_pipeline import step_refresh_analytics
    return step_refresh_analytics(_run_id(context))


def cleanup_staging(**context):
    from etl.etl_pipeline import step_cleanup
    step_cleanup(_run_id(context))


def report_pipeline_failure(**context):
    raise RuntimeError("An upstream StreamLens task failed - see its log and etl_run_log.")


def record_failure(context):
    """on_failure_callback: store the error in etl_run_log so the dashboard shows it."""
    from etl.etl_pipeline import mark_run_failed
    task_id = context["task_instance"].task_id
    mark_run_failed(_run_id(context), f"{task_id}: {context.get('exception')}")


# ── DAG ──────────────────────────────────────────────────────────────────────

TASK_RETRIES = int(os.getenv("STREAMLENS_TASK_RETRIES", "2"))

default_args = {
    "owner": "streamlens",
    "depends_on_past": False,
    "retries": TASK_RETRIES,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": record_failure,
}

with DAG(
    dag_id="streamlens_pipeline",
    description="StreamLens e-commerce pipeline: DummyJSON API → PostgreSQL → dashboard",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 9, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["streamlens", "etl", "e-commerce"],
    doc_md=__doc__,
) as dag:

    ingest = PythonOperator(
        task_id="ingest_api_data",
        python_callable=ingest_api_data,
        retries=TASK_RETRIES + 1,
        retry_exponential_backoff=True,     # API hiccups: 2, 4, 8 min
    )
    extract = PythonOperator(task_id="extract_raw_data", python_callable=extract_raw_data)
    validate = PythonOperator(task_id="validate_data", python_callable=validate_data)
    transform = PythonOperator(task_id="transform_data", python_callable=transform_data)
    load = PythonOperator(task_id="load_to_database", python_callable=load_to_database)
    quality = PythonOperator(task_id="run_data_quality_checks", python_callable=run_data_quality_checks)
    analytics = PythonOperator(task_id="refresh_analytics", python_callable=refresh_analytics_views)
    cleanup = PythonOperator(
        task_id="cleanup_staging",
        python_callable=cleanup_staging,
        trigger_rule="all_done",
        on_failure_callback=None,
    )
    failure_watcher = PythonOperator(
        task_id="report_pipeline_failure",
        python_callable=report_pipeline_failure,
        trigger_rule="one_failed",
        retries=0,
        on_failure_callback=None,
    )

    pipeline = [ingest, extract, validate, transform, load, quality, analytics]
    ingest >> extract >> validate >> transform >> load >> quality >> analytics >> cleanup
    pipeline >> failure_watcher
