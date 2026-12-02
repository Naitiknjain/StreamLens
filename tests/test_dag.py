"""Airflow DAG structure.  Skipped where Airflow is not installed (e.g. Windows)."""

from pathlib import Path

import pytest

_airflow = pytest.importorskip("airflow")
if getattr(_airflow, "__file__", None) is None:
    # only the project's own airflow/ folder (a namespace package) was found — Airflow isn't installed
    pytest.skip("Apache Airflow is not installed in this environment", allow_module_level=True)

DAG_FOLDER = Path(__file__).resolve().parent.parent / "airflow" / "dags"


@pytest.fixture(scope="module")
def dag():
    try:
        from airflow.dag_processing.dagbag import DagBag       # Airflow 3
    except ImportError:
        from airflow.models import DagBag                        # Airflow 2
    bag = DagBag(dag_folder=str(DAG_FOLDER))          # examples are off via AIRFLOW__CORE__LOAD_EXAMPLES
    assert bag.import_errors == {}, bag.import_errors
    return bag.dags["streamlens_pipeline"]


def test_task_chain(dag):
    chain = ["ingest_api_data", "extract_raw_data", "validate_data", "transform_data",
             "load_to_database", "run_data_quality_checks", "refresh_analytics", "cleanup_staging"]
    for upstream, downstream in zip(chain, chain[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_failure_handling(dag):
    assert dag.get_task("cleanup_staging").trigger_rule == "all_done"
    watcher = dag.get_task("report_pipeline_failure")
    assert watcher.trigger_rule == "one_failed"
    assert set(watcher.upstream_task_ids) >= {"ingest_api_data", "load_to_database", "refresh_analytics"}


def test_schedule_and_retries(dag):
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.get_task("load_to_database").retries >= 1
    assert dag.get_task("ingest_api_data").retries >= 2
