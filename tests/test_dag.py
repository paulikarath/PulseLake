"""DAG integrity: the DAG file imports cleanly and has the expected shape.

Needs apache-airflow installed (it is, inside the Airflow containers):
  docker compose exec airflow-scheduler python -m pytest /opt/airflow/dags/../tests/test_dag.py
Skipped automatically where Airflow isn't installed.
"""
from pathlib import Path

import pytest

pytest.importorskip("airflow")
DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dag_imports_and_shape(monkeypatch):
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
    from airflow.models import DagBag
    bag = DagBag(dag_folder=str(DAGS))  # include_examples was removed from newer Airflow 3
    assert bag.import_errors == {}
    dag = bag.dags.get("gharchive_hourly")  # read the parsed DAG, no metadata DB needed
    assert dag is not None
    assert set(dag.task_ids) == {"ingest", "transform", "silver_checks", "load", "load_checks_and_log"}
    assert dag.get_task("load").upstream_task_ids == {"silver_checks"}
