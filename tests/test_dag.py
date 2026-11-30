from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  

REPO = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(REPO / "airflow_dag.py"), include_examples=False)
    assert bag.import_errors == {}, bag.import_errors
    return bag.get_dag("kolesa_cars_pipeline")


def test_tasks_and_order(dag):
    assert set(dag.task_ids) == {"scrape", "clean", "load", "validate"}
    assert dag.get_task("scrape").downstream_task_ids >= {"clean"}
    assert dag.get_task("clean").downstream_task_ids == {"load"}
    assert dag.get_task("load").downstream_task_ids == {"validate"}


def test_schedule_and_retries(dag):
    assert dag.timetable.summary == "@daily"  
    assert dag.catchup is False
    assert dag.get_task("scrape").retries == 2
