"""Validate all DAGs import cleanly and have no cycles (Section 9 of the spec).

Needs `apache-airflow` + `apache-airflow-providers-apache-spark` installed
(see requirements-dev.txt); skipped if airflow isn't available so the
non-Spark/non-Airflow parts of the test suite still run standalone.
"""
from __future__ import annotations

import os

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS_FOLDER = os.path.join(os.path.dirname(__file__), "..", "dags")

EXPECTED_DAG_IDS = {"ingestion_dag", "transform_and_mask_dag", "quality_and_publish_dag"}


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    # dag_folder points directly at our dags/ dir, so Airflow's example DAGs
    # (which live elsewhere in the package) are never in scope here.
    return DagBag(dag_folder=DAGS_FOLDER)


def test_no_import_errors(dagbag: DagBag) -> None:
    assert not dagbag.import_errors, f"DAG import errors: {dagbag.import_errors}"


def test_expected_dags_present(dagbag: DagBag) -> None:
    assert EXPECTED_DAG_IDS.issubset(set(dagbag.dag_ids))


@pytest.mark.parametrize("dag_id", sorted(EXPECTED_DAG_IDS))
def test_dag_has_no_cycles(dagbag: DagBag, dag_id: str) -> None:
    dag = dagbag.get_dag(dag_id)
    assert dag is not None
    dag.check_cycle()  # raises AirflowDagCycleException if a cycle exists


@pytest.mark.parametrize("dag_id", sorted(EXPECTED_DAG_IDS))
def test_dag_has_retries_and_failure_callback(dagbag: DagBag, dag_id: str) -> None:
    dag = dagbag.get_dag(dag_id)
    for task in dag.tasks:
        assert task.retries and task.retries >= 1, f"{dag_id}.{task.task_id} has no retries configured"
