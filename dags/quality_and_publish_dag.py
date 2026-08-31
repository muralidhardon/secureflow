"""quality_and_publish_dag: silver -> gold, gated by a data-quality check.

silver_to_gold.py itself runs the quality gate (row-count/null-rate bounds,
common/quality_checks.py) and raises before writing anything if it fails --
that failure propagates up through spark-submit's exit code, which fails
this task and triggers Airflow's normal retry/alerting path. Nothing gets
published to gold on a failed check.
"""
from __future__ import annotations

import os
import sys
from datetime import timedelta

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG
from airflow.sdk import task as task_decorator

sys.path.insert(0, os.path.dirname(__file__))

from common.alerts import slack_alert  # noqa: E402

DEFAULT_ARGS = {
    "owner": "secureflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": slack_alert,
}

SPARK_CONF = {
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.memory": "2g",
    "spark.executor.memory": "3g",
}

with DAG(
    dag_id="quality_and_publish_dag",
    description="Silver -> Gold aggregation, gated by data-quality checks",
    default_args=DEFAULT_ARGS,
    schedule=None,  # triggered by transform_and_mask_dag completing (or manually/API)
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    dagrun_timeout=timedelta(hours=2),
    tags=["secureflow", "quality", "gold"],
) as dag:

    aggregate_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application="/opt/airflow/spark_jobs/silver_to_gold.py",
        conn_id="spark_default",
        conf=SPARK_CONF,
        name="silver_to_gold",
        verbose=False,
        execution_timeout=timedelta(hours=1),
    )

    @task_decorator
    def publish_complete() -> None:
        import logging

        logging.getLogger(__name__).info("gold.* tables published successfully")

    aggregate_to_gold >> publish_complete()
