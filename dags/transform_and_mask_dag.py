"""transform_and_mask_dag: bronze -> silver via Spark (schema enforcement,
masking/tokenization, quarantine). Triggered after ingestion_dag.

A dead_letter task runs only if bronze_to_silver exhausts all its retries
(trigger_rule="one_failed"): it moves that day's raw batch to failed/ and
sends an explicit alert, so a persistently-broken batch doesn't sit stuck
retrying forever or get silently dropped.
"""
from __future__ import annotations

import os
import sys
from datetime import timedelta

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG
from airflow.sdk import task as task_decorator

sys.path.insert(0, os.path.dirname(__file__))

from common.alerts import slack_alert  # noqa: E402
from common.dead_letter import dead_letter_task  # noqa: E402

DEFAULT_ARGS = {
    "owner": "secureflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": slack_alert,
}

SPARK_CONF = {
    # Driver runs inside the LocalExecutor task subprocess (in this container);
    # executors on spark-worker-* need a routable host to call back to.
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.memory": "2g",
    "spark.executor.memory": "3g",
}

SPARK_JOBS_DIR = "/opt/airflow/spark_jobs"

with DAG(
    dag_id="transform_and_mask_dag",
    description="Bronze -> Silver: schema enforcement, masking, quarantine",
    default_args=DEFAULT_ARGS,
    schedule=None,  # triggered by ingestion_dag completing (or manually/API)
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    dagrun_timeout=timedelta(hours=3),
    tags=["secureflow", "transform", "silver"],
) as dag:

    # Both entities read independently from raw/ -- no ordering dependency
    # between them, so they run in parallel; each gets its own dead-letter
    # branch triggered only by its own task's exhausted retries.
    mask_customers = SparkSubmitOperator(
        task_id="bronze_to_silver_customers",
        application=f"{SPARK_JOBS_DIR}/bronze_to_silver.py",
        application_args=["--entity", "customers"],
        conn_id="spark_default",
        conf=SPARK_CONF,
        name="bronze_to_silver_customers",
        verbose=False,
        execution_timeout=timedelta(hours=1),
    )

    mask_transactions = SparkSubmitOperator(
        task_id="bronze_to_silver_transactions",
        application=f"{SPARK_JOBS_DIR}/bronze_to_silver.py",
        application_args=["--entity", "transactions"],
        conn_id="spark_default",
        conf=SPARK_CONF,
        name="bronze_to_silver_transactions",
        verbose=False,
        execution_timeout=timedelta(hours=1),
    )

    @task_decorator(task_id="dead_letter_customers", trigger_rule="one_failed")
    def dead_letter_customers(**context):
        dead_letter_task("customers", **context)

    @task_decorator(task_id="dead_letter_transactions", trigger_rule="one_failed")
    def dead_letter_transactions(**context):
        dead_letter_task("transactions", **context)

    trigger_quality = TriggerDagRunOperator(
        task_id="trigger_quality_and_publish_dag",
        trigger_dag_id="quality_and_publish_dag",
    )

    mask_customers >> dead_letter_customers()
    mask_transactions >> dead_letter_transactions()
    [mask_customers, mask_transactions] >> trigger_quality
