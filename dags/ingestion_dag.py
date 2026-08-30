"""ingestion_dag: generate synthetic bronze data into the MinIO landing zone.

Runs the Faker-based generator for customers, then transactions (so
transactions can sample real account_ids from the customers just written).
Row counts are small defaults suitable for a laptop; override via DAG run
conf (`{"customer_rows": 2000000, "transaction_rows": 20000000}`) to push
toward the spec's target scale once the stack is known to work end to end.
"""
from __future__ import annotations

import os
import sys
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, task

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "generator"))
sys.path.insert(0, os.path.dirname(__file__))  # for `common.alerts`

from common.alerts import slack_alert  # noqa: E402

DEFAULT_ARGS = {
    "owner": "secureflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "on_failure_callback": slack_alert,
}

with DAG(
    dag_id="ingestion_dag",
    description="Generate synthetic customers + transactions into raw/",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    dagrun_timeout=timedelta(hours=2),
    tags=["secureflow", "ingestion", "bronze"],
) as dag:

    @task
    def generate_customers(**context) -> int:
        from generate import run as generate_run

        conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
        rows = int(conf.get("customer_rows", 20_000))
        generate_run(entity="customers", rows=rows, batch_size=5_000, malformed_rate=0.02,
                     bucket=os.environ.get("SECUREFLOW_S3_BUCKET", "secureflow"))
        return rows

    @task
    def generate_transactions(**context) -> int:
        from generate import run as generate_run

        conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
        rows = int(conf.get("transaction_rows", 100_000))
        generate_run(entity="transactions", rows=rows, batch_size=10_000, malformed_rate=0.02,
                     bucket=os.environ.get("SECUREFLOW_S3_BUCKET", "secureflow"))
        return rows

    trigger_transform = TriggerDagRunOperator(
        task_id="trigger_transform_and_mask_dag",
        trigger_dag_id="transform_and_mask_dag",
    )

    generate_customers() >> generate_transactions() >> trigger_transform
