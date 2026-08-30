"""Structured audit logging for Spark job runs (Section 6.5 of the spec).

Every job writes one JSON record per run to `audit/spark/` in MinIO
capturing who ran it, what it did, when, and against which table(s). This is
independent of Spark/Airflow's own operational logs -- it's the
security-relevant "what happened to this data" trail, queryable later
(e.g. by the API's `/metrics` endpoint) without digging through log files.
"""
from __future__ import annotations

import json
import os
import socket
import uuid
from datetime import datetime, timezone

import boto3


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("SECUREFLOW_S3_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin_change_me"),
        region_name="us-east-1",
    )


def write_audit_record(
    *,
    job_name: str,
    tables: list[str],
    action: str,
    row_counts: dict[str, int] | None = None,
    status: str = "success",
    detail: str | None = None,
    bucket: str | None = None,
) -> str:
    """Write one audit record and return its S3 key.

    `action` is a short verb phrase, e.g. "bronze_to_silver_write" or
    "silver_to_gold_aggregate". `who` is inferred from the Airflow-provided
    AIRFLOW_CTX_DAG_RUN_ID / OS user when available, falling back to hostname.
    """
    bucket = bucket or os.environ.get("SECUREFLOW_S3_BUCKET", "secureflow")
    run_id = os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", str(uuid.uuid4()))
    record = {
        "audit_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "who": os.environ.get("AIRFLOW_CTX_DAG_OWNER", os.environ.get("USER", socket.gethostname())),
        "job_name": job_name,
        "action": action,
        "tables": tables,
        "row_counts": row_counts or {},
        "status": status,
        "detail": detail,
        "dag_run_id": run_id,
    }
    key = f"audit/spark/{job_name}/{record['audit_id']}.json"
    _s3_client().put_object(Bucket=bucket, Key=key, Body=json.dumps(record).encode("utf-8"))
    return key
