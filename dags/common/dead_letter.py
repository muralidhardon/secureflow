"""Dead-letter handling: after a task exhausts its retries, move that day's
batch out of the way (raw/quarantine -> failed/) and alert, instead of
either silently losing the data or leaving the DAG stuck retrying forever.

Wired in as a task with `trigger_rule="one_failed"` that runs only when an
upstream task in the same DAG has failed all its retries.
"""
from __future__ import annotations

import logging
import os

import boto3

from .alerts import send_slack_message

log = logging.getLogger(__name__)


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("SECUREFLOW_S3_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin_change_me"),
        region_name="us-east-1",
    )


def move_batch_to_failed(entity: str, ingestion_date: str, bucket: str | None = None) -> int:
    """Copy every object under raw/<entity>/ingestion_date=<date>/ to failed/,
    then delete the source. Returns the number of objects moved."""
    bucket = bucket or os.environ.get("SECUREFLOW_S3_BUCKET", "secureflow")
    s3 = _s3_client()
    src_prefix = f"raw/{entity}/ingestion_date={ingestion_date}/"

    paginator = s3.get_paginator("list_objects_v2")
    moved = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=src_prefix):
        for obj in page.get("Contents", []):
            src_key = obj["Key"]
            dst_key = src_key.replace("raw/", "failed/", 1)
            s3.copy_object(Bucket=bucket, CopySource={"Bucket": bucket, "Key": src_key}, Key=dst_key)
            s3.delete_object(Bucket=bucket, Key=src_key)
            moved += 1

    log.warning("Moved %d object(s) from %s to failed/ after exhausted retries", moved, src_prefix)
    return moved


def dead_letter_task(entity: str, **context) -> None:
    ds = context["ds"]
    dag_id = context["dag"].dag_id
    run_id = context["dag_run"].run_id
    moved = move_batch_to_failed(entity, ds)
    send_slack_message(
        f":package: *SecureFlow dead-letter*\n"
        f"*DAG*: `{dag_id}`  *Entity*: `{entity}`  *Run*: `{run_id}`\n"
        f"Moved {moved} object(s) from `raw/{entity}/ingestion_date={ds}/` to "
        f"`failed/{entity}/ingestion_date={ds}/` after exhausted retries."
    )
