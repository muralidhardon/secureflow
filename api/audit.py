"""Structured audit logging for API calls (Section 6.5 of the spec).

Every request to a protected endpoint gets one JSON audit record written to
`audit/api/` in MinIO -- who, what, when, which table -- via a background
task so it never adds latency to the response. Mirrors
`spark_jobs/common/audit.py` so both halves of the pipeline land audit
records in the same place, queryable together by `/metrics`.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import boto3

from api.config import aws_settings, settings


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=aws_settings.aws_access_key_id,
        aws_secret_access_key=aws_settings.aws_secret_access_key,
        region_name="us-east-1",
    )


def write_api_audit_record(
    *,
    username: str,
    role: str,
    method: str,
    path: str,
    status_code: int,
    table: str | None = None,
    detail: str | None = None,
) -> None:
    record = {
        "audit_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "who": username,
        "role": role,
        "action": f"{method} {path}",
        "table": table,
        "status_code": status_code,
        "detail": detail,
    }
    key = f"audit/api/{record['audit_id']}.json"
    try:
        _s3_client().put_object(Bucket=settings.s3_bucket, Key=key, Body=json.dumps(record).encode("utf-8"))
    except Exception:  # noqa: BLE001 - audit logging must never break the request path
        import logging

        logging.getLogger(__name__).exception("Failed to write audit record for %s %s", method, path)
