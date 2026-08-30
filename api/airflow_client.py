"""Thin client for Airflow's stable REST API (v2), used by /pipeline/*.

Airflow 3's public API authenticates with a short-lived JWT obtained from
`POST /auth/token` (not HTTP Basic) -- see
https://airflow.apache.org/docs/apache-airflow/stable/security/api.html.
We fetch and cache that token, re-fetching once it's close to expiry.
"""
from __future__ import annotations

import time

import requests

from api.config import settings

_TOKEN_CACHE: dict[str, float | str] = {"token": "", "expires_at": 0.0}
_TOKEN_TTL_SECONDS = 55 * 60  # Airflow's default JWT expiry is ~1h; refresh a bit early


class AirflowClientError(RuntimeError):
    pass


def _get_token() -> str:
    now = time.time()
    if _TOKEN_CACHE["token"] and now < float(_TOKEN_CACHE["expires_at"]):
        return str(_TOKEN_CACHE["token"])

    response = requests.post(
        f"{settings.airflow_base_url}/auth/token",
        json={"username": settings.airflow_user, "password": settings.airflow_password},
        timeout=10,
    )
    if response.status_code not in (200, 201):
        raise AirflowClientError(f"Failed to authenticate with Airflow: {response.status_code} {response.text}")

    token = response.json()["access_token"]
    _TOKEN_CACHE["token"] = token
    _TOKEN_CACHE["expires_at"] = now + _TOKEN_TTL_SECONDS
    return token


def _headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {_get_token()}", "Content-Type": "application/json"}


def trigger_dag_run(dag_id: str, conf: dict | None = None) -> dict:
    response = requests.post(
        f"{settings.airflow_base_url}/api/v2/dags/{dag_id}/dagRuns",
        # logical_date is required-but-nullable in Airflow 3.3.1's
        # TriggerDAGRunPostBody (no default -> must be present, value may be
        # null) -- omitting the key entirely gets a 422, unlike `conf`.
        json={"conf": conf or {}, "logical_date": None},
        headers=_headers(),
        timeout=10,
    )
    if response.status_code not in (200, 201):
        raise AirflowClientError(f"Failed to trigger {dag_id}: {response.status_code} {response.text}")
    return response.json()


def get_dag_run(dag_id: str, dag_run_id: str) -> dict:
    response = requests.get(
        f"{settings.airflow_base_url}/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        headers=_headers(),
        timeout=10,
    )
    if response.status_code == 404:
        raise AirflowClientError(f"Run '{dag_run_id}' not found for DAG '{dag_id}'")
    if response.status_code != 200:
        raise AirflowClientError(f"Failed to fetch run status: {response.status_code} {response.text}")
    return response.json()


def list_recent_dag_runs(dag_id: str, limit: int = 25) -> list[dict]:
    response = requests.get(
        f"{settings.airflow_base_url}/api/v2/dags/{dag_id}/dagRuns",
        params={"limit": limit, "order_by": "-start_date"},
        headers=_headers(),
        timeout=10,
    )
    if response.status_code != 200:
        raise AirflowClientError(f"Failed to list runs for {dag_id}: {response.status_code} {response.text}")
    return response.json().get("dag_runs", [])
