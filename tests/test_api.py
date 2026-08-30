"""API tests: auth requirements, RBAC, and the login flow, via httpx against
the FastAPI app in-process (Section 9 of the spec). Airflow/Iceberg clients
are monkeypatched so these run with no live stack.
"""
from __future__ import annotations

import os

import pytest

pytest.importorskip("fastapi")

os.environ.setdefault("SECUREFLOW_ADMIN_PASSWORD", "admin_test_pw")
os.environ.setdefault("SECUREFLOW_VIEWER_PASSWORD", "viewer_test_pw")
os.environ.setdefault("SECUREFLOW_JWT_SECRET", "test_secret_" * 4)

import httpx  # noqa: E402

from api.main import app  # noqa: E402


@pytest.fixture
async def client():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


async def _login(client: httpx.AsyncClient, username: str, password: str) -> str:
    response = await client.post("/auth/token", data={"username": username, "password": password})
    assert response.status_code == 200, response.text
    return response.json()["access_token"]


@pytest.mark.asyncio
async def test_healthz_is_public(client: httpx.AsyncClient) -> None:
    response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.asyncio
async def test_login_with_bad_password_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.post("/auth/token", data={"username": "admin", "password": "wrong"})
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_login_with_correct_password_returns_token(client: httpx.AsyncClient) -> None:
    token = await _login(client, "admin", "admin_test_pw")
    assert token


@pytest.mark.asyncio
async def test_protected_route_without_token_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.get("/metrics")
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_protected_route_with_invalid_token_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.get("/metrics", headers={"Authorization": "Bearer not-a-real-token"})
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_viewer_cannot_trigger_pipeline(client: httpx.AsyncClient) -> None:
    token = await _login(client, "viewer", "viewer_test_pw")
    response = await client.post(
        "/pipeline/trigger",
        json={"dag_id": "ingestion_dag", "conf": {}},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_admin_can_trigger_pipeline(client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "api.routers.pipeline.trigger_dag_run",
        lambda dag_id, conf=None: {"dag_run_id": "manual__2026-01-01", "state": "queued"},
    )
    monkeypatch.setattr("api.routers.pipeline.write_api_audit_record", lambda **kwargs: None)

    token = await _login(client, "admin", "admin_test_pw")
    response = await client.post(
        "/pipeline/trigger",
        json={"dag_id": "ingestion_dag", "conf": {}},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["dag_id"] == "ingestion_dag"
    assert body["dag_run_id"] == "manual__2026-01-01"


@pytest.mark.asyncio
async def test_trigger_rejects_unknown_dag_id(client: httpx.AsyncClient) -> None:
    token = await _login(client, "admin", "admin_test_pw")
    response = await client.post(
        "/pipeline/trigger",
        json={"dag_id": "not_a_real_dag", "conf": {}},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_viewer_can_read_gold_table(client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "api.routers.data.query_gold_table",
        lambda table, **kwargs: ([{"ingestion_date": "2026-01-01", "transaction_count": 42}], 1),
    )
    monkeypatch.setattr("api.routers.data.write_api_audit_record", lambda **kwargs: None)

    token = await _login(client, "viewer", "viewer_test_pw")
    response = await client.get(
        "/data/gold/daily_aggregates",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["total"] == 1
    assert body["rows"][0]["transaction_count"] == 42


@pytest.mark.asyncio
async def test_gold_table_not_found_returns_404(client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch) -> None:
    from api.iceberg_client import TableNotFoundError

    def _raise(table, **kwargs):
        raise TableNotFoundError(f"gold.{table} doesn't exist yet")

    monkeypatch.setattr("api.routers.data.query_gold_table", _raise)

    token = await _login(client, "viewer", "viewer_test_pw")
    response = await client.get(
        "/data/gold/daily_aggregates",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 404
