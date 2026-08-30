from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from api.airflow_client import AirflowClientError, list_recent_dag_runs
from api.auth import User, require_role
from api.limiter import limiter
from api.models import MetricsResponse

router = APIRouter(prefix="/metrics", tags=["metrics"])

TRACKED_DAGS = ["ingestion_dag", "transform_and_mask_dag", "quality_and_publish_dag"]


@router.get("", response_model=MetricsResponse)
@limiter.limit("30/minute")
async def get_metrics(request: Request, user: User = Depends(require_role("admin", "viewer"))) -> MetricsResponse:
    recent: dict[str, list[dict]] = {}
    for dag_id in TRACKED_DAGS:
        try:
            runs = list_recent_dag_runs(dag_id, limit=10)
        except AirflowClientError:
            runs = []
        recent[dag_id] = [
            {
                "dag_run_id": r.get("dag_run_id"),
                "state": r.get("state"),
                "start_date": r.get("start_date"),
                "end_date": r.get("end_date"),
                "duration": r.get("duration"),
            }
            for r in runs
        ]
    return MetricsResponse(recent_dag_runs=recent)
