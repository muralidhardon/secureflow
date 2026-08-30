from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request

from api.airflow_client import AirflowClientError, get_dag_run, trigger_dag_run
from api.audit import write_api_audit_record
from api.auth import User, require_role
from api.limiter import limiter
from api.models import PipelineStatusResponse, PipelineTriggerRequest, PipelineTriggerResponse

router = APIRouter(prefix="/pipeline", tags=["pipeline"])

ALLOWED_DAGS = {"ingestion_dag", "transform_and_mask_dag", "quality_and_publish_dag"}


@router.post("/trigger", response_model=PipelineTriggerResponse)
@limiter.limit("5/minute")
async def trigger_pipeline(
    request: Request,
    body: PipelineTriggerRequest,
    background_tasks: BackgroundTasks,
    user: User = Depends(require_role("admin")),
) -> PipelineTriggerResponse:
    if body.dag_id not in ALLOWED_DAGS:
        raise HTTPException(status_code=400, detail=f"Unknown dag_id '{body.dag_id}'")

    try:
        result = trigger_dag_run(body.dag_id, conf=body.conf)
    except AirflowClientError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    background_tasks.add_task(
        write_api_audit_record,
        username=user.username,
        role=user.role,
        method="POST",
        path="/pipeline/trigger",
        status_code=200,
        detail=f"triggered {body.dag_id} run {result.get('dag_run_id')}",
    )

    return PipelineTriggerResponse(
        dag_id=body.dag_id,
        dag_run_id=result["dag_run_id"],
        state=result.get("state", "queued"),
    )


@router.get("/status/{dag_id}/{run_id}", response_model=PipelineStatusResponse)
@limiter.limit("60/minute")
async def pipeline_status(
    request: Request,
    dag_id: str,
    run_id: str,
    user: User = Depends(require_role("admin", "viewer")),
) -> PipelineStatusResponse:
    if dag_id not in ALLOWED_DAGS:
        raise HTTPException(status_code=400, detail=f"Unknown dag_id '{dag_id}'")
    try:
        result = get_dag_run(dag_id, run_id)
    except AirflowClientError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    return PipelineStatusResponse(
        dag_id=dag_id,
        dag_run_id=result["dag_run_id"],
        state=result["state"],
        start_date=result.get("start_date"),
        end_date=result.get("end_date"),
    )
