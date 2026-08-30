from __future__ import annotations

from pydantic import BaseModel, Field


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"


class PipelineTriggerRequest(BaseModel):
    dag_id: str = Field(default="ingestion_dag", description="Which DAG to trigger")
    conf: dict = Field(default_factory=dict, description="DAG run conf, e.g. row counts")


class PipelineTriggerResponse(BaseModel):
    dag_id: str
    dag_run_id: str
    state: str


class PipelineStatusResponse(BaseModel):
    dag_id: str
    dag_run_id: str
    state: str
    start_date: str | None = None
    end_date: str | None = None


class GoldDataResponse(BaseModel):
    table: str
    total: int
    limit: int
    offset: int
    rows: list[dict]


class MetricsResponse(BaseModel):
    recent_dag_runs: dict[str, list[dict]]
