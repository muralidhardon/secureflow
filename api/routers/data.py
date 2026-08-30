from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request

from api.audit import write_api_audit_record
from api.auth import User, require_role
from api.iceberg_client import TableNotFoundError, query_gold_table
from api.limiter import limiter
from api.models import GoldDataResponse

router = APIRouter(prefix="/data", tags=["data"])


@router.get("/gold/{table}", response_model=GoldDataResponse)
@limiter.limit("30/minute")
async def get_gold_table(
    request: Request,
    table: str,
    background_tasks: BackgroundTasks,
    ingestion_date: str | None = Query(default=None, description="YYYY-MM-DD"),
    merchant_category: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    user: User = Depends(require_role("admin", "viewer")),
) -> GoldDataResponse:
    try:
        rows, total = query_gold_table(
            table,
            ingestion_date=ingestion_date,
            merchant_category=merchant_category,
            limit=limit,
            offset=offset,
        )
    except TableNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    background_tasks.add_task(
        write_api_audit_record,
        username=user.username,
        role=user.role,
        method="GET",
        path=f"/data/gold/{table}",
        status_code=200,
        table=f"gold.{table}",
    )

    return GoldDataResponse(table=table, total=total, limit=limit, offset=offset, rows=rows)
