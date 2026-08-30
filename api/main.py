"""SecureFlow API: JWT-authenticated, RBAC'd, rate-limited FastAPI service
exposing pipeline control and gold-table reads (Section 6.6 of the spec)."""
from __future__ import annotations

from fastapi import FastAPI
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded

from api.limiter import limiter
from api.routers import auth, data, metrics, pipeline

app = FastAPI(
    title="SecureFlow API",
    description="Secure REST API over the SecureFlow ETL pipeline: pipeline control + gold-table reads.",
    version="0.1.0",
)

app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

app.include_router(auth.router)
app.include_router(pipeline.router)
app.include_router(data.router)
app.include_router(metrics.router)


@app.get("/healthz", tags=["health"])
async def healthz() -> dict:
    return {"status": "ok"}
