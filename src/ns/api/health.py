from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from ns.rabbit.broker import ping_broker
from ns.redis.client import ping_redis

router = APIRouter(tags=["health"])


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
async def ready(request: Request) -> JSONResponse:
    checks: dict[str, bool] = {}
    try:
        async with request.app.state.engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        checks["database"] = True
    except Exception:
        checks["database"] = False

    checks["redis"] = await ping_redis(request.app.state.redis)
    checks["rabbitmq"] = await ping_broker(request.app.state.broker, timeout=2.0)

    payload: dict[str, Any] = {"status": "ready" if all(checks.values()) else "not_ready", **checks}
    if all(checks.values()):
        return JSONResponse(payload, status_code=200)
    return JSONResponse(status_code=503, content=payload)
