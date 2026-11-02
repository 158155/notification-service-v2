from __future__ import annotations

import json
import time
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from ns.config import get_settings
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


@router.get("/health/consumer")
async def consumer_health(request: Request) -> JSONResponse:
    redis = request.app.state.redis
    settings = get_settings()
    threshold = settings.consumer_heartbeat_interval_seconds * 2
    now = time.time()
    heartbeats: list[dict[str, Any]] = []
    try:
        async for key in redis.scan_iter("ns:consumer:heartbeat:*"):
            raw = redis.get(key)
            if not raw:
                continue
            try:
                heartbeats.append(json.loads(raw))
            except (TypeError, ValueError):
                continue
    except Exception:
        pass
    fresh = [h for h in heartbeats if now - float(h.get("ts", 0)) < threshold]
    payload = {
        "status": "ok" if fresh else "stale",
        "instances": len(heartbeats),
        "fresh": len(fresh),
        "heartbeats": heartbeats,
    }
    return JSONResponse(payload, status_code=200 if fresh else 503)
