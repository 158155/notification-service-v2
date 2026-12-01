from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx2

from ns.config import Settings, get_settings
from ns.gateways.base import GatewayResult

# Постоянные ошибки fcm: невалидный токен, неправильный формат токена
# повторы не делаем, воркер на retryable=False гасит устройство (consumers/base.py)
_PERMANENT_ERROR_CODES = frozenset({"INVALID_ARGUMENT", "UNREGISTERED", "SENDER_ID_MISMATCH"})


def _parse_retry_after(value: str | None) -> float | None:
    """Retry-After: delta-seconds или HTTP-date (RFC 9110).

    None — заголовка нет, он нечитаем, отрицательный/нечисловой,
    либо дата уже прошла.
    """
    if not value:
        return None

    try:
        seconds = float(value)
    except ValueError:
        pass
    else:
        if math.isfinite(seconds) and seconds >= 0:
            return seconds
        return None

    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=UTC)

    seconds = (retry_at - datetime.now(UTC)).total_seconds()
    return seconds if seconds > 0 else None


def _as_data_value(value: Any) -> str:
    # FCM data принимает только str: int/bool/вложенность сериализуем
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


class FcmGateway:
    """FCM HTTP v1 поверх мок-шлюза. Контракт прежний: send -> GatewayResult."""

    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        self._project_id = s.gateway_fcm_project_id
        self._client = httpx2.AsyncClient(
            base_url=s.gateway_fcm_base_url,
            timeout=s.gateway_fcm_timeout_seconds,
            headers={"Authorization": f"Bearer {s.gateway_fcm_auth_token}"},
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict[str, Any],
    ) -> GatewayResult:
        if recipient is None:
            return GatewayResult(ok=False, error="fcm: missing push token", retryable=False)
        message: dict[str, Any] = {
            "token": recipient,
            "data": {key: _as_data_value(value) for key, value in payload.items()},
        }
        notification = {key: str(payload[key]) for key in ("title", "body") if key in payload}
        if notification:
            message["notification"] = notification
        try:
            response = await self._client.post(
                f"/v1/projects/{self._project_id}/messages:send", json={"message": message}
            )
        except httpx2.HTTPError as exc:
            # Сеть/таймаут: временная ошибка, воркер запланирует повтор
            return GatewayResult(
                ok=False, error=f"fcm: {type(exc).__name__}: {exc}", retryable=True
            )
        if response.status_code == 200:
            return GatewayResult(ok=True, provider_message_id=response.json()["name"])
        return self._map_error(response)

    @staticmethod
    def _map_error(response: httpx2.Response) -> GatewayResult:
        try:
            error = response.json()["error"]
        except (ValueError, KeyError):
            error = {}
        status = error.get("status", "UNKNOWN")
        details = error.get("details") or []
        error_code = details[0].get("errorCode", status) if details else status
        message = error.get("message", response.text[:200])
        retryable = error_code not in _PERMANENT_ERROR_CODES
        retry_after = _parse_retry_after(response.headers.get("Retry-After")) if retryable else None
        return GatewayResult(
            ok=False,
            error=f"fcm HTTP {response.status_code} {error_code}: {message}",
            retryable=retryable,
            retry_after_seconds=retry_after,
            retry_after_overrides_config=(retry_after is not None and response.status_code == 429),
        )
