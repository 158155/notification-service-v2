from __future__ import annotations

import json
import uuid
from typing import Any

import httpx2

from ns.config import Settings, get_settings
from ns.gateways.base import GatewayResult, parse_retry_after

# Единственные причины, при которых невалиден сам токен/устройство
# только их воркер превращает в деактивацию устройства
_INVALID_TOKEN_REASONS = frozenset({"BadDeviceToken", "Unregistered"})

_ALERT_KEYS = ("title", "subtitle", "body")
# aps собираем сами, alert-ключи уходят внутрь aps, не на корень
_RESERVED_KEYS = frozenset({*_ALERT_KEYS, "aps"})


class ApnsGateway:
    """APNs HTTP поверх моок-шлюза. Контракт: send -> GatewayResult"""

    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        self._push_type = s.gateway_apns_push_type
        self._payload_limit = (
            s.gateway_apns_voip_payload_limit
            if self._push_type.lower() == "voip"
            else s.gateway_apns_payload_limit
        )
        self._client = httpx2.AsyncClient(
            base_url=s.gateway_apns_base_url,
            timeout=s.gateway_apns_timeout_seconds,
            headers={
                "Authorization": f"Bearer {s.gateway_apns_auth_token}",
                "apns-topic": s.gateway_apns_topic,
                "apns-push-type": self._push_type,
            },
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
            return GatewayResult(ok=False, error="apns: missing push token", retryable=False)

        body = self._build_payload(payload)
        # 413 у мока считаем по сырым байтам, проверяем заранее
        # чтоб не тратить http-вызов на заведомо непроходной payload
        if len(body) > self._payload_limit:
            return GatewayResult(
                ok=False,
                error=f"apns: payload {len(body)} bytes exeeds {self._payload_limit}",
                retryable=False,
            )
        try:
            response = await self._client.post(
                f"/3/device/{recipient}",
                content=body,
                headers={
                    "Content-Type": "application/json",
                    # Новый id на каждую попытку: повторы не должны дедуплицироваться
                    "apns-id": str(uuid.uuid4()),
                },
            )
        except httpx2.HTTPError as exc:
            # Сеть/таймаут: временная ошибка, воркер запланирует повтор
            return GatewayResult(
                ok=False, error=f"apns: {type(exc).__name__}: {exc}", retryable=True
            )
        if response.status_code == 200:
            return GatewayResult(ok=True, provider_message_id=response.headers.get("apns-id"))
        return self._map_error(response)

    @staticmethod
    def _build_payload(payload: dict[str, Any]) -> bytes:
        """payload уведомления -> APNs JSON с корневым aps.

        title/subtitle/body уходят в aps.alert, остальные ключи (включая
        ack_token и custom-данные) — на корень. mutable-content: 1 нужен NSE.
        """
        alert = {key: str(payload[key]) for key in _ALERT_KEYS if key in payload}
        aps: dict[str, Any] = {"mutable-content": 1}
        if alert:
            aps["alert"] = alert

        body: dict[str, Any] = {"aps": aps}
        for key, value in payload.items():
            if key not in _RESERVED_KEYS:
                body[key] = value
        # Компактная сериализация, мок считает лимит по фактическим байтам
        return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()

    @staticmethod
    def _map_error(response: httpx2.Response) -> GatewayResult:
        try:
            reason = response.json().get("reason")
        except (ValueError, AttributeError):
            reason = None
        reason = reason or "Unknown"
        status = response.status_code

        # Токен/устройство невалидны: доставку закрываем и гасим устройство
        if reason in _INVALID_TOKEN_REASONS:
            return GatewayResult(
                ok=False,
                error=f"apns HTTP {status} {reason}",
                retryable=False,
                device_invalid=True,
            )
        # 429/503/5xx — временные; 4xx (конфиг, auth, payload, 404) - постоянные,
        # но устройство при этом остаётся активным.
        retryable = status in (429, 503) or status >= 500
        retry_after = parse_retry_after(response.headers.get("Retry-After")) if retryable else None
        return GatewayResult(
            ok=False,
            error=f"apns HTTP {status} {reason}: {response.text[:200]}",
            retryable=retryable,
            retry_after_seconds=retry_after,
            retry_after_overrides_config=(retry_after is not None and status == 429),
        )
