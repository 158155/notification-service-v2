"""Сеть не используется: httpx2.MockTransport перехватывает запросы.
Контракт мока проверен живыми запросами 2026-11-20 (known_issues.md,
запись «FCM-шлюз: только token...»).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any

import httpx2
import pytest

from ns.config import Settings
from ns.gateways.fcm import FcmGateway


def _settings() -> Settings:
    return Settings(
        postgres_dsn="postgresql+asyncpg://u:p@localhost/test",
        redis_url="redis://localhost:6379/0",
        rabbitmq_url="amqp://guest:guest@localhost:5672/",
        internal_api_secret="test-secret",
        gateway_fcm_base_url="http://fcm-mock",
        gateway_fcm_project_id="test-project",
        gateway_fcm_auth_token="test-token",
    )


def _gateway_with(handler: Callable[[httpx2.Request], httpx2.Response]) -> FcmGateway:
    gateway = FcmGateway(_settings())
    gateway._client = httpx2.AsyncClient(
        transport=httpx2.MockTransport(handler),
        base_url="http://fcm-mock",
        headers={"Authorization": "Bearer test-token"},
    )
    return gateway


def _fcm_error(status_code: int, error_code: str) -> dict[str, Any]:
    # status намеренно всегда INVALID_ARGUMENT: маппинг обязан идти по
    # errorCode из details (у мока 401 приходит со status INVALID_ARGUMENT).
    return {
        "error": {
            "code": status_code,
            "message": "boom",
            "status": "INVALID_ARGUMENT",
            "details": [
                {
                    "@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
                    "errorCode": error_code,
                }
            ],
        }
    }


def _error_gateway(
    status_code: int,
    error_code: str,
    *,
    headers: dict[str, str] | None = None,
) -> FcmGateway:
    body = _fcm_error(status_code, error_code)
    return _gateway_with(lambda request: httpx2.Response(status_code, json=body, headers=headers))


async def test_success_maps_name_and_builds_request() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        captured["url"] = str(request.url)
        captured["authorization"] = request.headers["authorization"]
        captured["body"] = json.loads(request.content)
        return httpx2.Response(200, json={"name": "projects/test-project/messages/0:123"})

    gateway = _gateway_with(handler)
    result = await gateway.send(
        recipient="tok-1",
        payload={"title": "T", "body": "B", "n": 5, "flag": True, "nested": {"a": 1}},
    )
    await gateway.aclose()

    assert result.ok is True
    assert result.provider_message_id == "projects/test-project/messages/0:123"
    assert captured["url"] == "http://fcm-mock/v1/projects/test-project/messages:send"
    assert captured["authorization"] == "Bearer test-token"

    message = captured["body"]["message"]
    # Ровно один таргет: exactly_one_target на стороне мока.
    assert message["token"] == "tok-1"
    assert "topic" not in message
    assert "condition" not in message
    assert message["notification"] == {"title": "T", "body": "B"}
    # data = весь payload, значения приведены к строкам.
    assert message["data"] == {
        "title": "T",
        "body": "B",
        "n": "5",
        "flag": "true",
        "nested": '{"a": 1}',
    }


async def test_payload_without_title_body_has_no_notification() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        captured["body"] = json.loads(request.content)
        return httpx2.Response(200, json={"name": "projects/test-project/messages/0:1"})

    gateway = _gateway_with(handler)
    result = await gateway.send(recipient="tok-1", payload={"load_test": "run-1", "n": 7})
    await gateway.aclose()

    assert result.ok is True
    message = captured["body"]["message"]
    assert "notification" not in message
    assert message["data"] == {"load_test": "run-1", "n": "7"}


@pytest.mark.parametrize(
    ("status_code", "error_code"),
    [
        (400, "INVALID_ARGUMENT"),
        (404, "UNREGISTERED"),
        (403, "SENDER_ID_MISMATCH"),
    ],
)
async def test_permanent_errors_not_retryable(status_code: int, error_code: str) -> None:
    gateway = _error_gateway(status_code, error_code)
    result = await gateway.send(recipient="invalid-token", payload={})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is False
    assert result.error is not None
    assert error_code in result.error


@pytest.mark.parametrize(
    ("status_code", "error_code"),
    [
        (401, "THIRD_PARTY_AUTH_ERROR"),
        (429, "QUOTA_EXCEEDED"),
        (500, "INTERNAL"),
        (503, "UNAVAILABLE"),
    ],
)
async def test_transient_errors_retryable(status_code: int, error_code: str) -> None:
    gateway = _error_gateway(status_code, error_code)
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is True
    assert result.error is not None
    assert error_code in result.error


async def test_network_error_is_retryable() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        raise httpx2.ConnectError("connection refused")

    gateway = _gateway_with(handler)
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is True
    assert result.error is not None
    assert "ConnectError" in result.error


async def test_non_json_error_body_is_retryable() -> None:
    # 502 от прокси может прийти HTML-ом: не падаем, трактуем как временную.
    gateway = _gateway_with(lambda request: httpx2.Response(502, text="<html>Bad Gateway</html>"))
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is True


async def test_missing_recipient_is_permanent_without_http_call() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        raise AssertionError("HTTP call must not happen without a token")

    gateway = _gateway_with(handler)
    result = await gateway.send(recipient=None, payload={"title": "T"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is False
    assert result.error is not None
    assert "missing push token" in result.error


async def test_retry_after_delta_seconds_is_mapped() -> None:
    gateway = _error_gateway(429, "QUOTA_EXCEEDED", headers={"Retry-After": "1"})
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is True
    assert result.retry_after_seconds == 1.0
    assert result.retry_after_overrides_config is True


async def test_retry_after_zero_is_mapped() -> None:
    gateway = _error_gateway(429, "QUOTA_EXCEEDED", headers={"Retry-After": "0"})
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.retry_after_seconds == 0.0
    assert result.retry_after_overrides_config is True


async def test_retry_after_http_date_is_mapped() -> None:
    retry_at = datetime.now(UTC) + timedelta(seconds=10)
    gateway = _error_gateway(
        429,
        "QUOTA_EXCEEDED",
        headers={"Retry-After": format_datetime(retry_at, usegmt=True)},
    )
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.retry_after_seconds is not None
    assert 8.0 <= result.retry_after_seconds <= 10.0
    assert result.retry_after_overrides_config is True


async def test_retry_after_absent_is_none() -> None:
    gateway = _error_gateway(429, "QUOTA_EXCEEDED")
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.retry_after_seconds is None
    assert result.retry_after_overrides_config is False


async def test_retry_after_invalid_is_none() -> None:
    gateway = _error_gateway(429, "QUOTA_EXCEEDED", headers={"Retry-After": "soon"})
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.retry_after_seconds is None
    assert result.retry_after_overrides_config is False


async def test_retry_after_past_http_date_is_none() -> None:
    retry_at = datetime.now(UTC) - timedelta(seconds=10)
    gateway = _error_gateway(
        429,
        "QUOTA_EXCEEDED",
        headers={"Retry-After": format_datetime(retry_at, usegmt=True)},
    )
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.retry_after_seconds is None
    assert result.retry_after_overrides_config is False


async def test_retry_after_on_503_does_not_override_config() -> None:
    gateway = _error_gateway(503, "UNAVAILABLE", headers={"Retry-After": "1"})
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.retryable is True
    assert result.retry_after_seconds == 1.0
    assert result.retry_after_overrides_config is False


async def test_retry_after_ignored_for_permanent_error() -> None:
    gateway = _error_gateway(400, "INVALID_ARGUMENT", headers={"Retry-After": "1"})
    result = await gateway.send(recipient="tok-1", payload={})
    await gateway.aclose()

    assert result.retryable is False
    assert result.retry_after_seconds is None
    assert result.retry_after_overrides_config is False
