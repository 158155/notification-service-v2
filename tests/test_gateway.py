"""Сеть не используется: httpx2.MockTransport перехватывает запросы.
Контракт мока проверен живыми запросами 2026-11-20 (known_issues.md,
запись «FCM-шлюз: только token...»).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any

import httpx2
import pytest

from ns.config import Settings
from ns.gateways.apns import ApnsGateway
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


# ----ApnsGateway (контракт /home/kostin/YandexDisk/PycharmProjects/apns-mock-server)----


def _apns_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "postgres_dsn": "postgresql+asyncpg://u:p@localhost/test",
        "redis_url": "redis://localhost:6379/0",
        "rabbitmq_url": "amqp://guest:guest@localhost:5672/",
        "internal_api_secret": "test-secret",
        "gateway_apns_base_url": "http://apns-mock",
        "gateway_apns_auth_token": "header.payload.signature",
        "gateway_apns_topic": "com.example.app",
        "gateway_apns_push_type": "alert",
    }
    values.update(overrides)
    return Settings(**values)


def _apns_gateway_with(
    handler: Callable[[httpx2.Request], httpx2.Response],
    **overrides: Any,
) -> ApnsGateway:
    settings = _apns_settings(**overrides)
    gateway = ApnsGateway(settings)
    # Транспорт без сети. Заголовки повторяют клиентские из настроек.
    gateway._client = httpx2.AsyncClient(
        transport=httpx2.MockTransport(handler),
        base_url=settings.gateway_apns_base_url,
        headers={
            "Authorization": f"Bearer {settings.gateway_apns_auth_token}",
            "apns-topic": settings.gateway_apns_topic,
            "apns-push-type": settings.gateway_apns_push_type,
        },
    )
    return gateway


def _apns_error_gateway(
    status_code: int,
    reason: str | None = None,
    *,
    headers: dict[str, str] | None = None,
    body: dict[str, Any] | None = None,
) -> ApnsGateway:
    payload = body if body is not None else {"reason": reason}
    return _apns_gateway_with(
        lambda request: httpx2.Response(status_code, json=payload, headers=headers)
    )


async def test_apns_client_is_configured() -> None:
    gateway = ApnsGateway(_apns_settings())
    try:
        assert str(gateway._client.base_url) == "http://apns-mock"
        assert gateway._client.headers["authorization"] == "Bearer header.payload.signature"
        assert gateway._client.headers["apns-topic"] == "com.example.app"
        assert gateway._client.headers["apns-push-type"] == "alert"
    finally:
        await gateway.aclose()


async def test_apns_success_builds_request() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        captured["url"] = str(request.url)
        captured["authorization"] = request.headers["authorization"]
        captured["topic"] = request.headers["apns-topic"]
        captured["push_type"] = request.headers["apns-push-type"]
        captured["content_type"] = request.headers["content-type"]
        captured["apns_id"] = request.headers["apns-id"]
        captured["body"] = json.loads(request.content)
        # Мок эхом возвращает присланный apns-id.
        return httpx2.Response(200, headers={"apns-id": request.headers["apns-id"]})

    gateway = _apns_gateway_with(handler)
    result = await gateway.send(
        recipient="tok-1",
        payload={
            "title": "T",
            "body": "B",
            "ack_token": "a" * 64,
            "n": 5,
            "nested": {"a": 1},
            # Клиентский aps не должен перетирать собранный шлюзом.
            "aps": {"alert": "hijack"},
        },
    )
    await gateway.aclose()

    assert result.ok is True
    assert captured["url"] == "http://apns-mock/3/device/tok-1"
    assert captured["authorization"] == "Bearer header.payload.signature"
    assert captured["topic"] == "com.example.app"
    assert captured["push_type"] == "alert"
    assert captured["content_type"] == "application/json"
    # apns-id обязан быть валидным UUID.
    uuid.UUID(captured["apns_id"])
    assert result.provider_message_id == captured["apns_id"]

    body = captured["body"]
    assert body["aps"] == {
        "mutable-content": 1,
        "alert": {"title": "T", "body": "B"},
    }
    assert body["ack_token"] == "a" * 64
    assert body["n"] == 5
    assert body["nested"] == {"a": 1}
    assert "title" not in body
    assert "body" not in body


async def test_apns_without_title_body_has_empty_alert() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        captured["body"] = json.loads(request.content)
        return httpx2.Response(200, headers={"apns-id": request.headers["apns-id"]})

    gateway = _apns_gateway_with(handler)
    result = await gateway.send(recipient="tok-1", payload={"load_test": "run-1", "n": 7})
    await gateway.aclose()

    assert result.ok is True
    body = captured["body"]
    assert body["aps"] == {"mutable-content": 1}
    assert body["load_test"] == "run-1"
    assert body["n"] == 7


async def test_apns_non_string_alert_values_are_coerced() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        captured["body"] = json.loads(request.content)
        return httpx2.Response(200, headers={"apns-id": request.headers["apns-id"]})

    gateway = _apns_gateway_with(handler)
    result = await gateway.send(recipient="tok-1", payload={"title": 5, "body": True})
    await gateway.aclose()

    assert result.ok is True
    assert captured["body"]["aps"]["alert"] == {"title": "5", "body": "True"}


async def test_apns_missing_recipient_is_permanent_without_http_call() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        raise AssertionError("HTTP call must not happen without a token")

    gateway = _apns_gateway_with(handler)
    result = await gateway.send(recipient=None, payload={"title": "T"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is False
    assert result.device_invalid is False
    assert result.error is not None
    assert "missing push token" in result.error


@pytest.mark.parametrize(
    ("status_code", "reason"),
    [(400, "BadDeviceToken"), (410, "Unregistered")],
)
async def test_apns_invalid_token_reasons_set_device_invalid(
    status_code: int,
    reason: str,
) -> None:
    gateway = _apns_error_gateway(status_code, reason)
    result = await gateway.send(recipient="tok-1", payload={"title": "T", "body": "B"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is False
    assert result.device_invalid is True
    assert result.error is not None
    assert reason in result.error


@pytest.mark.parametrize(
    ("status_code", "reason"),
    [
        (400, "BadRequest"),
        (400, "MissingTopic"),
        (400, "MissingPushType"),
        (400, "PayloadEmpty"),
        (403, "InvalidProviderToken"),
        (413, "PayloadTooLarge"),
    ],
)
async def test_apns_permanent_errors_do_not_invalidate_device(
    status_code: int,
    reason: str,
) -> None:
    gateway = _apns_error_gateway(status_code, reason)
    result = await gateway.send(recipient="tok-1", payload={"title": "T", "body": "B"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is False
    assert result.device_invalid is False
    assert result.error is not None
    assert reason in result.error


async def test_apns_404_is_permanent_without_device_invalidation() -> None:
    # Токен со слэшем: ASGI декодирует %2F до роутинга и отдаёт 404.
    gateway = _apns_error_gateway(404, body={"detail": "Not Found"})
    result = await gateway.send(recipient="tok/with/slash", payload={"title": "T"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is False
    assert result.device_invalid is False


@pytest.mark.parametrize(
    ("status_code", "reason"),
    [(429, "TooManyRequests"), (503, "ServiceUnavailable"), (500, "Internal")],
)
async def test_apns_transient_errors_are_retryable(
    status_code: int,
    reason: str,
) -> None:
    gateway = _apns_error_gateway(status_code, reason)
    result = await gateway.send(recipient="tok-1", payload={"title": "T", "body": "B"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is True
    assert result.device_invalid is False
    assert result.error is not None
    assert reason in result.error


async def test_apns_retry_after_delta_seconds_is_mapped() -> None:
    gateway = _apns_error_gateway(429, "TooManyRequests", headers={"Retry-After": "1"})
    result = await gateway.send(recipient="tok-1", payload={"title": "T"})
    await gateway.aclose()

    assert result.retryable is True
    assert result.retry_after_seconds == 1.0
    assert result.retry_after_overrides_config is True


async def test_apns_retry_after_on_503_does_not_override_config() -> None:
    gateway = _apns_error_gateway(503, "ServiceUnavailable", headers={"Retry-After": "1"})
    result = await gateway.send(recipient="tok-1", payload={"title": "T"})
    await gateway.aclose()

    assert result.retryable is True
    assert result.retry_after_seconds == 1.0
    assert result.retry_after_overrides_config is False


async def test_apns_retry_after_http_date_is_mapped() -> None:
    retry_at = datetime.now(UTC) + timedelta(seconds=10)
    gateway = _apns_error_gateway(
        429,
        "TooManyRequests",
        headers={"Retry-After": format_datetime(retry_at, usegmt=True)},
    )
    result = await gateway.send(recipient="tok-1", payload={"title": "T"})
    await gateway.aclose()

    assert result.retry_after_seconds is not None
    assert 8.0 <= result.retry_after_seconds <= 10.0
    assert result.retry_after_overrides_config is True


async def test_apns_network_error_is_retryable() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        raise httpx2.ConnectError("connection refused")

    gateway = _apns_gateway_with(handler)
    result = await gateway.send(recipient="tok-1", payload={"title": "T"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is True
    assert result.device_invalid is False
    assert result.error is not None
    assert "ConnectError" in result.error


async def test_apns_non_json_error_body_5xx_is_retryable() -> None:
    # 502 от прокси может прийти HTML-ом: не падаем, трактуем как временную.
    gateway = _apns_gateway_with(
        lambda request: httpx2.Response(502, text="<html>Bad Gateway</html>")
    )
    result = await gateway.send(recipient="tok-1", payload={"title": "T"})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is True
    assert result.device_invalid is False


async def test_apns_oversized_payload_is_permanent_without_http_call() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        raise AssertionError("HTTP call must not happen for oversized payload")

    gateway = _apns_gateway_with(handler)
    result = await gateway.send(recipient="tok-1", payload={"big": "x" * 5000})
    await gateway.aclose()

    assert result.ok is False
    assert result.retryable is False
    assert result.device_invalid is False
    assert result.error is not None
    assert "payload" in result.error


async def test_apns_voip_uses_larger_payload_limit() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, headers={"apns-id": request.headers["apns-id"]})

    # 4100 байт полезной нагрузки: больше alert-лимита, но меньше voip-лимита.
    gateway = _apns_gateway_with(handler, gateway_apns_push_type="voip")
    result = await gateway.send(recipient="tok-1", payload={"big": "x" * 4100})
    await gateway.aclose()

    assert result.ok is True
