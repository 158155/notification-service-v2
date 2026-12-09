"""E2E-тесты новых роутов: PUT /v1/devices и POST /v1/notifications/device_ack.

Поднимают полный API-процесс поверх общих контейнеров из conftest.
Доставки для ack готовятся напрямую через репозитории: API-путь создания
уведомления уже покрыт test_api_e2e, здесь важна семантика подтверждения.
"""

from __future__ import annotations

import asyncio
import secrets
import uuid
from collections.abc import Iterator
from datetime import timedelta

import pytest
from conftest import TEST_SECRET, Infra
from fastapi.testclient import TestClient
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ns.db.models import (
    DeliveryChannel,
    DeliveryStatus,
    Device,
    DevicePlatform,
    NotificationDelivery,
)
from ns.main import create_app
from ns.repositories.delivery import DeliveryRepository, DeliverySpec
from ns.repositories.notifications import NotificationRepository


@pytest.fixture(scope="module")
def client(infra: Infra) -> Iterator[TestClient]:
    with TestClient(create_app()) as test_client:
        yield test_client


# ----БД-помощники----


async def _get_device_by_token(pg_dsn: str, token: str) -> list[Device]:
    engine = create_async_engine(pg_dsn)
    try:
        maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        async with maker() as session:
            result = await session.execute(select(Device).where(Device.push_token == token))
            return list(result.scalars().all())
    finally:
        await engine.dispose()


async def _get_delivery(pg_dsn: str, delivery_id: int) -> NotificationDelivery | None:
    engine = create_async_engine(pg_dsn)
    try:
        maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        async with maker() as session:
            return await session.get(NotificationDelivery, delivery_id)
    finally:
        await engine.dispose()


async def _seed_delivery(
    pg_dsn: str,
    *,
    user_id: int,
    status: DeliveryStatus = DeliveryStatus.PROVIDER_ACCEPTED,
    expired: bool = False,
) -> tuple[int, str]:
    """Создаёт push-доставку с ack_token и нужным статусом.

    Возвращает (delivery_id, ack_token).
    """
    engine = create_async_engine(pg_dsn)
    try:
        maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        async with maker() as session:
            device = Device(
                user_id=user_id,
                platform=DevicePlatform.ANDROID,
                push_token=f"tok-{uuid.uuid4().hex}",
            )
            session.add(device)
            await session.flush()

            notification = await NotificationRepository(session).create(
                user_id=user_id,
                event_type="order_ready",
                payload={},
                ttl_seconds=60,
            )
            await session.commit()

            created = await DeliveryRepository(session).insert_for_fanout(
                notification.id,
                [DeliverySpec(channel=DeliveryChannel.PUSH_ANDROID, device_id=device.id)],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()

            delivery = created[0]
            token = delivery.ack_token
            assert token is not None

            if status is DeliveryStatus.PROVIDER_ACCEPTED:
                await DeliveryRepository(session).mark_delivered(delivery.id)
            elif status is DeliveryStatus.FAILED:
                await DeliveryRepository(session).mark_failed(
                    delivery.id, last_error="seed failure"
                )

            if expired:
                await session.execute(
                    update(NotificationDelivery)
                    .where(NotificationDelivery.id == delivery.id)
                    .values(ack_token_expires_at=func.now() - timedelta(hours=1))
                )

            await session.commit()
            return delivery.id, token
    finally:
        await engine.dispose()


async def _seed_push_with_fallback(
    pg_dsn: str,
    *,
    user_id: int,
) -> tuple[int, int, str]:
    """Push в provider_accepted + отложенная SMS-fallback в pending.

    Возвращает (push_delivery_id, sms_delivery_id, ack_token).
    """
    engine = create_async_engine(pg_dsn)
    try:
        maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        async with maker() as session:
            device = Device(
                user_id=user_id,
                platform=DevicePlatform.ANDROID,
                push_token=f"tok-{uuid.uuid4().hex}",
            )
            session.add(device)
            await session.flush()

            notification = await NotificationRepository(session).create(
                user_id=user_id,
                event_type="order_paid",
                payload={},
                ttl_seconds=60,
            )
            await session.commit()

            created = await DeliveryRepository(session).insert_for_fanout(
                notification.id,
                [
                    DeliverySpec(channel=DeliveryChannel.PUSH_ANDROID, device_id=device.id),
                    DeliverySpec(
                        channel=DeliveryChannel.SMS,
                        device_id=None,
                        is_fallback=True,
                        delay_seconds=30,
                    ),
                ],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()

            by_channel = {delivery.channel: delivery for delivery in created}
            push = by_channel[DeliveryChannel.PUSH_ANDROID]
            sms = by_channel[DeliveryChannel.SMS]
            token = push.ack_token
            assert token is not None

            await DeliveryRepository(session).mark_delivered(push.id)
            await session.commit()
            return push.id, sms.id, token
    finally:
        await engine.dispose()


# ----PUT /v1/devices----


def _put_device(
    client: TestClient,
    body: dict,
    *,
    secret: str | None = TEST_SECRET,
):
    headers = {} if secret is None else {"x-internal-secret": secret}
    return client.put("/v1/devices", json=body, headers=headers)


def test_put_device_creates_row(client: TestClient, infra: Infra) -> None:
    token = f"tok-{uuid.uuid4().hex}"
    response = _put_device(
        client,
        {
            "user_id": 3001,
            "platform": "android",
            "token": token,
            "app_version": "1.4.2",
        },
    )
    assert response.status_code == 200
    data = response.json()
    assert data["user_id"] == 3001
    assert data["platform"] == "android"
    assert data["is_active"] is True
    assert data["last_seen_at"] is not None

    rows = asyncio.run(_get_device_by_token(infra.pg_dsn, token))
    assert len(rows) == 1
    assert rows[0].user_id == 3001
    assert rows[0].app_version == "1.4.2"


def test_put_device_switches_owner(client: TestClient, infra: Infra) -> None:
    token = f"tok-{uuid.uuid4().hex}"
    first = _put_device(
        client,
        {"user_id": 3002, "platform": "android", "token": token, "app_version": "1.0.0"},
    )
    assert first.status_code == 200

    second = _put_device(
        client,
        {"user_id": 3003, "platform": "ios", "token": token, "app_version": "2.0.0"},
    )
    assert second.status_code == 200
    data = second.json()
    assert data["device_id"] == first.json()["device_id"]
    assert data["user_id"] == 3003
    assert data["platform"] == "ios"
    assert data["is_active"] is True

    rows = asyncio.run(_get_device_by_token(infra.pg_dsn, token))
    assert len(rows) == 1
    assert rows[0].user_id == 3003
    assert rows[0].platform is DevicePlatform.IOS
    assert rows[0].is_active is True


def test_put_device_requires_secret(client: TestClient) -> None:
    response = _put_device(
        client,
        {"user_id": 3004, "platform": "android", "token": f"tok-{uuid.uuid4().hex}"},
        secret=None,
    )
    assert response.status_code == 401


# ----POST /v1/notifications/device_ack----


def _ack(client: TestClient, token: str):
    return client.post("/v1/notifications/device_ack", json={"ack_token": token})


def test_device_ack_marks_client_acked(client: TestClient, infra: Infra) -> None:
    delivery_id, token = asyncio.run(_seed_delivery(infra.pg_dsn, user_id=3101))

    response = _ack(client, token)
    assert response.status_code == 204

    delivery = asyncio.run(_get_delivery(infra.pg_dsn, delivery_id))
    assert delivery is not None
    assert delivery.status is DeliveryStatus.CLIENT_ACKED
    assert delivery.acked_at is not None


def test_device_ack_is_idempotent(client: TestClient, infra: Infra) -> None:
    delivery_id, token = asyncio.run(_seed_delivery(infra.pg_dsn, user_id=3102))

    assert _ack(client, token).status_code == 204
    first = asyncio.run(_get_delivery(infra.pg_dsn, delivery_id))
    assert first is not None and first.acked_at is not None

    assert _ack(client, token).status_code == 204
    second = asyncio.run(_get_delivery(infra.pg_dsn, delivery_id))
    assert second is not None
    assert second.status is DeliveryStatus.CLIENT_ACKED
    assert second.acked_at == first.acked_at


def test_device_ack_unknown_token_returns_204(client: TestClient) -> None:
    assert _ack(client, secrets.token_hex(32)).status_code == 204


def test_device_ack_expired_token_is_noop(client: TestClient, infra: Infra) -> None:
    delivery_id, token = asyncio.run(_seed_delivery(infra.pg_dsn, user_id=3103, expired=True))

    assert _ack(client, token).status_code == 204

    delivery = asyncio.run(_get_delivery(infra.pg_dsn, delivery_id))
    assert delivery is not None
    assert delivery.status is DeliveryStatus.PROVIDER_ACCEPTED
    assert delivery.acked_at is None


def test_device_ack_pending_delivery_is_noop(client: TestClient, infra: Infra) -> None:
    delivery_id, token = asyncio.run(
        _seed_delivery(infra.pg_dsn, user_id=3104, status=DeliveryStatus.PENDING)
    )

    assert _ack(client, token).status_code == 204

    delivery = asyncio.run(_get_delivery(infra.pg_dsn, delivery_id))
    assert delivery is not None
    assert delivery.status is DeliveryStatus.PENDING
    assert delivery.acked_at is None


def test_device_ack_failed_delivery_is_noop(client: TestClient, infra: Infra) -> None:
    delivery_id, token = asyncio.run(
        _seed_delivery(infra.pg_dsn, user_id=3105, status=DeliveryStatus.FAILED)
    )

    assert _ack(client, token).status_code == 204

    delivery = asyncio.run(_get_delivery(infra.pg_dsn, delivery_id))
    assert delivery is not None
    assert delivery.status is DeliveryStatus.FAILED


def test_device_ack_invalid_token_format_returns_422(client: TestClient) -> None:
    assert _ack(client, "short").status_code == 422


def test_device_ack_cancels_pending_fallback(client: TestClient, infra: Infra) -> None:
    push_id, sms_id, token = asyncio.run(_seed_push_with_fallback(infra.pg_dsn, user_id=3106))

    assert _ack(client, token).status_code == 204

    push = asyncio.run(_get_delivery(infra.pg_dsn, push_id))
    sms = asyncio.run(_get_delivery(infra.pg_dsn, sms_id))
    assert push is not None and push.status is DeliveryStatus.CLIENT_ACKED
    assert sms is not None
    assert sms.status is DeliveryStatus.SKIPPED
    assert sms.last_error == "fallback_cancelled_client_acked"


# ----push_enabled----


def test_put_device_creates_with_push_disabled(client: TestClient, infra: Infra) -> None:
    token = f"tok-{uuid.uuid4().hex}"
    response = _put_device(
        client,
        {
            "user_id": 3201,
            "platform": "android",
            "token": token,
            "app_version": "1.0.0",
            "push_enabled": False,
        },
    )
    assert response.status_code == 200
    assert response.json()["push_enabled"] is False

    rows = asyncio.run(_get_device_by_token(infra.pg_dsn, token))
    assert len(rows) == 1
    assert rows[0].push_enabled is False


def test_put_device_defaults_push_enabled_true(client: TestClient, infra: Infra) -> None:
    token = f"tok-{uuid.uuid4().hex}"
    response = _put_device(
        client,
        {
            "user_id": 3202,
            "platform": "android",
            "token": token,
            "app_version": "1.0.0",
        },
    )
    assert response.status_code == 200
    assert response.json()["push_enabled"] is True

    rows = asyncio.run(_get_device_by_token(infra.pg_dsn, token))
    assert len(rows) == 1
    assert rows[0].push_enabled is True


def test_put_device_preserves_push_enabled_when_omitted(client: TestClient, infra: Infra) -> None:
    token = f"tok-{uuid.uuid4().hex}"
    first = _put_device(
        client,
        {
            "user_id": 3203,
            "platform": "android",
            "token": token,
            "push_enabled": False,
        },
    )
    assert first.status_code == 200

    second = _put_device(
        client,
        {
            "user_id": 3203,
            "platform": "android",
            "token": token,
        },
    )
    assert second.status_code == 200
    assert second.json()["push_enabled"] is False

    rows = asyncio.run(_get_device_by_token(infra.pg_dsn, token))
    assert len(rows) == 1
    assert rows[0].push_enabled is False


def test_put_device_updates_push_enabled(client: TestClient, infra: Infra) -> None:
    token = f"tok-{uuid.uuid4().hex}"
    first = _put_device(
        client,
        {
            "user_id": 3204,
            "platform": "android",
            "token": token,
            "push_enabled": False,
        },
    )
    assert first.status_code == 200

    second = _put_device(
        client,
        {
            "user_id": 3204,
            "platform": "android",
            "token": token,
            "push_enabled": True,
        },
    )
    assert second.status_code == 200
    assert second.json()["push_enabled"] is True

    rows = asyncio.run(_get_device_by_token(infra.pg_dsn, token))
    assert len(rows) == 1
    assert rows[0].push_enabled is True
