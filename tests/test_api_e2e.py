"""E2E-тест API-процесса: create_app() целиком, с реальными зависимостями.

Поднимает PG/Redis/RabbitMQ в testcontainers, накатывает миграции alembic,
объявляет топологию брокера отдельным подключением (объявлять топологию —
работа консьюмерного процесса, API её не делает) и проверяет контракт
POST /v1/notifications плюс пробы /health и /ready.

Особенности, о которых надо знать при чтении:
- get_settings() кэширован: тест выставляет переменные окружения и сбрасывает
  кэш до создания приложения. Переменные окружения сильнее .env
  (pydantic-settings), поэтому приложение получает DSN контейнеров.
- Статистика quorum-очередей в management API запаздывает (~5 с): глубину
  очереди ждём опросом, а не проверяем мгновенно.
- Сообщения забираются basic.get'ом через aio-pika (management API «get
  messages» в RabbitMQ 3.13 отвечает 405). requeue=True возвращает сообщение
  nack'ом, чтобы не ломать проверки глубины в соседних тестах; _drain
  наоборот ack'ает их безвозвратно и даёт чистый нулевой базлайн.
"""

from __future__ import annotations

import asyncio
import base64
import json
import time
import urllib.request
import uuid
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

import aio_pika
import pytest
from conftest import RABBIT_PASSWORD, RABBIT_USER, TEST_SECRET, Infra
from fastapi import FastAPI
from fastapi.testclient import TestClient
from faststream.rabbit import RabbitBroker
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ns.api import health as health_api
from ns.api import notifications as notifications_api
from ns.db.models import Notification, NotificationStatus
from ns.main import create_app
from ns.services.idempotency import _KEY_PREFIX, IdempotencyService
from ns.services.notification import NotificationService

# Quorum-очереди отдают статистику в management API с запаздыванием ~5 с.
DEPTH_TIMEOUT = 25.0

INGEST_QUEUE = "fanout.ingest"


@dataclass
class _Ctx:
    client: TestClient
    pg_dsn: str
    redis_url: str
    rabbit_url: str
    mgmt_base: str
    dead_rabbit_url: str


# ----Management API (RabbitMQ)----


def _mgmt(ctx: _Ctx, method: str, path: str, body: dict[str, Any] | None = None) -> bytes:
    auth = base64.b64encode(f"{RABBIT_USER}:{RABBIT_PASSWORD}".encode()).decode()
    request = urllib.request.Request(
        f"{ctx.mgmt_base}{path}",
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read()


def _wait_depth(ctx: _Ctx, expected: int) -> int:
    deadline = time.monotonic() + DEPTH_TIMEOUT
    depth = -1
    while time.monotonic() < deadline:
        payload = json.loads(_mgmt(ctx, "GET", f"/api/queues/%2F/{INGEST_QUEUE}"))
        depth = int(payload.get("messages_ready") or 0)
        if depth >= expected:
            return depth
        time.sleep(0.5)
    return depth


async def _peek_one_amqp(rabbit_url: str, *, requeue: bool) -> str | None:
    """Одно сообщение basic.get'ом. requeue=True возвращает его nack'ом."""
    connection = await aio_pika.connect_robust(rabbit_url)
    try:
        channel = await connection.channel()
        # passive=True: очередь уже объявлена топологией, аргументы не повторяем.
        queue = await channel.declare_queue(INGEST_QUEUE, passive=True)
        try:
            message = await queue.get(no_ack=False)
        except aio_pika.exceptions.QueueEmpty:
            return None
        body = message.body.decode()
        if requeue:
            await message.nack(requeue=True)
        else:
            await message.ack()
        return body
    finally:
        await connection.close()


async def _drain_amqp(rabbit_url: str) -> list[str]:
    """Забирает все сообщения ack'ом без requeue: чистый базлайн для проверки."""
    connection = await aio_pika.connect_robust(rabbit_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(INGEST_QUEUE, passive=True)
        messages: list[str] = []
        while True:
            try:
                received = await queue.get(no_ack=True)
            except aio_pika.exceptions.QueueEmpty:
                return messages
            messages.append(received.body.decode())
    finally:
        await connection.close()


# ----БД / Redis----


async def _fetch_notification(pg_dsn: str, notification_id: str) -> Notification | None:
    engine = create_async_engine(pg_dsn)
    try:
        maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        async with maker() as session:
            result = await session.execute(
                select(Notification).where(Notification.id == notification_id)
            )
            return result.scalar_one_or_none()
    finally:
        await engine.dispose()


async def _fetch_by_idempotency_key(pg_dsn: str, key: str) -> Notification | None:
    engine = create_async_engine(pg_dsn)
    try:
        maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        async with maker() as session:
            result = await session.execute(
                select(Notification).where(Notification.idempotency_key == key)
            )
            return result.scalar_one_or_none()
    finally:
        await engine.dispose()


async def _count_notifications(pg_dsn: str, user_id: int) -> int:
    engine = create_async_engine(pg_dsn)
    try:
        maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        async with maker() as session:
            result = await session.execute(
                select(Notification).where(Notification.user_id == user_id)
            )
            return len(result.scalars().all())
    finally:
        await engine.dispose()


async def _hold_in_flight_key(redis_url: str, key: str) -> None:
    client = Redis.from_url(redis_url)
    try:
        await client.set(f"{_KEY_PREFIX}{key}", "held-by-test", ex=60)
    finally:
        await client.aclose()


async def _release_in_flight_key(redis_url: str, key: str) -> None:
    client = Redis.from_url(redis_url)
    try:
        await client.delete(f"{_KEY_PREFIX}{key}")
    finally:
        await client.aclose()


# ----Фикстуры----


@pytest.fixture(scope="session")
def ctx(infra: Infra) -> Iterator[_Ctx]:
    with TestClient(create_app()) as client:
        yield _Ctx(
            client=client,
            pg_dsn=infra.pg_dsn,
            redis_url=infra.redis_url,
            rabbit_url=infra.rabbit_url,
            mgmt_base=infra.mgmt_base,
            dead_rabbit_url=infra.dead_rabbit_url,
        )


@pytest.fixture()
def dead_broker_client(ctx: _Ctx) -> Iterator[TestClient]:
    """Приложение без lifespan: клиенты создаются вручную, брокер смотрит
    на закрытый порт. raise_server_exceptions=False — исключения обработчика
    превращаются в 500, как это увидит реальный клиент.
    """
    app = FastAPI()
    engine = create_async_engine(ctx.pg_dsn)
    app.state.engine = engine
    app.state.session_factory = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    app.state.redis = Redis.from_url(ctx.redis_url)
    app.state.broker = RabbitBroker(url=ctx.dead_rabbit_url, fail_fast=False)
    app.state.idempotency = IdempotencyService(app.state.redis)
    app.state.notification_service = NotificationService(app.state.idempotency, app.state.broker)
    app.include_router(health_api.router)
    app.include_router(notifications_api.router)
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client
    with suppress(Exception):
        asyncio.run(engine.dispose())


# ----Помощники запросов----


def _post(
    ctx: _Ctx,
    body: dict[str, Any],
    key: str | None = None,
    secret: str | None = TEST_SECRET,
) -> Any:
    headers: dict[str, str] = {}
    if secret is not None:
        headers["x-internal-secret"] = secret
    if key is not None:
        headers["Idempotency-Key"] = key
    return ctx.client.post("/v1/notifications", json=body, headers=headers)


# ----Тесты----


def test_health_ok(ctx: _Ctx) -> None:
    response = ctx.client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_ready_all_dependencies_up(ctx: _Ctx) -> None:
    response = ctx.client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "database": True,
        "redis": True,
        "rabbitmq": True,
    }


def test_post_rejects_missing_and_wrong_secret(ctx: _Ctx) -> None:
    body: dict[str, Any] = {"user_id": 1, "event_type": "order_ready"}
    assert _post(ctx, body, secret=None).status_code == 401
    assert _post(ctx, body, secret="wrong").status_code == 401


def test_post_creates_notification_and_publishes(ctx: _Ctx) -> None:
    key = f"e2e-{uuid.uuid4().hex}"
    body = {"user_id": 1001, "event_type": "order_ready", "payload": {"order_id": "42"}}

    response = _post(ctx, body, key=key)
    assert response.status_code == 201
    data = response.json()
    assert data["status"] == "pending"
    assert data["event_type"] == "order_ready"
    assert data["ttl_seconds"] == 60  # default_notification_ttl_seconds

    row = asyncio.run(_fetch_notification(ctx.pg_dsn, data["id"]))
    assert row is not None
    assert row.idempotency_key == key
    assert row.payload == {"order_id": "42"}
    assert row.status == NotificationStatus.PENDING

    assert _wait_depth(ctx, 1) >= 1
    assert asyncio.run(_peek_one_amqp(ctx.rabbit_url, requeue=True)) == data["id"]


def test_post_without_idempotency_key_creates_row(ctx: _Ctx) -> None:
    body: dict[str, Any] = {"user_id": 1002, "event_type": "order_paid"}

    first = _post(ctx, body)
    second = _post(ctx, body)
    assert first.status_code == 201
    assert second.status_code == 201
    # Без ключа каждый POST - новое уведомление: ключа в Redis нет,
    # уникальный индекс idempotency_key (NULL-ы попарно различны) не мешает.
    assert first.json()["id"] != second.json()["id"]
    assert first.json()["status"] == "pending"


def test_duplicate_key_returns_same_id_and_republishes(ctx: _Ctx) -> None:
    key = f"e2e-{uuid.uuid4().hex}"
    body: dict[str, Any] = {"user_id": 1002, "event_type": "order_paid"}
    asyncio.run(_drain_amqp(ctx.rabbit_url))

    first = _post(ctx, body, key=key)
    assert first.status_code == 201
    notification_id = first.json()["id"]
    assert _wait_depth(ctx, 1) >= 1

    second = _post(ctx, body, key=key)
    assert second.status_code == 201
    assert second.json()["id"] == notification_id

    # Повтор публикует сообщение ещё раз: самохилит потерянный ingest.
    assert _wait_depth(ctx, 2) >= 2
    assert asyncio.run(_peek_one_amqp(ctx.rabbit_url, requeue=True)) == notification_id


def test_in_flight_key_returns_409_then_succeeds(ctx: _Ctx) -> None:
    key = f"e2e-{uuid.uuid4().hex}"
    body: dict[str, Any] = {"user_id": 1003, "event_type": "order_shipped"}
    asyncio.run(_hold_in_flight_key(ctx.redis_url, key))

    response = _post(ctx, body, key=key)
    assert response.status_code == 409
    assert "Retry-After" in response.headers

    asyncio.run(_release_in_flight_key(ctx.redis_url, key))
    retry = _post(ctx, body, key=key)
    assert retry.status_code == 201


def test_unknown_event_type_returns_422_without_side_effects(ctx: _Ctx) -> None:
    user_id = 1004
    before = asyncio.run(_count_notifications(ctx.pg_dsn, user_id))

    response = _post(ctx, {"user_id": user_id, "event_type": "not.in.rules"})
    assert response.status_code == 422

    after = asyncio.run(_count_notifications(ctx.pg_dsn, user_id))
    assert after == before


def test_idempotency_key_too_long_returns_422(ctx: _Ctx) -> None:
    response = _post(ctx, {"user_id": 1005, "event_type": "order_ready"}, key="k" * 129)
    assert response.status_code == 422


def test_ready_reports_rabbit_down(dead_broker_client: TestClient) -> None:
    response = dead_broker_client.get("/ready")
    assert response.status_code == 503
    body = response.json()
    assert body["rabbitmq"] is False
    assert body["database"] is True
    assert body["redis"] is True


def test_post_with_dead_broker_returns_503_after_commit(
    dead_broker_client: TestClient, ctx: _Ctx
) -> None:
    key = f"e2e-{uuid.uuid4().hex}"
    response = dead_broker_client.post(
        "/v1/notifications",
        json={"user_id": 1006, "event_type": "order_ready"},
        headers={"x-internal-secret": TEST_SECRET, "Idempotency-Key": key},
    )
    # Порядок в сервисе жёсткий: коммит до publish. Строка уже в БД,
    # публикация упала (IncorrectState) — роутер отдаёт 503, клиент может
    # повторить с тем же ключом: replay вернёт строку и перепубликует.
    assert response.status_code == 503

    row = asyncio.run(_fetch_by_idempotency_key(ctx.pg_dsn, key))
    assert row is not None


def test_dead_broker_publish_exception_type(ctx: _Ctx) -> None:
    """Фиксирует тип исключения publish в недоступный брокер.

    Нужен, чтобы решить, маппить ли его в 503 (план: «503 на попытку
    отправки»). Тип печатается в вывод теста.
    """

    async def probe() -> str:
        engine = create_async_engine(ctx.pg_dsn)
        try:
            maker = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
            async with maker() as session:
                broker = RabbitBroker(url=ctx.dead_rabbit_url, fail_fast=False)
                service = NotificationService(
                    IdempotencyService(Redis.from_url(ctx.redis_url)),
                    broker,
                )
                try:
                    await service.create(
                        session,
                        user_id=1007,
                        event_type="order_ready",
                        payload={},
                        idempotency_key=f"probe-{uuid.uuid4().hex}",
                    )
                except Exception as exc:
                    return f"{type(exc).__module__}.{type(exc).__name__}: {exc}"
            return "NO_ERROR"
        finally:
            with suppress(Exception):
                await engine.dispose()

    async def guarded() -> str:
        return await asyncio.wait_for(probe(), 30.0)

    observed = asyncio.run(guarded())
    print(f"\npublish-to-dead-broker exception: {observed}")  # noqa: T201
    assert observed != "NO_ERROR"
