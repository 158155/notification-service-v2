"""Тесты NotificationRepublisher: выбор застрявших pending и троттлинг.

Проверяют только логику репаблишера: какой pending выбирается, дедупликацию
через Redis и деградацию при недоступных Redis/брокере. Реальная доставка
сообщения в fanout проверяется отдельно в test_consumers_e2e.

Инфраструктура — сессионные Postgres/Redis из conftest. Брокер подменяется
записывающей заглушкой: логике выбора не нужен Rabbit.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import cast

from conftest import Infra
from faststream.rabbit import RabbitBroker
from redis.asyncio import Redis
from sqlalchemy import delete, func, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ns.config import get_settings
from ns.consumers.republisher import NotificationRepublisher
from ns.db.models import Notification, NotificationStatus
from ns.redis.client import create_redis
from ns.repositories.notifications import NotificationRepository


class _RecordingBroker:
    """Заглушка брокера: запоминает опубликованные id, в Rabbit не ходит."""

    def __init__(self) -> None:
        self.published: list[str] = []

    async def publish(
        self,
        message: object,
        *,
        exchange: object = None,
        routing_key: str | None = None,
    ) -> None:
        self.published.append(str(message))


class _FailingBroker:
    async def publish(
        self,
        message: object,
        *,
        exchange: object = None,
        routing_key: str | None = None,
    ) -> None:
        raise ConnectionError("broker down")


class _BrokenRedis:
    """Redis, который всегда падает: проверка деградации в пользу лечения."""

    async def set(self, *args: object, **kwargs: object) -> None:
        raise ConnectionError("redis down")


@asynccontextmanager
async def _db(infra: Infra) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(infra.pg_dsn)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    finally:
        await engine.dispose()


@asynccontextmanager
async def _redis() -> AsyncIterator[Redis]:
    client = create_redis()
    try:
        yield client
    finally:
        await client.aclose()


async def _clear_pending(sf: async_sessionmaker[AsyncSession]) -> None:
    """Убирает чужие pending-уведомления: выборка репаблишера не фильтрует
    по user_id, а БД общая на весь прогон (session-scoped контейнер)."""
    async with sf() as session:
        await session.execute(
            delete(Notification).where(Notification.status == NotificationStatus.PENDING)
        )
        await session.commit()


async def _seed(
    sf: async_sessionmaker[AsyncSession],
    *,
    user_id: int,
    age_seconds: int = 0,
    status: NotificationStatus = NotificationStatus.PENDING,
) -> str:
    """Уведомление в нужном статусе, состаренное на age_seconds."""
    async with sf() as session:
        notification = await NotificationRepository(session).create(
            user_id=user_id,
            event_type="order_ready",
            payload={},
            ttl_seconds=3600,
        )
        await session.commit()
        notification_id = notification.id

        if age_seconds:
            await session.execute(
                update(Notification)
                .where(Notification.id == notification_id)
                .values(created_at=func.now() - timedelta(seconds=age_seconds))
            )
        if status is not NotificationStatus.PENDING:
            await session.execute(
                update(Notification).where(Notification.id == notification_id).values(status=status)
            )
        await session.commit()
    return notification_id


async def _run_republisher(broker: object, redis: Redis, session: AsyncSession) -> int:
    republisher = NotificationRepublisher(
        broker=cast(RabbitBroker, broker),
        redis=redis,
        settings=get_settings(),
    )
    return await republisher.run_once(session)


async def test_republish_picks_stale_pending(infra: Infra) -> None:
    async with _db(infra) as sf:
        await _clear_pending(sf)
        notification_id = await _seed(sf, user_id=3101, age_seconds=60)
        broker = _RecordingBroker()

        async with _redis() as redis, sf() as session:
            republished = await _run_republisher(broker, redis, session)

        assert republished == 1
        assert broker.published == [notification_id]


async def test_fresh_pending_not_republished(infra: Infra) -> None:
    async with _db(infra) as sf:
        await _clear_pending(sf)
        await _seed(sf, user_id=3102, age_seconds=0)
        broker = _RecordingBroker()

        async with _redis() as redis, sf() as session:
            republished = await _run_republisher(broker, redis, session)

        assert republished == 0
        assert broker.published == []


async def test_fanout_done_not_republished(infra: Infra) -> None:
    async with _db(infra) as sf:
        await _clear_pending(sf)
        await _seed(
            sf,
            user_id=3103,
            age_seconds=60,
            status=NotificationStatus.FANOUT_DONE,
        )
        broker = _RecordingBroker()

        async with _redis() as redis, sf() as session:
            republished = await _run_republisher(broker, redis, session)

        assert republished == 0
        assert broker.published == []


async def test_throttle_prevents_second_republish(infra: Infra) -> None:
    async with _db(infra) as sf:
        await _clear_pending(sf)
        await _seed(sf, user_id=3104, age_seconds=60)
        broker = _RecordingBroker()

        async with _redis() as redis:
            async with sf() as session:
                first = await _run_republisher(broker, redis, session)
            async with sf() as session:
                second = await _run_republisher(broker, redis, session)

        assert first == 1
        assert second == 0
        assert len(broker.published) == 1


async def test_throttle_recovers_after_redis_error(infra: Infra) -> None:
    async with _db(infra) as sf:
        await _clear_pending(sf)
        await _seed(sf, user_id=3105, age_seconds=60)
        broker = _RecordingBroker()

        async with sf() as session:
            republished = await _run_republisher(
                broker,
                cast(Redis, _BrokenRedis()),
                session,
            )

        # Redis недоступен → публикуем без дедупа: лечение важнее.
        assert republished == 1
        assert len(broker.published) == 1


async def test_publish_error_does_not_raise(infra: Infra) -> None:
    async with _db(infra) as sf:
        await _clear_pending(sf)
        await _seed(sf, user_id=3106, age_seconds=60)

        async with _redis() as redis, sf() as session:
            republished = await _run_republisher(_FailingBroker(), redis, session)

        assert republished == 0
