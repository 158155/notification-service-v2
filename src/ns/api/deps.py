from __future__ import annotations

import secrets
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request
from faststream.rabbit import RabbitBroker
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from ns.config import get_settings
from ns.services.notification import NotificationService


async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    """
    Сессия на один запрос. Коммит делает сервис (publish строго после
    коммита). Здесь только жизненный цикл сессии.
    """
    async with request.app.state.session_factory() as session:
        yield session


def get_redis(request: Request) -> Redis:
    return request.app.state.redis


def get_broker(request: Request) -> RabbitBroker:
    return request.app.state.broker


def get_notification_service(request: Request) -> NotificationService:
    return request.app.state.notification_service


def verify_internal_secret(
    x_internal_secret: Annotated[str | None, Header(alias="x-internal-secret")] = None,
) -> None:
    """
    Проверка секрета внутреннего контура.

    Заголовок обязателен: отсутствие и несовпадение - одно и то же 401,
    чтобы не раскрывать, какой из механизмов защиты сработал.
    """
    expected = get_settings().internal_api_secret
    provided = x_internal_secret or ""
    if not secrets.compare_digest(provided.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="Invalid internal secret")


SessionDep = Annotated[AsyncSession, Depends(get_session)]
RedisDep = Annotated[Redis, Depends(get_redis)]
BrokerDep = Annotated[RabbitBroker, Depends(get_broker)]
NotificationServiceDep = Annotated[NotificationService, Depends(get_notification_service)]
