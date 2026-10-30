from __future__ import annotations

from typing import Any

from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncSession

from ns.config import get_settings
from ns.db.models import Notification
from ns.logging import get_logger
from ns.rabbit.queues import INGEST_EXCHANGE, INGEST_ROUTING_KEY
from ns.repositories.notifications import NotificationRepository
from ns.services.idempotency import IdempotencyService
from ns.services.routing_rules import channels_for

logger = get_logger(__name__)


class DuplicateInFlightError(Exception):
    """
    Повторный запрос с тем же Idempotency-Key, пока первый ещё в обработке.

    Первый запрос ещё не закоммитил уведомление: вернуть его результат
    нельзя, создать второй - тем более. Клиенту остаётся повторить запрос
    позже (API отдаст 409).
    """

    def __init__(self, idempotency_key: str) -> None:
        self.idempotency_key = idempotency_key
        super().__init__(f"idempotency_key {idempotency_key} is still processing")


class NotificationService:
    def __init__(self, idempotency: IdempotencyService, broker: RabbitBroker) -> None:
        self._idempotency = idempotency
        self._broker = broker

    async def create(
        self,
        session: AsyncSession,
        *,
        user_id: int,
        event_type: str,
        payload: dict[str, Any],
        priority: str = "normal",
        ttl_seconds: int | None = None,
        idempotency_key: str | None = None,
    ) -> Notification:
        """
        Создаёт уведомление и публикует его в ingest.

        Порядок жёсткий:
        1. валидация event_type по правилам - до любых побочных эффектов;
        2. гейт идемпотентности в Redis (оптимизация, не корректность);
        3. запись в БД + commit;
        4. публикация в брокер - только после коммита.

        Повтор с тем же Idempotency-Key возвращает существующее уведомление
        и повторно публикует его: fanout идемпотентен (ON CONFLICT в
        insert_for_fanout), а повторная публикация самохилит потерянные
        сообщения, если первая попытка упала между коммитом и publish.

        Сессию передаёт вызывающий (API-зависимость), коммит делает сервис:
        точка коммита определяется порядком publish, это знание сервисное.
        """

        # Неизвестное событие - 422, без ключа в Redis, без записи в БД.
        channels_for(event_type)

        acquired_key: str | None = None
        if idempotency_key is not None:
            if await self._idempotency.try_acquire(idempotency_key):
                acquired_key = idempotency_key
            else:
                existing = await NotificationRepository(session).get_by_idempotency_key(
                    idempotency_key
                )
                if existing is None:
                    logger.info("notification_duplicate_in_flight", idempotency_key=idempotency_key)
                    raise DuplicateInFlightError(idempotency_key)
                await self._publish(existing.id)
                logger.info(
                    "notification_existing",
                    notification_id=existing.id,
                    idempotency_key=idempotency_key,
                )
                return existing
        commited = False
        try:
            notification = await NotificationRepository(session).create(
                user_id=user_id,
                event_type=event_type,
                payload=payload,
                priority=priority,
                ttl_seconds=(
                    ttl_seconds
                    if ttl_seconds is not None
                    else get_settings().default_notification_ttl_seconds
                ),
                idempotency_key=acquired_key,
            )
            await session.commit()
            commited = True
        finally:
            # Ключ отдаём, только если ничего не закоммитили: иначе клиент
            # не сможет повторить запрос с тем же ключом до конца TTL.
            if acquired_key is not None and not commited:
                await self._idempotency.release(acquired_key)

        await self._publish(notification.id)
        logger.info(
            "notification_created",
            notification_id=notification.id,
            user_id=user_id,
            event_type=event_type,
        )
        return notification

    async def _publish(self, notification_id: str) -> None:
        await self._broker.publish(
            notification_id,
            exchange=INGEST_EXCHANGE,
            routing_key=INGEST_ROUTING_KEY,
        )
