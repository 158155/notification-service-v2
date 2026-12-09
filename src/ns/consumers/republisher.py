from __future__ import annotations

import math

from faststream.rabbit import RabbitBroker
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from ns.config import Settings
from ns.logging import get_logger
from ns.rabbit.queues import INGEST_EXCHANGE, INGEST_ROUTING_KEY
from ns.repositories.notifications import NotificationRepository

logger = get_logger(__name__)

_THROTTLE_KEY_PREFIX = "ns:fanout:republish:"


class NotificationRepublisher:
    """Лечит потерянные ingest-публикации: pending → повторный publish.

    Не меняет статус: это делает fanout. Повторы идемпотентны благодаря
    ON CONFLICT в insert_for_fanout, поэтому дубль безопасен.
    """

    def __init__(
        self,
        *,
        broker: RabbitBroker,
        redis: Redis,
        settings: Settings,
    ) -> None:
        self._broker = broker
        self._redis = redis
        self._settings = settings
        # TTL троттлинга = окну порога: одно уведомление переопубликуется
        # максимум раз за окно, даже если poller крутится чаще.
        self._throttle_ttl = max(1, math.ceil(settings.fanout_republish_delay_seconds))

    async def run_once(self, session: AsyncSession) -> int:
        """Один проход: найти застрявшие pending и перепубликовать
        Возвращает число перепубликованных. Ошибки publish не пробрасываются:
        ключ троттринга не снимаем, повтор пойдёт после истечения ttl"""
        ids = await NotificationRepository(session).find_stale_pending(
            older_than_seconds=self._settings.fanout_republish_delay_seconds,
            limit=self._settings.fanout_republish_batch_size,
        )
        republished = 0
        for notification_id in ids:
            if not await self._acquire_slot(notification_id):
                continue
            try:
                await self._broker.publish(
                    notification_id,
                    exchange=INGEST_EXCHANGE,
                    routing_key=INGEST_ROUTING_KEY,
                )
            except Exception:
                # Ключ не снимаем: повтор после истечения ttl, а не сразу
                # не молотим лежащий брокер каждым циклом
                logger.exception(
                    "fanout_republish_failed",
                    notification_id=notification_id,
                )
                continue
            republished += 1
            logger.info("fanout_republished", notification_id=notification_id)
        return republished

    async def _acquire_slot(self, notification_id: str) -> bool:
        """True, если можно публиковать сейчас.

        Redis недоступен → True: лечение потери важнее дедупликации,
        дубли безопасны (fanout идемпотентен).
        """
        try:
            acuired = await self._redis.set(
                f"{_THROTTLE_KEY_PREFIX}{notification_id}",
                "1",
                ex=self._throttle_ttl,
                nx=True,
            )
        except Exception:
            logger.warning(
                "fanout_republish_thotte_unavaliable",
                notification_id=notification_id,
            )
            return True
        return bool(acuired)
