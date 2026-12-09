from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from ulid import ULID

from ns.db.models import Notification, NotificationStatus

# статусы при которых можно пометить уведомление как expired:
# после delivered/failed уведомление не меняется, даже если истекло ttl

OPEN_STATUSES = [NotificationStatus.PENDING, NotificationStatus.FANOUT_DONE]


class NotificationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        user_id: int,
        event_type: str,
        payload: dict[str, Any],
        ttl_seconds: int,
        priority: str = "normal",
        idempotency_key: str | None = None,
    ) -> Notification:
        """
        Создаёт уведомление или возвращает уже существующее по idempotency_key.

        Идемпотентность держится на уникальном индексе, а не на Redis: если
        кэш потерян, повторный POST всё равно не создаст второе уведомление.
        Redis в services/idempotency.py — ускорение этого пути.

        ON CONFLICT таргетирован именно по idempotency_key:
        без таргета проглотился бы и конфликт по первичному ключу, а коллизия
        ULID должна падать, а не возвращать чужое уведомление.

        """
        notification_id = str(ULID())
        stmt = (
            pg_insert(Notification)
            .values(
                id=notification_id,
                user_id=user_id,
                event_type=event_type,
                payload=payload,
                priority=priority,
                ttl_seconds=ttl_seconds,
                idempotency_key=idempotency_key,
            )
            .on_conflict_do_nothing(index_elements=["idempotency_key"])
            .returning(Notification)
        )

        notification = (await self._session.execute(stmt)).scalar_one_or_none()

        if notification is not None:
            return notification

        # notification is None — значит, insert проглотил конфликт по
        # idempotency_key: конкурирующий insert успел раньше и строка есть.
        if idempotency_key is not None:
            existing = await self.get_by_idempotency_key(key=idempotency_key)
            if existing is None:
                # конфликт был, значит строка существовала; исчезнуть она могла
                # только при параллельном удалении, которого в схеме нет.
                # Громко падаем, а не возвращаем None из метода,
                # который обещает Notification
                msg = f"notification with idempotency_key {idempotency_key!r} disappeared"
                raise RuntimeError(msg)
            return existing

        # idempotency_key is None и notification is None - невозможно:
        # NULL-ключи в уникальном индексе не конфликтуют, а коллизия PK
        # (ULID) подняла бы IntegrityError, а не вернула None.
        # Защита от будущих изменений conflict target: если кто-то добавит
        # PK в арбитраж, здесь станет видно «проглоченный» конфликт.
        msg = f"failed to insert notification {notification_id}"
        raise RuntimeError(msg)

    async def get_by_id(self, notification_id: str) -> Notification | None:
        return await self._session.get(Notification, notification_id)

    async def get_by_idempotency_key(self, key: str) -> Notification | None:
        stmt = select(Notification).where(Notification.idempotency_key == key)
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def update_status(
        self,
        notification_id: str,
        status: NotificationStatus,
    ) -> None:
        """Переводит уведомление в новый статус.
        Обновление идёт через ORM-присваивание, а не Core update: только так
        срабатывает onupdate=func.now() у updated_at.
        """
        notification = await self._session.get(Notification, notification_id)

        if notification is None:
            msg = f"notification {notification_id} not found"
            raise LookupError(msg)

        notification.status = status

    async def claim_expired(self, limit: int) -> Sequence[Notification]:
        """Забирает просроченные уведомления под блокировкой
        FOR UPDATE SKIP LOCKED обязателен: без него два реплики expiry-сервиса
        возьмут одну строку и обе переведут её в failed.

        Возвращает строки, уже залоченные в текущей транзакции. Вызывающий
        обязан закоммитить или откатить, иначе блокировка держится до конца
        сессии.
        """
        stmt = (
            select(Notification)
            .where(Notification.status.in_(OPEN_STATUSES))
            .where(Notification.expires_at < func.now())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        result = await self._session.execute(stmt)
        return result.scalars().all()

    async def find_stale_pending(
        self,
        *,
        older_than_seconds: float,
        limit: int,
    ) -> Sequence[str]:
        """id уведомлений, застрявших в pending дольше порога.

        Кандидаты на переопубликацию в ingest: commit прошёл, а publish,
        вероятно, потерялся. Только чтение: статус меняет fanout, а не poller.
        Сортировка по created_at — сначала самые старые; индекс по created_at
        уже есть (ix_notifications_created_at).
        """
        stmt = (
            select(Notification.id)
            .where(Notification.status == NotificationStatus.PENDING)
            .where(Notification.created_at < func.now() - timedelta(seconds=older_than_seconds))
            .order_by(Notification.created_at)
            .limit(limit)
        )
        return list((await self._session.execute(stmt)).scalars().all())
