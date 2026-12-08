from __future__ import annotations

import secrets
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, literal, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ns.db.models import (
    DeliveryChannel,
    DeliveryStatus,
    Device,
    Notification,
    NotificationDelivery,
    NotificationStatus,
)

# Статусы, считающиеся успехом доставки (guard-проверка expiry-сервиса)
SUCCESS_DELIVERY_STATUSES = (DeliveryStatus.PROVIDER_ACCEPTED, DeliveryStatus.CLIENT_ACKED)
# Каналы, для которых нужен ack_device
_PUSH_CHANNELS = frozenset({DeliveryChannel.PUSH_ANDROID, DeliveryChannel.PUSH_IOS})


@dataclass(frozen=True, slots=True)
class DeliverySpec:
    channel: DeliveryChannel
    device_id: int | None
    is_fallback: bool = False
    delay_seconds: int = 0
    skipped_reason: str | None = None


class DeliveryRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_for_fanout(
        self,
        notification_id: str,
        targets: Sequence[DeliverySpec],
        *,
        ack_token_ttl_seconds: int,
    ):
        """Создаёт попытки доставки пачкой. Возвращает только созданные строки:
        пропущенные по конфликту (повторный fanout) в RETURNING не попадают.

        Для push-каналов сразу генерируется ack_token: воркер положит его
        в payload, а /device_ack по нему найдёт доставку. Срок жизни считается
        от fanout и заведомо больше времени до отправки.

        next_attempt_at задаётся явно: для обычных доставок — now(), для
        fallback — now() + delay_seconds, чтобы poller забрал их позже.

        Строки с skipped_reason создаются сразу терминальными: status=skipped,
        attempts=0, last_error=reason, без ack_token. Воркер их не забирает
        """
        if not targets:
            return []
        rows: list[dict[str, object]] = []
        expires_at = datetime.now(UTC) + timedelta(seconds=ack_token_ttl_seconds)
        for target in targets:
            is_skipped = target.skipped_reason is not None
            is_push = target.channel in _PUSH_CHANNELS

            rows.append(
                {
                    "notification_id": notification_id,
                    "channel": target.channel,
                    "device_id": target.device_id,
                    "status": DeliveryStatus.SKIPPED if is_skipped else DeliveryStatus.PENDING,
                    "is_fallback": False if is_skipped else target.is_fallback,
                    "attempts": 0,
                    "last_error": target.skipped_reason,
                    "next_attempt_at": (
                        func.now()
                        if is_skipped
                        else func.now() + timedelta(seconds=target.delay_seconds)
                    ),
                    "ack_token": (None if is_skipped or not is_push else secrets.token_hex(32)),
                    "ack_token_expires_at": (None if is_skipped or not is_push else expires_at),
                }
            )

        stmt = (
            pg_insert(NotificationDelivery)
            .values(rows)
            .on_conflict_do_nothing(
                index_elements=[
                    NotificationDelivery.notification_id,
                    func.coalesce(NotificationDelivery.device_id, literal(0, literal_execute=True)),
                    NotificationDelivery.channel,
                ]
            )
            .returning(NotificationDelivery)
        )
        return (await self._session.execute(stmt)).scalars().all()

    async def get_by_id(self, delivery_id: int) -> NotificationDelivery | None:
        return await self._session.get(NotificationDelivery, delivery_id)

    async def claim_due(
        self, limit: int, *, channel: DeliveryChannel | None = None
    ) -> Sequence[NotificationDelivery]:
        """Атомарно переводит pending-строки в sending и возвращает их.

        Одна короткая транзакция: SELECT под FOR UPDATE SKIP LOCKED + UPDATE
        в одном statement. Лок не удерживается на время отправки - коммит
        сразу после RETURNING, вызывающий шлёт уже вне транзакции.

        attempts НЕ инкрементится: попытка фиксируется в mark_*, а падение
        между claim-ом и результатом откатывается через requeue_with_delay
        без потери попытки.

        Строки в status='sending' повторно не забираются: фильтр pending.
        """
        base = (
            select(NotificationDelivery.id)
            .where(NotificationDelivery.status == DeliveryStatus.PENDING)
            .where(NotificationDelivery.next_attempt_at < func.now())
            .order_by(NotificationDelivery.next_attempt_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        if channel is not None:
            base = base.where(NotificationDelivery.channel == channel)

        ids_cte = base.cte("claimed_ids")
        stmt = (
            update(NotificationDelivery)
            .where(NotificationDelivery.id.in_(select(ids_cte.c.id)))
            .values(
                status=DeliveryStatus.SENDING,
                sending_since=func.now(),
                updated_at=func.now(),
            )
            .returning(NotificationDelivery)
        )
        return (await self._session.execute(stmt)).scalars().all()

    async def ack_by_token(self, ack_token: str) -> NotificationDelivery | None:
        """Идемпотентно переводит доставку в client_acked по ack_token.

        Один UPDATE без предварительного SELECT: токен уникален, индекс есть.
        Условие status='provider_accepted' делает повтор и «SMS уже ушла»
        безопасными: 0 строк без ошибки. updated_at ставим явно - Core-update
        не триггерит onupdate. Возвращает id подтверждённой доставки или None.
        """
        stmt = (
            update(NotificationDelivery)
            .where(NotificationDelivery.ack_token == ack_token)
            .where(NotificationDelivery.status == DeliveryStatus.PROVIDER_ACCEPTED)
            .where(NotificationDelivery.ack_token_expires_at > func.now())
            .values(
                status=DeliveryStatus.CLIENT_ACKED,
                acked_at=func.now(),
                updated_at=func.now(),
            )
            .returning(NotificationDelivery)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def cancel_pending_fallbacks(
        self,
        notification_id: str,
        *,
        reason: str,
    ) -> int:
        """
        Отменяет отложенные fallback-доставки уведомления: pending -> skipped.

        Вызывается при client_acked: старший канал подтверждён, платный
        fallback больше не нужен. Уже отправленные (sending/provider_accepted)
        не трогаем. Возвращает число отменённых строк.
        """
        stmt = (
            update(NotificationDelivery)
            .where(NotificationDelivery.notification_id == notification_id)
            .where(NotificationDelivery.is_fallback.is_(True))
            .where(NotificationDelivery.status == DeliveryStatus.PENDING)
            .values(
                status=DeliveryStatus.SKIPPED,
                last_error=reason,
                sending_since=None,
                updated_at=func.now(),
            )
            .returning(NotificationDelivery.id)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return len(rows)

    async def has_client_acked(self, notification_id: str) -> bool:
        """Есть ли у уведомления хотябы одна доставка в client_acked"""
        stmt = (
            select(NotificationDelivery.id)
            .where(NotificationDelivery.notification_id == notification_id)
            .where(NotificationDelivery.status == DeliveryStatus.CLIENT_ACKED)
            .limit(1)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def mark_delivered(
        self,
        delivery_id: int,
        *,
        provider_message_id: str | None = None,
    ) -> None:
        """Успешная попытка: attempts+1, терминальный provider_accepted.

        Обновление через ORM-присваивание: только так срабатывает
        onupdate=func.now() у updated_at. Объект обычно уже в identity map
        (строка заявлена claim_due) — get() не ходит в БД.
        """
        delivery = await self._get(delivery_id)
        delivery.attempts += 1
        delivery.status = DeliveryStatus.PROVIDER_ACCEPTED
        delivery.provider_message_id = provider_message_id
        delivery.last_error = None
        delivery.sending_since = None

    async def mark_attempt_failed(
        self,
        delivery_id: int,
        *,
        last_error: str,
        delay_seconds: int,
    ) -> None:
        """Неудачная попытка с правом на ретрай: attempts+1, следующая
        попытка откладывается на delay_seconds, статус остаётся pending.

        delay_seconds считает сервис (settings.retry_delay_for) - репозиторий
        не знает про конфиг. Решение «попытки исчерпаны - failed» тоже на
        сервисе: он вызывает mark_failed вместо этого метода.
        """
        delivery = await self._get(delivery_id)
        delivery.attempts += 1
        delivery.last_error = last_error
        delivery.next_attempt_at = func.now() + timedelta(seconds=delay_seconds)
        delivery.status = DeliveryStatus.PENDING
        delivery.sending_since = None

    async def mark_failed(
        self,
        delivery_id: int,
        *,
        last_error: str | None = None,
    ) -> None:
        """
        Терминальный failed. attempts+1: вызывается вместо
        mark_attempt_failed, когда сервис понял, что попытка была последней.
        Не путать с fail_pending_by_notification - там попыток не было.
        """
        delivery = await self._get(delivery_id)
        delivery.attempts += 1
        delivery.status = DeliveryStatus.FAILED
        delivery.last_error = last_error
        delivery.sending_since = None

    async def mark_skipped(
        self,
        delivery_id: int,
        *,
        reason: str,
    ) -> None:
        """Терминальный skipped без учета попытки.
        Используется, когда fallback доставка была отменена подтверждением
        старшего канала без попытки отправки"""
        delivery = await self._get(delivery_id)
        delivery.status = DeliveryStatus.SKIPPED
        delivery.last_error = reason
        delivery.sending_since = None

    async def requeue_with_delay(
        self,
        delivery_id: int,
        *,
        delay_seconds: int,
    ) -> None:
        """
        Отложить доставку без учёта попытки: заявленную, но не обработанную
        строку возвращаем в расписание (воркер упал до вызова шлюза и т.п.).
        attempts не трогаем - попытки не было.
        """
        delivery = await self._get(delivery_id)
        delivery.next_attempt_at = func.now() + timedelta(seconds=delay_seconds)
        delivery.status = DeliveryStatus.PENDING
        delivery.sending_since = None

    async def requeue_stuck_sending(
        self,
        *,
        older_than_seconds: float,
    ) -> int:
        """Возвращает в pending зависшие sending-строки (воркер упал до записи
        результата). Попытка не засчитывается - attempts не трогаем.
        """
        stmt = (
            update(NotificationDelivery)
            .where(NotificationDelivery.status == DeliveryStatus.SENDING)
            .where(
                NotificationDelivery.sending_since
                < func.now() - timedelta(seconds=older_than_seconds)
            )
            .values(
                status=DeliveryStatus.PENDING,
                next_attempt_at=func.now(),
                sending_since=None,
                updated_at=func.now(),
            )
            .returning(NotificationDelivery.id)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return len(rows)

    async def requeue_failed(
        self,
        *,
        channel: DeliveryChannel | None = None,
        failed_since: datetime | None = None,
        limit: int = 500,
        dry_run: bool = False,
    ) -> list[int]:
        """Операторский повтор failed-доставок (DB-centric replay).

        Guards — повторяем только то, что имеет шанс дойти:
        - уведомление живо: родитель не FAILED и не истёк (expires_at);
        - устройство активно: постоянная ошибка гасит устройство, такие
            доставки не воскрешаем. device_id IS NULL — sms, устройство не нужно.
        attempts сбрасывается: это новая жизнь доставки, а не продолжение.
        dry_run возвращает id кандидатов без изменений (FOR UPDATE держится
        до коммита/rollback сессии).
        """
        base = (
            select(NotificationDelivery.id)
            .join(Notification, Notification.id == NotificationDelivery.notification_id)
            .outerjoin(Device, Device.id == NotificationDelivery.device_id)
            .where(NotificationDelivery.status == DeliveryStatus.FAILED)
            .where(Notification.status != NotificationStatus.FAILED)
            .where(Notification.expires_at > func.now())
            .where(or_(NotificationDelivery.device_id.is_(None), Device.is_active.is_(True)))
            .order_by(NotificationDelivery.updated_at)
            .limit(limit)
            .with_for_update(skip_locked=True, of=NotificationDelivery)
            # of=NotificationDelivery обязателен:
            # Postgres запрещает FOR UPDATE на nullable-стороне outer join (devices),
            # лочим только доставки
        )
        if channel is not None:
            base = base.where(NotificationDelivery.channel == channel)
        if failed_since is not None:
            base = base.where(NotificationDelivery.updated_at >= failed_since)
        if dry_run:
            return list((await self._session.execute(base)).scalars().all())

        ids_cte = base.cte("requeue_ids")
        stmt = (
            update(NotificationDelivery)
            .where(NotificationDelivery.id.in_(select(ids_cte.c.id)))
            .values(
                status=DeliveryStatus.PENDING,
                attempts=0,
                next_attempt_at=func.now(),
                sending_since=None,
                last_error=None,
                ack_token=None,
                ack_token_expires_at=None,
                updated_at=func.now(),
            )
            .returning(NotificationDelivery.id)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def fail_pending_by_notification(
        self,
        notification_id: str,
        *,
        last_error: str | None = None,
    ) -> int:
        """Bulk-перевод всех pending-доставок уведомления в failed.

        Для expiry-сервиса: уведомление протухло - его незавершённые доставки
        тоже закрываются. Core-update, а не ORM: строк может быть много,
        грузить их в сессию не нужно. onupdate у updated_at на Core-обновлениях
        не срабатывает, поэтому updated_at ставим явно.

        Возвращает число закрытых строк (для логов)
        """
        stmt = (
            update(NotificationDelivery)
            .where(NotificationDelivery.notification_id == notification_id)
            .where(
                NotificationDelivery.status.in_([DeliveryStatus.PENDING, DeliveryStatus.SENDING])
            )
            .values(
                status=DeliveryStatus.FAILED,
                last_error=last_error,
                updated_at=func.now(),
            )
            .returning(NotificationDelivery.id)
        )
        closed = (await self._session.execute(stmt)).scalars().all()
        return len(closed)

    async def find_successful_notifications_ids(self, notification_ids: Sequence[str]) -> set[str]:
        """
        id уведомлений, у которых есть успешная доставка.

        Guard-проверка для expiry-сервиса: один запрос на всю пачку
        claimed-уведомлений вместо запроса на каждое.
        """
        if not notification_ids:
            return set()

        stmt = (
            select(NotificationDelivery.notification_id)
            .where(NotificationDelivery.notification_id.in_(notification_ids))
            .where(NotificationDelivery.status.in_(SUCCESS_DELIVERY_STATUSES))
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return set(rows)

    async def _get(self, delivery_id: int) -> NotificationDelivery:
        delivery = await self._session.get(NotificationDelivery, delivery_id)
        if delivery is None:
            msg = f"delivery {delivery_id} not found"
            raise LookupError(msg)
        return delivery
