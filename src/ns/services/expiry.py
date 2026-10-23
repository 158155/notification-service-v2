from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from ns.db.models import NotificationStatus
from ns.logging import get_logger
from ns.repositories.delivery import DeliveryRepository
from ns.repositories.notifications import NotificationRepository

logger = get_logger(__name__)

_EXPIRED_ERROR = "notification_expired"


class ExpiryService:
    async def run_once(self, session: AsyncSession, *, limit: int) -> int:
        """
        Один проход reaper'а. Возвращает число закрытых уведомлений.

        Сессию передаёт вызывающий, коммит здесь: лок из claim_expired
        держится до него, а атомарность «проверили доставки -> закрыли
        уведомление и его доставки» - суть этого метода.

        Guard: уведомление с успешной доставкой не помечается failed —
        протухание не переписывает факт доставки. Поэтому два исхода:
        DELIVERED (хотя бы один канал подтвердил приём шлюзом) или FAILED.

        В обоих случаях pending-доставки закрываются: терминальный статус
        уведомления означает «попыток больше не будет», а claim_due воркеров
        статус родительского уведомления не проверяет.
        """
        expired = await NotificationRepository(session).claim_expired(limit)
        if not expired:
            return 0

        successful = await DeliveryRepository(session).find_successful_notifications_ids(
            [notification.id for notification in expired]
        )
        delivered = 0
        failed = 0
        for notification in expired:
            if notification.id in successful:
                notification.status = NotificationStatus.DELIVERED
                delivered += 1
            else:
                notification.status = NotificationStatus.FAILED
                failed += 1
            # Присваивание на залоченном объекте из claim_expired: тот же
            # эффект, что update_status (onupdate у updated_at срабатывает),
            # без повторного get.
            await DeliveryRepository(session).fail_pending_by_notification(
                notification.id, last_error=_EXPIRED_ERROR
            )
        await session.commit()
        logger.info(
            "expired_notifications_closed",
            claimed=len(expired),
            delivered=delivered,
            failed=failed,
        )
        return len(expired)
