from __future__ import annotations

from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncSession

from ns.config import get_settings
from ns.db.models import NotificationStatus
from ns.logging import get_logger
from ns.rabbit.queues import DELIVERY_EXCHANGE
from ns.repositories.delivery import DeliveryRepository
from ns.repositories.device import DeviceRepository
from ns.repositories.notifications import NotificationRepository
from ns.repositories.preferences import PreferencesRepository
from ns.services.channel_resolver import ChannelResolver

logger = get_logger(__name__)


class FanoutService:
    def __init__(
        self,
        broker: RabbitBroker,
    ) -> None:
        self._broker = broker

    async def process(self, session: AsyncSession, notification_id: str) -> None:
        """Раскладывает одно уведомление по каналам.

        Порядок как в NotificationService.create: сначала коммит (строки
        доставок должны существовать, когда воркер получит kick), потом
        publish. Упавший publish самохилится: poller воркеров разберёт
        pending-доставки без kick'ей.

        Идемпотентность повторов: insert_for_fanout с ON CONFLICT вернёт
        пустой список, publish'ей не будет, статус перепишется тем же.
        """
        notification = await NotificationRepository(session).get_by_id(notification_id)
        if notification is None:
            # Уведомления нет (удален вручную). Доставлять нечего и некому.
            return

        resolver = ChannelResolver(
            PreferencesRepository(session),
            DeviceRepository(session),
        )

        resolved = await resolver.resolve(
            user_id=notification.user_id,
            event_type=notification.event_type,
        )

        for skipped in resolved.skipped:
            logger.info(
                "fanout_channel_skipped",
                notification_id=notification_id,
                channel=skipped.channel.value,
                reason=skipped.reason.value,
            )

        created = await DeliveryRepository(session).insert_for_fanout(
            notification_id,
            [(target.channel, target.device_id) for target in resolved.targets],
            ack_token_ttl_seconds=get_settings().ack_token_ttl_seconds,
        )
        # ORM присваивание, срабатывает onupdate у updated_at
        notification.status = NotificationStatus.FANOUT_DONE
        await session.commit()

        for delivery in created:
            await self._broker.publish(
                str(delivery.id),
                exchange=DELIVERY_EXCHANGE,
                routing_key=delivery.channel.value,
            )
        logger.info(
            "fanout_completed",
            notification_id=notification_id,
            created=len(created),
            skipped=len(resolved.skipped),
        )
