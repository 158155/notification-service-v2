from __future__ import annotations

from datetime import UTC, datetime

from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncSession

from ns.config import Settings
from ns.db.models import DeliveryStatus, NotificationStatus
from ns.logging import get_logger
from ns.rabbit.queues import DELIVERY_EXCHANGE
from ns.repositories.delivery import DeliveryRepository, DeliverySpec
from ns.repositories.device import DeviceRepository
from ns.repositories.notifications import NotificationRepository
from ns.repositories.preferences import PreferencesRepository
from ns.services.channel_resolver import ChannelResolver

logger = get_logger(__name__)


class FanoutService:
    def __init__(
        self,
        broker: RabbitBroker,
        settings: Settings,
    ) -> None:
        self._broker = broker
        self._settings = settings

    async def process(self, session: AsyncSession, notification_id: str) -> None:
        """Раскладывает одно уведомление по каналам.

        Порядок как в NotificationService.create: сначала коммит (строки
        доставок должны существовать, когда воркер получит kick), потом
        publish. Упавший publish самохилится: poller воркеров разберёт
        pending-доставки без kick'ей.

        Идемпотентность повторов: insert_for_fanout с ON CONFLICT вернёт
        пустой список, publish'ей не будет, статус перепишется тем же.

        Fallback-доставки создаются отложенными и не публикуются kick'ом:
        их заберёт poller, когда наступит next_attempt_at.
        """
        notification = await NotificationRepository(session).get_by_id(notification_id)
        if notification is None:
            # Уведомления нет (удален вручную). Доставлять нечего и некому.
            return

        resolver = ChannelResolver(
            PreferencesRepository(session),
            DeviceRepository(session),
            self._settings,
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
                device_id=skipped.device_id,
            )

        # Остаток жизни уведомления: fallback нельзя планировать за expires_at.
        remaining = (notification.expires_at - datetime.now(UTC)).total_seconds()

        specs: list[DeliverySpec] = []
        for target in resolved.targets:
            delay = target.delay_seconds
            if target.is_fallback:
                if remaining <= 1:
                    # Жить осталось слишком мало: fallback не создаём.
                    logger.info(
                        "fallback_not_scheduled_ttl_too_short",
                        notification_id=notification_id,
                        channel=target.channel.value,
                        remaining_seconds=round(remaining, 2),
                    )
                    continue
                # Клампим задержку остатком TTL, оставляя 1 секунду запаса.
                delay = min(delay, max(0, int(remaining) - 1))
                logger.info(
                    "fallback_scheduled",
                    notification_id=notification_id,
                    channel=target.channel.value,
                    delay_seconds=delay,
                )
            specs.append(
                DeliverySpec(
                    channel=target.channel,
                    device_id=target.device_id,
                    is_fallback=target.is_fallback,
                    delay_seconds=delay,
                )
            )

        specs.extend(
            DeliverySpec(
                channel=skipped.channel,
                device_id=skipped.device_id,
                skipped_reason=skipped.reason.value,
            )
            for skipped in resolved.skipped
        )

        created = await DeliveryRepository(session).insert_for_fanout(
            notification_id,
            specs,
            ack_token_ttl_seconds=self._settings.ack_token_ttl_seconds,
        )
        # ORM присваивание, срабатывает onupdate у updated_at
        notification.status = NotificationStatus.FANOUT_DONE
        await session.commit()

        for delivery in created:
            # Skipped-строки терминальные: воркер не забирает их, kick не нужен
            if delivery.status is DeliveryStatus.SKIPPED:
                continue
            # Fallback не будим kick'ом: poller заберёт его по next_attempt_at.
            if delivery.is_fallback:
                continue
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
