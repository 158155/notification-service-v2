"""E2E-тесты операторского повтора failed-доставок (requeue_failed).

Проверяют сброс failed -> pending и guards: истёкшее/закрытое уведомление,
погашенное устройство (постоянная ошибка), dry-run, фильтры канала и окна.
Инфраструктура — сессионные контейнеры из conftest.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

from conftest import Infra
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ns.config import get_settings
from ns.consumers.base import ChannelWorker
from ns.db.models import (
    DeliveryChannel,
    DeliveryStatus,
    Device,
    DevicePlatform,
    Notification,
    NotificationDelivery,
    NotificationStatus,
)
from ns.gateways.base import GatewayResult
from ns.repositories.delivery import DeliveryRepository, DeliverySpec
from ns.repositories.notifications import NotificationRepository


@asynccontextmanager
async def _db(infra: Infra) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(infra.pg_dsn)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    finally:
        await engine.dispose()


async def _failed_delivery(
    sf: async_sessionmaker[AsyncSession],
    *,
    user_id: int,
    channel: DeliveryChannel = DeliveryChannel.PUSH_ANDROID,
    ttl_seconds: int = 60,
    device_active: bool = True,
) -> tuple[int, str]:
    """Уведомление + устройство + доставка, доведённая до терминального failed."""
    async with sf() as session:
        device_id: int | None = None
        if channel is not DeliveryChannel.SMS:
            platform = (
                DevicePlatform.ANDROID
                if channel is DeliveryChannel.PUSH_ANDROID
                else DevicePlatform.IOS
            )
            device = Device(
                user_id=user_id,
                platform=platform,
                push_token=f"tok-{user_id}",
                is_active=device_active,
            )
            session.add(device)
            await session.flush()
            device_id = device.id
        notification = await NotificationRepository(session).create(
            user_id=user_id,
            event_type="order_ready",
            payload={},
            ttl_seconds=ttl_seconds,
        )
        await session.commit()
        created = await DeliveryRepository(session).insert_for_fanout(
            notification.id,
            [DeliverySpec(channel=channel, device_id=device_id)],
            ack_token_ttl_seconds=172800,
        )
        await session.commit()
        delivery_id = created[0].id
        await DeliveryRepository(session).mark_failed(
            delivery_id, last_error="transient failure (test)"
        )
        await session.commit()
        return delivery_id, notification.id


class _SuccessGateway:
    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict,
    ) -> GatewayResult:
        return GatewayResult(ok=True, provider_message_id="fcm-test")


async def test_requeue_resets_failed_to_pending(infra: Infra) -> None:
    async with _db(infra) as sf:
        delivery_id, _ = await _failed_delivery(sf, user_id=2101)

        async with sf() as session:
            ids = await DeliveryRepository(session).requeue_failed()
            await session.commit()
        assert delivery_id in ids

        async with sf() as session:
            delivery = await session.get(NotificationDelivery, delivery_id)
            assert delivery is not None
            assert delivery.status is DeliveryStatus.PENDING
            assert delivery.attempts == 0
            assert delivery.last_error is None
            assert delivery.sending_since is None
            assert delivery.next_attempt_at <= datetime.now(UTC)


async def test_dry_run_returns_candidates_without_changes(infra: Infra) -> None:
    async with _db(infra) as sf:
        delivery_id, _ = await _failed_delivery(sf, user_id=2102)

        async with sf() as session:
            ids = await DeliveryRepository(session).requeue_failed(dry_run=True)
            await session.commit()
        assert delivery_id in ids

        async with sf() as session:
            delivery = await session.get(NotificationDelivery, delivery_id)
            assert delivery is not None
            assert delivery.status is DeliveryStatus.FAILED
            assert delivery.attempts == 1


async def test_expired_notification_skipped(infra: Infra) -> None:
    async with _db(infra) as sf:
        # ttl=0: expires_at = created_at, уведомление истёкло сразу.
        delivery_id, _ = await _failed_delivery(sf, user_id=2103, ttl_seconds=0)

        async with sf() as session:
            ids = await DeliveryRepository(session).requeue_failed()
            await session.commit()
        assert delivery_id not in ids


async def test_closed_notification_skipped(infra: Infra) -> None:
    async with _db(infra) as sf:
        delivery_id, notification_id = await _failed_delivery(sf, user_id=2104)
        async with sf() as session:
            notification = await session.get(Notification, notification_id)
            assert notification is not None
            notification.status = NotificationStatus.FAILED
            await session.commit()

        async with sf() as session:
            ids = await DeliveryRepository(session).requeue_failed()
            await session.commit()
        assert delivery_id not in ids


async def test_deactivated_device_skipped(infra: Infra) -> None:
    async with _db(infra) as sf:
        # Погашенное устройство — признак постоянной ошибки: не воскрешаем.
        delivery_id, _ = await _failed_delivery(sf, user_id=2105, device_active=False)

        async with sf() as session:
            ids = await DeliveryRepository(session).requeue_failed()
            await session.commit()
        assert delivery_id not in ids


async def test_channel_filter(infra: Infra) -> None:
    async with _db(infra) as sf:
        android_id, _ = await _failed_delivery(sf, user_id=2106)
        sms_id, _ = await _failed_delivery(sf, user_id=2106, channel=DeliveryChannel.SMS)

        async with sf() as session:
            ids = await DeliveryRepository(session).requeue_failed(
                channel=DeliveryChannel.PUSH_ANDROID
            )
            await session.commit()
        assert android_id in ids
        assert sms_id not in ids


async def test_since_window_filter(infra: Infra) -> None:
    async with _db(infra) as sf:
        delivery_id, _ = await _failed_delivery(sf, user_id=2107)

        async with sf() as session:
            repo = DeliveryRepository(session)
            future = await repo.requeue_failed(failed_since=datetime.now(UTC) + timedelta(hours=1))
            past = await repo.requeue_failed(failed_since=datetime.now(UTC) - timedelta(hours=1))
            await session.commit()
        assert delivery_id not in future
        assert delivery_id in past


async def test_requeued_delivery_is_sent_by_worker(infra: Infra) -> None:
    async with _db(infra) as sf:
        delivery_id, _ = await _failed_delivery(sf, user_id=2108)

        async with sf() as session:
            await DeliveryRepository(session).requeue_failed()
            await session.commit()

        worker = ChannelWorker(DeliveryChannel.PUSH_ANDROID, _SuccessGateway(), get_settings())
        async with sf() as session:
            processed = await worker.process_due(session)
        assert processed >= 1

        async with sf() as session:
            delivery = await session.get(NotificationDelivery, delivery_id)
            assert delivery is not None
            assert delivery.status is DeliveryStatus.PROVIDER_ACCEPTED
            assert delivery.attempts == 1
            assert delivery.provider_message_id == "fcm-test"
