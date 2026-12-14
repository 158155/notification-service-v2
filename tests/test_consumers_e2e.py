"""E2E-тест консьюмерного процесса: полный конвейер без API.

Приложение поднимается в том же порядке, что и в run() (lifespan -> start ->
... -> stop): run() в тестах не годится — он ставит обработчики сигналов.
Сообщения публикуются внешним подключением, как это делает API-процесс.

Особенности:
- APNs/SMS — заглушки, детерминированы (rates=0 в окружении conftest).
  FCM подменяется фейком через gateway_overrides: e2e не ходит в сеть.
  Тесты, которым нужна ошибка, переопределяют rate заглушки или фейк.
- Ретраи планирует БД (next_attempt_at), поэтому исход ретрая проверяется
  опросом БД, а не таймингами брокера.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import aio_pika
from conftest import Infra
from faststream import FastStream
from faststream.rabbit import RabbitBroker
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ns.config import Settings, get_settings
from ns.consumers.base import ChannelWorker
from ns.consumers.consumer import create_consumer_app
from ns.db.models import (
    DeliveryChannel,
    DeliveryStatus,
    Device,
    DevicePlatform,
    Notification,
    NotificationDelivery,
    NotificationStatus,
)
from ns.gateways.base import Gateway, GatewayResult
from ns.rabbit.queues import INGEST_EXCHANGE, INGEST_ROUTING_KEY
from ns.repositories.delivery import DeliveryRepository, DeliverySpec
from ns.repositories.notifications import NotificationRepository
from ns.repositories.preferences import PreferencesRepository

PARKING_QUEUE = "parking.undeliverable"


# ----Настройки и запуск приложения----


def _fast_settings(**overrides: Any) -> Settings:
    """Копия настроек с быстрыми циклами: опрос и reaper не должны тянуть тест."""
    base = get_settings()
    return base.model_copy(
        update={
            "worker_poll_interval_seconds": 0.25,
            "reaper_interval_seconds": 0.5,
            **overrides,
        }
    )


@asynccontextmanager
async def _running_consumer_app(
    settings: Settings,
    gateway_overrides: dict[DeliveryChannel, Gateway] | None = None,
) -> AsyncIterator[FastStream]:
    """Полный жизненный цикл в порядке run(): lifespan -> start -> stop.

    async with app не подходит: он не входит в lifespan (только run() умеет),
    а run() ставит обработчики сигналов и управляется через app.exit().
    """
    app = create_consumer_app(settings=settings, gateway_overrides=gateway_overrides)
    async with app.lifespan_context():
        await app.start()
        try:
            yield app
        finally:
            await app.stop()


async def _publish_ingest(infra: Infra, notification_id: str) -> None:
    """Публикация во ingest внешним подключением — так делает API-процесс."""
    async with RabbitBroker(url=infra.rabbit_url) as broker:
        await broker.publish(
            notification_id,
            exchange=INGEST_EXCHANGE,
            routing_key=INGEST_ROUTING_KEY,
        )


# ----БД: фикстуры-помощники----


@asynccontextmanager
async def _db(infra: Infra) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(infra.pg_dsn)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    finally:
        await engine.dispose()


async def _seed_device(
    sf: async_sessionmaker[AsyncSession],
    *,
    user_id: int,
    platform: DevicePlatform,
    token: str,
    push_enabled: bool = True,
) -> Device:
    async with sf() as session:
        device = Device(
            user_id=user_id,
            platform=platform,
            push_token=token,
            push_enabled=push_enabled,
        )
        session.add(device)
        await session.commit()
        await session.refresh(device)
        return device


async def _seed_notification(
    sf: async_sessionmaker[AsyncSession],
    *,
    user_id: int,
    event_type: str,
    ttl_seconds: int = 60,
) -> Notification:
    async with sf() as session:
        notification = await NotificationRepository(session).create(
            user_id=user_id,
            event_type=event_type,
            payload={"order_id": "42"},
            ttl_seconds=ttl_seconds,
        )
        await session.commit()
        return notification


async def _get_notification(
    sf: async_sessionmaker[AsyncSession], notification_id: str
) -> Notification | None:
    async with sf() as session:
        return await session.get(Notification, notification_id)


async def _get_deliveries(
    sf: async_sessionmaker[AsyncSession], notification_id: str
) -> list[NotificationDelivery]:
    async with sf() as session:
        result = await session.execute(
            select(NotificationDelivery)
            .where(NotificationDelivery.notification_id == notification_id)
            .order_by(NotificationDelivery.id)
        )
        return list(result.scalars().all())


def _non_skipped(deliveries: list[NotificationDelivery]) -> list[NotificationDelivery]:
    """Доставки, которые должны были реально уйти в шлюз."""
    return [delivery for delivery in deliveries if delivery.status is not DeliveryStatus.SKIPPED]


def _skipped(deliveries: list[NotificationDelivery]) -> list[NotificationDelivery]:
    return [delivery for delivery in deliveries if delivery.status is DeliveryStatus.SKIPPED]


async def _seed_preference(
    sf: async_sessionmaker[AsyncSession],
    *,
    user_id: int,
    channel: DeliveryChannel,
    enabled: bool,
) -> None:
    async with sf() as session:
        await PreferencesRepository(session).upsert(user_id, channel, enabled=enabled)
        await session.commit()


async def _get_device(sf: async_sessionmaker[AsyncSession], device_id: int) -> Device | None:
    async with sf() as session:
        return await session.get(Device, device_id)


async def _wait_until(
    check: Callable[[], Awaitable[bool]],
    *,
    timeout: float = 15.0,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await check():
            return True
        await asyncio.sleep(0.25)
    return False


async def _try_get(rabbit_url: str, queue_name: str, *, requeue: bool) -> str | None:
    """Одно сообщение basic.get'ом. requeue=True возвращает его nack'ом."""
    connection = await aio_pika.connect_robust(rabbit_url)
    try:
        channel = await connection.channel()
        # passive=True: очередь уже объявлена топологией, аргументы не повторяем.
        queue = await channel.declare_queue(queue_name, passive=True)
        try:
            message = await queue.get(no_ack=False)
        except aio_pika.exceptions.QueueEmpty:
            return None
        body = message.body.decode()
        if requeue:
            await message.nack(requeue=True)
        else:
            await message.ack()
        return body
    finally:
        await connection.close()


# ----Шлюз с постоянной ошибкой (заглушки умеют только retryable)----


class _InvalidTokenGateway:
    """Постоянная ошибка из-за токена: устройство должно быть деактивировано."""

    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict,
    ) -> GatewayResult:
        return GatewayResult(
            ok=False,
            error="invalid token",
            retryable=False,
            device_invalid=True,
        )


class _BrokenConfigGateway:
    """Постоянная ошибка не из-за токена: устройство должно остаться активным."""

    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict,
    ) -> GatewayResult:
        return GatewayResult(
            ok=False,
            error="invalid payload",
            retryable=False,
            device_invalid=False,
        )


class _FakeFcmGateway:
    """Детерминированная замена FCM для e2e: без сети и случайностей.
    fail=True — каждая попытка временная ошибка (тест исчерпания ретраев)."""

    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict,
    ) -> GatewayResult:
        if self._fail:
            return GatewayResult(ok=False, error="transient failure (fake fcm)", retryable=True)
        return GatewayResult(ok=True, provider_message_id="fcm-fake-message-id")


class _CapturingGateway:
    """Запоминает payload'ы, чтобы проверить, что уходит в пуш и в SMS."""

    def __init__(self) -> None:
        self.payloads: list[dict] = []

    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict,
    ) -> GatewayResult:
        self.payloads.append(dict(payload))
        return GatewayResult(ok=True, provider_message_id="captured-message-id")


# ----Тесты----


async def test_full_pipeline_happy_path(infra: Infra) -> None:
    async with _db(infra) as sf:
        device = await _seed_device(
            sf, user_id=2001, platform=DevicePlatform.ANDROID, token="android-token-2001"
        )
        notification = await _seed_notification(sf, user_id=2001, event_type="order_paid")

        async def pipeline_finished() -> bool:
            found = await _get_notification(sf, notification.id)
            if found is None or found.status is not NotificationStatus.FANOUT_DONE:
                return False
            deliveries = await _get_deliveries(sf, notification.id)
            delivered = _non_skipped(deliveries)
            return len(delivered) == 2 and all(
                d.status is DeliveryStatus.PROVIDER_ACCEPTED for d in delivered
            )

        async with _running_consumer_app(
            # Короткая задержка: SMS-fallback должен успеть уйти в рамках теста.
            _fast_settings(sms_fallback_delay_seconds=1),
            {DeliveryChannel.PUSH_ANDROID: _FakeFcmGateway()},
        ):
            # Двойная публикация (self-heal): доставки не должны задвоиться.
            await _publish_ingest(infra, notification.id)
            await _publish_ingest(infra, notification.id)

            assert await _wait_until(pipeline_finished)

            deliveries = await _get_deliveries(sf, notification.id)
            by_channel = {d.channel: d for d in deliveries}

            android = by_channel[DeliveryChannel.PUSH_ANDROID]
            assert android.device_id == device.id
            assert android.attempts == 1
            assert android.provider_message_id is not None
            assert android.provider_message_id.startswith("fcm-")

            sms = by_channel[DeliveryChannel.SMS]
            assert sms.device_id is None
            assert sms.attempts == 1
            assert sms.provider_message_id is not None
            assert sms.provider_message_id.startswith("sms-")

            skipped = _skipped(deliveries)
            assert len(skipped) == 1
            assert skipped[0].channel is DeliveryChannel.PUSH_IOS
            assert skipped[0].device_id is None
            assert skipped[0].last_error == "no_device"
            assert skipped[0].attempts == 0
            assert skipped[0].ack_token is None


async def test_push_payload_contains_ack_token(infra: Infra) -> None:
    """ack_token кладётся в payload только push-каналов.

    По нему клиент/NSE вызывает /device_ack. В SMS-канал он попадать не должен:
    подтверждения у SMS нет, а лишний секрет в тексте сообщения не нужен.
    """
    async with _db(infra) as sf:
        await _seed_device(
            sf, user_id=2005, platform=DevicePlatform.ANDROID, token="android-token-2005"
        )
        notification = await _seed_notification(sf, user_id=2005, event_type="order_paid")

        push_gateway = _CapturingGateway()
        sms_gateway = _CapturingGateway()

        async def pipeline_finished() -> bool:
            deliveries = _non_skipped(await _get_deliveries(sf, notification.id))
            return len(deliveries) == 2 and all(
                d.status is DeliveryStatus.PROVIDER_ACCEPTED for d in deliveries
            )

        async with _running_consumer_app(
            # SMS-fallback должен отправиться, чтобы проверить его payload.
            _fast_settings(sms_fallback_delay_seconds=1),
            {
                DeliveryChannel.PUSH_ANDROID: push_gateway,
                DeliveryChannel.SMS: sms_gateway,
            },
        ):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(pipeline_finished)

    assert len(push_gateway.payloads) == 1
    ack_token = push_gateway.payloads[0].get("ack_token")
    assert isinstance(ack_token, str)
    assert len(ack_token) == 64

    assert len(sms_gateway.payloads) == 1
    assert "ack_token" not in sms_gateway.payloads[0]


async def test_ingest_unknown_event_parks(infra: Infra) -> None:
    async with _db(infra) as sf:
        notification = await _seed_notification(sf, user_id=2002, event_type="ghost.event")

        async def parked() -> bool:
            body = await _try_get(infra.rabbit_url, PARKING_QUEUE, requeue=False)
            return body == notification.id

        async with _running_consumer_app(_fast_settings()):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(parked)

            found = await _get_notification(sf, notification.id)
            assert found is not None
            assert found.status is NotificationStatus.PENDING
            assert await _get_deliveries(sf, notification.id) == []


async def test_retry_exhaustion_marks_failed(infra: Infra) -> None:
    async with _db(infra) as sf:
        await _seed_device(
            sf, user_id=2003, platform=DevicePlatform.ANDROID, token="android-token-2003"
        )
        notification = await _seed_notification(sf, user_id=2003, event_type="order_paid")
        settings = _fast_settings(
            gateway_sms_error_rate=1.0,
            retry_delays_seconds=[1, 1, 1],
            # Fallback сразу: тест проверяет исчерпание попыток у обоих каналов.
            sms_fallback_delay_seconds=0,
        )

        async def exhausted() -> bool:
            deliveries = _non_skipped(await _get_deliveries(sf, notification.id))
            return len(deliveries) == 2 and all(
                d.status is DeliveryStatus.FAILED and d.attempts == 3 for d in deliveries
            )

        async with _running_consumer_app(
            settings,
            {DeliveryChannel.PUSH_ANDROID: _FakeFcmGateway(fail=True)},
        ):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(exhausted)

            for delivery in _non_skipped(await _get_deliveries(sf, notification.id)):
                assert delivery.last_error is not None
                if delivery.channel is DeliveryChannel.PUSH_ANDROID:
                    assert "transient failure (fake fcm)" in delivery.last_error
                else:
                    assert "transient failure (stub)" in delivery.last_error

            # Воркер не трогает родителя: закрытие — работа reaper'а.
            found = await _get_notification(sf, notification.id)
            assert found is not None
            assert found.status is NotificationStatus.FANOUT_DONE


async def test_nonretryable_failure_deactivates_device(infra: Infra) -> None:
    async with _db(infra) as sf:
        device = await _seed_device(
            sf, user_id=2004, platform=DevicePlatform.ANDROID, token="bad-token"
        )
        notification = await _seed_notification(sf, user_id=2004, event_type="order_shipped")

        async with sf() as session:
            created = await DeliveryRepository(session).insert_for_fanout(
                notification.id,
                [DeliverySpec(channel=DeliveryChannel.PUSH_ANDROID, device_id=device.id)],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()
            delivery_id = created[0].id

        worker = ChannelWorker(
            DeliveryChannel.PUSH_ANDROID,
            _InvalidTokenGateway(),
            _fast_settings(),
        )
        async with sf() as session:
            processed = await worker.process_due(session)
        assert processed == 1

        async with sf() as session:
            delivery = await session.get(NotificationDelivery, delivery_id)
            assert delivery is not None
            assert delivery.status is DeliveryStatus.FAILED
            assert delivery.attempts == 1
            assert delivery.last_error == "invalid token"

        refreshed = await _get_device(sf, device.id)
        assert refreshed is not None
        assert refreshed.is_active is False


async def test_permanent_failure_without_device_invalid_keeps_device_active(
    infra: Infra,
) -> None:
    async with _db(infra) as sf:
        device = await _seed_device(
            sf, user_id=2006, platform=DevicePlatform.ANDROID, token="cfg-broken-token"
        )
        notification = await _seed_notification(sf, user_id=2006, event_type="order_shipped")

        async with sf() as session:
            created = await DeliveryRepository(session).insert_for_fanout(
                notification.id,
                [DeliverySpec(channel=DeliveryChannel.PUSH_ANDROID, device_id=device.id)],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()
            delivery_id = created[0].id

        worker = ChannelWorker(
            DeliveryChannel.PUSH_ANDROID,
            _BrokenConfigGateway(),
            _fast_settings(),
        )
        async with sf() as session:
            processed = await worker.process_due(session)
        assert processed == 1

        async with sf() as session:
            delivery = await session.get(NotificationDelivery, delivery_id)
            assert delivery is not None
            assert delivery.status is DeliveryStatus.FAILED
            assert delivery.attempts == 1
            assert delivery.last_error == "invalid payload"

        # Ошибка конфига/payload не компрометирует устройство.
        refreshed = await _get_device(sf, device.id)
        assert refreshed is not None
        assert refreshed.is_active is True


async def test_reaper_closes_expired_notification(infra: Infra) -> None:
    async with _db(infra) as sf:
        # ttl=1 и публикации нет: строка протухает, пока reaper ещё не смотрел.
        notification = await _seed_notification(
            sf, user_id=2005, event_type="order_paid", ttl_seconds=1
        )

        async def closed() -> bool:
            found = await _get_notification(sf, notification.id)
            return found is not None and found.status is NotificationStatus.FAILED

        async with _running_consumer_app(_fast_settings()):
            assert await _wait_until(closed)


async def test_fallback_skipped_when_push_acked(infra: Infra) -> None:
    """Send-time guard: push уже подтверждён, fallback не должен уйти в шлюз."""
    async with _db(infra) as sf:
        device = await _seed_device(
            sf, user_id=2006, platform=DevicePlatform.ANDROID, token="android-token-2006"
        )
        notification = await _seed_notification(sf, user_id=2006, event_type="order_paid")

        async with sf() as session:
            created = await DeliveryRepository(session).insert_for_fanout(
                notification.id,
                [
                    DeliverySpec(channel=DeliveryChannel.PUSH_ANDROID, device_id=device.id),
                    DeliverySpec(
                        channel=DeliveryChannel.SMS,
                        device_id=None,
                        is_fallback=True,
                        delay_seconds=0,
                    ),
                ],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()
            by_channel = {delivery.channel: delivery for delivery in created}
            push = by_channel[DeliveryChannel.PUSH_ANDROID]
            sms_id = by_channel[DeliveryChannel.SMS].id

            repo = DeliveryRepository(session)
            await repo.mark_delivered(push.id)
            await session.commit()
            assert push.ack_token is not None
            assert await repo.ack_by_token(push.ack_token) is not None
            await session.commit()

        sms_gateway = _CapturingGateway()
        worker = ChannelWorker(DeliveryChannel.SMS, sms_gateway, _fast_settings())
        async with sf() as session:
            processed = await worker.process_due(session)
        assert processed == 1

        async with sf() as session:
            sms = await session.get(NotificationDelivery, sms_id)
            assert sms is not None
            assert sms.status is DeliveryStatus.SKIPPED
            assert sms.last_error == "fallback_cancelled_client_acked"
        assert sms_gateway.payloads == []


async def test_fallback_becomes_primary_without_push(infra: Infra) -> None:
    """Нет push-таргета — SMS создаётся сразу как обычный канал, без задержки."""
    async with _db(infra) as sf:
        notification = await _seed_notification(sf, user_id=2007, event_type="order_paid")

        async def sms_sent() -> bool:
            sms = [
                delivery
                for delivery in await _get_deliveries(sf, notification.id)
                if delivery.channel is DeliveryChannel.SMS
            ]
            return len(sms) == 1 and sms[0].status is DeliveryStatus.PROVIDER_ACCEPTED

        async with _running_consumer_app(_fast_settings(sms_fallback_delay_seconds=30)):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(sms_sent)

        deliveries = await _get_deliveries(sf, notification.id)
        sms = [delivery for delivery in deliveries if delivery.channel is DeliveryChannel.SMS]
        assert len(sms) == 1
        assert sms[0].is_fallback is False
        assert sms[0].attempts == 1

        skipped = _skipped(deliveries)
        assert len(skipped) == 2
        assert {delivery.channel for delivery in skipped} == {
            DeliveryChannel.PUSH_ANDROID,
            DeliveryChannel.PUSH_IOS,
        }
        assert all(delivery.device_id is None for delivery in skipped)
        assert all(delivery.last_error == "no_device" for delivery in skipped)


async def test_push_disabled_sends_sms_immediately(infra: Infra) -> None:
    """push_enabled=false: push-доставки нет, SMS уходит сразу как обычный канал."""
    async with _db(infra) as sf:
        device = await _seed_device(
            sf,
            user_id=2008,
            platform=DevicePlatform.ANDROID,
            token="android-token-2008",
            push_enabled=False,
        )
        notification = await _seed_notification(sf, user_id=2008, event_type="order_paid")

        push_gateway = _CapturingGateway()

        async def sms_sent() -> bool:
            sms = [
                delivery
                for delivery in await _get_deliveries(sf, notification.id)
                if delivery.channel is DeliveryChannel.SMS
            ]
            return len(sms) == 1 and sms[0].status is DeliveryStatus.PROVIDER_ACCEPTED

        # Задержка 30 с: если fallback останется отложенным, тест не дождётся.
        async with _running_consumer_app(
            _fast_settings(sms_fallback_delay_seconds=30),
            {DeliveryChannel.PUSH_ANDROID: push_gateway},
        ):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(sms_sent)

        deliveries = await _get_deliveries(sf, notification.id)
        sms = [delivery for delivery in deliveries if delivery.channel is DeliveryChannel.SMS]
        assert len(sms) == 1
        assert sms[0].is_fallback is False
        assert sms[0].attempts == 1
        assert push_gateway.payloads == []

        skipped = _skipped(deliveries)
        assert len(skipped) == 2
        skipped_by_channel = {delivery.channel: delivery for delivery in skipped}
        assert skipped_by_channel[DeliveryChannel.PUSH_ANDROID].device_id == device.id
        assert skipped_by_channel[DeliveryChannel.PUSH_ANDROID].last_error == "push_disabled"
        assert skipped_by_channel[DeliveryChannel.PUSH_IOS].device_id is None
        assert skipped_by_channel[DeliveryChannel.PUSH_IOS].last_error == "no_device"


async def test_mixed_push_enabled_devices_keep_fallback(infra: Infra) -> None:
    """Одно устройство выключено: push идёт на включённое, SMS остаётся fallback."""
    async with _db(infra) as sf:
        disabled = await _seed_device(
            sf,
            user_id=2009,
            platform=DevicePlatform.ANDROID,
            token="android-token-2009-disabled",
            push_enabled=False,
        )
        enabled = await _seed_device(
            sf,
            user_id=2009,
            platform=DevicePlatform.ANDROID,
            token="android-token-2009-enabled",
        )
        notification = await _seed_notification(sf, user_id=2009, event_type="order_paid")

        async def pipeline_finished() -> bool:
            delivered = _non_skipped(await _get_deliveries(sf, notification.id))
            return len(delivered) == 2 and all(
                d.status is DeliveryStatus.PROVIDER_ACCEPTED for d in delivered
            )

        async with _running_consumer_app(
            _fast_settings(sms_fallback_delay_seconds=1),
            {DeliveryChannel.PUSH_ANDROID: _FakeFcmGateway()},
        ):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(pipeline_finished)

        deliveries = await _get_deliveries(sf, notification.id)
        delivered = _non_skipped(deliveries)
        pushes = [d for d in delivered if d.channel is DeliveryChannel.PUSH_ANDROID]
        smses = [d for d in delivered if d.channel is DeliveryChannel.SMS]

        assert len(pushes) == 1
        assert pushes[0].device_id == enabled.id
        assert pushes[0].device_id != disabled.id
        assert len(smses) == 1
        assert smses[0].is_fallback is True

        skipped = _skipped(deliveries)
        skipped_android = [
            delivery for delivery in skipped if delivery.channel is DeliveryChannel.PUSH_ANDROID
        ]
        skipped_ios = [
            delivery for delivery in skipped if delivery.channel is DeliveryChannel.PUSH_IOS
        ]
        assert len(skipped_android) == 1
        assert skipped_android[0].device_id == disabled.id
        assert skipped_android[0].last_error == "push_disabled"
        assert len(skipped_ios) == 1
        assert skipped_ios[0].device_id is None
        assert skipped_ios[0].last_error == "no_device"


async def test_worker_skips_push_when_disabled(infra: Infra) -> None:
    """Send-time guard: push выключили после fanout — шлюз не вызывается."""
    async with _db(infra) as sf:
        device = await _seed_device(
            sf,
            user_id=2010,
            platform=DevicePlatform.ANDROID,
            token="android-token-2010",
            push_enabled=False,
        )
        notification = await _seed_notification(sf, user_id=2010, event_type="order_shipped")

        async with sf() as session:
            created = await DeliveryRepository(session).insert_for_fanout(
                notification.id,
                [DeliverySpec(channel=DeliveryChannel.PUSH_ANDROID, device_id=device.id)],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()
            delivery_id = created[0].id

        gateway = _CapturingGateway()
        worker = ChannelWorker(DeliveryChannel.PUSH_ANDROID, gateway, _fast_settings())
        async with sf() as session:
            processed = await worker.process_due(session)
        assert processed == 1

        async with sf() as session:
            delivery = await session.get(NotificationDelivery, delivery_id)
            assert delivery is not None
            assert delivery.status is DeliveryStatus.SKIPPED
            assert delivery.last_error == "push_disabled"
            assert delivery.attempts == 0
        assert gateway.payloads == []


async def test_push_only_event_persists_skipped_per_device_and_reaper_failed(
    infra: Infra,
) -> None:
    """Push-only без успеха: skipped на устройство, уведомление закрывается в failed."""
    async with _db(infra) as sf:
        first = await _seed_device(
            sf,
            user_id=2011,
            platform=DevicePlatform.ANDROID,
            token="android-token-2011-a",
            push_enabled=False,
        )
        second = await _seed_device(
            sf,
            user_id=2011,
            platform=DevicePlatform.ANDROID,
            token="android-token-2011-b",
            push_enabled=False,
        )
        notification = await _seed_notification(
            sf, user_id=2011, event_type="order_shipped", ttl_seconds=3
        )

        async def closed() -> bool:
            found = await _get_notification(sf, notification.id)
            if found is None or found.status is not NotificationStatus.FAILED:
                return False
            deliveries = await _get_deliveries(sf, notification.id)
            return len(deliveries) == 3 and all(
                delivery.status is DeliveryStatus.SKIPPED for delivery in deliveries
            )

        async with _running_consumer_app(_fast_settings()):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(closed)

        deliveries = await _get_deliveries(sf, notification.id)
        android = [d for d in deliveries if d.channel is DeliveryChannel.PUSH_ANDROID]
        ios = [d for d in deliveries if d.channel is DeliveryChannel.PUSH_IOS]

        assert {delivery.device_id for delivery in android} == {first.id, second.id}
        assert all(delivery.last_error == "push_disabled" for delivery in android)
        assert len(ios) == 1
        assert ios[0].device_id is None
        assert ios[0].last_error == "no_device"
        assert all(
            delivery.attempts == 0 and delivery.ack_token is None and delivery.is_fallback is False
            for delivery in deliveries
        )


async def test_no_device_persists_channel_level_skipped(infra: Infra) -> None:
    """Нет устройств: по одной channel-level skipped-строке на push-канал."""
    async with _db(infra) as sf:
        notification = await _seed_notification(sf, user_id=2012, event_type="order_shipped")

        async def fanout_done() -> bool:
            found = await _get_notification(sf, notification.id)
            if found is None or found.status is not NotificationStatus.FANOUT_DONE:
                return False
            return len(await _get_deliveries(sf, notification.id)) == 2

        async with _running_consumer_app(_fast_settings()):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(fanout_done)

        deliveries = await _get_deliveries(sf, notification.id)
        assert {delivery.channel for delivery in deliveries} == {
            DeliveryChannel.PUSH_ANDROID,
            DeliveryChannel.PUSH_IOS,
        }
        assert all(delivery.status is DeliveryStatus.SKIPPED for delivery in deliveries)
        assert all(delivery.device_id is None for delivery in deliveries)
        assert all(delivery.last_error == "no_device" for delivery in deliveries)


async def test_disabled_by_prefs_persists_per_device_skipped(infra: Infra) -> None:
    """Канал выключен в prefs: skipped на каждое активное устройство канала."""
    async with _db(infra) as sf:
        first = await _seed_device(
            sf, user_id=2013, platform=DevicePlatform.ANDROID, token="android-token-2013-a"
        )
        second = await _seed_device(
            sf, user_id=2013, platform=DevicePlatform.ANDROID, token="android-token-2013-b"
        )
        await _seed_preference(
            sf,
            user_id=2013,
            channel=DeliveryChannel.PUSH_ANDROID,
            enabled=False,
        )
        notification = await _seed_notification(sf, user_id=2013, event_type="order_shipped")

        async def fanout_done() -> bool:
            found = await _get_notification(sf, notification.id)
            if found is None or found.status is not NotificationStatus.FANOUT_DONE:
                return False
            return len(await _get_deliveries(sf, notification.id)) == 3

        async with _running_consumer_app(_fast_settings()):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(fanout_done)

        deliveries = await _get_deliveries(sf, notification.id)
        android = [d for d in deliveries if d.channel is DeliveryChannel.PUSH_ANDROID]
        ios = [d for d in deliveries if d.channel is DeliveryChannel.PUSH_IOS]
        assert {delivery.device_id for delivery in android} == {first.id, second.id}
        assert all(delivery.last_error == "disabled_by_prefs" for delivery in android)
        assert len(ios) == 1
        assert ios[0].device_id is None
        assert ios[0].last_error == "no_device"


async def test_disabled_by_prefs_without_devices_persists_channel_level_skipped(
    infra: Infra,
) -> None:
    """Канал выключен в prefs, устройств нет: одна skipped-строка с device_id=NULL."""
    async with _db(infra) as sf:
        await _seed_preference(
            sf,
            user_id=2014,
            channel=DeliveryChannel.PUSH_ANDROID,
            enabled=False,
        )
        notification = await _seed_notification(sf, user_id=2014, event_type="order_shipped")

        async def fanout_done() -> bool:
            found = await _get_notification(sf, notification.id)
            if found is None or found.status is not NotificationStatus.FANOUT_DONE:
                return False
            return len(await _get_deliveries(sf, notification.id)) == 2

        async with _running_consumer_app(_fast_settings()):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(fanout_done)

        deliveries = await _get_deliveries(sf, notification.id)
        by_channel = {delivery.channel: delivery for delivery in deliveries}
        android = by_channel[DeliveryChannel.PUSH_ANDROID]
        ios = by_channel[DeliveryChannel.PUSH_IOS]
        assert android.device_id is None
        assert android.last_error == "disabled_by_prefs"
        assert ios.device_id is None
        assert ios.last_error == "no_device"


async def test_disabled_fallback_persists_skipped(infra: Infra) -> None:
    """Fallback выключен в prefs: push уходит, SMS сохраняется как skipped."""
    async with _db(infra) as sf:
        await _seed_device(
            sf, user_id=2015, platform=DevicePlatform.ANDROID, token="android-token-2015"
        )
        await _seed_preference(
            sf,
            user_id=2015,
            channel=DeliveryChannel.SMS,
            enabled=False,
        )
        notification = await _seed_notification(sf, user_id=2015, event_type="order_ready")

        push_gateway = _CapturingGateway()
        sms_gateway = _CapturingGateway()

        async def pipeline_finished() -> bool:
            deliveries = await _get_deliveries(sf, notification.id)
            pushes = [d for d in deliveries if d.channel is DeliveryChannel.PUSH_ANDROID]
            smses = [d for d in deliveries if d.channel is DeliveryChannel.SMS]
            return (
                len(pushes) == 1
                and pushes[0].status is DeliveryStatus.PROVIDER_ACCEPTED
                and len(smses) == 1
                and smses[0].status is DeliveryStatus.SKIPPED
            )

        async with _running_consumer_app(
            _fast_settings(),
            {
                DeliveryChannel.PUSH_ANDROID: push_gateway,
                DeliveryChannel.SMS: sms_gateway,
            },
        ):
            await _publish_ingest(infra, notification.id)
            assert await _wait_until(pipeline_finished)

        deliveries = await _get_deliveries(sf, notification.id)
        sms = [d for d in deliveries if d.channel is DeliveryChannel.SMS]
        assert len(sms) == 1
        assert sms[0].device_id is None
        assert sms[0].last_error == "disabled_by_prefs"
        assert sms[0].attempts == 0
        assert sms[0].ack_token is None
        assert sms[0].is_fallback is False
        assert len(push_gateway.payloads) == 1
        assert sms_gateway.payloads == []


async def test_skipped_rows_are_idempotent(infra: Infra) -> None:
    """Повторная вставка skipped-строки не создаёт дубль."""
    async with _db(infra) as sf:
        device = await _seed_device(
            sf, user_id=2016, platform=DevicePlatform.ANDROID, token="android-token-2016"
        )
        notification = await _seed_notification(sf, user_id=2016, event_type="order_shipped")
        spec = DeliverySpec(
            channel=DeliveryChannel.PUSH_ANDROID,
            device_id=device.id,
            skipped_reason="push_disabled",
        )

        async with sf() as session:
            repo = DeliveryRepository(session)
            first = await repo.insert_for_fanout(
                notification.id,
                [spec],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()
            assert len(first) == 1

        async with sf() as session:
            repo = DeliveryRepository(session)
            second = await repo.insert_for_fanout(
                notification.id,
                [spec],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()
            assert second == []

        deliveries = await _get_deliveries(sf, notification.id)
        assert len(deliveries) == 1
        assert deliveries[0].status is DeliveryStatus.SKIPPED
        assert deliveries[0].last_error == "push_disabled"


async def test_skipped_rows_not_claimed_by_worker(infra: Infra) -> None:
    """Skipped-строка терминальна: воркер её не забирает и шлюз не вызывает."""
    async with _db(infra) as sf:
        device = await _seed_device(
            sf, user_id=2017, platform=DevicePlatform.ANDROID, token="android-token-2017"
        )
        notification = await _seed_notification(sf, user_id=2017, event_type="order_shipped")

        async with sf() as session:
            created = await DeliveryRepository(session).insert_for_fanout(
                notification.id,
                [
                    DeliverySpec(
                        channel=DeliveryChannel.PUSH_ANDROID,
                        device_id=device.id,
                        skipped_reason="push_disabled",
                    )
                ],
                ack_token_ttl_seconds=172800,
            )
            await session.commit()
            delivery_id = created[0].id

        gateway = _CapturingGateway()
        worker = ChannelWorker(DeliveryChannel.PUSH_ANDROID, gateway, _fast_settings())
        async with sf() as session:
            processed = await worker.process_due(session)
        assert processed == 0

        async with sf() as session:
            delivery = await session.get(NotificationDelivery, delivery_id)
            assert delivery is not None
            assert delivery.status is DeliveryStatus.SKIPPED
            assert delivery.last_error == "push_disabled"
            assert delivery.attempts == 0
        assert gateway.payloads == []


async def test_ingest_republisher_heals_lost_publish(infra: Infra) -> None:
    """Потерянный publish после commit: poller переопубликовывает pending.

    Имитация падения процесса между commit уведомления и публикацией в
    ns.ingest: сообщение не отправляем, а created_at старим за порог
    fanout_republish_delay_seconds. Лечить должен именно фоновый poller.
    """
    async with _db(infra) as sf:
        await _seed_device(
            sf, user_id=2018, platform=DevicePlatform.ANDROID, token="android-token-2018"
        )
        notification = await _seed_notification(
            sf, user_id=2018, event_type="order_shipped", ttl_seconds=3600
        )

        async with sf() as session:
            await session.execute(
                update(Notification)
                .where(Notification.id == notification.id)
                .values(created_at=func.now() - timedelta(seconds=60))
            )
            await session.commit()

        async def republished_and_fanned_out() -> bool:
            found = await _get_notification(sf, notification.id)
            if found is None or found.status is not NotificationStatus.FANOUT_DONE:
                return False
            deliveries = _non_skipped(await _get_deliveries(sf, notification.id))
            return len(deliveries) == 1

        async with _running_consumer_app(
            _fast_settings(fanout_republish_interval_seconds=0.25),
            {DeliveryChannel.PUSH_ANDROID: _FakeFcmGateway()},
        ):
            # Никакого _publish_ingest: уведомление лечит фоновый poller.
            assert await _wait_until(republished_and_fanned_out)

        deliveries = _non_skipped(await _get_deliveries(sf, notification.id))
        assert len(deliveries) == 1
        assert deliveries[0].channel is DeliveryChannel.PUSH_ANDROID
        assert deliveries[0].status is DeliveryStatus.PROVIDER_ACCEPTED
