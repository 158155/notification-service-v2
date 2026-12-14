from __future__ import annotations

import secrets
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from ns.config import Settings
from ns.db.models import DeliveryChannel, NotificationDelivery
from ns.gateways.base import Gateway, GatewayResult
from ns.logging import get_logger
from ns.repositories.delivery import DeliveryRepository
from ns.repositories.device import DeviceRepository
from ns.repositories.notifications import NotificationRepository

logger = get_logger(__name__)

# Размер батча для claim_due. Константа, а не конфиг.
WORKER_BATCH_SIZE = 100

_GATEWAY_ERROR = "gateway_error"
_PUSH_CHANNELS = frozenset({DeliveryChannel.PUSH_ANDROID, DeliveryChannel.PUSH_IOS})


class ChannelWorker:
    def __init__(
        self,
        channel: DeliveryChannel,
        gateway: Gateway,
        settings: Settings,
    ) -> None:
        self._channel = channel
        self._gateway = gateway
        self._settings = settings

    @property
    def channel(self) -> DeliveryChannel:
        return self._channel

    async def process_due(self, session: AsyncSession) -> int:
        """
        Один проход: claim -> commit -> отправка -> запись результата.
        Возвращает число обработанных.

        claim_due атомарно переводит pending-строки в sending и коммитится
        короткой транзакцией, чтобы лок не держался на время вызова шлюзов.
        Каждая доставка коммитится отдельно, чтобы сбой не откатывал уже
        записанные результаты; зависшие в sending строки разбирает reaper.
        """
        claimed = await DeliveryRepository(session).claim_due(
            WORKER_BATCH_SIZE,
            channel=self._channel,
        )
        if not claimed:
            return 0

        # Короткая транзакция: claim уже перевёл строки в sending.
        # Коммитим сразу, чтобы не держать лок на время вызова шлюзов.
        await session.commit()

        for delivery in claimed:
            try:
                await self._process_one(session, delivery)
                await session.commit()
            except Exception:
                await session.rollback()
                logger.exception(
                    "process_one_failed",
                    channel=self._channel.value,
                    delivery_id=delivery.id,
                )
        return len(claimed)

    async def _process_one(
        self,
        session: AsyncSession,
        delivery: NotificationDelivery,
    ) -> None:
        notification = await NotificationRepository(session).get_by_id(
            delivery.notification_id,
        )
        if notification is None:
            # Уведомления нет (удален вручную). Доставлять нечего и некому.
            await DeliveryRepository(session).mark_failed(
                delivery.id,
                last_error="notification not found",
            )
            return

        repo = DeliveryRepository(session)

        # Не отправляем после ttl: reaper мог ещё не успеть закрыть уведомление
        if notification.expires_at <= datetime.now(UTC):
            await repo.mark_failed(delivery.id, last_error="notification_expired")
            return
        # fallback отправляем, только если push не подтверждён клиентом
        if delivery.is_fallback and await repo.has_client_acked(delivery.notification_id):
            await repo.mark_skipped(
                delivery.id,
                reason="fallback_cancelled_client_acked",
            )
            logger.info(
                "fallback_cancelled_client_acked",
                delivery_id=delivery.id,
                notification_id=delivery.notification_id,
                channel=self._channel.value,
            )
            return

        # Push выключили уже после fanout: шлюз не дергаем,
        # доставку закрываем без засчитывания попытки
        if delivery.device_id is not None:
            device = await DeviceRepository(session).get_by_id(delivery.device_id)
            if device is not None and not device.push_enabled:
                await repo.mark_skipped(
                    delivery.id,
                    reason="push_disabled",
                )
                logger.info(
                    "delivery_skipped",
                    delivery_id=delivery.id,
                    notification_id=delivery.notification_id,
                    channel=self._channel.value,
                    reason="push_disabled",
                )
                return

        recipient, device_error = await self._recipient(session, delivery)
        if device_error is not None:
            # Постоянная ошибка. Ретраить не нужно. Устройства нет
            await DeliveryRepository(session).mark_failed(
                delivery.id,
                last_error=device_error,
            )
            return
        payload = notification.payload
        if self._channel in _PUSH_CHANNELS:
            ack_token = await self._ensure_ack_token(session, delivery)
            payload = {**notification.payload, "ack_token": ack_token}

        result = await self._send(recipient, payload)
        await self._apply_result(session, delivery, result)

    async def _recipient(
        self,
        session: AsyncSession,
        delivery: NotificationDelivery,
    ) -> tuple[str | None, str | None]:
        """
        (push_token, None) для push; (None, None) для sms; (None, причина)
        если устройство недоступно - канал push, а токен взять неоткуда.
        """
        if delivery.device_id is None:
            # Канал без устройства(sms): телефона в схеме нет, шлюз игнорирует.
            return None, None

        device = await DeviceRepository(session).get_by_id(delivery.device_id)
        if device is None:
            return None, "device not found"
        if not device.is_active:
            return None, "device inactive"

        return device.push_token, None

    async def _ensure_ack_token(
        self,
        session: AsyncSession,
        delivery: NotificationDelivery,
    ) -> str:
        """Возвращает действующий ack_token доставки, при необходимости
        генерируя новый.

        Штатно токен создаётся в fanout. Перегенерация нужна для
        операторского повтора (requeue_failed обнуляет токен) и для
        доставок, провисевших дольше TTL. Коммитим до отправки: клиент
        должен уметь подтвердить токен сразу после получения пуша, даже
        если воркер упадёт между send и записью результата.
        """
        now = datetime.now(UTC)
        expires_at = delivery.ack_token_expires_at
        token = delivery.ack_token
        if token is not None and expires_at is not None and expires_at > now:
            return token

        token = secrets.token_hex(32)
        delivery.ack_token = token
        delivery.ack_token_expires_at = now + timedelta(
            seconds=self._settings.ack_token_ttl_seconds
        )
        await session.commit()
        return token

    async def _send(
        self,
        recipient: str | None,
        payload: dict,
    ) -> GatewayResult:
        try:
            return await self._gateway.send(recipient=recipient, payload=payload)
        except Exception as exc:
            # Шлюз обязан возвращать GatewayResult, но внешний код может упасть
            # сам (сеть, библиотека). Трактуем как временную ошибку: попытка
            # будет посчитана, повтор спланирован.
            logger.warning(
                "gateway_raised",
                channel=self._channel.value,
                error=f"{type(exc).__name__}: {exc}",
            )
            return GatewayResult(
                ok=False,
                error=f"{type(exc).__name__}: {exc}",
                retryable=True,
            )

    async def _apply_result(
        self,
        session: AsyncSession,
        delivery: NotificationDelivery,
        result: GatewayResult,
    ) -> None:
        repo = DeliveryRepository(session)
        error = result.error or _GATEWAY_ERROR
        delay: int | None = None

        if result.ok:
            outcome = "delivered"
            await repo.mark_delivered(
                delivery.id,
                provider_message_id=result.provider_message_id,
            )
        elif not result.retryable:
            # Постоянная ошибка: терминальный failed без повтора. Устройство
            # гасим только если шлюз сказал, что невалиден сам токен
            # (device_invalid); ошибка конфига/payload/авторизации устройство
            # не компрометирует.
            outcome = "failed_permanent"
            await repo.mark_failed(
                delivery.id,
                last_error=error,
            )
            if delivery.device_id is not None and result.device_invalid:
                deactivated = await DeviceRepository(session).deactivate(
                    delivery.device_id,
                )
                if deactivated:
                    logger.info(
                        "device_deactivated",
                        device_id=delivery.device_id,
                        delivery_id=delivery.id,
                    )

        elif delivery.attempts + 1 >= self._settings.max_retry_attempts:
            # Эта попытка была последней: терминальный failed.
            outcome = "failed_exhausted"
            await repo.mark_failed(
                delivery.id,
                last_error=error,
            )
        else:
            # delays[0] применяется после первой неудачи (попытка 0), поэтому
            # индекс - число уже сделанных попыток.
            outcome = "rescheduled"
            delay = self._settings.retry_delay_for(
                delivery.attempts,
                retry_after_seconds=result.retry_after_seconds,
                allow_shortening=result.retry_after_overrides_config,
            )

            await repo.mark_attempt_failed(
                delivery.id,
                last_error=error,
                delay_seconds=delay,
            )

        logger.info(
            "delivery_attempted",
            delivery_id=delivery.id,
            channel=self._channel.value,
            outcome=outcome,
            attempts=delivery.attempts,
            retry_after_seconds=result.retry_after_seconds,
            retry_after_overrides_config=result.retry_after_overrides_config,
            device_invalid=result.device_invalid,
            retry_delay_seconds=delay,
        )
