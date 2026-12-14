from __future__ import annotations

import asyncio
import math
import random
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Protocol, runtime_checkable

from ulid import ULID


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After: delta-seconds или HTTP-date (RFC 9110).

    None — заголовка нет, он нечитаем, отрицательный/нечисловой,
    либо дата уже прошла.
    """
    if not value:
        return None

    try:
        seconds = float(value)
    except ValueError:
        pass
    else:
        if math.isfinite(seconds) and seconds >= 0:
            return seconds
        return None

    try:
        retry_at = parsedate_to_datetime(value)
    except (ValueError, TypeError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=UTC)

    seconds = (retry_at - datetime.now(UTC)).total_seconds()
    return seconds if seconds >= 0 else None


@dataclass(frozen=True, slots=True)
class GatewayResult:
    """
    Итог одной попытки отправки.

    ok=False + retryable=True -> временная ошибка (шлюз недоступен, таймаут):
    воркер откладывает следующую попытку через next_attempt_at, счётчик
    попыток и решение "исчерпаны — failed" живёт в БД.

    ok=False + retryable=False — постоянная ошибка:
    воркер закрывает доставку mark_failed без планирования повтора.
    device_invalid=True означает, что постоянная ошибка вызвана невалидным
    токеном/устройством (APNs BadDeviceToken/Unregistered); только в этом
    случае воркер деактивирует устройство. device_invalid=False — ошибка
    конфига/авторизации/payload, устройство не трогаем.

    retry_after_seconds — подсказка шлюза (Retry-After), имеет смысл только
    при ok=False + retryable=True. retry_after_overrides_config=True означает,
    что подсказка может сократить задержку ниже конфига (429); False — конфиг
    остаётся нижней границей (503 и прочие).
    """

    ok: bool
    provider_message_id: str | None = None
    error: str | None = None
    retryable: bool = False
    # True — токен/устройство невалиден по ответу шлюза, можно деактивировать.
    # False — постоянная ошибка из-за конфига/payload/авторизации.
    device_invalid: bool = False
    # Подсказка от шлюза,  сколько ждать повтора. Только для временных ошибок
    retry_after_seconds: float | None = None
    # True - подсказка может сократить задержку ниже конфига (429).
    # False - конфиг остаётся нижней границей (503 и прочие).
    retry_after_overrides_config: bool = False


@runtime_checkable
class Gateway(Protocol):
    """Единый контракт для FCM, APNs, SMS"""

    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict[str, Any],
    ) -> GatewayResult:
        """recipient — push_token для push-каналов; для sms None (телефонов
        в схеме нет, заглушка игнорирует). payload — payload уведомления."""
        ...


class StubGateway:
    """
    Общая механика заглушек: latency + error_rate из Settings.

    Не для прода: реальная реализация канала заменит этот класс целиком,
    контракт (Gateway.send -> GatewayResult) останется прежним. Все ошибки
    заглушки retryable: постоянные ошибки (токены) заглушка не моделирует.
    """

    def __init__(self, *, name: str, error_rate: float, latency_seconds: float) -> None:
        self._name = name
        self._error_rate = error_rate
        self._latency = latency_seconds

    async def send(
        self,
        *,
        recipient: str | None,
        payload: dict[str, Any],
    ) -> GatewayResult:
        await asyncio.sleep(self._latency)

        if random.random() < self._error_rate:
            return GatewayResult(
                ok=False,
                error=f"{self._name} transient failure (stub)",
                retryable=True,
            )

        return GatewayResult(
            ok=True,
            provider_message_id=f"{self._name}-{ULID()}",
        )
