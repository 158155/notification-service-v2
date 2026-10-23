from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from ulid import ULID


@dataclass(frozen=True, slots=True)
class GatewayResult:
    """
    "Итог одной попытки отправки.

    ok=False + retryable=True -> временная ошибка (шлюз недоступен, таймаут):
    воркер откладывает следующую попытку через next_attempt_at, счётчик
    попыток и решение "исчерпаны — failed" живёт в БД.

    ok=False + retryable=False — постоянная ошибка (невалидный токен):
    воркер закрывает доставку mark_failed без планирования повтора.
    """

    ok: bool
    provider_message_id: str | None = None
    error: str | None = None
    retryable: bool = False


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
