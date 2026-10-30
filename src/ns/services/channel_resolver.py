from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Final

from ns.db.models import DeliveryChannel, DevicePlatform
from ns.repositories.device import DeviceRepository
from ns.repositories.preferences import PreferencesRepository
from ns.services.routing_rules import channels_for


class SkippedReason(StrEnum):
    """Почему канал из правила не попал в таргет"""

    DISABLED_BY_PREFS = "disabled_by_prefs"
    NO_DEVICE = "no_device"


@dataclass(frozen=True, slots=True)
class ResolvedTarget:
    """Реальная доставка: канал + устройство (у sms устройства нет)"""

    channel: DeliveryChannel
    device_id: int | None


@dataclass(frozen=True, slots=True)
class SkippedChannel:
    """Канал из правила, который не доставлен. Пока только для логов"""

    channel: DeliveryChannel
    reason: SkippedReason


@dataclass(frozen=True, slots=True)
class ResolveResult:
    targets: tuple[ResolvedTarget, ...]
    skipped: tuple[SkippedChannel, ...]


# Каналы, привязанные к платформе устройства. Каналы вне словаря считаются
# каналами без устройств (sms): одна доставка на пользователя.
PLATFORM_BY_CHANNEL: Final[dict[DeliveryChannel, DevicePlatform]] = {
    DeliveryChannel.PUSH_ANDROID: DevicePlatform.ANDROID,
    DeliveryChannel.PUSH_IOS: DevicePlatform.IOS,
}


class ChannelResolver:
    def __init__(
        self,
        preferences: PreferencesRepository,
        devices: DeviceRepository,
    ) -> None:
        self._preferences = preferences
        self._devices = devices

    async def resolve(self, *, user_id: int, event_type: str) -> ResolveResult:
        """
        rules ∩ prefs ∩ devices.

        - канал отключён пользователем -> skipped (disabled_by_prefs)
        - push-канал без активных устройств платформы -> skipped (no_devices)
        - канал без устройств (sms) -> один таргет без device_id

        UnknownEventTypeError пробрасывается наверх: API уже валидирует
        event_type (422), а consumer при рассинхроне правил спаркует сообщение.
        """

        channels = channels_for(event_type)

        prefs = await self._preferences.get_by_user(user_id)
        disabled = {p.channel for p in prefs if not p.enabled}

        targets: list[ResolvedTarget] = []
        skipped: list[SkippedChannel] = []

        for channel in channels:
            if channel in disabled:
                skipped.append(
                    SkippedChannel(channel=channel, reason=SkippedReason.DISABLED_BY_PREFS)
                )
                continue

            platform = PLATFORM_BY_CHANNEL.get(channel)
            if platform is None:
                targets.append(ResolvedTarget(channel=channel, device_id=None))
                continue

            devices = await self._devices.get_active_by_user(user_id, platform)
            if not devices:
                skipped.append(SkippedChannel(channel=channel, reason=SkippedReason.NO_DEVICE))
                continue

            targets.extend(ResolvedTarget(channel=channel, device_id=d.id) for d in devices)

        return ResolveResult(targets=tuple(targets), skipped=tuple(skipped))
