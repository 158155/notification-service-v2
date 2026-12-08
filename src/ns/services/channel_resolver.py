from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Final

from ns.config import Settings
from ns.db.models import DeliveryChannel, DevicePlatform
from ns.repositories.device import DeviceRepository
from ns.repositories.preferences import PreferencesRepository
from ns.services.routing_rules import rule_for


class SkippedReason(StrEnum):
    """Почему канал из правила не попал в таргет"""

    DISABLED_BY_PREFS = "disabled_by_prefs"
    NO_DEVICE = "no_device"
    PUSH_DISABLED = "push_disabled"


@dataclass(frozen=True, slots=True)
class ResolvedTarget:
    """Реальная доставка: канал + устройство (у sms устройства нет)"""

    channel: DeliveryChannel
    device_id: int | None
    is_fallback: bool = False
    delay_seconds: int = 0


@dataclass(frozen=True, slots=True)
class SkippedChannel:
    """Канал из правила, который не доставлен
    Сохраняется в notification_deliveries как terminal skipped. device_id есть
    только у платформенных каналов, где известна конкретная установка.
    """

    channel: DeliveryChannel
    reason: SkippedReason
    device_id: int | None = None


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
        settings: Settings,
    ) -> None:
        self._preferences = preferences
        self._devices = devices
        self._settings = settings

    async def resolve(self, *, user_id: int, event_type: str) -> ResolveResult:
        """
        rules ∩ prefs ∩ devices.

        - канал отключён пользователем -> skipped (disabled_by_prefs);
          для платформенного канала - по строке на активное устройство, без
          устройств - одна channel-level строка
        - push-канал без активных устройств платформы -> skipped (no_devices)
        - push-канал: включенные устройства -> targets, выключенные ->
          skipped (push_disabled) с device_id
        - канал без устройств (sms) -> один таргет без device_id
        - fallback добавляется отложенным, только если есть push-таргет;
          иначе он становится обычным немедленным каналом

        UnknownEventTypeError пробрасывается наверх: API уже валидирует
        event_type (422), а consumer при рассинхроне правил спаркует сообщение.
        """

        rule = rule_for(event_type)

        prefs = await self._preferences.get_by_user(user_id)
        disabled = {p.channel for p in prefs if not p.enabled}

        targets: list[ResolvedTarget] = []
        skipped: list[SkippedChannel] = []

        for channel in rule.channels:
            platform = PLATFORM_BY_CHANNEL.get(channel)

            if channel in disabled:
                skipped.extend(
                    await self._skipped_for_channel(
                        user_id=user_id, channel=channel, reason=SkippedReason.DISABLED_BY_PREFS
                    )
                )
                continue

            if platform is None:
                targets.append(ResolvedTarget(channel=channel, device_id=None))
                continue

            devices = await self._devices.get_active_by_user(user_id, platform)
            if not devices:
                skipped.append(SkippedChannel(channel=channel, reason=SkippedReason.NO_DEVICE))
                continue

            for device in devices:
                if device.push_enabled:
                    targets.append(ResolvedTarget(channel=channel, device_id=device.id))
                else:
                    skipped.append(
                        SkippedChannel(
                            channel=channel,
                            reason=SkippedReason.PUSH_DISABLED,
                            device_id=device.id,
                        )
                    )

        fallback = rule.fallback
        if fallback is not None:
            if fallback.channel in disabled:
                skipped.extend(
                    await self._skipped_for_channel(
                        user_id=user_id,
                        channel=fallback.channel,
                        reason=SkippedReason.DISABLED_BY_PREFS,
                    )
                )
            else:
                has_push_target = any(target.channel in PLATFORM_BY_CHANNEL for target in targets)
                delay = fallback.delay_seconds
                if delay is None:
                    delay = self._settings.sms_fallback_delay_seconds
                targets.append(
                    ResolvedTarget(
                        channel=fallback.channel,
                        device_id=None,
                        is_fallback=has_push_target,
                        delay_seconds=delay if has_push_target else 0,
                    )
                )

        return ResolveResult(targets=tuple(targets), skipped=tuple(skipped))

    async def _skipped_for_channel(
        self,
        *,
        user_id: int,
        channel: DeliveryChannel,
        reason: SkippedReason,
    ) -> list[SkippedChannel]:
        """Skipped-строки канала, per-device для платформенных, иначе channel-level"""
        platform = PLATFORM_BY_CHANNEL.get(channel)
        if platform is None:
            return [SkippedChannel(channel=channel, reason=reason)]

        devices = await self._devices.get_active_by_user(user_id, platform)
        if not devices:
            return [SkippedChannel(channel=channel, reason=reason)]

        return [
            SkippedChannel(channel=channel, reason=reason, device_id=device.id)
            for device in devices
        ]
