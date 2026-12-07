from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ns.db.models import Device, DevicePlatform


class DeviceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, device_id: int) -> Device | None:
        """
        push_token по id из delivery. Активность не фильтруем: воркер
        решает по факту (device is None / not is_active -> failed без
        ретрая), а не репозиторий
        """
        return await self._session.get(Device, device_id)

    async def get_active_by_user(
        self,
        user_id: int,
        platform: DevicePlatform | None = None,
    ) -> Sequence[Device]:
        """Активные устройства пользователя, опционально по платформе.

        Резолвер каналов вызывает с платформой (push_android -> android,
        push_ios -> ios); без платформы -> весь список. Порядок по id:
        детерминированный вывод в логах и тестах.
        """
        stmt = select(Device).where(Device.user_id == user_id).where(Device.is_active.is_(True))

        if platform is not None:
            stmt = stmt.where(Device.platform == platform)

        stmt = stmt.order_by(Device.id)
        return (await self._session.execute(stmt)).scalars().all()

    async def upsert(
        self,
        *,
        user_id: int,
        platform: DevicePlatform,
        push_token: str,
        app_version: str | None,
        push_enabled: bool | None = None,
    ) -> Device:
        """Регистрирует токен устройства; токен - уникальный ключ.

        ON CONFLICT по push_token: если на телефоне сменился пользователь,
        строка перезаписывается (user_id, platform, app_version) и
        is_active=true. Это гарантирует, что push не уйдёт прежнему владельцу.
        last_seen_at обновляется при каждом запуске приложения.

        push_enabled:
        - None при создании -> true;
        - None при обновлении -> сохранённое значение не меняется;
        - true/false -> значение перезаписывается.

        Коммит делает вызывающий: репозиторий не владеет границей транзакции.
        """
        stmt = (
            pg_insert(Device)
            .values(
                user_id=user_id,
                platform=platform,
                push_token=push_token,
                app_version=app_version,
                is_active=True,
                last_seen_at=func.now(),
                push_enabled=True if push_enabled is None else push_enabled,
            )
            .on_conflict_do_update(
                index_elements=[Device.push_token],
                set_={
                    "user_id": user_id,
                    "platform": platform,
                    "app_version": app_version,
                    "is_active": True,
                    "last_seen_at": func.now(),
                    **({"push_enabled": push_enabled} if push_enabled is not None else {}),
                },
            )
            .returning(Device)
        )
        return (await self._session.execute(stmt)).scalar_one()

    async def deactivate(self, device_id: int) -> bool:
        """Деактивирует устройство (пуш-токен невалиден по ответу шлюза).

        Core-update, а не ORM: у Device нет updated_at, onupdate-триггер
        не нужен. Возвращает True, только если строка реально переключена:
        повторная деактивация - no-op (False), а не ошибка.

        Существование строки не проверяем: гонка «устройство удалили
        параллельно» - штатный случай, деактивация несуществующего id
        безопасна.
        """
        stmt = (
            update(Device)
            .where(Device.id == device_id)
            .where(Device.is_active.is_(True))
            .values(is_active=False)
            .returning(Device.id)
        )
        deactivated = (await self._session.execute(stmt)).scalars().all()
        return len(deactivated) > 0
