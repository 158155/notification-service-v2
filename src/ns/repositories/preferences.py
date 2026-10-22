from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ns.db.models import DeliveryChannel, UserChannelPreference


class PreferencesRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_user(self, user_id: int) -> Sequence[UserChannelPreference]:
        """
        Все настройки каналов пользователя.

        Отсутствие строки = канал включён (дефолт модели enabled=True):
        резолвер трактует пропуски как enabled, а не завозит дефолтные
        строки на каждого пользователя.
        """
        stmt = select(UserChannelPreference).where(UserChannelPreference.user_id == user_id)
        return (await self._session.execute(stmt)).scalars().all()

    async def upsert(
        self,
        user_id: int,
        channel: DeliveryChannel,
        *,
        enabled: bool,
    ) -> None:
        """
        Включает/выключает канал пользователя.

        ON CONFLICT по составному PK (user_id, channel). updated_at ставим
        явно: onupdate=func.now() у колонки — это ORM-уровень, на
        Core-конструктах (insert-on-conflict) он не срабатывает.
        """
        stmt = (
            pg_insert(UserChannelPreference)
            .values(user_id=user_id, channel=channel, enabled=enabled)
            .on_conflict_do_update(
                index_elements=["user_id", "channel"],
                set_={"enabled": enabled, "updated_at": func.now()},
            )
        )
        await self._session.execute(stmt)
