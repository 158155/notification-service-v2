from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@asynccontextmanager
async def session_scope(
    factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    """Сессия на одну операцию.

    Commit делает вызывающий код: fanout — это создание Notification и вставка
    notification_deliveries в одной транзакции, и решает это сервис, а не scope.
    rollback становится явным, а не побочным эффектом close()
    если внутри scope появится вложенная транзакция/savepoint,
    неявное поведение close() уже не подстрахует.
    """
    async with factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
