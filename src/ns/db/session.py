from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncSession

from ns.db.engine import SessionFactory


async def get_session() -> AsyncIterator[AsyncSession]:
    # commit/rollback делает вызывающий код
    async with SessionFactory() as session:
        yield session
