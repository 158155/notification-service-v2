from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from ns.config import get_settings

_settings = get_settings()


engine: AsyncEngine = create_async_engine(
    _settings.postgres_dsn,
    echo=_settings.app_debug,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,
)

SessionFactory: async_sessionmaker[AsyncSession] = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)
