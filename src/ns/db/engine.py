from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from ns.config import Settings, get_settings


def create_engine(settings: Settings | None = None) -> AsyncEngine:
    """Создаёт engine явно, а не на импорте модуля.

    Тестам нужен DSN от testcontainers, а он известен только в рантайме,
    после старта контейнера. Поэтому единственный способ получить engine —
    вызвать эту функцию с нужным Settings.
    """
    s = settings or get_settings()
    return create_async_engine(
        s.postgres_dsn,
        echo=s.app_debug,
        pool_size=s.db_pool_size,
        max_overflow=s.db_max_overflow,
        pool_timeout=s.db_pool_timeout_seconds,
        pool_pre_ping=True,
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )
