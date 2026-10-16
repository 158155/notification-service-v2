from redis.asyncio import Redis

from ns.config import Settings, get_settings


def create_redis(settings: Settings | None = None) -> Redis:
    """Создаём клиента явно, а не при импорте мдууля."""
    s = settings or get_settings()
    return Redis.from_url(
        s.redis_url,
        max_connections=s.redis_max_connections,
        socket_connect_timeout=s.redis_connect_timeout_seconds,
        socket_timeout=s.redis_socket_timeout_seconds,
        health_check_interval=s.redis_health_check_interval_seconds,
    )


async def close_redis(client: Redis) -> None:
    """Закрытие на shutdown"""
    await client.aclose()


async def ping_redis(client: Redis) -> bool:
    try:
        return bool(await client.ping())
    except Exception:
        return False
