from __future__ import annotations

from redis.asyncio import Redis
from redis.exceptions import RedisError

from ns.config import get_settings
from ns.logging import get_logger

logger = get_logger(__name__)

_KEY_PREFIX = "ns.idem:"


class IdempotencyService:
    def __init__(self, redis: Redis) -> None:
        self._redis = redis

    def _key(self, key: str) -> str:
        return f"{_KEY_PREFIX}{key}"

    async def _try_acquire(self, key: str) -> bool:
        """
        Пытается забрать ключ идемпотентности. True - этот запрос первый.

        Redis недоступен -> True (fail-open): потеря валидных запросов
        недопустима, а дубли при недоступном Redis всё равно разрулит
        уникальный индекс в БД.

        Ключ держится до конца TTL и не снимается после успешной записи
        в БД: повторный запрос с тем же ключом обязан увидеть «занято»
        и уйти в БД за существующим уведомлением.
        """
        try:
            acquired = await self._redis.set(
                self._key(key),
                "1",
                nx=True,
                ex=get_settings().idempotency_ttl_seconds,
            )
        except RedisError:
            logger.warning("Idempotency_gate_unavailable", key=key)
            return True

        return bool(acquired)

    async def release(self, key: str) -> None:
        """
        Отдаёт ключ, если обработка упала ДО записи в БД: иначе клиент
        не сможет повторить запрос с тем же ключом до конца TTL.

        Вызывается только владельцем ключа (кто выиграл try_acquire).
        Best effort: ошибка Redis не должна маскировать исходную.
        """
        try:
            await self._redis.delete(self._key(key))
        except RedisError:
            logger.warning("idempotency_release_failed", key=key)
