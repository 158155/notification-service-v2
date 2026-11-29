from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI

from ns.api import device, device_ack, health, notifications
from ns.config import get_settings
from ns.db.engine import create_engine, create_session_factory
from ns.logging import get_logger, setup_logging
from ns.rabbit.broker import create_broker
from ns.rabbit.queues import declare_topology
from ns.redis.client import create_redis
from ns.services.idempotency import IdempotencyService
from ns.services.notification import NotificationService
from ns.services.routing_rules import load_rules

logger = get_logger(__name__)


def create_app() -> FastAPI:
    """
    Фабрика приложения: тестам нужен свой экземпляр со своими настройками.

    Все клиенты создаются в lifespan явно (engine, redis, broker), а не на
    импорте модуля: только так тесты и второй процесс подсовывают свои DSN.
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        setup_logging()
        # Проверяем правила, битые правила-не запускаем приложение
        load_rules()

        settings = get_settings()

        engine = create_engine(settings)
        app.state.engine = engine
        app.state.session_factory = create_session_factory(engine)
        app.state.redis = create_redis(settings)

        # fail-fast=False: API поднимется и без RabbitMQ,
        # /ready покажет неготовность, а попытка отпавки вернет 503

        broker = create_broker(settings, fail_fast=False)
        try:
            await broker.start()
        except Exception:
            logger.warning("broker start failed", reason="rabbitmq unavailable")
        else:
            # Топология идемпотентна: consumer объявляет её при своём старте,
            # но API может стартовать первым (DR / свежий брокер) и публиковать
            # в несуществующий exchange. Объявляем сами, чтобы закрыть гонку.
            try:
                await declare_topology(broker)
            except Exception:
                logger.warning("declare topology failed", reason="rabbitmq unavailable")

        app.state.broker = broker

        app.state.idempotency = IdempotencyService(app.state.redis)
        app.state.notification_service = NotificationService(app.state.idempotency, broker)

        yield

        # Shutdown в обраьном порядке
        with suppress(Exception):
            await broker.stop()
        with suppress(Exception):
            await app.state.redis.aclose()
        await engine.dispose()

    app = FastAPI(title="notification-service", lifespan=lifespan)

    app.include_router(health.router)
    app.include_router(notifications.router)
    app.include_router(device.router)
    app.include_router(device_ack.router)

    return app


app = create_app()
