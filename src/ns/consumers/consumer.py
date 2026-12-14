from __future__ import annotations

import asyncio
import json
import os
import socket
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from faststream import FastStream
from faststream.rabbit import RabbitBroker, RabbitMessage
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ns.config import Settings
from ns.consumers.base import ChannelWorker
from ns.consumers.fanout import FanoutService
from ns.consumers.republisher import NotificationRepublisher
from ns.db.engine import create_engine, create_session_factory
from ns.db.models import DeliveryChannel, DeliveryStatus, NotificationDelivery
from ns.gateways.apns import ApnsGateway
from ns.gateways.base import Gateway
from ns.gateways.fcm import FcmGateway
from ns.gateways.sms import SmsGateway
from ns.logging import get_logger, setup_logging
from ns.rabbit.broker import create_broker
from ns.rabbit.queues import (
    DELIVERY_EXCHANGE,
    FANOUT_QUEUE,
    INGEST_EXCHANGE,
    PARKING_QUEUE,
    WORK_QUEUES_BY_CHANNEL,
    declare_topology,
)
from ns.redis.client import close_redis, create_redis
from ns.repositories.delivery import DeliveryRepository
from ns.services.expiry import ExpiryService
from ns.services.routing_rules import UnknownEventTypeError, load_rules

logger = get_logger(__name__)

REAPER_BATCH_SIZE = 500


def create_consumer_app(
    *,
    settings: Settings,
    gateway_overrides: dict[DeliveryChannel, Gateway] | None = None,
) -> FastStream:
    """Фабрика консьмерного приложения. Тесты подсовывают свои контейнеры
    и шлюзы (gateway_overrides)
    """

    setup_logging()
    # Битые правила - не поднимаем приложение
    load_rules()

    engine = create_engine(settings)
    session_factory = create_session_factory(engine)
    broker = create_broker(settings, fail_fast=True)
    # Настройки инжектим, чтобы тесты могли переопределять fallback-задержку.
    fanout = FanoutService(broker=broker, settings=settings)
    redis = create_redis(settings)
    republisher = NotificationRepublisher(broker=broker, redis=redis, settings=settings)

    def _default_gateway(channel: DeliveryChannel) -> Gateway:
        if channel is DeliveryChannel.PUSH_ANDROID:
            return FcmGateway(settings)
        if channel is DeliveryChannel.PUSH_IOS:
            return ApnsGateway(settings)
        return SmsGateway(settings)

    overrirdes = gateway_overrides or {}
    gateways = {
        channel: overrirdes.get(channel) or _default_gateway(channel) for channel in DeliveryChannel
    }
    workers = {
        channel: ChannelWorker(channel, gateways[channel], settings) for channel in DeliveryChannel
    }

    @asynccontextmanager
    async def lifespan() -> AsyncIterator[None]:
        # Lifespan входит ДО старта брокера: здесь нельзя трогать RabbitMQ.
        # Poller'ы и reaper ходят только в БД - им брокер не нужен.
        poll_interval = settings.worker_poll_interval_seconds
        reaper_interval = settings.reaper_interval_seconds
        tasks = [
            asyncio.create_task(_poller(worker, session_factory, poll_interval))
            for worker in workers.values()
        ]
        tasks.append(asyncio.create_task(_reaper(session_factory, reaper_interval)))
        tasks.append(asyncio.create_task(_heartbeat(redis, settings)))
        tasks.append(asyncio.create_task(_metrics(session_factory, broker, redis, settings)))
        tasks.append(
            asyncio.create_task(
                _fanout_republisher(
                    republisher,
                    session_factory,
                    settings.fanout_republish_interval_seconds,
                )
            )
        )
        yield
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for gateway in gateways.values():
            if isinstance(gateway, (FcmGateway, ApnsGateway)):
                await gateway.aclose()
        # Тот же цикл, где создавались соединения пула: dispose без шума
        # про «Event loop is closed».
        await close_redis(redis)
        await engine.dispose()

    app = FastStream(broker, lifespan=lifespan)

    @app.after_startup
    async def _declare_rabbit_topology() -> None:
        # Брокер уже подключён. Parking-очередь и привязки без подписчиков
        # объявляем явно: reject до объявления топологии уронил бы сообщение
        # в никуда (окно миллисекунды, для v1 принято).
        await declare_topology(broker)

    @broker.subscriber(FANOUT_QUEUE, INGEST_EXCHANGE)
    async def on_ingest(notification_id: str, message: RabbitMessage) -> None:
        try:
            async with session_factory() as session:
                await fanout.process(session, notification_id)
        except UnknownEventTypeError as exc:
            # Рассинхрон правил: события нет в routing_rules.yaml. Постоянная
            # ошибка, ретраи не помогут - в парковку через DLX.
            logger.error(
                "fanout_unknown_event",
                notification_id=notification_id,
                error=str(exc),
            )
            await message.reject()
        except Exception as exc:
            # Транзиентная ошибка (БД, сеть): redelivery. У fanout нет poller'а,
            # потерянное сообщение застряло бы в pending навсегда. Цикл ограничен
            # x-delivery-limit, дальше - парковка.
            logger.exception(
                "fanout_failed",
                notification_id=notification_id,
                error=str(exc),
            )
            await message.nack(requeue=True)
        else:
            await message.ack()

    def _register_kick(queue_key: str, worker: ChannelWorker) -> None:
        @broker.subscriber(
            WORK_QUEUES_BY_CHANNEL[queue_key],
            DELIVERY_EXCHANGE,
        )
        async def on_kick(delivery_ref: str, message: RabbitMessage) -> None:
            # Kick, а не задание: содержимое не читаем, работу разбирает
            # claim_due. Упавший kick не теряет работу - poller подхватит,
            # поэтому исключение не реqueue'им, а просто ack'аем.
            try:
                async with session_factory() as session:
                    await worker.process_due(session)
            except Exception:
                logger.exception("worker_kick_failed", channel=worker.channel.value)
            finally:
                await message.ack()

    for channel, worker in workers.items():
        _register_kick(channel.value, worker)

    return app


async def _heartbeat(redis: Redis, settings: Settings) -> None:
    host = socket.gethostname()
    pid = os.getpid()
    instance_id = f"{host}:{pid}"
    key = f"ns:consumer:heartbeat: {instance_id}"
    interval = settings.consumer_heartbeat_interval_seconds
    ttl = settings.consumer_heartbeat_ttl_seconds
    payload_base = {"pid": pid, "host": host, "version": settings.app_version}
    while True:
        try:
            payload = {"ts": time.time(), **payload_base}
            await redis.set(key, json.dumps(payload), ex=ttl)
        except Exception:
            logger.exception("consumer_heartbeat_failed")
        await asyncio.sleep(interval)


async def _metrics(
    session_factory: async_sessionmaker[AsyncSession],
    broker: RabbitBroker,
    redis: Redis,
    settings: Settings,
) -> None:
    interval = settings.consumer_metrics_interval_seconds
    ttl = max(3 * interval, settings.consumer_heartbeat_ttl_seconds)
    instance_id = f"{socket.gethostname()}:{os.getpid()}"
    metrics_key = f"ns:consumer:metrics:{instance_id}"
    while True:
        try:
            async with session_factory() as session:
                result = await session.execute(
                    select(func.min(NotificationDelivery.created_at)).where(
                        NotificationDelivery.status == DeliveryStatus.PENDING
                    )
                )
                oldest = result.scalars().one_or_none()
            lag = (datetime.now(UTC) - oldest).total_seconds() if oldest is not None else 0.0
            depths: dict[str, int] = {}
            for name, q in (
                ("fanout.ingest", FANOUT_QUEUE),
                ("parking_undeliverable", PARKING_QUEUE),
            ):
                try:
                    declared = await broker.declare_queue(q)
                    depths[name] = declared.declaration_result.message_count or 0
                except Exception:
                    depths[name] = -1

            payload = {
                "ts": time.time(),
                "lag_seconds": round(lag, 2),
                "depths": depths,
            }
            logger.info("consumer_metrics", **payload)
            await redis.set(metrics_key, json.dumps(payload), ex=ttl)
        except Exception:
            logger.exception("consumer_metrics_failed")
        await asyncio.sleep(interval)


async def _poller(
    worker: ChannelWorker,
    session_factory: async_sessionmaker[AsyncSession],
    interval: float,
) -> None:
    """Цикл опроса claim_due: отложенные ретраи и kick'и, потерянные брокером."""
    while True:
        try:
            async with session_factory() as session:
                processed = await worker.process_due(session)
        except Exception:
            logger.exception("worker_poll_failed", channel=worker.channel.value)
            processed = 0
        if processed == 0:
            await asyncio.sleep(interval)
        # processed >0 - нормальная работа, разгребаем бэклог без паузы


async def _fanout_republisher(
    republisher: NotificationRepublisher,
    session_factory: async_sessionmaker[AsyncSession],
    interval: float,
) -> None:
    """Цикл лечения потерянных ingest-публикаций.
    sleep-first: брокер стартует после входа в lifespan, поэтому первый
    publish раньше этого, упал бы с IncorrectState
    """
    while True:
        await asyncio.sleep(interval)
        try:
            async with session_factory() as session:
                republished = await republisher.run_once(session)
        except Exception:
            logger.exception("fanout_republisher_failed")
            continue
        if republished:
            logger.info("fanout_republish_batch", count=republished)


async def _reaper(
    session_factory: async_sessionmaker[AsyncSession],
    interval: float,
) -> None:
    """Цикл закрытия просроченных уведомлений (ExpiryService)"""
    while True:
        try:
            async with session_factory() as session:
                closed = await ExpiryService().run_once(session, limit=REAPER_BATCH_SIZE)
                requeued = await DeliveryRepository(session).requeue_stuck_sending(
                    older_than_seconds=60.0,
                )
                if requeued:
                    await session.commit()
                    logger.info("stuck_sending_requeued", count=requeued)
                else:
                    await session.commit()
        except Exception:
            logger.exception("expiry_reaper_failed")
            closed = 0
        if closed == 0:
            await asyncio.sleep(interval)
