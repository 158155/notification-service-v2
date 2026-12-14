"""Общие фикстуры e2e-тестов: контейнеры, окружение, схема, топология.

Сессия одна на весь прогон (plan.md п.35): три контейнера, alembic upgrade
head (не create_all), объявление топологии брокера. Тестовые файлы получают
Infra с DSN и строят свои приложения поверх него.
"""

from __future__ import annotations

import asyncio
import base64
import os
import time
import urllib.request
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import dataclass

import pytest
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from faststream.rabbit import RabbitBroker
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer
from testcontainers.core.container import DockerContainer

from ns.config import get_settings
from ns.rabbit.queues import declare_topology

TEST_SECRET = "e2e-internal-secret"
RABBIT_USER = "ns"
RABBIT_PASSWORD = "ns"
MANAGEMENT_TIMEOUT = 60.0


@dataclass(frozen=True, slots=True)
class Infra:
    pg_dsn: str
    redis_url: str
    rabbit_url: str
    mgmt_base: str
    dead_rabbit_url: str


def _management_get(mgmt_base: str, path: str) -> bytes:
    auth = base64.b64encode(f"{RABBIT_USER}:{RABBIT_PASSWORD}".encode()).decode()
    request = urllib.request.Request(
        f"{mgmt_base}{path}",
        headers={"Authorization": f"Basic {auth}"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read()


def _wait_management_up(mgmt_base: str) -> None:
    deadline = time.monotonic() + MANAGEMENT_TIMEOUT
    while time.monotonic() < deadline:
        with suppress(OSError):
            _management_get(mgmt_base, "/api/overview")
            return
        time.sleep(1.0)
    pytest.fail("RabbitMQ management API did not come up")


def _declare_topology(rabbit_url: str) -> None:
    """Топология объявляется до приложений: API-процесс публикует в
    ns.ingest, не объявляя ничего; парковка должна существовать до первого
    reject любого консьюмера.
    """

    async def run() -> None:
        broker = RabbitBroker(url=rabbit_url, fail_fast=True)
        await broker.start()
        try:
            await declare_topology(broker)
        finally:
            with suppress(Exception):
                await broker.stop()

    asyncio.run(run())


@pytest.fixture(scope="session")
def infra() -> Iterator[Infra]:
    with (
        PostgresContainer("postgres:16") as pg,
        RedisContainer("redis:8-alpine") as rd,
        DockerContainer("rabbitmq:3.13-management-alpine")
        .with_env("RABBITMQ_DEFAULT_USER", RABBIT_USER)
        .with_env("RABBITMQ_DEFAULT_PASS", RABBIT_PASSWORD)
        .with_exposed_ports(5672, 15672) as rmq,
    ):
        pg_dsn = (
            f"postgresql+asyncpg://test:test"
            f"@{pg.get_container_host_ip()}:{pg.get_exposed_port(5432)}/test"
        )
        redis_url = f"redis://{rd.get_container_host_ip()}:{rd.get_exposed_port(6379)}/"
        rabbit_host = rmq.get_container_host_ip()
        rabbit_url = (
            f"amqp://{RABBIT_USER}:{RABBIT_PASSWORD}@{rabbit_host}:{rmq.get_exposed_port(5672)}/"
        )
        mgmt_base = f"http://{rabbit_host}:{rmq.get_exposed_port(15672)}"
        # Закрытый порт на живом хосте: connect refused мгновенно, без таймаутов.
        dead_rabbit_url = f"amqp://{RABBIT_USER}:{RABBIT_PASSWORD}@{rabbit_host}:59999/"

        # pydantic-settings: переменные окружения сильнее .env; кэш сбрасываем,
        # иначе приложения получат настройки из .env, а не от контейнеров.
        # SMS-заглушка без случайных ошибок: e2e должен быть детерминированным.
        # APNs — уже HTTP-шлюз: в e2e iOS-устройства не отправляются.
        os.environ["POSTGRES_DSN"] = pg_dsn
        os.environ["REDIS_URL"] = redis_url
        os.environ["RABBITMQ_URL"] = rabbit_url
        os.environ["INTERNAL_API_SECRET"] = TEST_SECRET
        os.environ["GATEWAY_SMS_ERROR_RATE"] = "0"
        get_settings.cache_clear()

        alembic_command.upgrade(AlembicConfig("alembic.ini"), "head")
        _wait_management_up(mgmt_base)
        _declare_topology(rabbit_url)

        yield Infra(
            pg_dsn=pg_dsn,
            redis_url=redis_url,
            rabbit_url=rabbit_url,
            mgmt_base=mgmt_base,
            dead_rabbit_url=dead_rabbit_url,
        )
