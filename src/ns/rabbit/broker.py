from faststream.rabbit import RabbitBroker

from ns.config import Settings, get_settings


def create_broker(settings: Settings | None = None, *, fail_fast: bool = True) -> RabbitBroker:
    """Создаём брокер явно, а не при импорте модуля.
    fail_fast различается намеренно:
      True — для процесса консьюмеров. Не подключились к RabbitMQ, значит
              подниматься незачем: работать всё равно нечем, и пусть падает сразу.
      False — для процесса API. Он должен стартовать даже при недоступном
              RabbitMQ и отдавать 503 на попытку отправки, а не не подниматься
              вовсе. Проверка доступности — в /ready через ping_broker().
    """

    s = settings or get_settings()
    return RabbitBroker(
        url=s.rabbitmq_url,
        fail_fast=fail_fast,
        reconnect_interval=s.rabbitmq_reconnect_interval_seconds,
        graceful_timeout=s.rabbitmq_graceful_timeout_seconds,
        app_id="notification-service",
    )


async def ping_broker(broker: RabbitBroker, timeout: float = 2.0) -> bool:
    """Для /ready. По назначению повторяет ping_redis в redis/client.py.

    timeout обязателен и обязан быть коротким. В FastStream 0.7.7 реализация
    такая: move_on_after(timeout), а внутри sleep_time = (timeout or 10) / 10 —
    то есть None задаёт только интервал опроса, но снимает ограничение ожидания
    совсем. Для пробы готовности это значит «виснуть до таймаута оркестратора».
    """
    try:
        return await broker.ping(timeout)
    except Exception:
        return False
