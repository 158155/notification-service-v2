from faststream.rabbit import (
    ExchangeType,
    QueueType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)

# ----Routing keys ----
# Единственный источник истины. Используется в трёх местах: bind, publish
# и x-dead-letter-routing-key. Расхождение между ними не ловится типами,
# оно молча теряет сообщения.
INGEST_ROUTING_KEY = "ingest"
PARKING_ROUTING_KEY = "undeliverable"

# Для рабочих очередей routing key равен имени канала — это контракт доставки.
# Менять надо в одном месте, здесь.

# ----Delivery limit ----
# Считает переотдачи на уровне брокера, то есть при requeue=True. Наш
# DB-driven retry через него не проходит: reject(requeue=False) уходит
# в парковку сразу, а отложенный повтор — новая публикация со сброшенным
# счётчиком. Реальные попытки доставки считает attempts в базе.
#
# Это защита от зацикливания при падении воркера на одном сообщении: без
# лимита брокер переотдаёт его бесконечно, парковка не наступает никогда.
#
# Значение задано явно, а не оставлено дефолту: на RabbitMQ 3.13 дефолта
# нет вообще, в 4.0 появился 20. Без явного значения апгрейд поменяет
# поведение молча.
DELIVERY_LIMIT = 5


# ----Exchange ----
INGEST_EXCHANGE = RabbitExchange(
    name="ns.ingest",
    type=ExchangeType.DIRECT,
    durable=True,
)

DELIVERY_EXCHANGE = RabbitExchange(
    name="ns.delivery",
    type=ExchangeType.DIRECT,
    durable=True,
)

PARKING_EXCHANGE = RabbitExchange(
    name="ns.parking",
    type=ExchangeType.FANOUT,
    durable=True,
)


# ----Очереди ----
def _work_queue(channel: str) -> RabbitQueue:
    """Рабочая очередь канала с парковкой неразобраемого.

    Quorum требует durable=True и запрещает exclusive/auto_delete — значения
    не произвольные.

    routing_key здесь не для красоты: FastStream читает его через queue.routing()
    и в auto-bind подписчика, и при выводе routing key в publish(). Убрать —
    значит молча переключить маршрутизацию на имя очереди (push_ios.work).
    """
    return RabbitQueue(
        name=f"{channel}.work",
        queue_type=QueueType.QUORUM,
        durable=True,
        routing_key=channel,
        arguments={
            "x-dead-letter-exchange": PARKING_EXCHANGE.name,
            "x-dead-letter-routing-key": PARKING_ROUTING_KEY,
            "x-delivery-limit": DELIVERY_LIMIT,
        },
    )


PUSH_ANDROID_QUEUE = _work_queue("push_android")
PUSH_IOS_QUEUE = _work_queue("push_ios")
SMS_QUEUE = _work_queue("sms")

FANOUT_QUEUE = RabbitQueue(
    name="fanout.ingest",
    queue_type=QueueType.QUORUM,
    durable=True,
    routing_key=INGEST_ROUTING_KEY,
    arguments={
        "x-dead-letter-exchange": PARKING_EXCHANGE.name,
        # Fanout-DLX игнорирует routing key, но если ns.parking когда-нибудь
        # станет Direct/Topic — здесь должен быть PARKING_ROUTING_KEY, иначе
        # паркованное из ingest уйдёт в никуда.
        "x-dead-letter-routing-key": PARKING_ROUTING_KEY,
        "x-delivery-limit": DELIVERY_LIMIT,
    },
)

PARKING_QUEUE = RabbitQueue(
    name="parking.undeliverable",
    queue_type=QueueType.QUORUM,
    durable=True,
)

WORK_QUEUES_BY_CHANNEL: dict[str, RabbitQueue] = {
    "push_android": PUSH_ANDROID_QUEUE,
    "push_ios": PUSH_IOS_QUEUE,
    "sms": SMS_QUEUE,
}

ALL_EXCHANGES = (INGEST_EXCHANGE, DELIVERY_EXCHANGE, PARKING_EXCHANGE)

# (очередь, exchange, routing key). Routing key читается из словаря каналов,
# а не из queue.routing_key: привязка владеет маршрутом, не очередь.
BINDINGS: tuple[tuple[RabbitQueue, RabbitExchange, str], ...] = (
    (FANOUT_QUEUE, INGEST_EXCHANGE, INGEST_ROUTING_KEY),
    (PARKING_QUEUE, PARKING_EXCHANGE, PARKING_ROUTING_KEY),
) + tuple((queue, DELIVERY_EXCHANGE, channel) for channel, queue in WORK_QUEUES_BY_CHANNEL.items())


async def declare_topology(broker: RabbitBroker) -> None:
    """Объявляет exchange, очереди и привязки. Вызывать при старте процесса.

    broker.publish() очередь НЕ создаёт: сообщение уходит в exchange, а если
    очереди нет — теряется молча, без исключения. Поэтому объявляем всё явно,
    включая парковочную очередь, у которой нет подписчика.
    """
    declared_exchanges = {ex.name: await broker.declare_exchange(ex) for ex in ALL_EXCHANGES}
    for queue, exchange, routing_key in BINDINGS:
        declared = await broker.declare_queue(queue)
        await declared.bind(declared_exchanges[exchange.name], routing_key=routing_key)
