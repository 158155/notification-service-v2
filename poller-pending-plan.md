# План: poller для `pending`-уведомлений (закрытие «Нет outbox на ingest»)

Статус: план, не реализовано. Дата плана: 2026-12-08.
Связанная запись: `known_issues.md` → «Нет outbox на ingest: publish после
commit может потеряться».
Связанные документы: `new_routes.md`, `retry-after-plan.md`,
`skipped-deliveries.md`.

## Цель

Закрыть окно между `commit` уведомления и его публикацией в `ns.ingest`
(`src/ns/services/notification.py:102-110`). Сейчас, если процесс упадёт или
брокер откажет между этими шагами, уведомление навсегда остаётся
`status=pending`: у fanout нет poller'а, поэтому сообщение не переотправится,
а reaper по TTL закроет уведомление как `failed` без единой доставки.

Целевое поведение:

- consumer-процесс периодически находит уведомления, застрявшие в `pending`
  дольше порога, и **переопубликовывает** их id в `ns.ingest`;
- переопубликация идемпотентна: повторный fanout не создаёт дублей
  (`insert_for_fanout` с `ON CONFLICT`);
- «свежие» pending-уведомления не трогаются: порог заведомо больше нормальной
  задержки fanout и интервала опроса;
- публикация одного уведомления не может зациклиться: переопубликация одного
  id троттлится через Redis на окно порога;
- при недоступном Redis троттлинг деградирует в «публиковать без дедупа»
  (лечение важнее дедупликации), при недоступном брокере — лог и повтор
  на следующем цикле.

## Что есть сейчас

- `NotificationService.create` коммитит строку, затем `_publish` публикует id.
  При падении между шагами `status` остаётся `pending`.
- `FanoutService.process` при получении сообщения переводит уведомление в
  `fanout_done` и вставляет доставки в одной транзакции. То есть `pending`
  дольше порога — надёжный признак «сообщение, вероятно, потеряно».
- У воркеров доставок есть poller (`_poller` в `consumer.py`), который
  подбирает отложенные ретраи и потерянные kick'и. **У fanout такого poller'а
  нет** — это и есть пробел.
- Есть индексы `ix_notifications_status` и `ix_notifications_created_at`
  (`db/models.py:105,129`) — отдельная миграция не нужна.
- Redis уже подключён в consumer и передаётся в `_heartbeat`/`_metrics`.

## Ключевые решения

1. **Poller notifications, а не полноценный outbox.**
   Это п.2 из `known_issues.md`: дешёвый минимум, использующий существующий
   индекс `created_at`. Transactional outbox (п.3) откладывается до
   прод-критичности; здесь он не нужен.

2. **Схема БД не меняется.**
   Никаких `published_at`/`outbox`. Признак — `status=pending` + возраст
   `created_at`. Новая миграция не требуется.

3. **Порог по возрасту, а не «любой pending».**
   Порог `fanout_republish_delay_seconds` (по умолчанию 15 с) отсекает
   нормальную гонку «commit → publish → fanout». Под нагрузкой возможна
   переопубликация ещё не разобранного сообщения — она безопасна, fanout
   идемпотентен; цена — лишний короткий цикл в consumer'е.

4. **Троттлинг переопубликации через Redis, TTL = порогу.**
   Ключ `ns:fanout:republish:{notification_id}`, `SET NX EX`. Он гарантирует,
   что одно уведомление переопубликуется максимум раз за окно порога, даже
   если poller крутится чаще и/или consumer-инстансов несколько. Без него при
   мёртвом fanout-консьюмере очередь забивалась бы каждые `interval` секунд.

5. **Redis недоступен → публикуем без троттлинга.**
   Лечение потери данных важнее дедупликации; дубли безопасны. Пишем
   `fanout_republish_throttle_unavailable` (warning).

6. **Неудачный publish не снимает троттлинг-ключ.**
   Если брокер лёг, повтор случится после истечения TTL, а не в следующем
   цикле — не молотим брокер. Ошибка логируется (`fanout_republish_failed`).

7. **Poller живёт в consumer-процессе, не в API.**
   Только consumer владеет доменом fanout и уже держит брокер/Redis. API
   остаётся тонким.

8. **Цикл `sleep`-first и всегда спит `interval`.**
   Broker стартует уже после входа в lifespan (`consumer.py:83-85`), поэтому
   первый проход откладывается на `interval`, чтобы не шуметь ошибкой
   «broker not started». Переопубликация — редкая операция, разгребать бэклог
   без паузы не нужно.

## Изменения по файлам

### `src/ns/config.py`

```python
# ----Fanout recovery (healing потерянных ingest-публикаций)----
# Возраст pending-уведомления, после которого его переопубликовываем.
# Должен быть заметно больше нормальной задержки fanout и интервала опроса.
fanout_republish_delay_seconds: float = Field(default=15.0, gt=0)
# Как часто poller просыпается.
fanout_republish_interval_seconds: float = Field(default=5.0, gt=0)
# Сколько уведомлений разбирать за проход.
fanout_republish_batch_size: int = Field(default=100, ge=1)
```

### `src/ns/repositories/notifications.py`

Новый метод (только чтение, без блокировок):

```python
async def find_stale_pending(
    self,
    *,
    older_than_seconds: float,
    limit: int,
) -> Sequence[str]:
    """id уведомлений, застрявших в pending дольше порога.

    Кандидаты на переопубликацию в ingest: commit прошёл, а publish,
    вероятно, потерялся. Только чтение: статус меняет fanout, а не poller.
    Сортировка по created_at — сначала самые старые.
    """
    stmt = (
        select(Notification.id)
        .where(Notification.status == NotificationStatus.PENDING)
        .where(
            Notification.created_at
            < func.now() - timedelta(seconds=older_than_seconds)
        )
        .order_by(Notification.created_at)
        .limit(limit)
    )
    return list((await self._session.execute(stmt)).scalars().all())
```

Импорты: `func` уже импортируется в `notifications.py`; добавить
`from datetime import timedelta`.

### `src/ns/consumers/republisher.py` (новый файл)

```python
from __future__ import annotations

import math

from faststream.rabbit import RabbitBroker
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from ns.config import Settings
from ns.logging import get_logger
from ns.rabbit.queues import INGEST_EXCHANGE, INGEST_ROUTING_KEY
from ns.repositories.notifications import NotificationRepository

logger = get_logger(__name__)

_THROTTLE_KEY_PREFIX = "ns:fanout:republish:"


class NotificationRepublisher:
    """Лечит потерянные ingest-публикации: pending → повторный publish.

    Не меняет статус: это делает fanout. Повторы идемпотентны благодаря
    ON CONFLICT в insert_for_fanout.
    """

    def __init__(
        self,
        *,
        broker: RabbitBroker,
        redis: Redis,
        settings: Settings,
    ) -> None:
        self._broker = broker
        self._redis = redis
        self._settings = settings
        self._throttle_ttl = max(1, math.ceil(settings.fanout_republish_delay_seconds))

    async def run_once(self, session: AsyncSession) -> int:
        ids = await NotificationRepository(session).find_stale_pending(
            older_than_seconds=self._settings.fanout_republish_delay_seconds,
            limit=self._settings.fanout_republish_batch_size,
        )
        republished = 0
        for notification_id in ids:
            if not await self._acquire_slot(notification_id):
                continue
            try:
                await self._broker.publish(
                    notification_id,
                    exchange=INGEST_EXCHANGE,
                    routing_key=INGEST_ROUTING_KEY,
                )
            except Exception:
                # Ключ не снимаем: повтор после истечения TTL, а не сразу.
                logger.exception(
                    "fanout_republish_failed",
                    notification_id=notification_id,
                )
                continue
            republished += 1
            logger.info("fanout_republished", notification_id=notification_id)
        return republished

    async def _acquire_slot(self, notification_id: str) -> bool:
        """True, если можно публиковать сейчас. Redis недоступен → True."""
        try:
            acquired = await self._redis.set(
                f"{_THROTTLE_KEY_PREFIX}{notification_id}",
                "1",
                ex=self._throttle_ttl,
                nx=True,
            )
        except Exception:
            logger.warning(
                "fanout_republish_throttle_unavailable",
                notification_id=notification_id,
            )
            return True
        return bool(acquired)
```

### `src/ns/consumers/consumer.py`

В `create_consumer_app` создать репаблишер и добавить фон-таску:

```python
republisher = NotificationRepublisher(broker=broker, redis=redis, settings=settings)

# в lifespan, рядом с остальными задачами:
tasks.append(
    asyncio.create_task(
        _fanout_republisher(
            republisher,
            session_factory,
            settings.fanout_republish_interval_seconds,
        )
    )
)
```

Новая корутина рядом с `_poller`/`_reaper`:

```python
async def _fanout_republisher(
    republisher: NotificationRepublisher,
    session_factory: async_sessionmaker[AsyncSession],
    interval: float,
) -> None:
    """Цикл лечения потерянных ingest-публикаций.

    sleep-first: брокер стартует после входа в lifespan, первый publish
    раньше этого упал бы с IncorrectState.
    """
    while True:
        await asyncio.sleep(interval)
        try:
            async with session_factory() as session:
                republished = await republisher.run_once(session)
        except Exception:
            logger.exception("fanout_republish_loop_failed")
            continue
        if republished:
            logger.info("fanout_republish_batch", count=republished)
```

Импорт `NotificationRepublisher`.

### `README.md`

Добавить в таблицу/список опциональных настроек:

- `FANOUT_REPUBLISH_DELAY_SECONDS=15`,
- `FANOUT_REPUBLISH_INTERVAL_SECONDS=5`,
- `FANOUT_REPUBLISH_BATCH_SIZE=100`.

Коротко описать назначение: «переопубликация застрявших в `pending`
уведомлений, если publish после commit потерялся».

### `known_issues.md`

Перевести запись «Нет outbox на ingest» в статус «частично решено»
(переопубликация poller'ом) с датой и веткой; добавить раздел «Решение» и
«Проверку». Полный outbox оставить как отложенный пункт.

### `tests/readme_tests.md`

Обновить число тестов и добавить строки про новые тесты из раздела ниже.

## Тесты

### `tests/test_republisher.py` (новый)

Использует сессионный `infra` из `conftest.py` (Postgres + Redis + Rabbit).
Поддельный брокер — простая записывающая заглушка, чтобы не гонять реальную
очередь там, где важна только логика выбора:

```python
class _RecordingBroker:
    def __init__(self) -> None:
        self.published: list[str] = []
    async def publish(self, message, *, exchange=None, routing_key=None):
        self.published.append(message)
```

Сценарии:

1. **`test_republish_picks_stale_pending`** — создать уведомление через
   `NotificationRepository.create` (без publish), затем raw-`UPDATE
   notifications SET created_at = now() - interval '1 min' WHERE id = :id`.
   `run_once` → возвращает 1, `broker.published == [id]`.
2. **`test_fresh_pending_not_republished`** — то же, но `created_at = now()`.
   `run_once` → 0, публикаций нет.
3. **`test_fanout_done_not_republished`** — старое уведомление со статусом
   `fanout_done` → не выбирается.
4. **`test_throttle_prevents_second_republish`** — вызвать `run_once` дважды
   подряд → первый публикует, второй возвращает 0 (Redis NX), публикаций
   одна.
5. **`test_throttle_recovers_after_redis_error`** — подменить `_redis` на
   объект, чей `set` бросает `ConnectionError` → `run_once` всё равно
   публикует (деградация в пользу лечения).
6. **`test_publish_error_does_not_raise`** — брокер бросает → `run_once`
   возвращает 0, исключение проглочено и залогировано; троттлинг-ключ
   остаётся (повтор после TTL, проверять не обязательно).

### `tests/test_consumers_e2e.py` — сквозное лечение

Один интеграционный тест на реальной топологии:

1. Создать уведомление `pending` в БД напрямую, состарить `created_at`
   (raw-UPDATE), publish **не делать** (имитация падения между commit и
   publish).
2. Запустить `NotificationRepublisher` с реальным брокером из `infra`,
   объявившим топологию, вызвать `run_once`.
3. Запустить consumer-приложение (`create_consumer_app`, как в существующих
   тестах) либо дождаться обработки очередью.
4. Полингом в БД убедиться: `status` стал `fanout_done`, доставки созданы,
   `pytest` не флапает (таймаут ожидания ~10-15 с).

Если поднять полный `create_consumer_app` в этом тесте дорого/конфликтует с
другими — ограничиться п.1-2 и проверкой, что сообщение легло в
`fanout.ingest` (management API `message_count`), а полный путь fanout
покрыт существующими тестами.

## Проверка

```bash
uv run pytest tests/ -q
uv run mypy .
uvx ruff check .
```

Ручная проверка сценария потери publish (если поднята инфраструктура):

1. Создать уведомление и вручную не публиковать (или остановить брокер между
   commit и publish).
2. Состарить `created_at` на `> 15 с`.
3. Дождаться цикла репаблишера: в логах `fanout_republished`, затем
   `fanout_completed`; уведомление уходит в `fanout_done`.
4. Повторный цикл не публикует (`Redis NX`).

## Не входит в задачу

- Полноценный transactional outbox (`published_at`/таблица `outbox`) —
  отдельное решение, если понадобится гарантия «ровно один publish».
- Переопубликация `fanout_done` с нулём доставок: такой сценарий атомарен
  (fanout коммитит статус и доставки вместе), при падении до commit статус
  остаётся `pending` и покрыт этим poller'ом.
- Новые partial-индексы под `pending` — объём pending мал; добавлять индекс
  только если бэклог станет заметным.
- Метрики репаблишера в Prometheus — сейчас лог `fanout_republish_batch`.

## Риски и открытые вопросы

- **Дубли при большом бэклоге fanout.** Если очередь разбирается дольше
  порога, репаблишер опубликует уже стоящее в очереди уведомление. Это
  безопасно (fanout идемпотентен), но даёт лишнюю работу. Порог 15 с можно
  поднять, если на проде увидим частые `fanout_republish` при живом fanout.
- **Redis как дополнительная зависимость на пути лечения.** При падении
  Redis репаблишер всё равно работает (без дедупа), поэтому корректность не
  страдает.
- **Несколько consumer-инстансов.** NX-ключ в общем Redis координирует их:
  публикует только один за окно. Если Redis недоступен у всех — возможны
  дубли, но не потери.
- **Короткий TTL уведомления.** При `ttl_seconds < delay` reaper закроет
  уведомление раньше репабликации — потеря короткоживущего уведомления
  остаётся. Это осознанно: лечить нечего за отсутствием времени; при
  необходимости порог можно сделать зависимым от TTL (не в этой итерации).

## Порядок работ

1. Настройки `fanout_republish_*` в `config.py`.
2. `NotificationRepository.find_stale_pending`.
3. Новый `NotificationRepublisher` (`consumers/republisher.py`).
4. Подключить задачу `_fanout_republisher` в `create_consumer_app` lifespan.
5. Тесты `tests/test_republisher.py` (логика выбора + троттлинг).
6. Сквозной тест в `tests/test_consumers_e2e.py` (или проверка очереди).
7. Обновить `README.md`, `known_issues.md`, `tests/readme_tests.md`.
8. Финальный прогон pytest/mypy/ruff.
