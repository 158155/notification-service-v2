  Session   Проверка сервиса уведомлений на грубые ошибки
  Continue  opencode -s ses_ec0a4ec76ffe28pN6I508ToCEW
4300410 oc_sk_4ca16ea1fa04_9C8mrs0pI47SowtyUL8bB7e7aN5Yjriu
# Known issues

Регистр архитектурных решений и проблем, которые нельзя закрыть одной правкой кода.
Каждая запись: что не так, чем подтверждено, когда чинить, как именно.

---

## PG ENUM вместо VARCHAR + CHECK

- **Дата фиксации:** 2026-10-16
- **Статус:** решено, 2026-11-30 (ветка `feature/pg-enum-varchar-check`)
- **Зона:** `src/ns/db/models.py` (`sa_enum()`), `migrations/versions/fffdf9fd748b_init.py`

### Суть

Все enum-колонки создаются как нативные типы Postgres (`native_enum=True`).
Значение нельзя удалить: в Postgres нет `DROP VALUE`, только пересоздание типа.
Пересоздание типа тянет за собой пересоздание колонки, а в `notification_deliveries`
это самая горячая таблица сервиса.

Дополнительно: Alembic не генерирует `ALTER TYPE ... ADD VALUE`, поэтому каждый
новый канал или статус требует ручной миграции.

### Чем подтверждено

`sa_enum()` не передаёт `native_enum`, а дефолт SQLAlchemy — `True`. Явного
обоснования в проекте нет ни одного: значение пришло из шаблона Alembic.
Выигрыш от нативного типа практически нулевой — компактность сопоставима с
`VARCHAR(8)`, запрет невалидных значений даёт и `CHECK`, порядок сортировки не
используется.

Дополнительно на практике проявилось: `downgrade()` не удаляет нативные типы,
они остаются в базе сиротами, и следующий `upgrade head` падает с
`DuplicateObjectError: type "device_platform" already exists`.
Разбор этого симптома — в записи ниже.

### Что сломается

Значения растут по мере развития сервиса:

- `DeliveryChannel`: `sms`, `push_android`, `push_ios` → `email`, `whatsapp`
- `NotificationStatus`: нужен `expired`, `ttl_seconds` уже есть, а состояния нет
- `DeliveryStatus`: понадобится `retrying`

Добавление переносимо. Удаление — нет.

### Решение

В `sa_enum()` добавлено:

```python
def sa_enum(python_enum: type[enum.Enum], *, name: str) -> Enum:
    return Enum(
        python_enum,
        name=name,
        values_callable=lambda members: [m.value for m in members],
        native_enum=False,
        create_constraint=True,
    )
```

DDL (проверено на Postgres 16 с текущим `NAMING_CONVENTION`):

```sql
channel VARCHAR(12) NOT NULL,
status  VARCHAR(17) NOT NULL,
CONSTRAINT ck_notification_deliveries_delivery_channel
    CHECK (channel IN ('push_android', 'push_ios', 'sms')),
CONSTRAINT ck_notification_deliveries_delivery_status
    CHECK (status IN ('pending', 'sending', 'provider_accepted', 'client_acked', 'failed', 'skipped'))
```

Длина `VARCHAR` берётся по самому длинному значению (`push_android`,
`provider_accepted`), а не 8 из прежнего примера. Имя CHECK-констрейнта
SQLAlchemy выводит сам из секции `"ck"` в `NAMING_CONVENTION`.

Так как в постоянную базу ничего не деплоилось, история миграций схлопнута в
один `init` (`fffdf9fd748b`): пять старых ревизий удалены, схема сгенерирована
заново из моделей. `DROP TYPE`-рецепт из следующей записи для новых миграций
больше не нужен — он остаётся для случаев, когда нативные типы всё-таки
появятся.

### Грабли Alembic: дубли CHECK при autogenerate

Alembic 1.19.2 + SQLAlchemy 2.1.6 при `native_enum=False, create_constraint=True`
генерирует в `op.create_table()` на каждую enum-колонку **два лишних**
`sa.CheckConstraint` вдобавок к констрейнту, который создаёт сам `sa.Enum`.
Один из дублей получает то же имя через `op.f()`:

```python
(sa.Enum(..., native_enum=False, create_constraint=True),)
(sa.CheckConstraint("platform IN ('android', 'ios')", name="device_platform"),)
(sa.CheckConstraint("platform IN ('android', 'ios')", name=op.f("ck_devices_device_platform")),)
```

`upgrade head` падает с `check constraint "ck_devices_device_platform" already
exists`. Лечение: удалить из сгенерированного `init` все явные
`sa.CheckConstraint`, относящиеся к enum-колонкам; inline-`sa.Enum` создаёт их
сам. После этого `alembic check` чистый.

### Проверка

Двойной цикл на Postgres 16, все шаги `rc=0`:

```text
downgrade base
upgrade head
check            # No new upgrade operations detected
downgrade base
upgrade head
check            # No new upgrade operations detected
```

В базе 5 CHECK-констрейнтов (`ck_devices_device_platform`,
`ck_notifications_notification_status`,
`ck_notification_deliveries_delivery_{channel,status}`,
`ck_user_channel_preferences_delivery_channel`), нативных типов — 0.
`pytest` — 48 passed, `mypy` и `ruff` — OK.

### Цена решения

Добавление значения в `CHECK` требует `DROP CONSTRAINT` + `ADD CONSTRAINT`
со сканом таблицы под `ACCESS EXCLUSIVE`. В PG 12+ обходится через
`ADD CONSTRAINT ... NOT VALID` + `VALIDATE CONSTRAINT`, чтобы не блокировать
запись. Alembic `ALTER` для констрейнта не генерирует — писать руками.
Это всё равно заметно дешевле пересоздания нативного типа на горячей таблице.

---

## `downgrade()` не удаляет нативные PG ENUM-типы

- **Дата фиксации:** 2026-10-16
- **Статус:** решено, 2026-10-16. Запись сохранена как рецепт — пригодится для будущих миграций
- **Зона:** каждая миграция, создающая или удаляющая enum-колонки
- **Связано с:** «PG ENUM вместо VARCHAR + CHECK» — это симптом той же причины
- **Актуальность:** после перехода на `VARCHAR + CHECK` (2026-11-30) нативных типов в схеме нет. Рецепт оставлен на случай, если они появятся снова

### Суть

`op.drop_table()` удаляет таблицу, но не удаляет нативный тип Postgres, который на
ней висел. Alembic генерирует `CREATE TYPE` в `upgrade()` и молчит в `downgrade()`
про `DROP TYPE`.

После `downgrade base` в базе остаются осиротевшие типы, и следующий `upgrade head`
падает на первом же `CREATE TYPE`.

### Чем подтверждено

Воспроизведено на Postgres 16:

```
1) upgrade head       rc=0
2) downgrade base     rc=0   осталось enum-типов:
                                 ['delivery_channel', 'delivery_status',
                                  'device_platform', 'notification_status']
3) upgrade head       rc=1   DuplicateObjectError: type "device_platform" already exists
4) check              rc=255
```

Ловушка в том, что первый `upgrade head` проходит — выглядит как готово. Симптом
видно только на втором цикле, поэтому проверять надо именно дважды.

### Способ решения

В конец `downgrade()`, после всех `drop_table`:

```python
    op.execute("DROP TYPE IF EXISTS delivery_channel")
    op.execute("DROP TYPE IF EXISTS delivery_status")
    op.execute("DROP TYPE IF EXISTS notification_status")
    op.execute("DROP TYPE IF EXISTS device_platform")
```

Порядок обязателен: `delivery_channel` используется в двух таблицах
(`notification_deliveries` и `user_channel_preferences`), поэтому `DROP TYPE` должен
идти строго после `drop_table` обеих. Иначе — `cannot drop type ... because other
objects depend on it`. Типы между собой независимы, их порядок произвольный.

`IF EXISTS` делает шаг идемпотентным.

### Проверка

Полный цикл, прогнанный дважды подряд, все шаги `rc=0`:

```
upgrade head    rc=0
downgrade base  rc=0
upgrade head    rc=0
check           rc=0
downgrade base  rc=0
upgrade head    rc=0
check           rc=0
```

### Когда вступает в силу

Не только для текущей `init`. Любая миграция, которая удаляет таблицу с
enum-колонкой, обязана явно чистить тип. Генерировать это Alembic не будет и в
следующий раз тоже. Снять проблему целиком можно только переходом на
`VARCHAR + CHECK` — см. первую запись.

---

## Параметр в ON CONFLICT inference падает под generic-планом — 2026-10-30

- **Дата фиксации:** 2026-10-30
- **Статус:** решено, 2026-10-30. Запись сохранена как рецепт: любое выражение
  в `ON CONFLICT` обязано быть литералом или ссылкой на constraint
- **Зона:** `src/ns/repositories/delivery.py`, `insert_for_fanout`
- **Симптом:** под нагрузкой ~50% ingest-сообщений уходило в
  `parking.undeliverable` с ошибкой
  `there is no unique or exclusion constraint matching the ON CONFLICT specification`

### Суть

`on_conflict_do_nothing(index_elements=[..., func.coalesce(device_id, 0), ...])`
компилирует литерал `0` в bind-параметр (`coalesce(device_id, $11::INTEGER)`).
Postgres сверяет inference-спецификацию с выражением индекса
`COALESCE(device_id, (0)::bigint)` структурно, и результат зависит от режима
плана prepared statement:

- **custom-план** (первые 5 выполнений на соединении): параметр сворачивается
  в константу, тип приводится к int8 → совпадение есть → OK;
- **generic-план** (с 6-го выполнения): параметр остаётся `Param(int4)`,
  сравнение с `Const(int8)` проваливается → `ProgrammingError`.

Отсюда перемежаемость, которую невозможно поймать одиночным тестом: падают
только соединения пула, на которых statement успел выполниться 6+ раз. При
нагрузке это даёт расщепление примерно пополам («горячие» соединения падают,
свежие работают), при одиночных проверках — стабильный успех.

### Чем подтверждено

Прогон одного prepared statement 12 раз на одном соединении (asyncpg кеширует
подготовку): выполнения 1–5 OK, 6–12 — `InvalidColumnReferenceError`. Точная
граница совпадает с переключением Postgres на generic-план (5 выполнений).
Та же форма с инлайн-литералом — 12/12 OK.

### Способ решения

Литерал инлайнится в SQL, а не уходит параметром:

```python
from sqlalchemy import func, literal

.on_conflict_do_nothing(
    index_elements=[
        NotificationDelivery.notification_id,
        func.coalesce(NotificationDelivery.device_id, literal(0, literal_execute=True)),
        NotificationDelivery.channel,
    ]
)
```

Проверено: 12/12 выполнений через реальный код, нагрузочный прогон 1000
POST — parking пуст.

### Правило на будущее

В `index_elements`/`index_where` для ON CONFLICT — только колонки, литералы
с `literal_execute=True` и `text()`. Параметры, даже константные, — источник
перемежающихся отказов под нагрузкой. Альтернатива, если арбитр — обычный
уникальный индекс по колонкам: `on_conflict_do_nothing(constraint="имя")`.

### Сопутствующая находка

`on_ingest` в `consumer.py` глотал исключения без логирования
(`except Exception: nack`) — падения fanout были невидимы в логах, что
растянуло диагностику. Добавлен `logger.exception("fanout_failed", ...)`.

---



Не баги, сознательно не решены. Список для того, чтобы не потерять при возврате к проекту.

### Закрыто 2026-10-16

`next_attempt_at` и `expires_at` добавлены (коммит `cdb0fdc`, миграция `a82594d901eb`).
`expires_at` — генерируемая STORED-колонка `(created_at AT TIME ZONE 'UTC' + ttl_seconds
* INTERVAL '1 second') AT TIME ZONE 'UTC'`, потому что выражение в generated column
обязано быть IMMUTABLE, а `timestamptz + interval` — STABLE. Проверено, результат
не зависит от `TimeZone` сессии. Claim-запрос находит новую доставку сразу.

### Нет статуса `EXPIRED` — 2026-10-16

Появилось как следствие предыдущего пункта. Теперь протухшее находится — `expires_at`
и частичный индекс `ix_notifications_expires_at` дают быстрый поиск, — но **закрывать
нечем**: протухшая доставка навсегда остаётся `pending`, а уведомление — `pending`
или `fanout_done`. Требуется либо статус `EXPIRED` в обоих енумах, либо решение
считать протухшее `FAILED`. Пока не выбрано, TTL работает наполовину: находит,
но не гасит.

### Два источника истины для retry — 2026-10-16

`retry_delays_seconds` (список) и `max_retry_attempts` (число) в конфиге задают одно
и то же ограничение по-разному. Пока нет кода, который этим пользуется.

### `updated_at` обновляется только на ORM-flush — 2026-10-16

`onupdate=func.now()` — client-side. Core-`update()`, `bulk_update_mappings` и
`upsert` её не трогают, колонка молча устаревает. Нужен DB-триггер либо явный
`onupdate` в каждом update-стейтменте.

### Избыточный индекс — 2026-10-16

`ix_notifications_user_id` дублирует ведущий столбец составного
`ix_notifications_user_id_created_at`. На write-heavy таблице это оверхед на вставку.

### `compare_server_default=True` в `env.py` — 2026-10-16

Источник фантомных diff-ов: Postgres нормализует `now()`, и следующий autogenerate
может породить пустые миграции. Следить за первым же `alembic check` после `upgrade head`.

### Publish при лежащем брокере после старта — 2026-10-29

Проверен только сценарий «брокер недоступен на старте API»: `IncorrectState`
ловится, POST отдаёт 503 (e2e-тест, dead-broker). Не проверен сценарий «брокер
упал после успешного старта»: тип исключения из `broker.publish` в этом случае
неизвестен. Если это не `IncorrectState`, POST вернёт 500 вместо 503, хотя
строка в БД уже закомичена и повтор ключом её вернёт.

Проверить при первом прогоне под реальным брокером: поднять контейнер,
стартовать API, остановить контейнер, снять исключение из publish. Если тип
другой — добавить его в `except` рядом с `IncorrectState` в
`src/ns/api/notifications.py`.

### Окно гонки parking до after_startup — 2026-10-29

В consumer-процессе подписчики стартуют раньше, чем `declare_topology` в
`@app.after_startup` объявит `ns.parking` и `parking.undeliverable`. Reject
неизвестного события в этом окне уйдёт в DLX без существующего exchange и
потеряется молча, без лога. Окно — миллисекунды после старта процесса, для v1
принято. Если когда-нибудь станет заметно — объявлять парковку до старта
брокера, в lifespan.


Действительно важно
1. Batch-транзакция с сетевыми вызовами под локами — самый острый пункт ревью. process_due держит FOR UPDATE SKIP LOCKED на 100 строк, пока внутри идут gateway.send (base.py:45–55). С заглушками это невидимо, но с реальным провайдером (100–500мс × 100 строк) получим транзакции по десятки секунд, давление на пул соединений и idle-in-transaction. Рефактор «claim → commit → send → запись результата» нужен до подключения настоящих шлюзов. Это не задокументированный компромисс, а недосмотр.
2. Владение топологией (API публикует, consumer объявляет) — реальная деплой-гонка: на чистом брокере/при DR API до первого старта consumer'а публикует в несуществующий exchange. Фикс дешёвый (declare_topology идемпотентен), но есть нюанс, почему его отложили: у API брокер стартует с fail_fast=False, декларация при лежащем брокере упадёт — нужен guard/ретрай. Частично задокументировано в known_issues («publish при лежащем брокере»), но не закрыто.
3. Наблюдаемость consumer'а — мы это сегодня доказали экспериментом: consumer мёртв, всё зелёное, клиенты довольны, пользователи без уведомлений. /ready проверяет DB/Redis/Rabbit и не знает про consumer. Минимум до продакшена: healthcheck/heartbeat consumer'а + метрики глубины fanout.ingest/parking и возраста pending. Это не «метрики вообще», а закрытие конкретной слепой зоны.
4. Агрегация Notification.status из доставок — да, семантический разрыв, но не баг v1: терминальный статус ставит только reaper по TTL (expiry.py:22–26). Проявляется странностями, которые мы видели: replay воскрешает failed, поздние доставки после простоя. Дешёвое лечение — агрегация в mark_delivered (один запрос по siblings). Важность средняя: пока нет GET-статусов наружу, это внутренний долг.
Вторично (осознанные компромиссы v1, а не «senior-пробелы»)
5. Один consumer-процесс — это зафиксированное решение (plan.md п.30–33 зачёркнуты), а не забывчивость. --scale consumer=2 безопасен, изоляция каналов уже есть в claim_due(channel=...). Пер-канальные процессы — масштабирование, когда цифры потребуют.
6. Нет unit-слоя — e2e-first позиция защищаема (16 e2e поймали реальный generic-plan баг), но точечно согласен: resolver, retry_delay_for, границы attempts в _apply_result — чистая логика, unit'ы там дёшевы и окупятся.
7. Метрики/трейсинг/request-id как «нет вообще» — перегиб ревью: structlog с notification_id/delivery_id в событиях уже даёт сквозной поиск (parking-инцидент мы так и расследовали). Трейсинг — усложнение, отложить; критичный минимум уже назван в п.3.

---

## Наблюдаемость consumer'а — решено

- **Дата фиксации:** 2026-10-30
- **Статус:** решено, 2026-10-30 (heartbeat + метрики + /health/consumer)
- **Зона:** `src/ns/consumers/consumer.py` (lifespan, `_heartbeat`, `_metrics`), `src/ns/api/health.py` (`/health/consumer`), `src/ns/config.py`
- **Связано с:** известная проблема #3 (слепая зона: мёртвый consumer, зелёный /ready)

### Суть

Consumer-процесс мог умереть молча, а API `/ready` оставался зелёным
(проверял только БД/Redis/RabbitMQ). Не было heartbeat'а consumer'а, метрик
глубины `fanout.ingest`/`parking.undeliverable` и возраста pending-доставок.

### Решение

1. **Heartbeat в Redis.** Фоновая таска `_heartbeat` каждые
   `consumer_heartbeat_interval_seconds` (5с) пишет ключ
   `ns:consumer:heartbeat:{host}:{pid}` с payload `{ts, pid, host, version}`
   и TTL `consumer_heartbeat_ttl_seconds` (30с). Писать из реального
   `while True`-цикла, а не разово на старте — зависший event loop перестанет
   обновлять ключ. При остановке ключ убирает TTL.

2. **Отдельный эндпоинт `/health/consumer`** (не в `/ready`). API проверяет
   свежесть heartbeat'ов: 200 если ≥1 свежий (порог `2 × interval`), иначе 503.
   `/ready` по-прежнему отвечает за готовность самого API-процесса, чтобы
   падение consumer'а не выводило API из балансировки.

3. **Метрики** (таска `_metrics`, раз в `consumer_metrics_interval_seconds`):
   - глубина `fanout.ingest` и `parking.undeliverable` через passive
     `declare_queue` (`.declaration_result.message_count`);
   - возраст pending = `now() - min(created_at)` по `status='pending'`
     (именно «отставание», а не ближайший ретрай);
   - лог `consumer_metrics` через structlog + запись в Redis-ключ
     `ns:consumer:metrics:{host}:{pid}` (JSON, TTL 30с) для внешнего монитора.

4. **Версия** `app_version` (env `APP_VERSION`, по умолчанию `dev`).

Счётчики processed/failed за интервал отложены (п.7 known_issues:
«метрики вообще»). HTTP-эндпоинт в consumer-процессе не добавлялся — нет k8s;
при необходимости liveness делается exec-probe по файлу-маркеру.

### Проверка

- `uv run mypy .` — OK, `uvx ruff check .` — OK.
- `uv run pytest tests/` — 17/17 passed.

---

## Владение топологией (API публикует, consumer объявляет) — решено

- **Дата фиксации:** 2026-10-30
- **Статус:** решено, 2026-10-30 (ветка `feature/api-declare-topology`)
- **Зона:** `src/ns/main.py` (lifespan), `src/ns/rabbit/queues.py::declare_topology`
- **Связано с:** «publish при лежащем брокере» (known_issues), известная проблема #2

### Суть

На чистом брокере (DR, свежий RabbitMQ) API мог стартовать до consumer'а и
публиковать в несуществующий exchange `ns.ingest` — сообщение терялось молча.
Consumer объявлял топологию только в своём `@app.after_startup`.

### Решение

API тоже вызывает `declare_topology(broker)` в lifespan, сразу после успешного
`broker.start()`, под guard'ом (try/except → warning, без краша процесса). Если
broker не поднялся — декларация пропускается, `/ready` показывает
`rabbitmq: false`, publish вернёт 503 (строка в БД уже закоммичена, повтор
ключом её вернёт). `declare_topology` идемпотентна, поэтому повторный вызов от
consumer'а безопасен. Тип исключения publish при падении channel (не только
`IncorrectState`) остаётся открытым пунктом «publish при лежащем брокере».

---

## Batch-транзакция с сетевыми вызовами под локами — решено (claim → commit → send)

- **Дата фиксации:** 2026-10-30
- **Статус:** решено, 2026-10-30 (ветка `feature/worker-claim-commit-send`)
- **Зона:** `src/ns/consumers/base.py::process_due`, `src/ns/repositories/delivery.py::claim_due`, `src/ns/db/models.py::DeliveryStatus`
- **Связано с:** известная проблема #1 (самый острый пункт ревью)

### Суть

`process_due` держал `FOR UPDATE SKIP LOCKED` на 100 строках, пока внутри шли
`gateway.send()`. С реальным провайдером (100–500мс × 100 строк) получались
транзакции по десятки секунд, давление на пул соединений и idle-in-transaction.

### Решение

Введён промежуточный статус `sending` и колонка `sending_since` (миграция
`5bc5e0fb2a2e`). `claim_due` теперь атомарно переводит pending→sending в одной
короткой транзакции и сразу коммитится, поэтому лок не удерживается на время
отправки. `process_due` после claim коммитит, отправляет вне транзакции, а
результат пишет отдельным commit'ом на каждую доставку. Зависшие в `sending`
строки (воркер упал до записи результата) разбирает reaper через
`requeue_stuck_sending` (порог 60с) без учёта попытки.

### Что изменилось в репозитории

- `mark_delivered` / `mark_attempt_failed` / `mark_failed` / `requeue_with_delay`
  очищают `sending_since` и корректно переводят статус (pending/failed/provider_accepted).
- `fail_pending_by_notification` учитывает и `pending`, и `sending`.
- Добавлен `requeue_stuck_sending`.

### Проверка

- `uv run mypy .` — OK, `uvx ruff check .` — OK.
- `uv run pytest tests/` — 17/17 passed.

---

## FCM-шлюз: только token, без topic/condition — сознательное ограничение

- **Дата фиксации:** 2026-11-20
- **Статус:** сознательное ограничение MVP, не баг. Решение принято при переходе FCM со stub на мок-шлюз (ветка `feature/fcm-mock-server`)
- **Зона:** `src/ns/gateways/fcm.py`, `src/ns/consumers/fanout.py`, `src/ns/consumers/base.py::_recipient`
- **Связано с:** миграция FCM stub → мок-шлюз (`http://192.168.101.10:8082`, протокол FCM HTTP v1)

### Суть

Протокол FCM HTTP v1 (и мок-шлюз) поддерживает три варианта таргета:
`token`, `topic`, `condition`. Мок валидирует `exactly_one_target`: ровно один
таргет на сообщение; ноль или два таргета → `400 INVALID_ARGUMENT`
("Invalid request payload").

`FcmGateway` отправляет только `token`. Это не упущение маппинга, а следствие
доменной модели: в сервисе сейчас **нет источника для topic/condition** —
fanout раскладывает уведомление по устройствам пользователя, каждая доставка
несёт `device.push_token`, и воркер передаёт его как `recipient`.
Topic/condition — это broadcast-модель, которой в схеме MVP нет.

### Чем подтверждено

Поведение мока проверено живыми запросами 2026-11-20:

- `token` только → `200 {"name": "projects/.../messages/..."}`;
- `topic` только → `200`; `condition` только → `200`;
- `token` + `topic` (нарушение exactly_one) → `400 INVALID_ARGUMENT`;
- таргета нет → `400 INVALID_ARGUMENT`.

Код шлюза всегда формирует ровно один таргет (`token`), валидация мока не
нарушается. Случай `recipient is None` гейтвей закрывает локально постоянной
ошибкой (`retryable=False`), до мока запрос без таргета не доходит.

### Что сломается / когда возвращаться

Если API-клиент положит `topic` или `condition` в `payload`, это уйдёт в
`message.data` как строка, а не станет таргетом — молча, без ошибки.

Поддержка broadcast — это фича уровня fanout/схемы, а не маппинга шлюза:
потребуются доставки без `device_id` с типом таргета, правила маршрутизации
для topic/condition и расширение контракта `Gateway.send(recipient, payload)`.
До появления такой модели возвращаться к пункту незачем.

---

## Retry-After от шлюза — решено

- **Дата фиксации:** 2026-11-24
- **Дата решения:** 2026-12-01 (ветка `feature/retry-after-delay`)
- **Статус:** решено, 2026-12-01
- **Зона:** `src/ns/gateways/fcm.py::_map_error`, `src/ns/gateways/base.py::GatewayResult`, `src/ns/config.py::retry_delay_for`, `src/ns/consumers/base.py::_apply_result`
- **Связано с:** миграция FCM stub → мок-шлюз; «единственный источник истины для retry» (`config.py`, `retry_delays_seconds`)

### Суть

Если шлюз отвечает `429` с заголовком `Retry-After` (например, `Retry-After: 1`),
сервис заголовок не читал: `_map_error` разбирал только JSON-тело
(`errorCode` из `details`), заголовки ответа не использовались вообще.
`429 QUOTA_EXCEEDED` маппился в обычную временную ошибку
(`GatewayResult(ok=False, retryable=True)`), а воркер планировал повтор
по своему расписанию: `retry_delay_for(attempts)` → 5/15/60 с из конфига.
То есть при `Retry-After: 1` следующая попытка была через 5 секунд, а не через 1.

### Решение

Принята гибридная политика: мок присылает `Retry-After: 1` на любой
fault-ответ, но для rate limit подсказка должна уметь сокращать задержку.

1. `GatewayResult` — два поля: `retry_after_seconds: float | None` и
   `retry_after_overrides_config: bool`.
2. `FcmGateway._map_error` — парсит `Retry-After` (delta-seconds или
   HTTP-date, RFC 9110) только для временных ошибок. Флаг сокращения
   выставляется только для HTTP `429`.
3. `Settings.retry_delay_for` — для `429` подсказка может сократить задержку,
   но не ниже 1 с. Для `503` и прочих временных ошибок конфиг остаётся нижней
   границей. Потолок в обоих случаях — `max(retry_delays_seconds)` (60 с по
   умолчанию), чтобы шлюз не «заморозил» доставку за пределами TTL.
4. `ChannelWorker._apply_result` — передаёт подсказку и флаг; в лог
   `delivery_attempted` добавлены `retry_after_seconds`,
   `retry_after_overrides_config`, `retry_delay_seconds`.

`Retry-After` не отменяет счётчик попыток и TTL: при длинной задержке reaper
закроет уведомление раньше повтора. Заглушки APNs/SMS поле не заполняют —
их поведение не изменилось.

### Проверка

- `tests/test_gateway.py` — delta-seconds (`1`, `0`), HTTP-date, отсутствие
  заголовка, мусор, прошедшая дата, `503` без сокращения, постоянные ошибки
  без парсинга.
- `tests/test_retry_policy.py` — сокращение для `429`, пол 1 с, удлинение,
  потолок, конфиг как нижняя граница для `503`, округление вверх, attempt
  за пределами расписания.
- `pytest` — 66 passed, `mypy .` и `ruff check .` — OK.
- Реальная отправка через мок: `429` с `Retry-After: 1` → повтор через ~1 с;
  `503` с тем же заголовком → задержка из конфига.

### Когда делать (историческая заметка)

Изначально пункт был отложен до подключения настоящего FCM. Закрыт раньше,
потому что мок уже присылает заголовок, а политика проверена на нём.

---

## SMS-каскад: fallback после неподтверждённого push — решено

- **Дата фиксации:** 2026-11-24
- **Статус:** решено, 2026-12-02 (ветка `feature/sms-fallback`)
- **Зона:** `config/routing_rules.yaml`, `src/ns/services/routing_rules.py`, `src/ns/services/channel_resolver.py`, `src/ns/consumers/fanout.py`, `src/ns/consumers/base.py`, `src/ns/api/device_ack.py`, `src/ns/repositories/delivery.py`, `src/ns/db/models.py`
- **Связано с:** долг №4 (агрегация Notification.status из доставок) — сознательно не входит в фичу

### Суть

Fanout создавал доставки сразу на все разрешённые каналы, и SMS уходила
параллельно с push даже после успешной доставки пуша. Для платного SMS
это расточительно.

### Решение

SMS переведена в fallback-канал с задержкой:

1. В `routing_rules.yaml` у события появился блок
   `fallback: {channel, delay_seconds?}`. Задержка по умолчанию —
   `Settings.sms_fallback_delay_seconds` (30 с), правило может переопределить её.
2. Fanout создаёт fallback-доставку отложенно:
   `next_attempt_at = now() + delay`, `is_fallback=true`; kick для неё не
   публикуется — poller заберёт позже. Задержка клампится по остатку TTL;
   если осталось <= 1 с, fallback не создаётся.
3. Если push-таргетов нет (нет устройств/канал выключен), fallback становится
   обычным немедленным каналом (`is_fallback=false`, delay 0).
4. Отмена — по `client_acked`, не по `provider_accepted`:
   - `POST /v1/notifications/device_ack` в одной транзакции с ack переводит
     pending-fallback уведомления в `skipped`;
   - send-time guard в `ChannelWorker._process_one` повторно проверяет
     `has_client_acked` перед отправкой (страховка от гонки ack/worker).
5. Добавлено поле `notification_deliveries.is_fallback` (миграция `56d0915773a0`).

Агрегация статуса родителя (долг №4) не входит: ранний `DELIVERED` мог бы
осиротить ещё pending fallback. Ранний выпуск SMS при терминальном падении
push — не в MVP.

### Проверка

- `tests/test_device_routes_e2e.py::test_device_ack_cancels_pending_fallback` —
  ack отменяет pending SMS (`skipped`, reason `fallback_cancelled_client_acked`).
- `tests/test_consumers_e2e.py::test_fallback_skipped_when_push_acked` —
  send-time guard не вызывает SMS-шлюз.
- `tests/test_consumers_e2e.py::test_fallback_becomes_primary_without_push` —
  без push SMS создаётся сразу как обычный канал.
- `pytest` — 69 passed, `mypy .` и `ruff check .` — OK.

### Осталось / ограничения

- Клиенты обязаны вызывать `device_ack`, иначе SMS будет уходить всегда.
- Метрики scheduled/cancelled/sent пока только в логах.
- Нет агрегации `Notification.status` по доставкам (долг №4).

---

## Пропущенные каналы не попадают в `notification_deliveries`: причина только в логах

- **Дата фиксации:** 2026-12-07
- **Статус:** реализовано 2026-12-08
- **Зона:** `src/ns/services/channel_resolver.py`, `src/ns/consumers/fanout.py`, `src/ns/repositories/delivery.py`, `src/ns/services/expiry.py`
- **Связано с:** `push-pref-plan.md` (push_enabled), `sms-fallback.md`, долг №4 (агрегация `Notification.status`)

### Суть

Сценарий: событие без fallback (например, `order_shipped`), у пользователя
все устройства с `push_enabled=false`.

1. `ChannelResolver` не создаёт push-таргеты: канал уходит в `skipped` с
   причиной `push_disabled`.
2. Fallback у события нет, поэтому `FanoutService` создаёт **0 доставок**.
3. Уведомление остаётся в `fanout_done`.
4. По TTL reaper не находит успешных доставок и ставит уведомлению `failed`.

В `notification_deliveries` при этом нет ни одной строки. Реальная причина —
«push выключен пользователем» — остаётся только в логе
`fanout_channel_skipped` с `reason=push_disabled`. Снаружи `failed` выглядит
как «доставка провалилась», хотя попытки не было вообще.

Та же проблема у причин `no_device` и `disabled_by_prefs`: они сейчас живут
только в логах и не сохраняются в истории доставок.

### Решение

Создавать терминальную строку доставки для каждого пропущенного канала:

- `status = skipped`;
- `last_error` = причина (`push_disabled`, `no_device`, `disabled_by_prefs`);
- `attempts = 0`;
- `device_id` — конкретное устройство, если причина к нему привязана.

Гранулярность:

- `push_disabled` — отдельная skipped-строка на каждое выключенное устройство;
- `disabled_by_prefs` — на каждое активное устройство канала; если устройств
  нет, одна channel-level строка с `device_id=NULL`;
- `no_device` — одна channel-level строка на канал с `device_id=NULL`;
- смешанный случай: для включённых устройств создаются обычные push-доставки,
  для выключенных — отдельные skipped-строки. Устройства независимы, у каждого
  зарегистрированного устройства должна быть отметка о доставке.

Строка создаётся сразу терминальной: воркер её не claim'ит, шлюз не
вызывается. Вставка идёт через `insert_for_fanout` с `ON CONFLICT`, поэтому
повторный fanout не создаёт дублей.

### Подтверждённые решения (2026-12-07)

1. **`Notification.status` остаётся `failed`.** Enum не расширяем: reaper
   по-прежнему ставит `failed`, потому что успешной доставки нет. Причина
   теперь видна в `notification_deliveries`.
2. **Гранулярность — на устройство.** Для `push_disabled` создаём skipped-строку
   на каждое выключенное устройство, а не одну на канал. Это нужно для
   аналитики.
3. **Распространить на все причины skip:** `push_disabled`, `no_device`,
   `disabled_by_prefs`.
4. **Смешанные устройства.** Skipped-строки создаются и тогда, когда часть
   устройств включена: у каждого устройства должна быть своя отметка о
   доставке.

### Реализация (2026-12-08)

- `SkippedChannel` получил `device_id`; резолвер эмитит skipped отдельно по
  устройствам для `push_disabled` и `disabled_by_prefs`, а `no_device` и
  каналы без устройств остаются channel-level.
- `DeliverySpec.skipped_reason` и `insert_for_fanout` создают терминальные
  `skipped`-строки: `attempts=0`, `last_error=reason`, без `ack_token`.
- `FanoutService` передаёт skipped в `insert_for_fanout` и не публикует для
  них kick.
- Схема БД не менялась: используются существующие `delivery_status.skipped`,
  `last_error` и уникальный индекс.
- Добавлены consumer-тесты на все причины, per-device/канальную
  гранулярность, идемпотентность, терминальность и закрытие уведомления
  reaper'ом. Итог: `pytest tests/test_consumers_e2e.py -q` — `18 passed`,
  `ruff check .` и `mypy .` — без ошибок.

### Почему это не сделали в фиче `push_enabled`

Фича `push_enabled` сознательно ограничилась фильтрацией таргетов и worker
guard. Изменение fanout, чтобы он создавал `skipped`-доставки для каналов без
таргетов, затрагивает идемпотентность fanout, поведение reaper и семантику
статуса уведомления — это отдельная доработка с продуктовым решением.

---

## Нет outbox на ingest: publish после commit может потеряться

- **Дата фиксации:** 2026-12-08
- **Статус:** частично решено 2026-12-08 (poller переопубликации); полный
  transactional outbox отложен
- **Зона:** `src/ns/services/notification.py::create`, `src/ns/consumers/consumer.py` (`_fanout_republisher`), `src/ns/consumers/republisher.py`, `src/ns/repositories/notifications.py::find_stale_pending`, `src/ns/config.py`
- **Связано с:** `poller-pending-plan.md`

### Суть

`NotificationService.create` сначала коммитит строку в `notifications`,
и только потом публикует id в ingest-exchange. Если процесс упадёт (или
брокер откажет) между commit и publish, уведомление останется в БД со
`status=pending`, но fanout о нём никогда не узнает: у fanout нет poller'а,
в отличие от воркеров доставок, поэтому сообщение не будет переотправлено.
По TTL reaper закроет уведомление как `failed` — без единой доставки.

Единственный механизм самолечения — повторный POST клиента с тем же
`Idempotency-Key`: сервис вернёт существующую строку и перепубликует её
(`notification.py:75-87`). Если клиент получил таймаут/обрыв и не повторил
запрос, уведомление потеряно молча.

### Чем подтверждено

Порядок операций в `notification.py:102-110` (commit, затем `_publish`).
Комментарий в `consumer.py:131-133`: «У fanout нет poller'а, потерянное
сообщение застряло бы в pending навсегда». При недоступном брокере API
возвращает `503` + `Retry-After: 5` (`api/notifications.py:61-69`), но при
падении процесса между commit и publish клиент не получает ответа вообще.

### Что сломается

Редкие потери уведомлений при рестартах API или брокера в момент публикации.
Диагностируется тяжело: снаружи это `failed` без записей в
`notification_deliveries`, неотличимый от «нечего было доставлять».

### Реализовано (2026-12-08): poller переопубликации

Закрыт вариант п.2 — без миграции БД и без полноценного outbox:

1. `NotificationRepository.find_stale_pending` ищет `status=pending` с
   `created_at` старше `fanout_republish_delay_seconds` (по умолчанию 15 с),
   сначала самые старые, с лимитом `fanout_republish_batch_size` (`100`).
   Использует существующие индексы `ix_notifications_status`/
   `ix_notifications_created_at`.
2. `NotificationRepublisher` (`consumers/republisher.py`) переопубликовывает
   найденные id в `ns.ingest`. Статус не меняет — это делает fanout, а повторы
   идемпотентны (`ON CONFLICT` в `insert_for_fanout`).
3. Троттлинг через Redis `SET NX EX`: ключ
   `ns:fanout:republish:{id}` с TTL, равным окну порога, — одно уведомление
   переопубликуется максимум раз за окно, даже при нескольких инстансах.
   Redis недоступен → публикация без дедупа (лечение важнее), warning в лог.
   Ошибка publish не снимает ключ: повтор после TTL, а не в следующем цикле.
4. Цикл `_fanout_republisher` в `create_consumer_app` — `sleep`-first с
   интервалом `fanout_republish_interval_seconds` (5 с): брокер стартует после
   входа в lifespan, первый publish раньше этого упал бы.

Порог 15 с отсекает нормальную гонку `commit → publish → fanout`. Полный
transactional outbox (вариант п.3) остаётся отложенным: poller закрывает
практическую потерю, outbox даёт строгую гарантию «ровно один publish».

### Проверка

- `tests/test_republisher.py` (6 тестов): выбор состаренного `pending`,
  игнор свежего и `fanout_done`, троттлинг на повторном проходе, деградация
  при упавшем Redis, проглатывание ошибки брокера.
- `tests/test_consumers_e2e.py::test_ingest_republisher_heals_lost_publish`:
  уведомление, закоммиченное без публикации, добирается фоновым poller'ом →
  `fanout_done` и успешная push-доставка.
- `pytest`, `mypy .`, `ruff check .` — без ошибок.

### Решение (общий разбор вариантов)

Варианты по возрастанию цены:

1. **Клиентская дисциплина (уже работает):** клиент обязан повторять POST
   с тем же `Idempotency-Key` на любой не-2xx. Закрывает потерю, только
   если ответ не был получен, а клиент это корректно обработал.
2. **Poller уведомлений:** цикл в consumer'е, который перепубликует
   `notifications` со `status=pending` и `created_at < now() - N секунд`.
   Дешёвый минимум, использует существующий индекс по `created_at`.
3. **Transactional outbox:** таблица `outbox` (или отметка `published_at`
   у `notifications`) пишется в той же транзакции, что и уведомление;
   отдельный relay публикует и помечает. Единственное решение, закрывающее
   окно полностью.

Для MVP достаточно п. 1 + п. 2; outbox — при переходе на прод-критичность.

---

## At-least-once доставка: возможна повторная отправка после падения воркера

- **Дата фиксации:** 2026-12-08
- **Статус:** принятое ограничение, нужен задокументированный контракт с клиентом
- **Зона:** `src/ns/consumers/base.py::process_due`, `_process_one`, `_apply_result`, `_ensure_ack_token`; `src/ns/repositories/delivery.py::claim_due`, `requeue_stuck_sending`

### Суть

Цикл воркера: claim (pending → sending, commit) → вызов шлюза → запись
результата (commit). Если процесс упадёт между успешным ответом шлюза и
commit'ом результата, строка останется в `sending`; reaper через 60 секунд
вернёт её в `pending` (`requeue_stuck_sending`), причём `attempts` не
инкрементится — попытка сознательно не засчитывается. Следующий цикл
отправит доставку повторно.

Дополнительный источник незакрытых транзакций: `_ensure_ack_token`
коммитит посреди обработки доставки (`base.py:190`), а `mark_delivered` —
отдельным коммитом после отправки. Это осознанная цена коротких транзакций,
но окно между send и commit от этого не исчезает.

### Чем подтверждено

`claim_due` не инкрементит `attempts` (`delivery.py:104-141`), а
`requeue_stuck_sending` возвращает `sending → pending`, не трогая счётчик
(`delivery.py:291-315`). Комментарий `base.py:45-49`: «зависшие в sending
строки разбирает reaper». Семантика at-least-once неизбежна: шлюз не
предоставляет транзакционности с нашей БД.

### Что сломается

Дубли push/SMS у пользователя при рестарте воркера в момент отправки
(деплой, OOM-kill). Для SMS это ещё и платный дубль. Частота пропорциональна
частоте рестартов в момент активной отправки.

### Решение / смягчение

`ack_token` стабилен для доставки и коммитится до отправки, поэтому клиент
может дедуплицировать пуши по нему (или по `delivery_id`, который стоит
добавить в payload). Варианты:

- задокументировать контракт: доставка at-least-once, клиент дедуплицирует
  по `ack_token`;
- для FCM использовать collapse-key на стороне провайдера;
- для SMS — сверка по `provider_message_id` или принятие риска.

Полностью устранить без идемпотентности на стороне провайдера нельзя.

---

## Нет rate limiting на эндпоинтах API

- **Дата фиксации:** 2026-12-08
- **Статус:** открыто
- **Зона:** `src/ns/main.py`, `src/ns/api/notifications.py`, `src/ns/api/device.py`, `src/ns/api/device_ack.py`, `docker-compose.yml` (порт 8000 наружу без прокси)

### Суть

Размер payload ограничен (`MAX_PAYLOAD_BYTES = 1 МБ`, `schemas/notification.py:12`)
и TTL ограничен сутками (`MAX_TTL_SECONDS`), но ограничения частоты запросов
нет ни на одном эндпоинте:

- `POST /v1/notifications` и `PUT /v1/devices` защищены только общим
  `X-Internal-Secret` — один секрет на всех клиентов, без per-client квот;
- `POST /v1/notifications/device_ack` публичный по замыслу (токен
  непредсказуем, 256 бит), но не ограничен по частоте.

Дополнительно: нет лимита размера тела на уровне ASGI/сервера. Pydantic
проверяет `payload` уже после того, как uvicorn прочитал и распарсил тело
целиком, поэтому гигантский запрос съест память до валидации.

### Чем подтверждено

В `main.py` нет middleware, в `api/*` нет лимитеров; зависимость от Redis
уже есть (можно строить sliding window/token bucket), в `pyproject.toml`
готовой библиотеки нет. `docker-compose.yml` публикует 8000 напрямую,
без reverse proxy, где можно было бы ограничить размер тела и частоту.

### Что сломается

Один сбойный или злонамеренный клиент с секретом (или шторм ретраев)
заполнит ingest-очередь и БД; `device_ack` можно ддосить (перебор токена
невозможен, но нагрузка на UPDATE по индексу реальна); большое тело
съест память API-процесса до валидации.

### Решение

1. Redis-based rate limit (ключ `user_id`/IP/endpoint, sliding window или
   token bucket) как FastAPI dependency или middleware — Redis уже есть.
2. Лимит размера тела до парсинга: `client_max_body_size` на reverse proxy
   или ASGI-middleware; ответ `413`.
3. Per-client API-ключи с квотами вместо одного общего секрета.

Для MVP достаточно п. 1 + п. 2 на уровне прокси.

---

## APNs-шлюз и мок — решено

- **Дата фиксации:** 2026-12-10
- **Статус:** решено, 2026-12-10 (ветка `feature/apns-mock-server`)
- **Зона:** `src/ns/gateways/apns.py`, `src/ns/gateways/base.py`,
  `src/ns/config.py`, `src/ns/consumers/base.py::_apply_result`
- **Связано с:** план `apns-mock-plan.md`, мок `http://192.168.101.10:8083`

### Суть

`ApnsGateway` был `StubGateway`: не формировал `aps`, не ставил
`mutable-content: 1`, не различал невалидный токен и ошибку конфига. NSE и
`ack_token` на iOS нельзя было проверить.

### Контракт мока (проверено живыми запросами)

- `POST /3/device/{token}`; успех — `200`, пустое тело + `apns-id`.
- Порядок: `apns-id` → auth (`Bearer`, JWT из 3 непустых частей) →
  `apns-topic`/`apns-push-type` → тело → схема (обязательный `aps`) →
  `response_delay_ms` → детерминированные токены → вероятностные фолты → 200.
- `invalid` → 400 `BadDeviceToken`; `dead`/`expired` → 410 `Unregistered`.
- `429`/`503` (+`Retry-After: 1`), 5xx — временные.
- Лимит тела по сырым байтам: 4096, 5120 при `apns-push-type=voip`.

### Решение

- Токен/устройство деактивируется только при `BadDeviceToken`/`Unregistered`:
  в `GatewayResult` добавлен `device_invalid`, `_apply_result` проверяет его.
- FCM выставляет `device_invalid=True` для прежних permanent-кодов — поведение
  e2e не изменилось.
- Остальные постоянные ответы APNs (BadRequest, MissingTopic, MissingPushType,
  PayloadEmpty, InvalidProviderToken, PayloadTooLarge, 404) закрывают доставку,
  но устройство оставляют активным.
- `Retry-After` разбирается общим `parse_retry_after` из `base.py`.

### Замечания

- На запущенном `:8083` ненулевые `APNS_MOCK_ERROR_RATE_*`: на валидных
  токенах возможны случайные 400/410/429/503. Детерминированные тесты — через
  `httpx2.MockTransport` (юнит) или обнуление ставок на моке.
- Токен со слэшем (`%2F`) → `404 Not Found`: ASGI декодирует `%2F` до роутинга.
  Трактуется как permanent без деактивации устройства.
- Мок HTTP/1.1 без TLS: `http2=True` в клиенте включать нельзя.

### Проверка

`uv run pytest tests/ -q` — 115 passed; `uv run mypy .`, `uvx ruff check .` — OK.
