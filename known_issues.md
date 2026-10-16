# Known issues

Регистр архитектурных решений и проблем, которые нельзя закрыть одной правкой кода.
Каждая запись: что не так, чем подтверждено, когда чинить, как именно.

---

## PG ENUM вместо VARCHAR + CHECK

- **Дата фиксации:** 2026-10-16
- **Статус:** отложено сознательно, не баг
- **Зона:** `src/ns/db/models.py`, функция `sa_enum()`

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

### Способ решения

В `sa_enum()` добавить `native_enum=False, create_constraint=True`:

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

DDL при этом (проверено, работает с текущим `NAMING_CONVENTION`):

```sql
CREATE TABLE t (
    id SERIAL NOT NULL,
    ch VARCHAR(8),
    CONSTRAINT pk_t PRIMARY KEY (id),
    CONSTRAINT ck_t_delivery_channel CHECK (ch IN ('sms', 'push_ios'))
);
```

Имя CHECK-констрейнта SQLAlchemy выводит сам из секции `"ck"` в `NAMING_CONVENTION`,
руками прописывать не нужно.

Миграцию `init` после этого нужно перегенерировать:

```bash
rm migrations/versions/*_init.py
alembic revision --autogenerate -m "init"
alembic upgrade head
alembic check        # ожидаем "No new upgrade operations detected"
```

### Когда делать

Пока не применена ни одна миграция к постоянной базе — то есть сейчас.
После первого деплоя это уже миграция данных, и чем дольше откладывать, тем
дороже.

### Цена решения

Не бесплатно, поэтому решение отложено, а не принято сразу:

- добавление значения в `CHECK` требует `DROP CONSTRAINT` + `ADD CONSTRAINT`
  со сканом таблицы под `ACCESS EXCLUSIVE`. В PG 12+ обходится через
  `ADD CONSTRAINT ... NOT VALID` + `VALIDATE CONSTRAINT`, чтобы не блокировать запись;
- Alembic `ALTER` для констрейнта тоже не генерирует, писать руками.

Сравни с пересозданием типа на горячей таблице — несоизмеримо дешевле.

---

## `downgrade()` не удаляет нативные PG ENUM-типы

- **Дата фиксации:** 2026-10-16
- **Статус:** решено, 2026-10-16. Запись сохранена как рецепт — пригодится для будущих миграций
- **Зона:** каждая миграция, создающая или удаляющая enum-колонки
- **Связано с:** «PG ENUM вместо VARCHAR + CHECK» — это симптом той же причины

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

## Отложенные архитектурные вопросы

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
