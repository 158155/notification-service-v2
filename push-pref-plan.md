# План: `push_enabled` на устройстве и немедленный SMS-fallback

Статус: реализовано, 2026-12-07 (миграция `0f69e67dbfb7`). Дата: 2026-12-02.
Связанные документы: `sms-fallback.md` (каскад push → SMS), `new_routes.md`
(регистрация устройства и `device_ack`).

## Цель

Дать клиенту возможность сообщать серверу, что push на этом устройстве
выключен пользователем. Если push выключен, сервис не должен создавать и
отправлять push-доставку, а SMS-fallback должен уходить сразу, не ожидая
задержки и `client_acked`.

Целевое поведение:

- мобильное приложение при выходе на foreground отправляет
  `PUT /v1/devices` с токеном и `push_enabled`;
- при `push_enabled=false` push-доставки на это устройство не создаются;
- если после фильтрации не осталось ни одного push-таргета, SMS создаётся
  сразу как обычный канал (`is_fallback=false`, delay 0);
- если есть хотя бы одно устройство с `push_enabled=true`, push идёт на него,
  а SMS остаётся отложенным fallback'ом;
- выключение push не деактивирует устройство и не теряет токен: при
  включении обратно push возобновляется без переустановки приложения.

## Что есть сейчас

- `devices` хранит `push_token`, `platform`, `app_version`, `is_active`,
  `last_seen_at`. `is_active` — это валидность токена: воркер гасит устройство
  при постоянной ошибке шлюза.
- `PUT /v1/devices` делает UPSERT по `push_token`; приложение уже вызывает его
  при запуске/выходе на foreground.
- `ChannelResolver` (`src/ns/services/channel_resolver.py`) пересекает
  `rules ∩ prefs ∩ devices`. Для push-канала он берёт все активные устройства
  платформы; если их нет — `skipped` с причиной `no_device`.
- `UserChannelPreference` — это глобальная настройка пользователя по каналу
  (`push_android` / `push_ios` / `sms`), а не настройка конкретной установки.
- SMS-fallback уже умеет немедленный режим: если push-таргетов нет,
  `ChannelResolver` делает fallback обычным каналом с `delay_seconds=0`.
- `ChannelWorker._process_one` перед отправкой проверяет TTL и `client_acked`,
  но не проверяет пользовательскую настройку push на устройстве.

## Ключевые решения

1. **Настройка хранится на устройстве, а не на пользователе.**
   Новое поле `devices.push_enabled` (boolean, default `true`). Push-токен —
   это конкретная установка; пользователь может выключить push на планшете,
   но оставить на телефоне.
2. **Расширяем существующий `PUT /v1/devices`, отдельный PATCH не нужен.**
   Приложение и так вызывает PUT на foreground и может передать `push_enabled`
   в том же запросе. Дополнительный эндпоинт усложнил бы контракт и авторизацию
   без выгоды.
3. **`push_enabled` в запросе опционален.**
   Это обратная совместимость со старыми версиями приложения:
   - создание устройства без поля → `true`;
   - обновление без поля → текущее значение сохраняется;
   - обновление с полем → значение перезаписывается.
   Так старый клиент не сбросит случайно выключенный push.
4. **`push_enabled` и `is_active` — разные вещи.**
   `is_active=false` — токен невалиден (ответ шлюза), устройство не участвует
   в fanout. `push_enabled=false` — пользовательский выбор, токен остаётся
   валидным. При выключении push мы **не** трогаем `is_active`.
   `push_enabled=false` — полный запрет push-отправок на это устройство,
   а не только скрытие уведомления.
5. **Фильтрация в резолвере, а не в воркере.**
   `ChannelResolver` не создаёт push-таргеты для устройств с
   `push_enabled=false`. Это сразу даёт нужную семантику: если все устройства
   выключены, push-таргетов нет и существующая логика делает SMS немедленной.
6. **Новая причина skip для наблюдаемости.**
   `SkippedReason.PUSH_DISABLED = "push_disabled"`. В логах
   `fanout_channel_skipped` будет видно, что push не создан из-за настройки,
   а не из-за отсутствия устройства.
7. **Worker guard как страховка от гонки.**
   Между fanout и отправкой пользователь может выключить push. В
   `ChannelWorker._process_one` перед отправкой push-доставки проверяем
   `device.push_enabled`; если выключен — `mark_skipped` с причиной
   `push_disabled`, шлюз не вызываем. Это не отменяет уже запланированную
   SMS, но гарантирует отсутствие push-попытки.
8. **Глобальные `UserChannelPreference` остаются как есть.**
   Если пользователь выключил `push_android` глобально, резолвер вообще не
   смотрит на устройства этого канала. `push_enabled` — более тонкая
   настройка уровня установки. Глобальный выключатель сильнее device-toggle.
9. **Устройства независимы; выключение на одном не запускает fallback.**
   Если у пользователя два устройства, одно с `push_enabled=false`, другое
   с `true`, push идёт на включённое, SMS остаётся отложенным fallback'ом.
   Выключение push на одном устройстве не означает «шлём SMS немедленно»:
   fallback становится немедленным только когда push-таргетов не осталось.
10. **Изменение настройки после fanout не перепланирует SMS.**
    Если push выключили уже после создания доставок, worker пропустит push,
    но отложенная SMS уйдёт по исходному `next_attempt_at`. Немедленный
    перевод fallback в `now()` — отдельное усложнение, в MVP не входит.

## API

### `PUT /v1/devices`

Заголовок `X-Internal-Secret` обязателен (как сейчас).

```json
{
  "user_id": 1,
  "platform": "android",
  "token": "<push-token>",
  "app_version": "1.4.2",
  "push_enabled": false
}
```

Поле `push_enabled` опционально:

| Ситуация | Результат |
|---|---|
| новое устройство, поле не передано | `push_enabled=true` |
| новое устройство, `push_enabled=false` | `push_enabled=false` |
| существующее, поле не передано | значение не меняется |
| существующее, `push_enabled=true/false` | значение перезаписывается |

Ответ `200` дополняется полем `push_enabled`, чтобы клиент мог проверить
сохранённое состояние:

```json
{
  "device_id": 10,
  "user_id": 1,
  "platform": "android",
  "is_active": true,
  "push_enabled": false,
  "last_seen_at": "2026-12-02T12:00:00Z"
}
```

### Почему не PATCH

- `PATCH /v1/devices/{device_id}` требует знать `device_id` на клиенте;
  сейчас естественный ключ — `push_token`.
- `PATCH /v1/devices` по токену — второй контракт с той же авторизацией,
  который всё равно надо вызывать вместе с PUT на foreground.
- Отдельный `POST /v1/devices/push-state` — то же самое плюс лишний роут.

## Схема БД

Новая миграция, `down_revision = "56d0915773a0"` (текущий head):

```python
op.add_column(
    "devices",
    sa.Column(
        "push_enabled",
        sa.Boolean(),
        nullable=False,
        server_default=sa.true(),
    ),
)
```

`downgrade()` — `op.drop_column("devices", "push_enabled")`.

Модель `Device`:

```python
push_enabled: Mapped[bool] = mapped_column(
    Boolean,
    nullable=False,
    default=True,
    server_default=true(),
)
```

Индекс не нужен: резолвер и так фильтрует по `user_id`/`platform`/`is_active`,
а `push_enabled` — дешёвый фильтр на нескольких строках пользователя.

## Изменения по файлам

### `src/ns/db/models.py`

- Импортировать `true` из `sqlalchemy`.
- Добавить `Device.push_enabled` (см. выше).

### `src/ns/schemas/device.py`

- `DeviceRegisterRequest`: `push_enabled: bool | None = None`.
- `DeviceRegisterResponse`: `push_enabled: bool`.

### `src/ns/repositories/device.py`

`upsert` принимает `push_enabled: bool | None`:

```python
async def upsert(
    self,
    *,
    user_id: int,
    platform: DevicePlatform,
    push_token: str,
    app_version: str | None,
    push_enabled: bool | None = None,
) -> Device:
    values = {
        "user_id": user_id,
        "platform": platform,
        "push_token": push_token,
        "app_version": app_version,
        "is_active": True,
        "last_seen_at": func.now(),
        "push_enabled": True if push_enabled is None else push_enabled,
    }
    update_set = {
        "user_id": user_id,
        "platform": platform,
        "app_version": app_version,
        "is_active": True,
        "last_seen_at": func.now(),
    }
    if push_enabled is not None:
        update_set["push_enabled"] = push_enabled

    stmt = (
        pg_insert(Device)
        .values(**values)
        .on_conflict_do_update(
            index_elements=[Device.push_token],
            set_=update_set,
        )
        .returning(Device)
    )
    return (await self._session.execute(stmt)).scalar_one()
```

### `src/ns/api/device.py`

Передать `push_enabled=body.push_enabled` в `DeviceRepository.upsert`.

### `src/ns/services/channel_resolver.py`

- Добавить `SkippedReason.PUSH_DISABLED = "push_disabled"`.
- В цикле по push-каналам:

```python
devices = await self._devices.get_active_by_user(user_id, platform)
if not devices:
    skipped.append(
        SkippedChannel(channel=channel, reason=SkippedReason.NO_DEVICE)
    )
    continue

enabled = [device for device in devices if device.push_enabled]
if not enabled:
    skipped.append(
        SkippedChannel(channel=channel, reason=SkippedReason.PUSH_DISABLED)
    )
    continue

targets.extend(
    ResolvedTarget(channel=channel, device_id=device.id)
    for device in enabled
)
```

`DeviceRepository.get_active_by_user` менять не нужно: он по-прежнему отдаёт
все активные устройства, а решение о push принимает резолвер.

### `src/ns/consumers/base.py`

После проверок TTL и `client_acked`, до `_recipient`:

```python
if delivery.device_id is not None:
    device = await DeviceRepository(session).get_by_id(delivery.device_id)
    if device is not None and not device.push_enabled:
        await repo.mark_skipped(
            delivery.id,
            reason="push_disabled",
        )
        logger.info(
            "delivery_skipped",
            delivery_id=delivery.id,
            notification_id=delivery.notification_id,
            channel=self._channel.value,
            reason="push_disabled",
        )
        return
```

`_recipient` затем повторно возьмёт устройство, но это `session.get` из identity
map — лишнего запроса не будет.

### Документация

- `README.md` — поле `push_enabled` в примере `PUT /v1/devices` и абзац о
  немедленном SMS при выключенном push.
- `tests/readme_tests.md` — новые сценарии.
- `known_issues.md` — отдельная запись не нужна; это штатная фича.

## Поведение по сценариям

| Сценарий | Результат |
|---|---|
| Одно устройство, `push_enabled=true` | push сразу; SMS отложенный fallback |
| Одно устройство, `push_enabled=false` | push-доставки нет; SMS сразу, `is_fallback=false` |
| Два устройства, оба `true` | push на оба; SMS отложенный fallback |
| Два устройства, одно `false`, одно `true` | push только на включённое; SMS отложенный fallback |
| Все устройства `false` | push-доставок нет; SMS сразу |
| `push_enabled=false` + SMS выключен в prefs | доставок нет; уведомление закроется по TTL |
| Старый клиент не присылает поле | существующее значение сохраняется, новое устройство → `true` |
| Push выключили после fanout, до отправки | worker помечает push `skipped`, SMS уходит по исходной задержке |
| Постоянная ошибка шлюза | устройство `is_active=false`; `push_enabled` не меняется |

## Тесты

### `tests/test_device_routes_e2e.py`

- `test_put_device_creates_with_push_disabled` — создание с
  `push_enabled=false`: ответ и БД содержат `false`.
- `test_put_device_defaults_push_enabled_true` — создание без поля → `true`.
- `test_put_device_preserves_push_enabled_when_omitted` — выключили, затем
  повторный PUT без поля → остаётся `false`.
- `test_put_device_updates_push_enabled` — повторный PUT с `true` → `true`.

### `tests/test_consumers_e2e.py`

- `test_push_disabled_sends_sms_immediately` — устройство с
  `push_enabled=false`, событие `order_paid`, `sms_fallback_delay_seconds=30`;
  в БД одна SMS-доставка `is_fallback=false`, `provider_accepted`, push нет.
- `test_mixed_push_enabled_devices_keep_fallback` — два устройства одной
  платформы, одно выключено; push только на включённое, SMS создана как
  fallback (`is_fallback=true`).
- `test_worker_skips_push_when_disabled` — вручную создать push-доставку для
  выключенного устройства, запустить `ChannelWorker`; доставка `skipped`,
  reason `push_disabled`, шлюз не вызывался.

### Правки существующих тестов

- `_seed_device` в `tests/test_consumers_e2e.py` — параметр
  `push_enabled: bool = True`.
- `_seed_delivery`/`_seed_push_with_fallback` в
  `tests/test_device_routes_e2e.py` — при необходимости создавать устройство
  с `push_enabled`.

## Проверка

```bash
uv run pytest tests/ -q
uv run ruff check .
uv run mypy .
```

Плюс обязательный цикл миграции:

```bash
uv run alembic upgrade head
uv run alembic downgrade -1
uv run alembic upgrade head
uv run alembic check
```

Фактический результат: `76 passed`, `ruff check .` и `mypy .` — OK.
Миграция: `0f69e67dbfb7_add_push_enabled_to_devices_py.py`,
`down_revision = "56d0915773a0"`.

## Что не входит в задачу

- Отдельная история изменений настройки (audit log).
- Мгновенный перевод уже запланированной SMS в `now()` при выключении push
  после fanout.
- Разделение push на транзакционные/маркетинговые: сервер не знает категорию,
  `push_enabled=false` выключает все push.
- Data-only push и отдельный контракт для фоновых уведомлений.
- Агрегация `Notification.status` по доставкам (долг №4).

## Порядок работ

1. Миграция `devices.push_enabled` + модель.
2. Схема и репозиторий: опциональное поле в UPSERT.
3. API `PUT /v1/devices` + ответ.
4. Резолвер: `PUSH_DISABLED` и фильтрация устройств.
5. Worker guard.
6. Тесты.
7. README/readme_tests.

## Подтверждённые решения (2026-12-02)

1. **Устройства независимы.** Выключение push на одном устройстве не
   запускает немедленный SMS, пока есть другое устройство с включённым push.
2. **`push_enabled=false` — полный запрет push** на это устройство, а не
   только скрытие уведомления.
3. **Гонка fanout → send:** уже запланированная SMS не переводится в `now()`;
   она уходит по исходной задержке.
4. **Старые клиенты:** отсутствие поля сохраняет текущее значение; новое
   устройство получает `true`.
5. **Глобальные prefs сильнее:** `user_channel_preferences.push_*=false`
   отключает push независимо от device-toggle.
6. **`push_enabled` возвращается в ответе** `PUT /v1/devices` для диагностики
   и проверки сохранённого состояния на клиенте.
