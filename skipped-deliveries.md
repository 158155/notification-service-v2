# План: сохранять пропущенные каналы в `notification_deliveries`

Статус: реализовано, 2026-12-08. Дата плана: 2026-12-07.
Связанные документы: `known_issues.md` (запись «Пропущенные каналы не
попадают в `notification_deliveries`»), `push-pref-plan.md` (`push_enabled`),
`sms-fallback.md`, `new_routes.md`.

## Цель

Сохранять в истории доставок факт пропуска канала: сейчас `ChannelResolver`
возвращает `skipped`, но `FanoutService` только пишет их в лог. В результате
у уведомления может не быть ни одной строки в `notification_deliveries`, а
причина пропуска остаётся только в логах.

Целевое поведение:

- каждый пропущенный канал получает терминальную строку доставки
  (`status = skipped`);
- причина сохраняется в `last_error` (`push_disabled`, `no_device`,
  `disabled_by_prefs`);
- `attempts = 0`, `ack_token = NULL`, шлюз не вызывается, воркер такую строку
  не claim'ит;
- для `push_disabled` создаётся отдельная строка на каждое выключенное
  устройство;
- при смешанных устройствах включённые получают обычные push-доставки, а
  выключенные — отдельные skipped-строки;
- `Notification.status` по-прежнему остаётся `failed` по TTL, если успешной
  доставки нет: enum не расширяем;
- повторный fanout не создаёт дублей.

Схема БД уже поддерживает всё необходимое: `delivery_status` содержит
`skipped`, есть `last_error`, а уникальный индекс
`(notification_id, coalesce(device_id, 0), channel)` покрывает и
per-device, и channel-level строки. Новая миграция не нужна.

## Что есть сейчас

- `SkippedChannel` (`src/ns/services/channel_resolver.py`) содержит только
  `channel` и `reason`; `device_id` отсутствует.
- `ChannelResolver`:
  - проверяет `disabled_by_prefs` раньше устройств;
  - для push-канала без активных устройств возвращает `no_device`;
  - для push-канала, где все активные устройства с `push_enabled=false`,
    возвращает `push_disabled`;
  - для `disabled_by_prefs` и `no_device` создаёт одну запись на канал.
- `FanoutService` (`src/ns/consumers/fanout.py`) логирует `resolved.skipped`
  и создаёт `DeliverySpec` только из `resolved.targets`. Если таргетов нет,
  в БД не появляется ни одной доставки.
- `DeliverySpec` (`src/ns/repositories/delivery.py`) содержит `channel`,
  `device_id`, `is_fallback`, `delay_seconds`; `insert_for_fanout` всегда
  создаёт `pending`-доставку и генерирует `ack_token` для push.
- Reaper (`src/ns/services/expiry.py`) считает успехом только
  `provider_accepted`/`client_acked`; `skipped` успехом не считается.
  `fail_pending_by_notification` трогает только `pending`/`sending`.
- `push_enabled=false` — полный запрет push на устройство; глобальные
  `user_channel_preferences` сильнее device-toggle.

## Ключевые решения

1. **`Notification.status` не меняем.**
   Enum не расширяем. Если успешной доставки нет, reaper по-прежнему ставит
   `failed`; причина теперь видна в `notification_deliveries.last_error`.

2. **Гранулярность — на устройство.**
   `push_disabled` создаёт skipped-строку на каждое активное выключенное
   устройство. Это нужно для аналитики: у каждого зарегистрированного
   устройства должна быть отметка о доставке.

3. **Все причины пропуска сохраняются.**
   `push_disabled`, `no_device`, `disabled_by_prefs`.

4. **`no_device` — channel-level строка.**
   Устройств нет, поэтому одна строка на канал с `device_id = NULL`.

5. **`disabled_by_prefs` — по активным устройствам канала.**
   Если у канала есть активные устройства — по строке на каждое устройство
   (независимо от `push_enabled`, потому что prefs сильнее). Если устройств
   нет — одна channel-level строка с `device_id = NULL`.
   Для `sms` устройств нет, поэтому всегда одна строка с `device_id = NULL`.

6. **Смешанные устройства не схлопываются.**
   Включённые устройства получают обычные push-доставки, выключенные —
   отдельные skipped-строки. Fallback при этом остаётся отложенным, если есть
   хотя бы один push-таргет.

7. **Вставка только через `insert_for_fanout`.**
   Skipped-строки создаются в той же транзакции и тем же `ON CONFLICT`, что и
   обычные доставки. Повторный fanout не создаёт дублей и не публикует kick.

8. **Skipped-строка терминальная.**
   `status = skipped`, `attempts = 0`, `last_error = reason`,
   `ack_token = NULL`, `ack_token_expires_at = NULL`, `is_fallback = false`.
   Воркер её не claim'ит, ack по ней невозможен, kick не публикуется.

9. **Fallback с выключенным prefs тоже сохраняется.**
   Если fallback-канал отключён в `user_channel_preferences`, создаётся
   skipped-строка с `disabled_by_prefs`. Сейчас fallback — это `sms`, поэтому
   строка channel-level (`device_id = NULL`).

10. **Fallback, не созданный из-за короткого TTL, не меняем.**
    Текущий лог `fallback_not_scheduled_ttl_too_short` остаётся отдельным
    случаем: это не пропуск канала резолвером, а решение fanout по времени
    жизни уведомления. В рамках этой задачи строку для него не создаём.

## Схема данных

Миграция не нужна. Используются существующие поля:

- `notification_deliveries.status = 'skipped'`;
- `notification_deliveries.last_error = <reason>`;
- `notification_deliveries.attempts = 0`;
- `notification_deliveries.device_id` — устройство или `NULL`;
- `notification_deliveries.ack_token = NULL`;
- `notification_deliveries.next_attempt_at = now()` (значение не важно, строка
  терминальная).

## Изменения по файлам

### `src/ns/services/channel_resolver.py`

- Добавить `device_id: int | None = None` в `SkippedChannel`.
- Обновить docstring: skipped теперь не только для логов.
- Для `disabled_by_prefs` определять платформу канала и активные устройства:
  - канал без устройств (`sms`) — одна запись с `device_id=None`;
  - push-канал с активными устройствами — запись на каждое устройство;
  - push-канал без активных устройств — одна запись с `device_id=None`.
- Для `no_device` оставить одну запись на канал с `device_id=None`.
- Для `push_disabled` создавать запись на каждое активное устройство с
  `push_enabled=false`, а не одну на канал.
- Для смешанного случая: включённые устройства добавлять в `targets`,
  выключенные — в `skipped` с их `device_id`.
- Fallback при `disabled_by_prefs` пропускать через ту же логику, что и
  обычный канал (сейчас это даст одну `sms`-строку с `device_id=None`).
- `has_push_target` по-прежнему считать только по `targets`, не по `skipped`.

Пример целевой структуры:

```python
@dataclass(frozen=True, slots=True)
class SkippedChannel:
    channel: DeliveryChannel
    reason: SkippedReason
    device_id: int | None = None
```

Пример цикла:

```python
for channel in rule.channels:
    platform = PLATFORM_BY_CHANNEL.get(channel)

    if channel in disabled:
        skipped.extend(
            await self._skipped_for_channel(
                user_id=user_id,
                channel=channel,
                reason=SkippedReason.DISABLED_BY_PREFS,
            )
        )
        continue

    if platform is None:
        targets.append(ResolvedTarget(channel=channel, device_id=None))
        continue

    devices = await self._devices.get_active_by_user(user_id, platform)
    if not devices:
        skipped.append(SkippedChannel(channel=channel, reason=SkippedReason.NO_DEVICE))
        continue

    for device in devices:
        if device.push_enabled:
            targets.append(ResolvedTarget(channel=channel, device_id=device.id))
        else:
            skipped.append(
                SkippedChannel(
                    channel=channel,
                    reason=SkippedReason.PUSH_DISABLED,
                    device_id=device.id,
                )
            )
```

`_skipped_for_channel` — небольшой helper:

```python
async def _skipped_for_channel(
    self,
    *,
    user_id: int,
    channel: DeliveryChannel,
    reason: SkippedReason,
) -> list[SkippedChannel]:
    platform = PLATFORM_BY_CHANNEL.get(channel)
    if platform is None:
        return [SkippedChannel(channel=channel, reason=reason)]

    devices = await self._devices.get_active_by_user(user_id, platform)
    if not devices:
        return [SkippedChannel(channel=channel, reason=reason)]

    return [
        SkippedChannel(channel=channel, reason=reason, device_id=device.id) for device in devices
    ]
```

### `src/ns/repositories/delivery.py`

- Добавить в `DeliverySpec` поле `skipped_reason: str | None = None`.
- В `insert_for_fanout` различать обычную и skipped-строку:
  - `status`: `SKIPPED` для skipped, иначе `PENDING`;
  - `attempts`: `0` для skipped;
  - `last_error`: `skipped_reason` для skipped;
  - `ack_token` и `ack_token_expires_at`: `None` для skipped;
  - `is_fallback`: `False` для skipped;
  - `next_attempt_at`: `now()` для skipped, иначе существующая логика с
    `delay_seconds`.
- `ON CONFLICT DO NOTHING` и `RETURNING` оставить без изменений.
- Существующий `mark_skipped` для worker guard не меняется.

Пример:

```python
@dataclass(frozen=True, slots=True)
class DeliverySpec:
    channel: DeliveryChannel
    device_id: int | None
    is_fallback: bool = False
    delay_seconds: int = 0
    skipped_reason: str | None = None
```

```python
is_skipped = target.skipped_reason is not None
is_push = target.channel in _PUSH_CHANNELS

rows.append(
    {
        "notification_id": notification_id,
        "channel": target.channel,
        "device_id": target.device_id,
        "status": DeliveryStatus.SKIPPED if is_skipped else DeliveryStatus.PENDING,
        "is_fallback": False if is_skipped else target.is_fallback,
        "attempts": 0,
        "last_error": target.skipped_reason,
        "next_attempt_at": (
            func.now() if is_skipped else func.now() + timedelta(seconds=target.delay_seconds)
        ),
        "ack_token": (None if is_skipped or not is_push else secrets.token_hex(32)),
        "ack_token_expires_at": (None if is_skipped or not is_push else expires_at),
    }
)
```

### `src/ns/consumers/fanout.py`

- После формирования `specs` из `resolved.targets` добавить skipped-строки:

```python
specs.extend(
    DeliverySpec(
        channel=skipped.channel,
        device_id=skipped.device_id,
        skipped_reason=skipped.reason.value,
    )
    for skipped in resolved.skipped
)
```

- Логирование `fanout_channel_skipped` сохранить; по возможности добавить
  `device_id`, чтобы отличать строки одного канала.
- В цикле публикации не отправлять kick для skipped:

```python
for delivery in created:
    if delivery.status is DeliveryStatus.SKIPPED:
        continue
    if delivery.is_fallback:
        continue
    await self._broker.publish(...)
```

- В `fanout_completed` оставить `created` и `skipped`; при желании добавить
  `created_skipped`, чтобы отличать skipped-строки от реальных доставок.
- `notification.status = FANOUT_DONE` не меняется: уведомление закроется по
  TTL через reaper.

### `src/ns/services/expiry.py`

Изменений не требуется. Нужно только зафиксировать тестами, что:

- `skipped` не входит в `SUCCESS_DELIVERY_STATUSES`;
- уведомление с одними skipped-строками получает `failed`;
- `fail_pending_by_notification` не трогает skipped-строки.

### `src/ns/consumers/base.py`

Изменений не требуется. Worker guard уже вызывает `mark_skipped` с
`push_disabled`; можно заменить литерал на `SkippedReason.PUSH_DISABLED.value`,
если хочется убрать дублирование строки.

### Документация

- `known_issues.md` — после реализации перевести запись в статус
  «реализовано» и описать фактическое поведение.
- `README.md` — кратко упомянуть, что пропущенные каналы видны в
  `notification_deliveries` со статусом `skipped`.
- `tests/readme_tests.md` — добавить новые сценарии и обновить количество
  тестов.

## Поведение по сценариям

| Сценарий | Результат |
|---|---|
| `order_shipped`, все устройства `push_enabled=false` | skipped-строка на каждое выключенное устройство; уведомление `failed` по TTL |
| `order_shipped`, одно устройство включено, одно выключено | push на включённое + skipped на выключенное |
| `order_shipped`, устройств нет | одна skipped-строка на push-канал, `device_id=NULL`, reason `no_device` |
| `push_android` выключен в prefs, есть два активных android-устройства | две skipped-строки, reason `disabled_by_prefs` |
| `push_android` выключен в prefs, устройств нет | одна skipped-строка, `device_id=NULL`, reason `disabled_by_prefs` |
| `order_ready`, push включён, `sms` выключен в prefs | push-доставка + skipped `sms` с `device_id=NULL`, reason `disabled_by_prefs` |
| Повторный fanout того же уведомления | новых строк нет, дублей нет |
| Reaper после TTL | уведомление `failed`, skipped-строки не меняются |
| Fallback не создан из-за короткого TTL | поведение не меняется, строка не создаётся |

## Тесты

### Обновить существующие тесты

Новые skipped-строки меняют количество доставок в тестах, где событие
содержит push-каналы без устройств или выключенные устройства. Нужно
проверить и обновить как минимум:

- `tests/test_consumers_e2e.py::test_full_pipeline_happy_path` — появляется
  `push_ios`/`no_device` skipped-строка;
- `test_push_payload_contains_ack_token` — аналогично;
- `test_retry_exhaustion_marks_failed` — skipped-строки не должны участвовать
  в проверке исчерпания попыток;
- `test_fallback_becomes_primary_without_push` — появляются `no_device`
  строки для push-каналов;
- `test_push_disabled_sends_sms_immediately` — появляются `push_disabled` и
  `no_device` строки;
- `test_mixed_push_enabled_devices_keep_fallback` — появляется skipped-строка
  выключенного устройства и `no_device` для второго push-канала.

Рекомендация: в существующих проверках фильтровать доставки по
`status`/`channel` (например, исключать `SKIPPED`), а не подгонять точное
количество строк. Точные проверки skipped-строк вынести в новые тесты.

### Новые тесты

В `tests/test_consumers_e2e.py`:

- `test_push_only_event_persists_skipped_per_device` — `order_shipped`, два
  устройства с `push_enabled=false`: две строки `skipped`, reason
  `push_disabled`, `attempts=0`, `ack_token IS NULL`, kick не публиковался;
- `test_mixed_devices_persist_push_and_skipped` — одно устройство включено,
  одно выключено: push `provider_accepted` на включённое + `skipped` на
  выключенное;
- `test_no_device_persists_channel_level_skipped` — нет устройств:
  одна строка на push-канал, `device_id IS NULL`, reason `no_device`;
- `test_disabled_by_prefs_persists_per_device_skipped` — prefs выключают
  push-канал, есть два активных устройства: две строки
  `disabled_by_prefs`;
- `test_disabled_by_prefs_without_devices_persists_channel_level_skipped` —
  prefs выключают push-канал, устройств нет: одна строка с `device_id=NULL`;
- `test_disabled_fallback_persists_skipped` — `order_ready`, `sms` выключен в
  prefs: push-доставка + skipped `sms` с `device_id=NULL`;
- `test_skipped_rows_are_idempotent` — повторный `insert_for_fanout` или
  повторный `FanoutService.process` не создаёт дублей;
- `test_reaper_marks_failed_with_only_skipped` — уведомление только со
  skipped-строками по TTL получает `failed`;
- `test_skipped_rows_not_claimed_by_worker` — `claim_due`/воркер не забирает
  строки в `skipped`.

## Проверка

```bash
uv run pytest tests/ -q
uv run ruff check .
uv run mypy .
```

Фактический результат: `83 passed`, `ruff check .` и `mypy .` — без ошибок.
Отдельно consumer-набор: `18 passed`.

Миграция не требуется. Дополнительно можно прогнать:

```bash
uv run alembic check
```

## Что не входит в задачу

- Новый статус `NotificationStatus` и немедленный `failed` вместо ожидания TTL.
- Сохранение skipped-строки для fallback, не созданного из-за короткого TTL.
- Повторный запуск/requeue skipped-доставок.
- Отдельный API или отчёт по пропущенным каналам.
- Изменение правил маршрутизации и семантики `push_enabled`.
- Агрегация `Notification.status` по доставкам (долг №4).

## Порядок работ

1. `SkippedChannel.device_id` и per-device skipped в `ChannelResolver`.
2. `DeliverySpec.skipped_reason` и запись `SKIPPED` в `insert_for_fanout`.
3. Передача skipped-строк из `FanoutService` в `insert_for_fanout`,
   исключение kick для skipped.
4. Обновление существующих тестов и добавление новых сценариев.
5. `known_issues.md`, `README.md`, `tests/readme_tests.md`.
6. `pytest`, `ruff`, `mypy`.
