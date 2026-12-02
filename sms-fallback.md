# План: SMS fallback (каскад push → SMS)

Статус: план, не реализовано. Дата: 2026-12-01.
Связанная запись: `known_issues.md` → «SMS отправляется параллельно с push —
каскадный fallback не реализован».
Смежные долги: агрегация `Notification.status` (долг №4), статус `CLIENT_ACKED`.

## Цель

Отправлять SMS не параллельно с push, а как **младший канал**: только если push
не подтверждён клиентом за отведённое время. Сейчас fanout создаёт доставки на
все каналы сразу, и успех push никак не влияет на SMS. Для платного канала это
расточительно.

Целевое поведение:

- push-доставки создаются и отправляются сразу;
- SMS-доставка создаётся отложенной (`next_attempt_at = now() + delay`) и **не
  публикуется kick'ом**;
- если до наступления срока пришёл `client_acked` по любой push-доставке —
  отложенная SMS отменяется (`status = skipped`);
- если подтверждения нет — SMS забирается воркером в срок и отправляется;
- если push-устройств нет или push отключён пользователем — SMS отправляется
  сразу как обычный (не fallback) канал.

## Что есть сейчас

- `config/routing_rules.yaml`: у события плоский список `channels`, без
  приоритетов.
- `ChannelResolver` (`src/ns/services/channel_resolver.py`) пересекает
  `rules ∩ prefs ∩ devices`, у SMS `device_id = NULL`.
- `FanoutService` (`src/ns/consumers/fanout.py`) создаёт все доставки
  `pending` с `next_attempt_at = now()` и публикует kick на каждую.
- `ChannelWorker` (`src/ns/consumers/base.py`) разбирает доставки каналов
  независимо; `provider_accepted` не влияет на другие каналы.
- `ack_token` генерируется для push и передаётся в payload; `POST
  /v1/notifications/device_ack` переводит доставку в `client_acked`
  (`ack_by_token`). Это уже готовый клиентский confirm-канал.
- `DeliveryStatus.SKIPPED` объявлен, но нигде не используется.
- `Notification.expires_at` — generated column; reaper закрывает протухшие
  уведомления и переводит их `pending/sending` доставки в `failed`.

## Ключевые решения

1. **Триггер отмены — `client_acked`, не `provider_accepted`.**
   `provider_accepted` означает «шлюз принял», а не «пользователь увидел».
   Отменять платную SMS по приёму пуша провайдером нельзя. Это соответствует
   рекомендации из `known_issues.md`. Единственный корректный автоматический
   триггер в текущей модели — клиентский ack по `ack_token`.
2. **Триггер отправки — истечение задержки без `client_acked`.**
   Если push принят шлюзом, но клиент не подтвердил — SMS всё равно уходит.
   Это цена отсутствия гарантии доставки push до устройства.
3. **Две точки отмены: событие + момент отправки.**
   - `device_ack` при ack'е сразу переводит `pending` fallback-доставки в
     `skipped` (в той же транзакции);
   - воркер перед отправкой fallback-доставки повторно проверяет наличие
     `client_acked` уведомления. Это закрывает гонку «ack пришёл после claim,
     но до send».
4. **Fallback — свойство доставки, а не вычисление из правил в рантайме.**
   Новое поле `notification_deliveries.is_fallback`. По нему отмена и
   send-time guard отличают плановую SMS от независимой/операторски
   перезапущенной.
5. **SMS без push-таргета — не fallback.**
   Если push-каналов в таргетах нет (нет устройств, push выключен), резолвер
   делает SMS обычной немедленной доставкой. Ждать нечего.
6. **Правила расширяются, а не ломаются.** Остаётся `channels` (параллельные
   каналы) и добавляется опциональный `fallback` (один канал + задержка).
   События без `fallback` работают как раньше.
7. **Задержка: глобальный дефолт в `Settings`, опциональный override в
   правиле.** Это позволяет менять тайминг без правки YAML и легко
   переопределять его в тестах.
8. **Агрегация `Notification.status` в эту фичу не входит.** Решения каскада
   принимаются по статусам доставок, а не по родителю. Раннее выставление
   `NotificationStatus.DELIVERED` (по `provider_accepted`) опасно: reaper
   перестанет закрывать такое уведомление, и `pending` fallback-SMS может
   «осиротеть» и уйти после TTL. Родительский статус остаётся долгом №4.
9. **Ранний выпуск SMS при терминальном падении push — не в MVP.**
   Если push упал постоянно (невалидный токен), SMS подождёт общий дедлайн.
   Это осознанное упрощение; см. «Что не входит».
10. **Задержка обязана быть меньше TTL уведомления.** Иначе fallback не имеет
    смысла. Fanout клампит задержку остатком жизни уведомления и не создаёт
    fallback, если жить осталось меньше ~1 c. Это защита от отправки SMS после
    `expires_at`.

### Критическая зависимость от клиентов

`client_acked` приходит только если клиент/NSE реально вызывает
`/v1/notifications/device_ack`. Если клиенты этого не делают, `client_acked`
не наступает никогда, и SMS будет уходить **всегда** после задержки — то есть
поведение станет «отложенный параллельный канал», а не fallback. Это нужно
подтвердить у продукта/клиентской команды до включения на проде. Отдельная
настройка триггера (`client_acked` vs таймаут после `provider_accepted`) в
план не заложена, чтобы не плодить неверные семантики.

## Схема БД

Новая миграция (down_revision `fffdf9fd748b`):

```python
op.add_column(
    "notification_deliveries",
    sa.Column("is_fallback", sa.Boolean(), nullable=False, server_default=sa.false()),
)
```

`downgrade()` — `op.drop_column("notification_deliveries", "is_fallback")`.

Модель `NotificationDelivery`:

```python
is_fallback: Mapped[bool] = mapped_column(
    Boolean,
    nullable=False,
    default=False,
    server_default=sa.false(),
)
```

Новый индекс не нужен: отмена ищет по `notification_id` (ведущий столбец
`uq_notification_deliveries_target`), а `is_fallback` и `status` — фильтры на
небольшой выборке.

Миграция только добавляет boolean-колонку, поэтому грабли с enum-CHECK
(см. `known_issues.md`) не применимы. Тем не менее прогон двойного цикла
`upgrade/downgrade/check` обязателен.

## Конфигурация

### `config/routing_rules.yaml`

```yaml
event_types:
  order_ready:
    channels: [push_android, push_ios]
    fallback:
      channel: sms
      # delay_seconds опционален; None -> Settings.sms_fallback_delay_seconds
      delay_seconds: 30

  order_paid:
    channels: [push_android, push_ios]
    fallback:
      channel: sms          # задержка из конфига

  order_shipped:
    channels: [push_android, push_ios]

  payment_failed:
    channels: [push_android, push_ios]
    fallback:
      channel: sms
      delay_seconds: 30
```

Если по продукту SMS остаётся независимым для какого-то события — просто не
указывать `fallback`. Плоский `channels` с `sms` также остаётся допустимым
(это независимый канал), но для целевых событий его нужно заменить на
`fallback`.

### `src/ns/config.py`

```python
# ----SMS fallback----
# Задержка перед SMS, если push не подтверждён клиентом (client_acked).
sms_fallback_delay_seconds: int = Field(default=30, ge=0)
```

Должно выполняться `sms_fallback_delay_seconds < default_notification_ttl_seconds`
(по умолчанию 30 < 60). Для нестандартного `ttl_seconds` в запросе fanout
клампит задержку по `expires_at`.

## Изменения по файлам

### `src/ns/services/routing_rules.py`

Новые модели:

```python
class FallbackRule(BaseModel):
    model_config = ConfigDict(extra="forbid")
    channel: DeliveryChannel
    delay_seconds: int | None = Field(default=None, ge=0)


class Rule(BaseModel):
    model_config = ConfigDict(extra="forbid")
    channels: list[DeliveryChannel] = Field(min_length=1)
    fallback: FallbackRule | None = None

    @field_validator("channels")
    @classmethod
    def _no_duplicates(cls, value): ...

    @model_validator(mode="after")
    def _fallback_not_in_channels(self) -> "Rule":
        if self.fallback is not None and self.fallback.channel in self.channels:
            raise ValueError("fallback channel must not be in channels")
        return self
```

Новая функция доступа:

```python
def rule_for(event_type: str) -> Rule:
    """Правило целиком. Бросает UnknownEventTypeError."""
```

`channels_for` можно оставить как объединение `channels + [fallback.channel]`
для обратной совместимости проверок существования события; в
`NotificationService.create` лучше перейти на `rule_for(event_type)`, чтобы
валидация не зависела от семантики списка. `known_event_types` не меняется.

### `src/ns/services/channel_resolver.py`

`ResolvedTarget` расширяется:

```python
@dataclass(frozen=True, slots=True)
class ResolvedTarget:
    channel: DeliveryChannel
    device_id: int | None
    is_fallback: bool = False
    delay_seconds: int = 0
```

Резолвер получает `Settings`:

```python
def __init__(self, preferences, devices, settings: Settings) -> None: ...
```

Логика:

1. Резолвим `rule.channels` как раньше (`ResolvedTarget(..., is_fallback=False)`).
2. Если `rule.fallback` задан:
   - если среди таргетов есть хотя бы один push-канал
     (`channel in PLATFORM_BY_CHANNEL`) и fallback-канал не отключён в
     prefs — добавляем отложенный таргет:
     `is_fallback=True`, `delay_seconds = rule.fallback.delay_seconds or
     settings.sms_fallback_delay_seconds`;
   - если push-таргетов нет — добавляем fallback-канал как обычный
     немедленный (`is_fallback=False`, `delay_seconds=0`), но только если он
     не отключён;
   - если fallback-канал отключён в prefs — `SkippedChannel(DISABLED_BY_PREFS)`.

Важно: «есть push-таргет» определяется по фактическим таргетам после
`prefs ∩ devices`, а не по конфигу. Иначе пользователь без устройств ждал бы
SMS впустую.

### `src/ns/consumers/fanout.py`

- Передать `settings` в `ChannelResolver`.
- Построить `DeliverySpec` для каждой цели.
- Для fallback посчитать фактическую задержку с учётом TTL:

```python
now = datetime.now(UTC)
remaining = (notification.expires_at - now).total_seconds()

for target in resolved.targets:
    delay = target.delay_seconds
    if target.is_fallback:
        if remaining <= 1:
            logger.info(
                "fallback_not_scheduled_ttl_too_short",
                notification_id=notification_id,
                channel=target.channel.value,
                remaining_seconds=remaining,
            )
            continue
        delay = min(delay, max(0, int(remaining) - 1))
        logger.info(
            "fallback_scheduled",
            notification_id=notification_id,
            channel=target.channel.value,
            delay_seconds=delay,
        )
    specs.append(DeliverySpec(...))
```

- После коммита публиковать kick **только для не-fallback доставок**.
  Fallback забирает poller по `next_attempt_at` (интервал ~1 c):

```python
for delivery in created:
    if delivery.is_fallback:
        continue
    await self._broker.publish(...)
```

### `src/ns/repositories/delivery.py`

Добавить dataclass плана доставки:

```python
@dataclass(frozen=True, slots=True)
class DeliverySpec:
    channel: DeliveryChannel
    device_id: int | None
    is_fallback: bool = False
    delay_seconds: int = 0
```

`insert_for_fanout` принимает `Sequence[DeliverySpec]`. В строке:

```python
{
    ...,
    "is_fallback": spec.is_fallback,
    "next_attempt_at": func.now() + timedelta(seconds=spec.delay_seconds),
}
```

`next_attempt_at` задаётся явно для всех (delay=0 эквивалентен `now()`),
чтобы не полагаться на server default и не расходиться с тестами.

Новые методы:

```python
async def ack_by_token(self, ack_token: str) -> NotificationDelivery | None:
    """... returning(NotificationDelivery), чтобы получить notification_id."""


async def cancel_pending_fallbacks(self, notification_id: str, *, reason: str) -> int:
    """pending + is_fallback -> skipped. Возвращает число отменённых."""


async def has_client_acked(self, notification_id: str) -> bool:
    """Есть ли у уведомления хотя бы одна client_acked доставка."""


async def mark_skipped(self, delivery_id: int, *, reason: str) -> None:
    """Терминальный skipped без инкремента попытки."""
```

`cancel_pending_fallbacks` обновляет `status=skipped`, `last_error=reason`,
`sending_since=None`, `updated_at=func.now()`. `attempts` не трогаем.

`mark_skipped` — через ORM-присваивание, чтобы сработал `updated_at.onupdate`;
`attempts` не инкрементится.

### `src/ns/api/device_ack.py`

```python
repo = DeliveryRepository(session)
acked = await repo.ack_by_token(body.ack_token)
cancelled = 0
if acked is not None:
    cancelled = await repo.cancel_pending_fallbacks(
        acked.notification_id,
        reason="fallback_cancelled_client_acked",
    )
await session.commit()

if acked is not None:
    logger.info(
        "delivery_client_acked",
        delivery_id=acked.id,
        notification_id=acked.notification_id,
        fallbacks_cancelled=cancelled,
    )
else:
    logger.info("delivery_client_acked_noop")
```

Ack и отмена — в одной транзакции: либо обе фиксируются, либо обе
откатываются.

### `src/ns/consumers/base.py`

В `_process_one`, после загрузки `notification` и до `_send`:

```python
repo = DeliveryRepository(session)

# Защита от отправки после TTL: reaper мог ещё не пройти.
if notification.expires_at <= datetime.now(UTC):
    await repo.mark_failed(delivery.id, last_error="notification_expired")
    return

# Fallback отправляем, только если push так и не подтверждён клиентом.
if delivery.is_fallback and await repo.has_client_acked(delivery.notification_id):
    await repo.mark_skipped(
        delivery.id,
        reason="fallback_cancelled_client_acked",
    )
    logger.info(
        "fallback_skipped_client_acked",
        delivery_id=delivery.id,
        notification_id=delivery.notification_id,
        channel=self._channel.value,
    )
    return
```

Остальная логика (`_recipient`, `_ensure_ack_token`, `_send`,
`_apply_result`) не меняется.

Замечание про гонку: `claim_due` переводит fallback в `sending` под
`FOR UPDATE SKIP LOCKED`. Если ack успел закоммититься раньше — `cancel`
переведёт строку в `skipped`, и claim её уже не увидит. Если claim выиграл,
send-time guard прочитает закоммиченный `client_acked` и не отправит SMS.
Остаётся только окно «ack пришёл между проверкой и сетевым вызовом»; оно
неустранимо без блокировки на время HTTP-вызова и признано допустимым.

## Семантика по сценариям

| Сценарий | Поведение |
|---|---|
| push `client_acked` до срока SMS | SMS `skipped` (событием или send-time guard) |
| push `provider_accepted`, ack'а нет | SMS уходит по расписанию (fallback) |
| push временно падает, ретраи идут | SMS уходит по расписанию, не ждёт push |
| push упал постоянно раньше срока | SMS ждёт дедлайн (упрощение MVP) |
| push `client_acked` после отправки SMS | ничего: SMS уже ушла (неустранимо) |
| несколько push-устройств | ack любого из них отменяет SMS |
| нет push-устройств / push выключен | SMS создаётся сразу, `is_fallback=false` |
| SMS выключен в prefs | fallback не создаётся, `skipped(disabled_by_prefs)` |
| `ttl <= delay` | задержка клампится остатком TTL; при `remaining <= 1 c` fallback не создаётся |
| уведомление протухло до срока | reaper переводит pending fallback в `failed`; send-time guard не даёт отправить после TTL |
| повторный fanout | ON CONFLICT не дублирует; `skipped` не воскресает |
| операторский `requeue_failed` fallback | станет pending; при наличии ack send-time guard снова skip |

## Тесты

### Новые unit-тесты

`tests/test_routing_rules.py`:

- валидное правило с `fallback` парсится;
- `fallback.channel` в `channels` → `RoutingRulesError`;
- отрицательный `delay_seconds` → `RoutingRulesError`;
- `delay_seconds` отсутствует → `None` (берётся из конфига);
- событие без `fallback` сохраняет старое поведение.

`tests/test_channel_resolver.py` (с фейковыми репозиториями, без БД):

- есть push-таргет → fallback SMS с `is_fallback=True` и задержкой из правила;
- `delay_seconds=None` → задержка из `Settings`;
- нет push-устройств → SMS немедленная, `is_fallback=False`;
- fallback отключён в prefs → `skipped(disabled_by_prefs)`;
- `order_shipped` без fallback → только push-таргеты.

### Новые e2e-тесты

`tests/test_sms_fallback.py` (или дополнение `test_consumers_e2e.py`):

- **ack отменяет отложенную SMS**: `order_ready`, задержка из настроек
  (например, 30 c), фейковый FCM успешен; после `client_acked` (через
  `POST /device_ack` или `ack_by_token`) fallback-SMS имеет статус `skipped`,
  шлюз SMS не вызывался.
- **без ack SMS уходит по расписанию**: `sms_fallback_delay_seconds=1`,
  TTL достаточный; push `provider_accepted`, ack'а нет → через ~1–2 c SMS
  `provider_accepted`, `attempts=1`.
- **нет push-устройств — SMS сразу**: пользователь без устройств,
  `order_ready` → SMS уходит без задержки и `is_fallback=False`.
- **send-time guard**: ack выставляется напрямую в БД после claim (или между
  claim и отправкой), воркер не вызывает SMS-шлюз, статус `skipped`.
- **TTL короче задержки**: fallback не создаётся (или клампится), после
  протухания доставок нет.

### Правки существующих тестов

Изменение семантики `order_ready`/`order_paid`/`payment_failed` затронет
текущие e2e:

- `test_full_pipeline_happy_path` — сейчас ждёт, что и push, и SMS сразу
  `provider_accepted`. Переписать: push успешен, SMS создана, но отложена
  (`pending`, `is_fallback=True`, `next_attempt_at > now`) либо выполнить ack и
  проверить `skipped`.
- `test_push_payload_contains_ack_token` — сейчас ожидает отправку SMS. Либо
  использовать событие без fallback (`order_shipped`), либо явно проверить
  отложенную SMS.
- `test_retry_exhaustion_marks_failed` — выставить
  `sms_fallback_delay_seconds=0`, чтобы обе доставки отработали, или
  перевести тест на `order_shipped` и отдельно проверять SMS.
- `test_requeue.py` — обновить вызовы `insert_for_fanout` под `DeliverySpec`.

## Проверка

```bash
uv run alembic upgrade head
uv run alembic check
uv run alembic downgrade base && uv run alembic upgrade head
uv run alembic check
uv run pytest tests/ -q
uv run mypy .
uvx ruff check .
```

Двойной цикл миграций обязателен (см. историю с нативными enum-типами в
`known_issues.md`).

Ручная проверка на живом стенде:

1. `order_ready`, устройство с валидным токеном, задержка 30 c.
2. Клиент вызывает `/v1/notifications/device_ack` → в логе
   `fallback_cancelled`, SMS-доставка `skipped`, SMS-шлюз не вызывался.
3. Без ack → через 30 c SMS `provider_accepted`.
4. Проверить, что при `ttl_seconds=5` и задержке 30 SMS не создаётся/клампится
   и не уходит после протухания.

## Что не входит в задачу

- **Ранний выпуск SMS при терминальном падении push.** Потребует проверки
  «все push-доставки терминальны и ни одна не успешна», иначе один упавший
  Android-такт отправит SMS, пока iOS ещё в ретраях. Отдельная итерация.
- **Полная агрегация `Notification.status` (долг №4).** Не нужна для каскада;
  раннее `DELIVERED` по `provider_accepted` может осиротить pending-fallback
  (см. решение 8).
- **Отмена push после отправки SMS.** Дублирование каналов в редком сценарии
  признано допустимым.
- **Метрики fallback** (счётчики scheduled/cancelled/sent). Достаточно логов;
  отдельные метрики — при подключении мониторинга.
- **Изменение SMS-шлюза.** Он по-прежнему заглушка и получает `recipient=None`;
  номер телефона в схеме отсутствует.

## Порядок работ

1. Миграция `is_fallback` + поле в `NotificationDelivery`; Models.
2. `DeliverySpec` и `insert_for_fanout`; обновить вызовы в fanout и тестах.
3. `FallbackRule`/`Rule`, `rule_for`, валидаторы в routing rules + YAML.
4. `sms_fallback_delay_seconds` в `Settings`.
5. `ResolvedTarget`/`ChannelResolver`: плановые и немедленные таргеты.
6. `FanoutService`: клампинг по TTL, отложенные `next_attempt_at`, без kick для
   fallback.
7. Репозиторий: `ack_by_token` с `notification_id`, `cancel_pending_fallbacks`,
   `has_client_acked`, `mark_skipped`.
8. `device_ack`: отмена fallback в той же транзакции + лог.
9. `ChannelWorker._process_one`: guard по TTL и `client_acked`.
10. Unit- и e2e-тесты, правка существующих e2e.
11. Прогон pytest/mypy/ruff, двойной цикл миграций.
12. Обновить `known_issues.md` (перевести запись в «решено») и
    `tests/readme_tests.md`.

## Открытые вопросы к продукту (до включения на проде)

1. Подтвердить триггер **`client_acked`**: клиенты обязаны вызывать
   `/device_ack`, иначе SMS будет уходить всегда.
2. Согласовать задержки по событиям (30 c по умолчанию? иные значения для
   `payment_failed`?).
3. Подтвердить, что `order_paid`, `order_ready`, `payment_failed` переводятся с
   независимой SMS на fallback, а `order_shipped` остаётся push-only.
4. Подтвердить, что при отсутствии push-устройства SMS уходит сразу (а не
   через задержку).
