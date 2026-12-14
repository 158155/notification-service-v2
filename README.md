# notification-service

Сервис уведомлений: принимает событие по HTTP, раздаёт его по каналам
(`push_android`, `push_ios`, `sms`) через RabbitMQ. SMS работает как fallback:
уходит с задержкой, только если push не подтверждён клиентом. Идемпотентность
через Redis + БД, ретраи планирует БД (`next_attempt_at` + `claim_due`),
`Retry-After` шлюза учитывается для 429. Неразбираемые сообщения уходят в
парковку через DLX.

Архитектура и принятые решения — `known_issues.md`; детали SMS-каскада —
`sms-fallback.md`.

## Стек

Python 3.12, FastAPI, SQLAlchemy 2 (async, asyncpg), Alembic, Redis,
RabbitMQ (FastStream), structlog. Управление зависимостями — uv.

## Конфигурация

Все настройки читаются из окружения (поддерживается `.env`, полный список —
`src/ns/config.py`). Обязательные:

| Переменная | Пример | Зачем |
|---|---|---|
| `POSTGRES_DSN` | `postgresql+asyncpg://ns:ns@localhost:5432/ns` | БД |
| `REDIS_URL` | `redis://localhost:6379/0` | Идемпотентность |
| `RABBITMQ_URL` | `amqp://ns:ns@localhost:5672/` | Брокер |
| `INTERNAL_API_SECRET` | любой секрет | Заголовок `X-Internal-Secret` |

Заметные опциональные:

- `RETRY_DELAYS_SECONDS=5,15,60` — задержки между попытками; число попыток =
  длина списка, отдельного лимита нет;
- `WORKER_POLL_INTERVAL_SECONDS=1.0`, `REAPER_INTERVAL_SECONDS=30.0`;
- `FANOUT_REPUBLISH_DELAY_SECONDS=15`, `FANOUT_REPUBLISH_INTERVAL_SECONDS=5`,
  `FANOUT_REPUBLISH_BATCH_SIZE=100` — poller, переопубликовывающий уведомления,
  застрявшие в `pending` дольше порога (лечение потерянного publish после commit);
- `DEFAULT_NOTIFICATION_TTL_SECONDS=60` — TTL уведомления по умолчанию;
- `SMS_FALLBACK_DELAY_SECONDS=30` — задержка SMS-fallback, если правило
  не задаёт `delay_seconds` явно;
- `ACK_TOKEN_TTL_SECONDS=172800` — срок жизни `ack_token` в push-payload;
- `GATEWAY_SMS_ERROR_RATE` (по умолчанию 0.001) — доля ошибок у SMS-заглушки;
- `GATEWAY_FCM_BASE_URL`, `GATEWAY_FCM_PROJECT_ID`, `GATEWAY_FCM_AUTH_TOKEN`,
  `GATEWAY_FCM_TIMEOUT_SECONDS` — подключение к мок-серверу FCM HTTP v1;
- `GATEWAY_APNS_BASE_URL` (по умолчанию `http://192.168.101.10:8083`),
  `GATEWAY_APNS_AUTH_TOKEN`, `GATEWAY_APNS_TOPIC`, `GATEWAY_APNS_PUSH_TYPE`,
  `GATEWAY_APNS_TIMEOUT_SECONDS`, `GATEWAY_APNS_PAYLOAD_LIMIT`,
  `GATEWAY_APNS_VOIP_PAYLOAD_LIMIT` — подключение к мок-серверу APNs.

### Токены шлюзов (ограничение MVP)

Получение и refresh токенов провайдеров **не реализованы** — ни для FCM, ни
для APNs. `GATEWAY_FCM_AUTH_TOKEN` и `GATEWAY_APNS_AUTH_TOKEN` статичны и
задаются через окружение. Мок-серверы не проверяют подлинность: FCM — только
наличие `Authorization: Bearer <token>`, APNs — формат JWT из трёх непустых
частей через точку (подпись не проверяется).

Для прода потребуется реальная авторизация и её обновление: FCM — OAuth2
service account, APNs — JWT ES256, подписанный ключом `.p8`.

## Схема БД

```bash
uv run alembic upgrade head
```

## Запуск

Два процесса:

```bash
# API. uvicorn не в зависимостях: uv add uvicorn
uv run uvicorn ns.main:app --host 0.0.0.0 --port 8000

# Consumer: fanout + воркеры всех каналов + reaper, один процесс.
# Топологию брокера (exchange, очереди, DLX) объявляет он же при старте.
uv run python -m ns.consumers.consumer_main
```

API стартует и без RabbitMQ: `/ready` покажет неготовность, а POST вернёт 503.

## API

### Уведомления

`POST /v1/notifications`, заголовки `X-Internal-Secret` и (опционально)
`Idempotency-Key`:

```bash
curl -X POST http://localhost:8000/v1/notifications \
  -H "Content-Type: application/json" \
  -H "X-Internal-Secret: <секрет>" \
  -H "Idempotency-Key: order-ready-42" \
  -d '{"user_id": 1, "event_type": "order_ready", "payload": {"order": 42}}'
```

Ответ — `201` с `id`, `status`, `ttl_seconds`, `created_at`, `expires_at`.
Повтор с тем же ключом вернёт тот же ответ и перепубликует событие
(самолечение, если consumer не успел). Пока уведомление в работе — `409` +
`Retry-After: 1`. Неизвестный `event_type` — `422`. Брокер недоступен — `503` +
`Retry-After: 5`, строка в БД к этому моменту уже сохранена.

Типы событий — `config/routing_rules.yaml`:

- `order_ready`, `order_paid`, `payment_failed` — push + SMS-fallback;
- `order_shipped` — только push.

SMS-fallback создаётся отложенно (`SMS_FALLBACK_DELAY_SECONDS` или
`delay_seconds` в правиле) и отменяется, когда клиент подтвердил push.
Если push-таргетов нет, SMS становится обычным немедленным каналом.

Если push на устройстве выключен (`push_enabled=false`), push-доставки для
него не создаются. Устройства независимы: пока есть хотя бы одно устройство
с включённым push, SMS остаётся отложенным fallback'ом; если включённых
push-устройств нет — SMS уходит сразу.

Пропущенные каналы не теряются: для них создаётся терминальная доставка
`status=skipped`, причина лежит в `last_error` (`push_disabled`, `no_device`,
`disabled_by_prefs`). Для `push_disabled` и `disabled_by_prefs` строка
создаётся на каждое активное устройство, для `no_device` — одна на канал с
`device_id=NULL`.

### Устройства

`PUT /v1/devices` (нужен `X-Internal-Secret`). UPSERT по push-токену:
повторный вызов идемпотентен, смена пользователя на устройстве перезаписывает
`user_id`, чтобы пуши не уходили прежнему владельцу.

```bash
curl -X PUT http://localhost:8000/v1/devices \
  -H "Content-Type: application/json" \
  -H "X-Internal-Secret: <секрет>" \
  -d '{"user_id": 1, "platform": "android", "token": "<push-token>", "app_version": "1.4.2", "push_enabled": true}'
```

`push_enabled` опционален: если поле не передано при обновлении, сохранённое
значение не меняется; для нового устройства по умолчанию `true`. Настройка
per-device: выключение push на одном устройстве не влияет на остальные.

### Подтверждение push

`POST /v1/notifications/device_ack` — клиент/NSE подтверждает доставку по
`ack_token` из payload. Секрет не нужен: сам токен непредсказуем и привязан
к одной доставке.

```bash
curl -X POST http://localhost:8000/v1/notifications/device_ack \
  -H "Content-Type: application/json" \
  -d '{"ack_token": "<64-hex>"}'
```

Для валидного запроса всегда `204`: неизвестный/просроченный токен и повтор —
no-op. Успешный ack переводит push-доставку в `client_acked` и отменяет
отложенный SMS-fallback этого уведомления.

### Мониторинг

- `GET /health` — процесс жив;
- `GET /ready` — БД + Redis + RabbitMQ;
- `GET /health/consumer` — свежесть heartbeat'ов consumer-процессов.

## Операторский повтор failed-доставок

`scripts/requeue_failed.py` переводит failed → pending без публикации:
работающий poller заберёт их сам. По умолчанию dry-run.

```bash
uv run python -m scripts.requeue_failed --channel push_android --since-minutes 60
uv run python -m scripts.requeue_failed --channel push_android --apply
```

## Тесты

Нужен Docker: testcontainers поднимает Postgres 16, Redis 8, RabbitMQ 3.13.

```bash
uv run pytest tests/ -q
```

Линтеры:

```bash
uv run mypy . && uv run ruff check .
```
