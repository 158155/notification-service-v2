# План: регистрация push-токена и подтверждение доставки

Два новых эндпоинта:

1. `PUT /api/v1/devices` — регистрация/обновление push-токена устройства (UPSERT, смена владельца).
2. `POST /api/v1/notifications/device_ack` — подтверждение доставки клиентом (`CLIENT_ACKED`).

## Принятые решения

- **Уникальный ключ устройства — только `push_token`** (глобально). При переустановке/перерегистрации FCM/APNs выдаёт новый токен, он перезаписывает строку и меняет владельца.
- **Подтверждение по `ack_token`**, а не по `delivery_id`. Сервис при отправке push кладёт в payload краткоживущий случайный токен, привязанный к конкретной доставке. NSE/клиент возвращает его в `/device_ack`. Неперебираемый токен = защита от подтверждения чужих доставок.
- **Авторизация:**
  - `/devices` — за JWT-авторизацией устройств на gateway (отдельный сервис). Сервис дополнительно требует `X-Internal-Secret`, который прокидывает gateway.
  - `/device_ack` — gateway делает bypass JWT; сервис не требует `X-Internal-Secret`, защита — только `ack_token`.
- **Data-only push сейчас не делаем** — сначала согласование контракта.
- **Каскадная отмена SMS сейчас не реализуется** — только выставляем `CLIENT_ACKED`.

## Схема БД — новая миграция

`notification_deliveries`:

- `ack_token String(64) NULL` + уникальный индекс;
- `ack_token_expires_at timestamptz NULL`;
- `acked_at timestamptz NULL`.

`devices`:

- удалить `uq_devices_user_token`;
- добавить `uq_devices_push_token` (глобально уникальный `push_token`);
- перед накаткой — дедупликация существующих строк: по каждому `push_token` оставить `max(id)`, остальные удалить (иначе миграция упадёт на constraint).

## Изменения по файлам

### `src/ns/db/models.py`

- `NotificationDelivery`: новые поля `ack_token`, `ack_token_expires_at`, `acked_at`.
- `Device`: заменить `UniqueConstraint("user_id", "push_token")` на `UniqueConstraint("push_token")`.

### `src/ns/schemas/device.py` (новый)

- `DeviceRegisterRequest`: `user_id: int (ge=1)`, `platform: DevicePlatform`, `token: str (1..512)`, `app_version: str | None (≤32)`.
- `DeviceRegisterResponse`: `device_id`, `user_id`, `platform`, `is_active`, `last_seen_at`.
- `DeviceAckRequest`: `ack_token: str` (64 hex, валидатор формата).

### `src/ns/repositories/device.py`

- `upsert(user_id, platform, token, app_version)`:
  ```sql
  INSERT INTO devices (user_id, platform, push_token, app_version, is_active, last_seen_at)
  VALUES (...)
  ON CONFLICT (push_token) DO UPDATE
  SET user_id = EXCLUDED.user_id,
      platform = EXCLUDED.platform,
      app_version = EXCLUDED.app_version,
      is_active = true,
      last_seen_at = now()
  RETURNING *;
  ```
  Один запрос гарантирует смену владельца и `is_active = true`.

### `src/ns/repositories/delivery.py`

- `insert_for_fanout`: для push-каналов генерировать `ack_token = secrets.token_hex(32)` и `ack_token_expires_at = now() + ttl`.
- `ack_by_token(token)` — один атомарный UPDATE:
  ```sql
  UPDATE notification_deliveries
  SET status = 'client_acked', acked_at = now(), updated_at = now()
  WHERE ack_token = :token
    AND status = 'provider_accepted'
    AND ack_token_expires_at > now()
  RETURNING id;
  ```
  0 строк → 204. Без предварительного SELECT: идемпотентно и легко.
- `requeue_failed`: сбрасывать `ack_token = NULL`, чтобы воркер перегенерировал при операторском повторе.

### `src/ns/api/devices.py` (новый)

- `PUT /v1/devices` → `200`, upsert.
- Зависимость `verify_internal_secret` (gateway прокидывает секрет после проверки JWT).
- `user_id` берётся из тела, доверяем gateway. Если gateway умеет прокидывать `user_id` заголовком — предпочтительнее (уточнить).

### `src/ns/api/device_ack.py` (новый)

- `POST /v1/notifications/device_ack` → **204 всегда** (неизвестный/просроченный/чужой статус/повтор), `422` только при невалидном теле.
- **Без** `verify_internal_secret` — NSE ходит напрямую/bypass.
- Отдельный роутер, чтобы не унаследовать зависимость из `notifications.py`.

### `src/ns/main.py`

- Подключить `devices.router` и `device_ack.router`.

### `src/ns/consumers/base.py`

- В `_process_one` для push-каналов:
  ```python
  payload = {**notification.payload, "ack_token": delivery.ack_token}
  ```
  Серверный ключ перекрывает клиентский. SMS — без токена.
- Если `ack_token` отсутствует/истёк (операторский повтор) — сгенерировать и закоммитить **до** вызова шлюза.
- FCM кладёт всё в `data` (`gateways/fcm.py:48`) — `ack_token` уйдёт автоматически. Блок `notification` пока не трогаем.

### `src/ns/consumers/fanout.py` + `src/ns/config.py`

- `FanoutService` получает `settings` для TTL токена.
- Новый параметр: `ack_token_ttl_seconds: int = 172800` (48 ч).

## Тесты

- `/devices`:
  - новый upsert создаёт строку;
  - тот же токен с другим `user_id` → одна строка, владелец сменился, `is_active = true`;
  - обновление `app_version` / `last_seen_at`.
- `/device_ack`:
  - `provider_accepted` → 204 + `client_acked` / `acked_at`;
  - повтор → 204 без изменений;
  - просроченный / неизвестный / `pending` → 204 без изменений.
- Воркер: `ack_token` присутствует в payload push и отсутствует в SMS.
- Прогон: `uv run mypy . && uvx ruff check .`, `uv run pytest tests/ -q`.

## Известные ограничения (фиксируем, не решаем сейчас)

- **Android-фон:** для `notification + data` `onMessageReceived` в фоне может не вызваться. Надёжный фоновый ack зависит от согласованного контракта (data-only/иное). Сейчас не меняем.
- **APNs — мок-шлюз (снято 2026-12-10):** `ApnsGateway` формирует `aps` (`alert` из title/body) и ставит `mutable-content: 1`, поэтому NSE-сценарий проверяется против мока `192.168.101.10:8083`. `ack_token` уходит custom-ключом на корне payload. Детали — `apns-mock-plan.md`.
- **SMS-каскад:** отложенной SMS-доставки пока нет, отменять нечего. ACK выставляет только `CLIENT_ACKED`; отмена SMS — после реализации каскада.
