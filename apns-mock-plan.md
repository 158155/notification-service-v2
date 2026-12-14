# План: APNs-шлюз поверх мока

Статус: реализовано и проверено, 2026-12-10. Ветка: `feature/apns-mock-server`.
Связанные документы: `retry-after-plan.md` (политика `Retry-After`),
`new_routes.md` (ack_token и NSE), `known_issues.md`.

## Цель

Заменить `ApnsGateway(StubGateway)` на HTTP-шлюз, работающий с mock-сервером
APNs по адресу `http://192.168.101.10:8083`. Контракт `Gateway.send ->
GatewayResult` не меняется, повторяем структуру `FcmGateway`.

Зачем: заглушка не формирует `aps` и не ставит `mutable-content: 1`, поэтому
NSE (notification service extension) и `ack_token` на iOS проверить нельзя
(`new_routes.md:122-123`). Реальный шлюз также впервые даёт APNs-специфичные
постоянные ошибки токена (`BadDeviceToken`, `Unregistered`).

## Что есть сейчас

- `src/ns/gateways/apns.py` — 14 строк, `ApnsGateway(StubGateway)`.
- `FcmGateway` (`src/ns/gateways/fcm.py`) — готовый образец: `httpx2.AsyncClient`,
  `aclose`, `_map_error`, `_parse_retry_after`.
- `GatewayResult` (`src/ns/gateways/base.py`) умеет `retryable` и `Retry-After`,
  но не различает «токен невалиден» и «наш конфиг/payload неверен».
- `_apply_result` (`src/ns/consumers/base.py:231-249`) при `retryable=False`
  деактивирует устройство **всегда**.
- `consumer.py:110-112` закрывает только `FcmGateway` при shutdown.

## Контракт мока (проверено по исходнику и живым запросам)

Мок: `/home/kostin/YandexDisk/PycharmProjects/apns-mock-server`.

`POST /3/device/{device_token}`, успех — `200`, пустое тело + заголовок `apns-id`.

Порядок проверок:

1. `apns-id`: валидируется `uuid.UUID`; невалиден → `400 BadMessageId`
   **без** заголовка `apns-id`; иначе эхо.
2. `authorization`: `lower().startswith("bearer ")`; JWT после префикса
   `.strip()`, split по `.` ровно 3 непустые части. `Bearer` любого регистра.
   Иначе `403 MissingProviderToken` / `403 InvalidProviderToken`.
3. `apns-topic` пустой/нет → `400 MissingTopic`;
   `apns-push-type` пустой/нет → `400 MissingPushType`.
4. Тело: пусто → `400 PayloadEmpty`; не JSON → `400 BadRequest`;
   больше 4096 байт (5120 при `push-type=voip`) → `413 PayloadTooLarge`.
5. Схема: обязателен корневой объект `aps`. `aps.alert` — `str | {title,
   subtitle, body} | null`, поля `title/subtitle/body` только `str | null`.
   На всех уровнях `extra="allow"`. Ошибка → `400 BadRequest`.
6. `response_delay_ms` (настраиваемая задержка мока).
7. Детерминированные токены (case-sensitive, по подстроке):
   `"invalid"` → `400 BadDeviceToken`;
   `"dead"` или `"expired"` → `410 Unregistered` (+ `timestamp`).
8. Вероятностные фолты, порядок 400 → 410 → 429 → 503:
   - `400 BadDeviceToken`, `410 Unregistered`;
   - `429 TooManyRequests`, `503 ServiceUnavailable` + `Retry-After: 1`.

Замечания:

- Запущенный экземпляр на `:8083` имеет **ненулевые** `APNS_MOCK_ERROR_RATE_*`:
  на валидных токенах возможны случайные 400/410/429. Детерминированные e2e —
  через `httpx2.MockTransport` или обнулённые ставки на стороне мока.
- Токен со `/` (`%2F`) → `404 Not Found`: ASGI декодирует `%2F` до роутинга.
  Отдельный кейс обработки, см. ниже.
- `httpx2` сериализует JSON компактно (`separators=(",", ":")`), поэтому
  `413` мок считает по тем же байтам, что реально уходят.

## Ключевые решения

1. **Повторяем `FcmGateway`.** Один `httpx2.AsyncClient` на инстанс,
   `base_url`, общие заголовки, `aclose()` в lifespan.
2. **`device_invalid` в `GatewayResult`.** Новое поле
   `device_invalid: bool = False`. Деактивация устройства — только при
   `not retryable and device_invalid`. Это отделяет «токен больше не годится»
   от «наш конфиг или payload сломан».
3. **APNs: `device_invalid=True` только для `BadDeviceToken` и `Unregistered`.**
   Остальные постоянные ответы (конфиг/payload/auth/413/404) деактивируют
   доставку, но **не** устройство.
4. **FCM сохраняет текущее поведение.** Для существующих permanent-кодов
   (`INVALID_ARGUMENT`, `UNREGISTERED`, `SENDER_ID_MISMATCH`) выставить
   `device_invalid=True`, чтобы e2e не изменился.
5. **`mutable-content: 1` всегда.** Требование NSE; `aps` собираем сами из
   `title/subtitle/body`, остальные ключи payload — custom root keys.
6. **Успех отдаёт `apns-id` из заголовка ответа** как `provider_message_id`
   (мок гарантирует его на 200).
7. **`Retry-After` — та же гибридная политика**, что у FCM: `429` может
   сокращать задержку, `503` — только удлинять. `_parse_retry_after`
   выносим в общий модуль и переиспользуем.
8. **HTTP/1.1.** Не включать `http2=True`: мок без TLS/HTTP2.

## Изменения по файлам

### `src/ns/gateways/base.py`

- `_parse_retry_after` перенести сюда (или в новый `gateways/retry.py`) —
  общая для FCM и APNs. `fcm.py` импортирует оттуда; поведение не меняется.
- В `GatewayResult` добавить:

```python
# True — устройство/токен невалиден по ответу шлюза (BadDeviceToken,
# Unregistered). Воркер деактивирует устройство. False — постоянная
# ошибка вызвана конфигом/payload/авторизацией, устройство не трогаем.
device_invalid: bool = False
```

- Обновить docstring: `device_invalid` имеет смысл только при
  `ok=False, retryable=False`; поле `device_invalid=True` подразумевает
  `retryable=False`.

### `src/ns/gateways/fcm.py`

В `_map_error`:

```python
retryable = error_code not in _PERMANENT_ERROR_CODES
return GatewayResult(
    ...,
    retryable=retryable,
    device_invalid=(not retryable),   # сохранить текущее поведение
    ...
)
```

`_parse_retry_after` — импорт из общего модуля.

### `src/ns/gateways/apns.py`

```python
from __future__ import annotations

import json
import uuid
from typing import Any

import httpx2

from ns.config import Settings, get_settings
from ns.gateways.base import GatewayResult, _parse_retry_after

# Токен невалиден: устройство можно гасить.
_INVALID_TOKEN_REASONS = frozenset({"BadDeviceToken", "Unregistered"})

# Постоянные ошибки, но не из-за токена: гасим доставку, устройство живое.
_PERMANENT_NON_TOKEN_REASONS = frozenset({
    "BadMessageId", "MissingTopic", "MissingPushType",
    "PayloadEmpty", "PayloadTooLarge", "BadRequest",
    "MissingProviderToken", "InvalidProviderToken",
})

_ALERT_KEYS = ("title", "subtitle", "body")
_RESERVED_KEYS = frozenset({*_ALERT_KEYS, "aps"})


class ApnsGateway:
    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        self._topic = s.gateway_apns_topic
        self._push_type = s.gateway_apns_push_type
        self._payload_limit = (
            s.gateway_apns_voip_payload_limit
            if self._push_type.lower() == "voip"
            else s.gateway_apns_payload_limit
        )
        self._client = httpx2.AsyncClient(
            base_url=s.gateway_apns_base_url,
            timeout=s.gateway_apns_timeout_seconds,
            headers={
                "Authorization": f"Bearer {s.gateway_apns_auth_token}",
                "apns-topic": self._topic,
                "apns-push-type": self._push_type,
            },
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def send(self, *, recipient, payload) -> GatewayResult:
        if recipient is None:
            return GatewayResult(ok=False, error="apns: missing push token", retryable=False)
        body = self._build_payload(payload)
        if len(body) > self._payload_limit:
            return GatewayResult(
                ok=False,
                error=f"apns: payload {len(body)} bytes exceeds {self._payload_limit}",
                retryable=False,
            )
        try:
            response = await self._client.post(
                f"/3/device/{recipient}",
                content=body,
                headers={"Content-Type": "application/json", "apns-id": str(uuid.uuid4())},
            )
        except httpx2.HTTPError as exc:
            return GatewayResult(
                ok=False, error=f"apns: {type(exc).__name__}: {exc}", retryable=True
            )
        if response.status_code == 200:
            return GatewayResult(
                ok=True, provider_message_id=response.headers.get("apns-id")
            )
        return self._map_error(response)
```

Сборка payload:

```python
@staticmethod
def _build_payload(payload: dict[str, Any]) -> bytes:
    alert = {key: str(payload[key]) for key in _ALERT_KEYS if key in payload}
    aps: dict[str, Any] = {"mutable-content": 1}
    if alert:
        aps["alert"] = alert
    body = {"aps": aps}
    for key, value in payload.items():
        if key not in _RESERVED_KEYS:
            body[key] = value
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()
```

- `title/subtitle/body` приводим к `str` (payload приходит произвольным).
- `ack_token` и прочие custom-ключи остаются на корне, как требует APNs.
- Если клиент прислал свой `aps` — игнорируем, чтобы не перетереть наш.

Маппинг ошибок:

```python
@staticmethod
def _map_error(response: httpx2.Response) -> GatewayResult:
    try:
        reason = response.json().get("reason")
    except (ValueError, AttributeError):
        reason = None
    reason = reason or "Unknown"
    status = response.status_code

    if reason in _INVALID_TOKEN_REASONS:
        return GatewayResult(
            ok=False,
            error=f"apns HTTP {status} {reason}",
            retryable=False,
            device_invalid=True,
        )

    retryable = status in (429, 503) or status >= 500
    retry_after = (
        _parse_retry_after(response.headers.get("Retry-After")) if retryable else None
    )
    return GatewayResult(
        ok=False,
        error=f"apns HTTP {status} {reason}: {response.text[:200]}",
        retryable=retryable,
        retry_after_seconds=retry_after,
        retry_after_overrides_config=(retry_after is not None and status == 429),
    )
```

- `404` (токен со слэшем / прокси) → `retryable=False`, `device_invalid=False`.
- `400`/`403`/`413` без `Retry-After` → permanent, устройство не гасим.
- `429`/`503`/`5xx` → retryable (`Retry-After` разбираем как у FCM).
- Не-JSON тело от прокси на `5xx` не роняет шлюз: `reason="Unknown"`,
  `retryable=True`.

### `src/ns/config.py`

Удалить stub-поля APNs (по образцу FCM-миграции `c17212b`):
`gateway_apns_error_rate`, `gateway_apns_latency_seconds`.

Добавить:

```python
# ----APNs gateway (mock, протокол APNs HTTP/2)----
gateway_apns_base_url: str = "http://192.168.101.10:8083"
# Мок требует JWT из трёх непустых частей через точку.
gateway_apns_auth_token: str = "mock.jwt.token"
gateway_apns_topic: str = "com.example.app"
gateway_apns_push_type: str = "alert"   # alert | background | voip
gateway_apns_timeout_seconds: float = 10.0
gateway_apns_payload_limit: int = 4096
gateway_apns_voip_payload_limit: int = 5120
```

`GATEWAY_SMS_ERROR_RATE`/`GATEWAY_SMS_LATENCY_SECONDS` не трогаем — SMS
остаётся заглушкой.

### `src/ns/consumers/base.py`

В ветке `not result.retryable`:

```python
if delivery.device_id is not None and result.device_invalid:
    deactivated = await DeviceRepository(session).deactivate(delivery.device_id)
    if deactivated:
        logger.info("device_deactivated", ...)
```

Для `retryable=False, device_invalid=False` — только `mark_failed`, без
деактивации. В лог `delivery_attempted` добавить `device_invalid`.

### `src/ns/consumers/consumer.py`

В cleanup закрывать оба HTTP-шлюза:

```python
for gateway in gateways.values():
    if isinstance(gateway, (FcmGateway, ApnsGateway)):
        await gateway.aclose()
```

`_default_gateway` уже возвращает `ApnsGateway(settings)` — менять не нужно.

### `.env` (не tracked)

Удалить `GATEWAY_APNS_ERROR_RATE`, `GATEWAY_APNS_LATENCY_SECONDS`.
Добавить `GATEWAY_APNS_BASE_URL`, `GATEWAY_APNS_AUTH_TOKEN`,
`GATEWAY_APNS_TOPIC`, `GATEWAY_APNS_PUSH_TYPE`.

## Матрица маппинга

| Ответ мока | `retryable` | `device_invalid` | Итог воркера |
|---|---|---|---|
| `200` | — | — | `delivered`, `provider_message_id=apns-id` |
| `400 BadDeviceToken` | False | **True** | `failed_permanent`, устройство `is_active=false` |
| `410 Unregistered` | False | **True** | `failed_permanent`, устройство `is_active=false` |
| `400 BadMessageId`/`MissingTopic`/`MissingPushType`/`PayloadEmpty`/`BadRequest` | False | False | `failed_permanent`, устройство живо |
| `413 PayloadTooLarge` | False | False | `failed_permanent`, устройство живо |
| `403 Missing/InvalidProviderToken` | False | False | `failed_permanent`, устройство живо |
| `404 Not Found` | False | False | `failed_permanent`, устройство живо |
| `429 TooManyRequests` (+`Retry-After`) | True | False | `rescheduled`, подсказка может сократить |
| `503 ServiceUnavailable` (+`Retry-After`) | True | False | `rescheduled`, подсказка только удлиняет |
| прочие `5xx` | True | False | `rescheduled` |
| сеть/таймаут (`httpx2.HTTPError`) | True | False | `rescheduled` |

## Тесты

### `tests/test_gateway.py`

По образцу FCM-тестов, `httpx2.MockTransport`, без сети. Хелпер
`_apns_gateway_with(handler)` и `_apns_error(reason, status)`.

- `test_apns_success_builds_request`: URL `/3/device/tok-1`, заголовки
  `authorization`, `apns-topic`, `apns-push-type`, `apns-id` — валидный UUID;
  тело: `aps.alert` из `title/body`, `mutable-content == 1`, `ack_token` и
  custom-ключи на корне, `aps` клиента проигнорирован; результат `ok`,
  `provider_message_id` = эхо `apns-id`.
- `test_apns_without_title_body_has_empty_alert`: payload без `title/body` →
  `aps == {"mutable-content": 1}`.
- `test_apns_non_string_alert_values_are_coerced`: `title=5` → `"5"`.
- `test_apns_missing_recipient_is_permanent_without_http_call`.
- `test_apns_invalid_token_reasons_set_device_invalid`:
  `400 BadDeviceToken`, `410 Unregistered` → `retryable=False`,
  `device_invalid=True`.
- `test_apns_permanent_config_errors_do_not_invalidate_device`:
  `400 BadRequest`, `413 PayloadTooLarge`, `403 InvalidProviderToken`,
  `404 Not Found` → `retryable=False`, `device_invalid=False`.
- `test_apns_transient_errors_are_retryable`: `429`, `503`, `500` →
  `retryable=True`; для `429` флаг `retry_after_overrides_config=True`,
  для `503` — `False`.
- `test_apns_retry_after_parsed`: delta-seconds и HTTP-date.
- `test_apns_network_error_is_retryable`.
- `test_apns_non_json_error_body_5xx_is_retryable`.
- `test_apns_oversized_payload_permanent_without_http_call`: payload больше
  лимита → `retryable=False`, `device_invalid=False`, HTTP не вызывался.

### `tests/test_consumers_e2e.py`

- `_InvalidTokenGateway` → `GatewayResult(..., retryable=False,
  device_invalid=True)`, чтобы `test_nonretryable_failure_deactivates_device`
  сохранил смысл.
- Новый `test_permanent_failure_without_device_invalid_keeps_device_active`:
  `retryable=False, device_invalid=False` → доставка `FAILED`,
  `device.is_active is True`.

### `tests/conftest.py`

- Убрать `os.environ["GATEWAY_APNS_ERROR_RATE"]` (настройки больше нет;
  `extra="ignore"` сделал бы её безвредной, но чистим).
- `GATEWAY_SMS_ERROR_RATE` оставить (SMS — заглушка).
- e2e не создаёт iOS-устройств, поэтому реальный APNs-клиент не вызывается.
  Для страховки — при необходимости добавить fake через `gateway_overrides`.

### `tests/readme_tests.md`

- conftest: «обнуляет error_rate заглушек APNs/SMS» → только SMS.
- Добавить строки новых unit-тестов APNs и e2e-теста `device_invalid`.

## Документация

- `README.md:42-45`: вместо `GATEWAY_APNS_ERROR_RATE` — блок
  `GATEWAY_APNS_BASE_URL`/`..._AUTH_TOKEN`/`..._TOPIC`/`..._PUSH_TYPE`;
  `GATEWAY_SMS_ERROR_RATE` оставить.
- `new_routes.md:122-123`: ограничение «APNs — заглушка» снять: шлюз
  формирует `aps` и `mutable-content: 1`, NSE-проверка возможна.
- `known_issues.md`: новая запись «APNs-шлюз и мок»:
  - контракт и порядок проверок мока;
  - недетерминированные `APNS_MOCK_ERROR_RATE_*` на `:8083` — для e2e
    использовать `MockTransport`/обнулённые ставки;
  - токен со слэшем → `404`, трактуем как permanent без деактивации;
  - `device_invalid` отделяет невалидный токен от ошибки конфига.
- `apns-mock-plan.md` — этот документ; после реализации перевести статус.

## Проверка

```bash
uv run pytest tests/ -q
uv run mypy .
uvx ruff check .
```

Фактический результат: `115 passed`; `mypy` и `ruff` — OK. Юнит-тесты APNs —
24 кейса в `tests/test_gateway.py`, e2e `device_invalid` — в
`tests/test_consumers_e2e.py`.

Вручную (мок доступен):

```bash
curl -s -D- -X POST http://192.168.101.10:8083/3/device/tok-1 \
  -H 'Authorization: Bearer a.b.c' \
  -H 'apns-topic: com.example.app' \
  -H 'apns-push-type: alert' \
  -H 'Content-Type: application/json' \
  -d '{"aps":{"alert":{"title":"T","body":"B"},"mutable-content":1}}'
```

- `200` + `apns-id` → доставка `delivered`;
- токен `...invalid...` → `400 BadDeviceToken`, устройство гасится;
- токен `...dead...`/`...expired...` → `410`, устройство гасится;
- пустой `apns-topic`/`apns-push-type` → `400`, устройство остаётся.

## Не входит в задачу

- JWT-подпись (ES256) и получение токена из `.p8`: мок проверяет только формат.
- HTTP/2 и TLS: мок работает по HTTP/1.1 без шифрования.
- Per-request `apns-push-type`/`apns-topic`: настройка на уровне шлюза.
- Дедупликация по `apns-id` и повторное использование ID между попытками:
  каждый `send` генерирует новый UUID.
- Миграции БД: изменений схемы нет.

## Порядок работ

1. `device_invalid` в `GatewayResult`; выставить его для FCM.
2. Вынести `_parse_retry_after` в общий модуль.
3. Конфиг: убрать stub-поля APNs, добавить `gateway_apns_*`.
4. Реализовать `ApnsGateway` (клиент, payload, маппинг ошибок).
5. `_apply_result`: деактивация только при `device_invalid`.
6. `consumer.py`: закрывать `ApnsGateway` в lifespan.
7. Unit-тесты APNs + правки e2e (`device_invalid`).
8. `.env`, README, `new_routes.md`, `known_issues.md`, `readme_tests.md`.
9. Финальный прогон pytest/mypy/ruff.
