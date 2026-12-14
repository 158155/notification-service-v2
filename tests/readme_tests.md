# Тесты notification-service-v2

## Как запускать

```bash
uv run pytest tests/ -v          # весь прогон (115 тестов)
uv run pytest tests/test_gateway.py tests/test_retry_policy.py -v   # юнит-тесты без инфраструктуры
```

E2E-тестам нужен Docker: `conftest.py` поднимает три контейнера
(testcontainers) — Postgres 16, Redis 8, RabbitMQ 3.13-management — на всю
сессию, накатывает миграции alembic и объявляет топологию брокера.
Юнит-тесты (`test_gateway.py`, `test_retry_policy.py`) не ходят ни в БД,
ни в брокер, ни в сеть.

Мок-шлюзы FCM (192.168.101.10:8082) и APNs (192.168.101.10:8083) в тестах
**не участвуют**: e2e подменяет FCM фейком, для APNs iOS-доставки в e2e не
отправляются; юнит-тесты используют `httpx2.MockTransport`.

---

## conftest.py — общая инфраструктура e2e

Не тесты, а фикстуры. Сессионная фикстура `infra`:

- поднимает контейнеры PG/Redis/RabbitMQ, ждёт management API;
- выставляет DSN контейнеров в переменные окружения (они сильнее `.env`)
  и сбрасывает кэш `get_settings()`;
- обнуляет error_rate SMS-заглушки — e2e детерминирован (APNs — HTTP-шлюз,
  его случайные ставки живут в моке, а не в настройках приложения);
- накатывает `alembic upgrade head` (не `create_all`) и объявляет топологию.

Отдаёт тестам `Infra` с DSN и URL «мёртвого» брокера (закрытый порт 59999 —
connect refused мгновенно, без таймаутов).

## test_api_e2e.py — API-процесс (12 тестов)

Приложение `create_app()` целиком с реальными зависимостями. Задача:
контракт `POST /v1/notifications`, идемпотентность, пробы, поведение при
недоступном брокере. Глубина quorum-очередей ждётся опросом (статистика
management API запаздывает ~5 с), сообщения читаются `basic.get` через aio-pika.

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_health_ok` | liveness-проба | `GET /health` → 200 `{"status": "ok"}` |
| `test_ready_all_dependencies_up` | readiness при живой инфраструктуре | `GET /ready` → 200, database/redis/rabbitmq = true |
| `test_post_rejects_missing_and_wrong_secret` | internal-аутентификация | POST без заголовка `x-internal-secret` и с неверным → 401 |
| `test_post_creates_notification_and_publishes` | основной сценарий создания | 201, status=pending, ttl=60 по умолчанию; строка в БД с ключом и payload; в `fanout.ingest` опубликован id уведомления |
| `test_post_without_idempotency_key_creates_row` | POST без ключа идемпотентности | каждый запрос — новое уведомление (разные id), 201 |
| `test_duplicate_key_returns_same_id_and_republishes` | replay по ключу | повторный POST с тем же ключом → тот же id и повторная публикация (self-heal потерянного ingest) |
| `test_in_flight_key_returns_409_then_succeeds` | конкурентный запрос с тем же ключом | пока ключ «в полёте» в Redis → 409 + `Retry-After`; после освобождения → 201 |
| `test_unknown_event_type_returns_422_without_side_effects` | валидация event_type по routing_rules | 422, новых строк в БД нет |
| `test_idempotency_key_too_long_returns_422` | граница длины ключа (128) | ключ 129 символов → 422 |
| `test_ready_reports_rabbit_down` | readiness при мёртвом брокере | 503, rabbitmq=false, database/redis=true |
| `test_post_with_dead_broker_returns_503_after_commit` | порядок «коммит до publish» | строка уже в БД, publish упал → 503; повтор с тем же ключом вернёт строку и перепубликует |
| `test_dead_broker_publish_exception_type` | тип исключения publish в мёртвый брокер | фиксирует тип для маппинга в 503 (печатается в вывод), ошибка обязана быть |

## test_consumers_e2e.py — consumer-процесс (20 тестов)

Полный конвейер без API: приложение поднимается в порядке run()
(lifespan → start → stop), ingest публикуется внешним подключением.
Задача: fanout → claim → отправка → результат, ретраи, парковка, reaper.
Ретраи планирует БД (`next_attempt_at`), исход проверяется опросом БД.
FCM подменяется детерминированным фейком (`_FakeFcmGateway`) через
`gateway_overrides` — в сеть тесты не ходят; SMS — заглушка, APNs — HTTP-шлюз,
но iOS-доставки в этих сценариях не отправляются.

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_full_pipeline_happy_path` | сквозной конвейер + double-publish self-heal | двойная публикация не двоит доставки; 2 успешные доставки (android+sms) в PROVIDER_ACCEPTED, attempts=1; push_ios сохранён как `skipped`/`no_device` |
| `test_ingest_unknown_event_parks` | событие вне routing_rules | сообщение уходит в `parking.undeliverable` (DLX), уведомление остаётся PENDING, доставок нет |
| `test_retry_exhaustion_marks_failed` | исчерпание ретраев | FCM-фейк и SMS-заглушка всегда ошибаются (retryable); после 3 попыток обе реальные доставки FAILED, skipped push_ios не участвует; родитель не трогается (закрытие — работа reaper'а) |
| `test_nonretryable_failure_deactivates_device` | постоянная ошибка токена | `retryable=False, device_invalid=True` → доставка FAILED без повтора, устройство деактивировано (`is_active=false`) |
| `test_permanent_failure_without_device_invalid_keeps_device_active` | постоянная ошибка не из-за токена | `retryable=False, device_invalid=False` → доставка FAILED, устройство остаётся активным |
| `test_reaper_closes_expired_notification` | TTL-закрытие | уведомление с ttl=1 без публикаций протухает; reaper переводит его в FAILED |
| `test_push_payload_contains_ack_token` | ack_token в payload push | push-payload содержит 64-hex `ack_token`; в SMS-payload его нет (подтверждения у SMS нет) |
| `test_fallback_skipped_when_push_acked` | send-time guard fallback | push уже `client_acked`, fallback due → SMS-доставка `skipped`, SMS-шлюз не вызывался |
| `test_fallback_becomes_primary_without_push` | fallback без push-таргета | нет устройств → SMS создаётся сразу (`is_fallback=false`, delay 0) и уходит первой же попыткой; push-каналы сохранены как `skipped`/`no_device` |
| `test_push_disabled_sends_sms_immediately` | push выключен на устройстве | push_android сохранён как `skipped`/`push_disabled`, push_ios — как `skipped`/`no_device`; SMS создаётся сразу (`is_fallback=false`) и уходит первой попыткой; push-шлюз не вызывался |
| `test_mixed_push_enabled_devices_keep_fallback` | смешанные устройства | push только на включённое; выключенное устройство сохранено как `skipped`/`push_disabled`, push_ios — как `skipped`/`no_device`; SMS остаётся `is_fallback=true` |
| `test_worker_skips_push_when_disabled` | send-time guard `push_enabled` | push выключили после fanout → доставка `skipped`, reason `push_disabled`, шлюз не вызывался |
| `test_push_only_event_persists_skipped_per_device_and_reaper_failed` | push-only без успеха | два выключенных android-устройства → две `skipped`/`push_disabled`; push_ios → `skipped`/`no_device`; reaper ставит уведомлению FAILED |
| `test_no_device_persists_channel_level_skipped` | нет устройств | по одной channel-level `skipped`-строке на каждый push-канал, `device_id=NULL`, reason `no_device` |
| `test_disabled_by_prefs_persists_per_device_skipped` | канал выключен в prefs | push_android → `skipped`/`disabled_by_prefs` на каждое активное устройство; push_ios → `skipped`/`no_device` |
| `test_disabled_by_prefs_without_devices_persists_channel_level_skipped` | prefs выключены, устройств нет | push_android → одна `skipped`/`disabled_by_prefs` с `device_id=NULL`; push_ios → `no_device` |
| `test_disabled_fallback_persists_skipped` | fallback выключен в prefs | push уходит, SMS сохранена как `skipped`/`disabled_by_prefs`; SMS-шлюз не вызывался |
| `test_skipped_rows_are_idempotent` | повторная вставка skipped | повторный fanout не создаёт дубль skipped-строки |
| `test_skipped_rows_not_claimed_by_worker` | терминальность skipped | воркер не забирает строку, `processed=0`, шлюз не вызывался |
| `test_ingest_republisher_heals_lost_publish` | потерянный publish после commit | уведомление со старённым `created_at` без публикации добирается фоновым poller'ом: `fanout_done` + push-доставка `PROVIDER_ACCEPTED` |

## test_device_routes_e2e.py — регистрация токена и device_ack (15 тестов)

E2E-тесты новых роутов поверх общего `infra`: `PUT /v1/devices` и
`POST /v1/notifications/device_ack`. Доставки для ack готовятся напрямую
через репозитории (`insert_for_fanout` + `mark_delivered`), чтобы проверять
именно семантику подтверждения, а не создание уведомления.

`PUT /v1/devices` закрыт `x-internal-secret` (JWT устройства проверяет gateway);
`POST /v1/notifications/device_ack` секрета не требует — защита в самом
`ack_token`.

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_put_device_creates_row` | первичная регистрация токена | 200; user_id/platform/app_version сохранены, `is_active=true`, `last_seen_at` заполнен; в БД одна строка |
| `test_put_device_switches_owner` | смена пользователя на устройстве | повторный PUT того же токена другим user_id → тот же `device_id`, владелец и platform перезаписаны, `is_active=true`; строка одна (глобальная уникальность `push_token`) |
| `test_put_device_requires_secret` | internal-аутентификация | без `x-internal-secret` → 401 |
| `test_device_ack_marks_client_acked` | основной сценарий подтверждения | доставка `provider_accepted` + валидный токен → 204; статус `client_acked`, `acked_at` заполнен |
| `test_device_ack_is_idempotent` | повторный ack | второй POST → 204; статус `client_acked`, `acked_at` не меняется |
| `test_device_ack_unknown_token_returns_204` | неизвестный токен | 204 без ошибки — существование доставки не раскрывается перебором |
| `test_device_ack_expired_token_is_noop` | просроченный токен | 204; статус остаётся `provider_accepted`, `acked_at` пуст |
| `test_device_ack_pending_delivery_is_noop` | доставка ещё не отправлена | 204; статус остаётся `pending` |
| `test_device_ack_failed_delivery_is_noop` | терминально failed доставка | 204; статус остаётся `failed` (случай «SMS уже ушла») |
| `test_device_ack_invalid_token_format_returns_422` | валидация формата токена | токен не 64-hex → 422 |
| `test_device_ack_cancels_pending_fallback` | ack отменяет SMS-fallback | push `client_acked`; pending SMS → `skipped`, last_error=`fallback_cancelled_client_acked` |
| `test_put_device_creates_with_push_disabled` | создание с `push_enabled=false` | 200; в ответе и БД `push_enabled=false` |
| `test_put_device_defaults_push_enabled_true` | поле не передано | новое устройство → `push_enabled=true` |
| `test_put_device_preserves_push_enabled_when_omitted` | повтор без поля | сохранённое `false` не сбрасывается |
| `test_put_device_updates_push_enabled` | повтор с `true` | значение меняется на `true` |

## test_gateway.py — FcmGateway и ApnsGateway, юнит (44 теста)

Маппинг протоколов FCM HTTP v1 и APNs в `GatewayResult` без сети:
`httpx2.MockTransport` перехватывает запросы. Контракты моков подтверждены
живыми запросами (см. known_issues.md, записи «FCM-шлюз: только token…»
и «APNs-шлюз и мок»). DSN в настройках фиктивные — подключения не создаются.
APNs-тесты используют `_apns_gateway_with`/`_apns_error_gateway`; ключевое
отличие от FCM — `device_invalid` (только `BadDeviceToken`/`Unregistered`).

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_success_maps_name_and_builds_request` | формирование запроса и успех | URL `/v1/projects/{id}/messages:send`, Bearer-заголовок; ровно один таргет `token` (без topic/condition); `data` = весь payload со строковыми значениями; `notification` из title/body; 200 → ok=True, provider_message_id = `name` |
| `test_payload_without_title_body_has_no_notification` | payload без title/body | блок `notification` отсутствует, данные уходят только в `data` |
| `test_permanent_errors_not_retryable` (3 кейса) | постоянные ошибки: 400 INVALID_ARGUMENT, 404 UNREGISTERED, 403 SENDER_ID_MISMATCH | ok=False, retryable=False (воркер гасит устройство) |
| `test_transient_errors_retryable` (4 кейса) | временные ошибки: 401 THIRD_PARTY_AUTH_ERROR, 429 QUOTA_EXCEEDED, 500 INTERNAL, 503 UNAVAILABLE | ok=False, retryable=True. Маппинг по errorCode из details, а не по HTTP-статусу (у 401 status=INVALID_ARGUMENT) |
| `test_network_error_is_retryable` | сетевой сбой (ConnectError) | ok=False, retryable=True, текст ошибки содержит тип исключения |
| `test_non_json_error_body_is_retryable` | не-JSON тело ошибки (502 HTML от прокси) | не падаем, ok=False, retryable=True |
| `test_missing_recipient_is_permanent_without_http_call` | recipient=None | ok=False, retryable=False, HTTP-вызов не происходит |
| `test_retry_after_delta_seconds_is_mapped` | `Retry-After: 1` на 429 | `retry_after_seconds=1.0`, `retry_after_overrides_config=True` |
| `test_retry_after_zero_is_mapped` | `Retry-After: 0` | `0.0`, флаг True (пол 1 с применяет `Settings`) |
| `test_retry_after_http_date_is_mapped` | `Retry-After` как HTTP-date | значение в окне 8–10 с от now |
| `test_retry_after_absent_is_none` | заголовка нет | `retry_after_seconds=None`, флаг False |
| `test_retry_after_invalid_is_none` | `Retry-After: soon` | None/False |
| `test_retry_after_past_http_date_is_none` | дата в прошлом | None/False |
| `test_retry_after_on_503_does_not_override_config` | 503 + `Retry-After: 1` | hint=1.0, флаг False (конфиг как пол) |
| `test_retry_after_ignored_for_permanent_error` | 400 + `Retry-After: 1` | hint None, флаг False |

### ApnsGateway

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_apns_client_is_configured` | конфигурация HTTP-клиента | base_url мока; заголовки `Authorization: Bearer`, `apns-topic`, `apns-push-type` |
| `test_apns_success_builds_request` | запрос и успех | URL `/3/device/{token}`, contentType `application/json`, валидный `apns-id`; тело: `aps.alert` из title/body, `mutable-content: 1`, `ack_token` и custom-ключи на корне; клиентский `aps` игнорируется; 200 → ok, provider_message_id = эхо `apns-id` |
| `test_apns_without_title_body_has_empty_alert` | payload без title/body | `aps == {"mutable-content": 1}`, остальные ключи на корне |
| `test_apns_non_string_alert_values_are_coerced` | title/body не str | значения приводятся к строке |
| `test_apns_missing_recipient_is_permanent_without_http_call` | recipient=None | ok=False, retryable=False, HTTP-вызов не происходит |
| `test_apns_invalid_token_reasons_set_device_invalid` (2 кейса) | 400 BadDeviceToken, 410 Unregistered | retryable=False, `device_invalid=True` (воркер деактивирует устройство) |
| `test_apns_permanent_errors_do_not_invalidate_device` (6 кейсов) | BadRequest/MissingTopic/MissingPushType/PayloadEmpty/InvalidProviderToken/PayloadTooLarge | retryable=False, `device_invalid=False` |
| `test_apns_404_is_permanent_without_device_invalidation` | токен со слэшем → 404 | retryable=False, `device_invalid=False` |
| `test_apns_transient_errors_are_retryable` (3 кейса) | 429, 503, 500 | retryable=True, `device_invalid=False` |
| `test_apns_retry_after_delta_seconds_is_mapped` | `Retry-After: 1` на 429 | hint=1.0, флаг True |
| `test_apns_retry_after_on_503_does_not_override_config` | 503 + `Retry-After: 1` | hint=1.0, флаг False |
| `test_apns_retry_after_http_date_is_mapped` | `Retry-After` как HTTP-date | значение в окне 8–10 с |
| `test_apns_network_error_is_retryable` | ConnectError | retryable=True, текст содержит тип исключения |
| `test_apns_non_json_error_body_5xx_is_retryable` | 502 HTML от прокси | не падаем, retryable=True |
| `test_apns_oversized_payload_is_permanent_without_http_call` | payload > 4096 байт | retryable=False, HTTP-вызов не происходит |
| `test_apns_voip_uses_larger_payload_limit` | push_type=voip | payload 4100 байт проходит (лимит 5120) |

## test_retry_policy.py — расчёт задержки, юнит (10 тестов)

`Settings.retry_delay_for` без БД/сети. Базовый конфиг `[5, 15, 60]`.

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_429_hint_shorter_than_config_shortens_delay` | 429, hint 1 | 1 с |
| `test_429_zero_hint_uses_floor` | 429, hint 0 | 1 с (пол) |
| `test_429_hint_longer_than_config_is_used` | 429, hint 20 | 20 с |
| `test_429_hint_is_capped_by_max_retry_delay` | 429, hint 1000 | 60 с (потолок) |
| `test_non_429_hint_cannot_shorten_below_config` | 503, hint 1 | 5 с (конфиг как пол) |
| `test_non_429_hint_can_postpone_retry` | 503, hint 20 | 20 с |
| `test_non_429_hint_is_capped_too` | 503, hint 1000 | 60 с |
| `test_absent_hint_uses_config` | hint None | 5 с |
| `test_fractional_hint_rounds_up` | 429, hint 7.2 | 8 с |
| `test_attempt_beyond_schedule_uses_last_delay` | attempt=10 | 60 с |

## test_requeue.py — операторский повтор failed-доставок (8 тестов)

`DeliveryRepository.requeue_failed`: DB-centric replay. Guards — живое
уведомление (не FAILED, не истекло) и активное устройство; `attempts`
сбрасывается. `dry_run` возвращает кандидатов без изменений.

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_requeue_resets_failed_to_pending` | базовый повтор | failed → pending, `attempts=0`, `next_attempt_at=now()` |
| `test_dry_run_returns_candidates_without_changes` | dry-run | возвращает id кандидатов, статус не меняется |
| `test_expired_notification_skipped` | протухшее уведомление | доставка не воскрешается |
| `test_closed_notification_skipped` | уведомление в FAILED | доставка не воскрешается |
| `test_deactivated_device_skipped` | неактивное устройство | доставка пропускается (постоянная ошибка уже погасила устройство) |
| `test_channel_filter` | фильтр по каналу | повторяются только доставки выбранного канала |
| `test_since_window_filter` | окно `updated_at >= failed_since` | старые failed-доставки не попадают в выборку |
| `test_requeued_delivery_is_sent_by_worker` | интеграция с воркером | после requeue poller/воркер отправляет доставку |

## test_republisher.py — poller переопубликации, интеграционный (6 тестов)

`NotificationRepublisher` поверх реальных Postgres и Redis; брокер подменяется
записывающей заглушкой (в Rabbit не ходит). Проверяется выбор застрявших
`pending`-уведомлений и троттлинг переопубликации.

| Тест | Что проверяется | Ожидаемое поведение |
|---|---|---|
| `test_republish_picks_stale_pending` | выбор застрявшего pending | состаренный `created_at` → публикуется ровно один id |
| `test_fresh_pending_not_republished` | свежий pending | не выбирается, публикаций нет |
| `test_fanout_done_not_republished` | уже разобранное уведомление | `fanout_done` не выбирается |
| `test_throttle_prevents_second_republish` | Redis-троттлинг | второй проход подряд не публикует (ключ `SET NX EX`) |
| `test_throttle_recovers_after_redis_error` | Redis недоступен | публикует без дедупа (лечение важнее) |
| `test_publish_error_does_not_raise` | ошибка брокера | исключение проглатывается, `run_once` → 0 |
