# План: Retry-After от шлюза

Статус: реализовано и проверено, 2026-12-01, ветка `feature/retry-after-delay`.
Связанная запись: `known_issues.md` → «Retry-After от шлюза — решено».

## Цель

Читать заголовок `Retry-After` из ответа FCM-шлюза и учитывать его при
планировании повтора. Сейчас `429 QUOTA_EXCEEDED` маппится в обычную временную
ошибку, и воркер всегда берёт задержку из `retry_delays_seconds` (5/15/60 с).

## Принятая политика: гибрид

Мок присылает `Retry-After: 1` на **любой** fault-ответ (`_fault_response`),
включая постоянные ошибки. Поэтому политика различается по типу ответа:

| Ответ | Что делаем с `Retry-After` |
|---|---|
| `429` (rate limit / quota) | Подсказка **главнее конфига**: может сократить задержку, но не ниже 1 с и не выше потолка |
| `503` и прочие временные ошибки | Конфиг — нижняя граница: подсказка может только отодвинуть повтор |
| Постоянные ошибки (`400/404/403`) | Заголовок игнорируем: повтора нет |
| Заголовка нет / нечитаем / дата в прошлом | Обычный конфиг |

Для мока это значит: `429` с `Retry-After: 1` даёт повтор через 1 с, а не через
5 с. Для `503` с тем же заголовком задержка остаётся конфигной (5 с).

## Принятые решения

1. **Контракт расширяется, а не заменяется.** В `GatewayResult` появляются
   `retry_after_seconds: float | None` и флаг
   `retry_after_overrides_config: bool`. Заглушки APNs/SMS ничего не заполняют.
2. **Шлюз отдаёт сырую подсказку и признак «можно сокращать».** `FcmGateway`
   парсит заголовок; флаг выставляет только для `429`. Ограничения (пол,
   потолок) живут в `Settings`.
3. **Потолок — максимальная задержка из `retry_delays_seconds`** (по умолчанию
   60 с). Иначе шлюз может «заморозить» доставку за пределами TTL.
4. **Пол для сокращения — 1 с.** Отдельную настройку не вводим: константа в
   `config.py`.
5. **`Retry-After` не отменяет счётчик попыток и TTL.** Если задержка вышла за
   `expires_at`, reaper закроет уведомление раньше повтора — это ожидаемо.
6. **Миграций БД нет.** Только код, расчёт задержки и тесты.

## Изменения по файлам

### `src/ns/gateways/base.py`

```python
@dataclass(frozen=True, slots=True)
class GatewayResult:
    ok: bool
    provider_message_id: str | None = None
    error: str | None = None
    retryable: bool = False
    # Подсказка шлюза, сколько ждать до повтора. Только для временных ошибок.
    retry_after_seconds: float | None = None
    # True — подсказка может сократить задержку ниже конфига (429).
    # False — конфиг остаётся нижней границей (503 и прочие).
    retry_after_overrides_config: bool = False
```

Обновить docstring: поля имеют смысл только при `ok=False, retryable=True`.

### `src/ns/gateways/fcm.py`

```python
import math
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime


def _parse_retry_after(value: str | None) -> float | None:
    """Retry-After: delta-seconds или HTTP-date (RFC 9110).

    None — заголовка нет, он нечитаем, отрицательный/нечисловой,
    либо дата уже прошла.
    """
    if not value:
        return None

    try:
        seconds = float(value)
    except ValueError:
        pass
    else:
        if math.isfinite(seconds) and seconds >= 0:
            return seconds
        return None

    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=UTC)

    seconds = (retry_at - datetime.now(UTC)).total_seconds()
    return seconds if seconds > 0 else None
```

В `_map_error`:

```python
retryable = error_code not in _PERMANENT_ERROR_CODES
retry_after = _parse_retry_after(response.headers.get("Retry-After")) if retryable else None
return GatewayResult(
    ok=False,
    error=f"fcm HTTP {response.status_code} {error_code}: {message}",
    retryable=retryable,
    retry_after_seconds=retry_after,
    retry_after_overrides_config=(retry_after is not None and response.status_code == 429),
)
```

Замечания:

- `httpx2` отдаёт заголовки без учёта регистра.
- `parsedate_to_datetime` понимает IMF-fixdate/RFC 850/asctime; naive-дату
  считаем UTC.
- Дробные delta-seconds принимаем как `float` (мок может прислать `1.5`),
  хотя RFC требует целое.
- На постоянных ошибках заголовок не парсим вообще.

### `src/ns/config.py`

```python
import math

_RETRY_AFTER_FLOOR_SECONDS = 1


def retry_delay_for(
    self,
    attempt: int,
    retry_after_seconds: float | None = None,
    *,
    allow_shortening: bool = False,
) -> int:
    """Задержка перед попыткой номер attempt (0-based).

    retry_after_seconds — подсказка шлюза.
    allow_shortening=True (429): подсказка может сократить задержку,
    но не ниже _RETRY_AFTER_FLOOR_SECONDS.
    allow_shortening=False (503+): конфиг — нижняя граница.
    Потолок в обоих случаях — max(retry_delays_seconds).
    """
    base = self.retry_delays_seconds[min(attempt, len(self.retry_delays_seconds) - 1)]
    if retry_after_seconds is None:
        return base

    cap = max(self.retry_delays_seconds)
    if allow_shortening:
        delay = max(retry_after_seconds, _RETRY_AFTER_FLOOR_SECONDS)
    else:
        delay = max(base, retry_after_seconds)
    return math.ceil(min(delay, cap))
```

### `src/ns/consumers/base.py`

В ветке `rescheduled`:

```python
delay = self._settings.retry_delay_for(
    delivery.attempts,
    retry_after_seconds=result.retry_after_seconds,
    allow_shortening=result.retry_after_overrides_config,
)
```

Для наблюдаемости добавить в лог `delivery_attempted`:

```python
retry_after_seconds = (result.retry_after_seconds,)
retry_after_overrides_config = (result.retry_after_overrides_config,)
retry_delay_seconds = (delay,)  # None для терминальных исходов
```

`delay` объявить как `int | None = None` перед ветвлением и присвоить только в
`rescheduled`.

### `known_issues.md`

После реализации перевести запись в «решено» (дата, ветка), добавить «Решение»
и «Проверку». Историческое обоснование сохранить.

### `tests/readme_tests.md`

Обновить количество тестов и добавить строки про новые unit-тесты.

## Тесты

### `tests/test_gateway.py` — парсинг и флаг

Через `_gateway_with`/`_error_gateway` и `httpx2.MockTransport`, без сети:

- `test_retry_after_delta_seconds_is_mapped`: 429 + `Retry-After: 1` (как у
  мока) → `retry_after_seconds == 1.0`, `retry_after_overrides_config is True`.
- `test_retry_after_zero_is_mapped`: `Retry-After: 0` → `0.0`, флаг True для
  429 (пол 1 с применяется в `Settings`).
- `test_retry_after_http_date_is_mapped`: дата `now + 10s` в формате
  `format_datetime(..., usegmt=True)` → значение в окне ~8–10 с.
- `test_retry_after_absent_is_none`: поля `None`/`False`.
- `test_retry_after_invalid_is_none`: `Retry-After: soon`.
- `test_retry_after_past_date_is_none`.
- `test_retry_after_on_503_does_not_override_config`: 503 + `1` →
  `retry_after_seconds == 1.0`, `retry_after_overrides_config is False`.
- `test_retry_after_ignored_for_permanent_error`: 400 `INVALID_ARGUMENT` +
  заголовок → `retry_after_seconds is None`, флаг False.

### `tests/test_retry_policy.py` (новый, без инфраструктуры)

Прямые тесты `Settings.retry_delay_for`, базовый конфиг `[5, 15, 60]`:

- 429, hint 1, attempt 0 → 1 (сокращение);
- 429, hint 0 → 1 (пол);
- 429, hint 20, attempt 0 → 20 (удлинение в пределах потолка);
- 429, hint 1000 → 60 (потолок);
- 503, hint 1, attempt 0 → 5 (конфиг как пол);
- 503, hint 20 → 20;
- hint `None` → 5;
- дробная подсказка 7.2 (429) → 8 (округление вверх);
- attempt за пределами списка → последняя задержка (с hint None).

### `tests/test_consumers_e2e.py` — не реализовано

Отдельный e2e-тест на связку «подсказка → `next_attempt_at`» не добавлялся:
связка проверена вручную на реальной отправке через мок, а расчёт задержки
и парсинг покрыты unit-тестами. Если понадобится автоматизация, план:
расширить `_FakeFcmGateway` параметрами `retry_after_seconds` и
`overrides_config`, дать 429-подобную ошибку с `retry_after_seconds=3` при
конфиге `[5, 15, 60]` и проверить `next_attempt_at - now` с допуском.

## Проверка

```bash
uv run pytest tests/ -q
uv run mypy .
uvx ruff check .
```

Вручную (если доступен мок FCM):

- `429` с `Retry-After: 1` → в логе `retry_after_seconds=1.0`,
  `retry_after_overrides_config=True`, `retry_delay_seconds=1`;
- `503` с `Retry-After: 1` → `retry_delay_seconds=5` (пол из конфига).

## Не входит в задачу

- Уважение `Retry-After` у APNs/SMS-заглушек — они его не присылают.
- Отдельная настройка потолка/пола `retry_after_*`.
- Каскад SMS и агрегация статусов — отдельные записи в `known_issues.md`.

## Порядок работ

1. Поля `retry_after_seconds` и `retry_after_overrides_config` в `GatewayResult`.
2. `_parse_retry_after` и заполнение в `FcmGateway._map_error`.
3. `Settings.retry_delay_for` с гибридной политикой.
4. Проброс в `_apply_result` + лог.
5. Unit-тесты парсинга и расчёта задержки.
6. e2e-тест связки с `next_attempt_at`.
7. Обновление `known_issues.md` и `tests/readme_tests.md`.
8. Финальный прогон pytest/mypy/ruff.
