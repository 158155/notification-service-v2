import json
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ns.db.models import NotificationStatus

# Верхняя граница для payload. JSONB в Postgres держит до гигабайта, то есть
# без ограничения один клиент может залить в строку столько, что положит таблицу.
# 1 МБ — с запасом для типичного payload, но не фактор риска.
MAX_PAYLOAD_BYTES = 1024 * 1024

# Уведомление, висящее в pending дольше суток, — это баг, а не замысел.
# Потолок жёсткий, чтобы его нельзя было обойти конфигом молча.
MAX_TTL_SECONDS = 86_400


class NotificationCreateRequest(BaseModel):
    """Тело POST /v1/notifications.

    Здесь нет id, status, created_at, expires_at — ими владеет сервер.
    Если бы модель принималась напрямую, клиент смог бы прислать
    status="delivered" сам, и состояние доставки перестало бы быть доверенным.

    idempotency_key приходит заголовком Idempotency-Key, а не полем тела:
    это повтор одного и того же запроса, а не часть предмета.
    """

    model_config = ConfigDict(extra="forbid")

    user_id: int = Field(ge=1)
    event_type: str = Field(min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)
    ttl_seconds: int | None = Field(default=None, ge=1, le=MAX_TTL_SECONDS)
    priority: str = Field(default="normal", max_length=16)

    @field_validator("payload")
    @classmethod
    def _payload_fits_limit(cls, value: dict[str, Any]) -> dict[str, Any]:
        size = len(json.dumps(value, ensure_ascii=False).encode())
        if size > MAX_PAYLOAD_BYTES:
            msg = f"payload is {size} bytes, limit is {MAX_PAYLOAD_BYTES}"
            raise ValueError(msg)
        return value


class NotificationResponse(BaseModel):
    """Ответ на создание.

    from_attributes позволяет собрать его прямо из ORM-объекта, без ручного
    перечисления полей.
    """

    model_config = ConfigDict(from_attributes=True)

    id: str
    user_id: int
    event_type: str
    status: NotificationStatus
    priority: str
    ttl_seconds: int
    created_at: datetime
    expires_at: datetime
