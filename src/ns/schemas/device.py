from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from ns.db.models import DevicePlatform


class DeviceRegisterRequest(BaseModel):
    """
    Тело PUT /v1/devices.

    user_id приходит от gateway.
    token - push-токен (FCM/APNs); он и есть естественный ключ устройства.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    user_id: int = Field(ge=1)
    platform: DevicePlatform
    token: str = Field(min_length=1, max_length=512)
    app_version: str | None = Field(default=None, max_length=32)
    # None - клиент не передал поле: при обновлении не меняем текущее значение
    # при регистрации усройства считаем True
    push_enabled: bool | None = None


class DeviceRegisterResponse(BaseModel):
    """
    Ответ на регистрацию токена.

    В модели Device поле называется id; наружу отдаём device_id через
    validation_alias, чтобы не менять ORM ради имени поля в API.
    """

    model_config = ConfigDict(from_attributes=True)
    device_id: int = Field(validation_alias="id")
    user_id: int
    platform: DevicePlatform
    is_active: bool
    push_enabled: bool
    last_seen_at: datetime | None


class DeviceAckRequest(BaseModel):
    """
    Тело POST /v1/notifications/device_ack.

    ack_token: 64-символьный hex, сгенерированный сервисом при отправке
    push.
    Сам по себе является авторизацией: он непредсказуем и привязан
    к одной доставке. На gateway для этого запроса байпасим проврку jwt
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    ack_token: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
