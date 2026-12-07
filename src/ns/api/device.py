from __future__ import annotations

from fastapi import APIRouter, Depends, status

from ns.api.deps import SessionDep, verify_internal_secret
from ns.repositories.device import DeviceRepository
from ns.schemas.device import DeviceRegisterRequest, DeviceRegisterResponse

router = APIRouter(
    prefix="/v1/devices",
    tags=["devices"],
    # Gateway проверил JWT устройства и прокидывает
    # internal_secret в запросе
    dependencies=[Depends(verify_internal_secret)],
)


@router.put("", status_code=status.HTTP_200_OK, response_model=DeviceRegisterResponse)
async def register_device(
    body: DeviceRegisterRequest, session: SessionDep
) -> DeviceRegisterResponse:
    """
    UPSERT push-токена: токен - уникальный ключ устройства.

    Повторный вызов при каждом запуске приложения идемпотентен.
    Если на устройстве сменился пользователь, upsert перезапишет user_id
    и вернёт is_active=true - пуши не уйдут прежнему владельцу.

    push_enabled не передан - сохраняем текущее значение; для нового
    устройства считаем true.
    """
    device = await DeviceRepository(session).upsert(
        user_id=body.user_id,
        platform=body.platform,
        push_token=body.token,
        app_version=body.app_version,
        push_enabled=body.push_enabled,
    )
    await session.commit()
    return DeviceRegisterResponse.model_validate(device)
