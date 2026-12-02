from __future__ import annotations

from fastapi import APIRouter, Response, status

from ns.api.deps import SessionDep
from ns.logging import get_logger
from ns.repositories.delivery import DeliveryRepository
from ns.schemas.device import DeviceAckRequest

logger = get_logger(__name__)

# Отдельный роутер без verify_internal_secret: NSE ходит напрямую/bypass JWT.
# Защита - сам ack_token: он непредсказуем и привязан к одной доставке,
# поэтому перебрать чужие delivery_id нельзя.
router = APIRouter(prefix="/v1/notifications", tags=["notifications"])


@router.post("/device_ack", status_code=status.HTTP_204_NO_CONTENT)
async def device_ack(body: DeviceAckRequest, session: SessionDep) -> Response:
    """Подтверждение доставки клиентом.

    Всегда 204: неизвестный/просроченный токен, чужой статус, повтор
    - это не ошибка клиента, а no-op. Так эндпоинт
    идемпотентен и не раскрывает существование доставки перебором.

    Успешный ack отменяет отложенный SMS-fallback этого уведомления:
    старший канал подтверждён, платный канал больше не нужен.
    """
    repo = DeliveryRepository(session)
    acked = await repo.ack_by_token(body.ack_token)

    cancelled = 0
    if acked is not None:
        # Атомарная отмена в той же транзакции, что и ack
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
    return Response(status_code=status.HTTP_204_NO_CONTENT)
