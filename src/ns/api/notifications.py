from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException
from faststream.exceptions import IncorrectState

from ns.api.deps import NotificationServiceDep, SessionDep, verify_internal_secret
from ns.schemas.notification import NotificationCreateRequest, NotificationResponse
from ns.services.notification import DublicateInFlightError
from ns.services.routing_rules import UnknownEventTypeError, known_event_types

# Длина ключа ограничена колонкой notifications.idempotency_key (String(128))
# Нужна проверка перед передачей ключа в БД, иначе 500, а не 422

MAX_IDEMPOTENCY_KEY_LENGTH = 128

router = APIRouter(
    prefix="/v1/notifications",
    tags=["notifications"],
    dependencies=[Depends(verify_internal_secret)],
)


@router.post("", status_code=201, response_model=NotificationResponse)
async def create_notification(
    body: NotificationCreateRequest,
    session: SessionDep,
    service: NotificationServiceDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> NotificationResponse:
    if idempotency_key is not None and len(idempotency_key) > MAX_IDEMPOTENCY_KEY_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=f"idempotency_key {idempotency_key} is longer than {MAX_IDEMPOTENCY_KEY_LENGTH}",
        )
    try:
        notification = await service.create(
            session,
            user_id=body.user_id,
            event_type=body.event_type,
            payload=body.payload,
            priority=body.priority,
            ttl_seconds=body.ttl_seconds,
            idempotency_key=idempotency_key,
        )

    except UnknownEventTypeError as exc:
        raise HTTPException(
            status_code=422,
            detail=f"unknown event_type {exc.event_type!r}, known: {list(known_event_types())}",
        ) from exc

    except DublicateInFlightError as exc:
        raise HTTPException(
            status_code=409,
            detail=str(exc),
            headers={"Retry-After": "1"},
        ) from exc

    except IncorrectState as exc:
        # Брокер не подключен (lifespan стартует без fail_fast).
        # Строка уже закомичена: повтор с тем же idempotency_key
        # вернёт её и перепубликует""
        raise HTTPException(
            status_code=503,
            detail="message broker is unavailable, try later",
            headers={"Retry-After": "5"},
        ) from exc
    return NotificationResponse.model_validate(notification)
