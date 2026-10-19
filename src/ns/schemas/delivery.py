from datetime import datetime

from pydantic import BaseModel, ConfigDict

from ns.db.models import DeliveryChannel, DeliveryStatus


class DeliveryResponse(BaseModel):
    """Попытка доставки по одному конвейеру (канал + устройство)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    notification_id: str
    channel: DeliveryChannel
    status: DeliveryStatus
    attempts: int
    last_error: str | None
    provider_message_id: str | None
    next_attempt_at: datetime
