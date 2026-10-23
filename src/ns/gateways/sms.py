from __future__ import annotations

from ns.config import Settings, get_settings
from ns.gateways.base import StubGateway


class FcmGateway(StubGateway):
    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        super().__init__(
            name="sms",
            error_rate=s.gateway_sms_error_rate,
            latency_seconds=s.gateway_sms_latency_seconds,
        )
