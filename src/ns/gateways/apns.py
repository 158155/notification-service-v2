from __future__ import annotations

from ns.config import Settings, get_settings
from ns.gateways.base import StubGateway


class ApnsGateway(StubGateway):
    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        super().__init__(
            name="apns",
            error_rate=s.gateway_apns_error_rate,
            latency_seconds=s.gateway_apns_latency_seconds,
        )
