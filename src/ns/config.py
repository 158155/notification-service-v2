import math
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

_RETRY_AFTER_FLOOR_SECONDS = 1


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ----Приложение----
    app_name: str = "notification-service"
    app_env: str = "dev"  # Можно добвать Literal["dev", "prod"]
    app_debug: bool = True

    # ----База данных----
    postgres_dsn: str
    db_pool_size: int = 10
    db_max_overflow: int = 20
    db_pool_timeout_seconds: int = 30

    # Logging
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_format: Literal["console", "json"] = "json"
    sql_echo: bool = False

    # ----Redis----
    redis_url: str
    redis_max_connections: int = 50
    redis_connect_timeout_seconds: float = 5.0
    redis_socket_timeout_seconds: float = 5.0
    redis_health_check_interval_seconds: int = 30

    # ----RabbitMQ----
    rabbitmq_url: str
    rabbitmq_reconnect_interval_seconds: int = 5
    rabbitmq_graceful_timeout_seconds: int = 15

    # ----Consumer loops----
    # Kick ловит первую попытку мгновенно; poller подхватывает отложенные
    # ретраи (next_attempt_at) и kick'и, потерянные брокером.
    worker_poll_interval_seconds: float = 1.0
    # Reaper: закрытие просроченых уведомлений (ExpiryService.run_once).
    reaper_interval_seconds: float = 30.0

    # ----Consumer observability----
    consumer_heartbeat_interval_seconds: float = 5.0
    consumer_heartbeat_ttl_seconds: int = 30
    consumer_metrics_interval_seconds: int = 30
    app_version: str = "dev"

    # ----Fanout recovery----
    # Возраст pending-уведомления, после которого poller переопубликовывает
    # его в ns.ingest. Должен быть заметно больше нормальной задержки fanout
    # и интервала опроса: свежие pending — это нормальная гонка commit→publish.
    fanout_republish_delay_seconds: float = Field(default=15, gt=0)
    # Как часто poller просыпается (sleep-first: брокер стартует после lifespan)
    fanout_republish_interval_seconds: float = Field(default=5, gt=0)
    # Количество застрявших уведомление за один проход
    fanout_republish_batch_size: int = Field(default=100, ge=1)
    # ----Auth----
    internal_api_secret: str

    # -----Idempotency-----
    idempotency_ttl_seconds: int = 86_400

    # ----Gateway stubs-----
    gateway_sms_error_rate: float = Field(default=0.001, ge=0.0, le=1.0)

    gateway_sms_latency_seconds: float = 0.1

    # ----FCM gateway (mock, протокол FCM HTTP v1)-----
    gateway_fcm_base_url: str = "http://192.168.101.10:8082"
    gateway_fcm_project_id: str = "notification-service"
    gateway_fcm_auth_token: str = "mock-token"
    gateway_fcm_timeout_seconds: float = 10.0

    # ----APNs gateway (mock, протокол APNs HTTP/2)
    gateway_apns_base_url: str = "http://192.168.101.10:8083"
    gateway_apns_auth_token: str = "mock.jwt.token"
    gateway_apns_topic: str = "com.example.app"
    gateway_apns_push_type: str = "alert"  # alert, background, voip
    gateway_apns_timeout_seconds: float = 10.0
    gateway_apns_payload_limit: int = Field(default=4096, ge=1)
    gateway_apns_voip_payload_limit: int = Field(default=5120, ge=1)

    # -----Retry / backoff----
    # Единственный источник истины: список задержек. Число попыток выводится
    # из его длины (max_retry_attempts), держать второе поле отдельно нельзя —
    # они разъедутся, и в коде появится delays[min(attempts, len(delays)-1)].
    retry_delays_seconds: Annotated[list[int], NoDecode] = Field(
        default_factory=lambda: [5, 15, 60]
    )

    @field_validator("retry_delays_seconds", mode="before")
    @classmethod
    def parse_retry_delays(cls, value: object) -> list[int]:
        """Парсит '5,15,60' в [5, 15, 60]."""
        if isinstance(value, str):
            return [int(x.strip()) for x in value.split(",") if x.strip()]
        if isinstance(value, (list, tuple)):
            return [int(x) for x in value]
        raise ValueError(f"Invalid retry_delays_seconds: {value!r}")

    @property
    def max_retry_attempts(self) -> int:
        """Сколько попыток доставки всего, включая первую."""
        return len(self.retry_delays_seconds)

    def retry_delay_for(
        self,
        attempt: int,
        retry_after_seconds: float | None = None,
        *,
        allow_shortening: bool = False,
    ) -> int:
        """Задержка перед попыткой номер attempt (0-based).

        retry_after_seconds — подсказка шлюза. allow_shortening=True (429):
        подсказка может сократить задержку, но не ниже
        _RETRY_AFTER_FLOOR_SECONDS. allow_shortening=False (503 и прочие):
        конфиг — нижняя граница. Потолок в обоих случаях —
        max(retry_delays_seconds).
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

    # ----Notification defaults----
    default_notification_ttl_seconds: int = 60
    sms_fallback_delay_seconds: int = Field(default=30, ge=0)

    # ----Routing rules-----
    routing_rules_path: Path = Path("config/routing_rules.yaml")

    # ----Device ack----
    # Срок жизни токена в payload push
    ack_token_ttl_seconds: int = 172800  # 48 часов


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
