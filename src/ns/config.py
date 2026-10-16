from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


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

    # ----RabbitMQ----
    rabbitmq_url: str

    # ----Auth----
    internal_api_secret: str

    # -----Idempotency-----
    idempotency_ttl_seconds: int = 86_400

    # ----Gateway stubs-----
    gateway_fcm_error_rate: float = Field(default=0.001, ge=0.0, le=1.0)
    gateway_apns_error_rate: float = Field(default=0.001, ge=0.0, le=1.0)
    gateway_sms_error_rate: float = Field(default=0.001, ge=0.0, le=1.0)

    gateway_fcm_latency_seconds: float = 0.05
    gateway_apns_latency_seconds: float = 0.05
    gateway_sms_latency_seconds: float = 0.1

    # -----Retry / backoff----
    retry_delays_seconds: Annotated[list[int], NoDecode] = Field(
        default_factory=lambda: [5, 15, 60]
    )
    max_retry_attempts: int = 3

    @field_validator("retry_delays_seconds", mode="before")
    @classmethod
    def parse_retry_delays(cls, value: object) -> list[int]:
        """Парсит '5,15,60' в [5, 15, 60]."""
        if isinstance(value, str):
            return [int(x.strip()) for x in value.split(",") if x.strip()]
        if isinstance(value, (list, tuple)):
            return [int(x) for x in value]
        raise ValueError(f"Invalid retry_delays_seconds: {value!r}")

    # ----Notification defaults----
    default_notification_ttl_seconds: int = 60

    # ----Routing rules-----
    routing_rules_path: Path = Path("config/routing_rules.yaml")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
