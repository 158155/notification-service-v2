"""Unit-тесты расчёта задержки повтора: без БД, сети и брокера."""

from __future__ import annotations

from ns.config import Settings


def _settings() -> Settings:
    return Settings(
        postgres_dsn="postgresql+asyncpg://u:p@localhost/test",
        redis_url="redis://localhost:6379/0",
        rabbitmq_url="amqp://guest:guest@localhost:5672/",
        internal_api_secret="test-secret",
        retry_delays_seconds=[5, 15, 60],
    )


def test_429_hint_shorter_than_config_shortens_delay() -> None:
    assert _settings().retry_delay_for(0, 1.0, allow_shortening=True) == 1


def test_429_zero_hint_uses_floor() -> None:
    assert _settings().retry_delay_for(0, 0.0, allow_shortening=True) == 1


def test_429_hint_longer_than_config_is_used() -> None:
    assert _settings().retry_delay_for(0, 20.0, allow_shortening=True) == 20


def test_429_hint_is_capped_by_max_retry_delay() -> None:
    assert _settings().retry_delay_for(0, 1000.0, allow_shortening=True) == 60


def test_non_429_hint_cannot_shorten_below_config() -> None:
    assert _settings().retry_delay_for(0, 1.0) == 5


def test_non_429_hint_can_postpone_retry() -> None:
    assert _settings().retry_delay_for(0, 20.0) == 20


def test_non_429_hint_is_capped_too() -> None:
    assert _settings().retry_delay_for(0, 1000.0) == 60


def test_absent_hint_uses_config() -> None:
    assert _settings().retry_delay_for(0) == 5


def test_fractional_hint_rounds_up() -> None:
    assert _settings().retry_delay_for(0, 7.2, allow_shortening=True) == 8


def test_attempt_beyond_schedule_uses_last_delay() -> None:
    assert _settings().retry_delay_for(10) == 60
