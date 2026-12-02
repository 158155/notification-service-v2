from __future__ import annotations

from functools import lru_cache
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ns.config import get_settings
from ns.db.models import DeliveryChannel


class RoutingRulesError(Exception):
    """Файл правил отсутствует, нечитаем или не соответствует схеме."""


class UnknownEventTypeError(Exception):
    """Событие не описано ни в одном правиле.
    Отдаём 422, без дефолтного значения
    """

    def __init__(self, event_type: str) -> None:
        self.event_type = event_type
        super().__init__(f"no routing rule for event_type={event_type!r}")


class FallbackRule(BaseModel):
    """Младший каналЖ отправлется, только если старшие не подтверждены"""

    model_config = ConfigDict(extra="forbid")

    channel: DeliveryChannel
    delay_seconds: int | None = Field(default=None, ge=0)


class Rule(BaseModel):
    """Одно правило: параллельные каналы и опциональный fallback."""

    model_config = ConfigDict(extra="forbid")

    channels: list[DeliveryChannel] = Field(min_length=1)
    fallback: FallbackRule | None = None

    @field_validator("channels")
    @classmethod
    def _no_duplicates(cls, value: list[DeliveryChannel]) -> list[DeliveryChannel]:
        if len(set(value)) != len(value):
            dupes = sorted({c for c in value if value.count(c) > 1})
            msg = f"duplicate channels in rule: {[str(d) for d in dupes]}"
            raise ValueError(msg)
        return value

    @model_validator(mode="after")
    def _fallback_not_in_channels(self) -> Rule:
        if self.fallback is not None and self.fallback.channel in self.channels:
            msg = "fallback channel mast not be in channels"
            raise ValueError(msg)
        return self


class RoutingRules(BaseModel):
    """Файл целиком."""

    model_config = ConfigDict(extra="forbid")

    event_types: dict[str, Rule] = Field(min_length=1)


@lru_cache(maxsize=1)
def load_rules() -> RoutingRules:
    """Читает и валидирует routing_rules.yaml. Бросает RoutingRulesError."""
    path = get_settings().routing_rules_path
    if not path.is_file():
        msg = f"routing rules file not found: {path}"
        raise RoutingRulesError(msg)

    try:
        raw: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        msg = f"cannot parse {path}: {exc}"
        raise RoutingRulesError(msg) from exc

    if raw is None:
        msg = f"{path} is empty"
        raise RoutingRulesError(msg)

    try:
        return RoutingRules.model_validate(raw)
    except ValueError as exc:
        msg = f"invalid routing rules in {path}: {exc}"
        raise RoutingRulesError(msg) from exc


def reload_rules() -> None:
    """Сбросить кэш. Для тестов и для перечитывания после правки файла."""
    load_rules.cache_clear()


def rule_for(event_type: str) -> Rule:
    """Правило целиком. Бросает UnknownEventTypeError, если правила нет."""
    rules = load_rules()
    rule = rules.event_types.get(event_type)
    if rule is None:
        raise UnknownEventTypeError(event_type)
    return rule


def channels_for(event_type: str) -> tuple[DeliveryChannel, ...]:
    """Каналы для события. Бросает UnknownEventTypeError, если правила нет."""
    rule = rule_for(event_type)
    channels = list(rule.channels)

    if rule.fallback is not None:
        channels.append(rule.fallback.channel)
    return tuple(channels)


def known_event_types() -> tuple[str, ...]:
    """Список описанных событий — для сообщения об ошибке и для /ready."""
    return tuple(sorted(load_rules().event_types))
