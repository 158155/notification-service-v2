from __future__ import annotations

import enum
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    Computed,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    false,
    func,
    text,
    true,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from ns.db.base import Base


# ----Enums----
class NotificationStatus(enum.StrEnum):
    """Статусы уведомлений на уровне событий"""

    PENDING = "pending"  # Создано, не разложено по каналам
    FANOUT_DONE = "fanout_done"  # Разложено по каналам
    DELIVERED = "delivered"  # Хотя бы один канал подтвердил приём шлюзом
    FAILED = "failed"  # Все каналы исчерпали попытки


class DeliveryChannel(enum.StrEnum):
    """Каналы доставки уведомления"""

    PUSH_ANDROID = "push_android"
    PUSH_IOS = "push_ios"
    SMS = "sms"


class DeliveryStatus(enum.StrEnum):
    """Статус конкретной попытки доставки"""

    PENDING = "pending"  # Создано, ждет воркер
    SENDING = "sending"  # Отправляется
    PROVIDER_ACCEPTED = "provider_accepted"  # Шлюз вернул 200
    CLIENT_ACKED = "client_acked"  # Клиент пдтвердил получение
    FAILED = "failed"  # Исчерпаны попытки
    SKIPPED = "skipped"  # Канал отключен / нет клиента


class DevicePlatform(enum.StrEnum):
    ANDROID = "android"
    IOS = "ios"


def sa_enum(python_enum: type[enum.Enum], *, name: str) -> Enum:
    """Enum-колонка как VARCHAR + CHECK, без нативного PG-типа.

    values_callable пишет в БД value, а не name ("push_android", не
    "PUSH_ANDROID"). native_enum=False убирает CREATE TYPE: значения
    хранятся в VARCHAR, допустимость держит CHECK-констрейнт, имя которого
    выводится из NAMING_CONVENTION (ck_<table>_<name>).
    """
    return Enum(
        python_enum,
        name=name,
        values_callable=lambda members: [m.value for m in members],
        native_enum=False,
        create_constraint=True,
    )


# ----Models----
class Notification(Base):
    """Событие уведомления. Одна запись - одно "что случилось"."""

    __tablename__ = "notifications"

    id: Mapped[str] = mapped_column(String(26), primary_key=True)  # ULID
    user_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    # Ключ идемпотентности от клиента. Уникальный индекс делает БД границей
    # корректности: повторный POST с тем же ключом обязан упереться в
    # ON CONFLICT, а не положить второе уведомление.
    # Redis SET NX — ускорение, а не гарантия: при потере кэша защита держится
    # только на этом ограничении.
    #
    # Nullable намеренно: Postgres считает NULL-ы в unique-индексе попарно
    # различными, поэтому уведомления без ключа не конфликтуют друг с другом,
    # а с ключом — защищены.
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    priority: Mapped[str] = mapped_column(String(16), nullable=False, default="normal")
    status: Mapped[NotificationStatus] = mapped_column(
        sa_enum(NotificationStatus, name="notification_status"),
        nullable=False,
        default=NotificationStatus.PENDING,
        index=True,
    )
    ttl_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=60)
    # Вычисляемая на стороне БД: не может разойтись с created_at + ttl_seconds.
    # Именно из-за неё ttl_seconds можно хранить относительным значением —
    # воркеру не нужно считать now() - created_at > ttl_seconds самому,
    # такая арифметика не индексируется и расходится между репликами из-за skew часов.
    #
    # Выражение обязано быть IMMUTABLE, иначе Postgres его отвергнет:
    #   make_interval()                        — STABLE, отвергается
    #   created_at + ttl * interval            — STABLE: timestamptz + interval
    #                                            зависит от TimeZone сессии (DST)
    # AT TIME ZONE 'UTC' с константой — IMMUTABLE, и результат не зависит от
    # таймзоны сессии.
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        Computed(
            "(created_at AT TIME ZONE 'UTC' + ttl_seconds * INTERVAL '1 second')"
            " AT TIME ZONE 'UTC'",
            persisted=True,
        ),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    deliveries: Mapped[list[NotificationDelivery]] = relationship(
        back_populates="notification",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    __table_args__ = (
        # Для запросов "что нового у пользователя за последние N минут"
        Index("ix_notifications_user_id_created_at", user_id, created_at),
        UniqueConstraint("idempotency_key", name="uq_notifications_idempotency_key"),
        # Очистка протухших. Частичный: терминальные статусы в выборку не попадают,
        # а именно их будет большинство. Литералы обязаны совпадать со значениями
        # sa_enum (values_callable пишет value, а не name).
        Index(
            "ix_notifications_expires_at",
            expires_at,
            postgresql_where=text("status IN ('pending', 'fanout_done')"),
        ),
    )

    def __repr__(self) -> str:
        return (
            f"<Notification id={self.id} user_id={self.user_id} "
            f"event_type={self.event_type} status={self.status.value}>"
        )


class NotificationDelivery(Base):
    """Попытка доставки уведомления по конкретному каналу.
    Одно Notification может иметь несколько Delivery - по одной на каждый канал/устройство"""

    __tablename__ = "notification_deliveries"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    notification_id: Mapped[str] = mapped_column(
        String(26),
        ForeignKey("notifications.id", ondelete="CASCADE"),
        nullable=False,
    )
    channel: Mapped[DeliveryChannel] = mapped_column(
        sa_enum(DeliveryChannel, name="delivery_channel"),
        nullable=False,
    )
    device_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("devices.id", ondelete="SET NULL"),
        nullable=True,
    )
    status: Mapped[DeliveryStatus] = mapped_column(
        sa_enum(DeliveryStatus, name="delivery_status"),
        nullable=False,
        default=DeliveryStatus.PENDING,
        index=True,
    )
    is_fallback: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=false(),
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    # Когда воркер может забрать доставку в работу. server_default = now() делает
    # новую строку сразу eligible; после неудачной попытки воркер выставляет
    # now() + retry_delays_seconds[attempts].
    #
    # Без этой колонки claim-запрос вынужден считать now() - updated_at в коде,
    # что не индексируется и ломается на Core-обновлениях (onupdate там не срабатывает).
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    sending_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    provider_message_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    # Одноразовый токен подтверждения доставки. Генерируется для push-доставок
    # при fanout, кладётся в payload пуша. Nullable: у SMS подтверждения нет,
    # а у старых строк токена не было. Postgres не конфликтует по NULL.
    ack_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    ack_token_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    # Момент клиентского подтверждения (статус -> client_acked)
    acked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    __table_args__ = (
        # Идемпотентность fanout: один конвейер (канал + устройство) на уведомление.
        # Без этого повторный fanout (redelivery из RabbitMQ, реконнект консьюмера,
        # рестарт воркера на середине) создаст дубли и юзер получит два уведомления.
        #
        # coalesce обязателен: у SMS device_id IS NULL, а Postgres считает NULL-ы
        # в unique-индексе попарно различными, и дубли прошли бы. 0 - заведомо
        # несуществующий id, реальные начинаются с 1.
        Index(
            "uq_notification_deliveries_target",
            notification_id,
            func.coalesce(device_id, 0),
            channel,
            unique=True,
        ),
        # Разбор доставок по устройству при инвалидации push-токена.
        # Покрывается уникальным индексом только для запросов с notification_id.
        Index("ix_notification_deliveries_device_id", device_id),
        # Токен подтверждения уникален: по нему ищется доставка в /device_ack.
        UniqueConstraint("ack_token", name="uq_notification_deliveries_ack_token"),
        # Claim-запрос воркера: status='pending' AND next_attempt_at <= now().
        # Частичный индекс держится только на незавершённых строках, поэтому
        # остаётся маленьким по мере накопления истории доставок.
        Index(
            "ix_notification_deliveries_due",
            next_attempt_at,
            postgresql_where=text("status = 'pending'"),
        ),
        Index(
            "ix_notification_delivery_sending_since",
            sending_since,
            postgresql_where=text("status = 'sending'"),
        ),
    )

    notification: Mapped[Notification] = relationship(
        back_populates="deliveries",
    )
    device: Mapped[Device | None] = relationship(
        back_populates="deliveries",
    )

    def __repr__(self) -> str:
        return (
            f"<NotificationDelivery id={self.id} notif={self.notification_id} "
            f"channel={self.channel.value} status={self.status.value} attemps={self.attempts}>"
        )


class Device(Base):
    """Устройство пользователя с push токеном"""

    __tablename__ = "devices"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    platform: Mapped[DevicePlatform] = mapped_column(
        sa_enum(DevicePlatform, name="device_platform"),
        nullable=False,
    )
    push_token: Mapped[str] = mapped_column(Text, nullable=False)
    app_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, index=True)
    # Пользовательский тумблер push. Не инвалидирует push-токен.
    push_enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=true(),
    )
    last_seen_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    deliveries: Mapped[list[NotificationDelivery]] = relationship(back_populates="device")

    __table_args__ = (
        # Токен уникален глобально: одно устройство = один владелец
        # Перерегистрация пользователя перезаписывает user_id через UPSERT
        UniqueConstraint("push_token", name="uq_devices_push_token"),
    )

    def __repr__(self) -> str:
        return (
            f"<Device id={self.id} user_id={self.user_id} "
            f"platform={self.platform.value} active={self.is_active}>"
        )


class UserChannelPreference(Base):
    """Настройки каналов пользователя вкл/выкл"""

    __tablename__ = "user_channel_preferences"

    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    channel: Mapped[DeliveryChannel] = mapped_column(
        sa_enum(DeliveryChannel, name="delivery_channel"),
        primary_key=True,
    )
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    def __repr__(self) -> str:
        return (
            f"<UserChannelPreference user_id={self.user_id} "
            f"channel={self.channel.value} enabled={self.enabled}>"
        )
