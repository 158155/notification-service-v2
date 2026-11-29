"""add ack_token

Revision ID: fec5c5dfaf42
Revises: 5bc5e0fb2a2e
Create Date: 2026-11-25 11:55:31.434402

"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


revision: str = "fec5c5dfaf42"
down_revision: str | None = "5bc5e0fb2a2e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # ----Подтверждение доставки----
    op.add_column(
        "notification_deliveries",
        sa.Column("ack_token", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "notification_deliveries",
        sa.Column("ack_token_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "notification_deliveries",
        sa.Column("acked_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_unique_constraint(
        "uq_notification_deliveries_ack_token",
        "notification_deliveries",
        ["ack_token"],
    )

    # ----Глобальная уникальность push_token----
    # Дедупликация до накатки constraint: при старом ключе (user_id, push_token)
    # один и тот же токен мог принадлежать разным пользователям. Оставляем
    # строку с максимальным id (самая свежая регистрация), остальные удаляем.
    op.execute(
        """
        DELETE FROM devices d
        USING devices keep
        WHERE d.push_token = keep.push_token
          AND d.id < keep.id
        """
    )
    op.drop_constraint("uq_devices_user_token", "devices", type_="unique")
    op.create_unique_constraint(
        "uq_devices_push_token",
        "devices",
        ["push_token"],
    )


def downgrade() -> None:
    op.drop_constraint("uq_devices_push_token", "devices", type_="unique")
    op.create_unique_constraint(
        "uq_devices_user_token",
        "devices",
        ["user_id", "push_token"],
    )

    op.drop_constraint(
        "uq_notification_deliveries_ack_token",
        "notification_deliveries",
        type_="unique",
    )
    op.drop_column("notification_deliveries", "acked_at")
    op.drop_column("notification_deliveries", "ack_token_expires_at")
    op.drop_column("notification_deliveries", "ack_token")
    # ### end Alembic commands ###
