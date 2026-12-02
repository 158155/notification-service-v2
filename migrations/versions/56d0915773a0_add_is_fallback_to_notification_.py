"""add is_fallback to notification_deliveries

Revision ID: 56d0915773a0
Revises: fffdf9fd748b
Create Date: 2026-12-01 15:01:50.689809

"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


revision: str = "56d0915773a0"
down_revision: str | None = "fffdf9fd748b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "notification_deliveries",
        sa.Column(
            "is_fallback",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false()
       ),
    )

def downgrade() -> None:
    op.drop_column("notification_deliveries", "is_fallback")
