"""Record idle time on entries and idle comments on segments (ADR-022).

Revision ID: wrkidle0001
Revises: wrksprint0001
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "wrkidle0001"
down_revision = "wrksprint0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "time_entries",
        sa.Column(
            "idle_seconds", sa.Integer(), nullable=False, server_default=sa.text("0")
        ),
    )
    op.add_column(
        "time_entries", sa.Column("idle_note", sa.String(length=500), nullable=True)
    )
    op.add_column(
        "idle_segments", sa.Column("comment", sa.String(length=500), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("idle_segments", "comment")
    op.drop_column("time_entries", "idle_note")
    op.drop_column("time_entries", "idle_seconds")
