"""time entry verification state and reasons (ADR-049, IMP-AGT-03)

Revision ID: wrgver0001
Revises: wrkeff0001
Create Date: 2026-12-17
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "wrgver0001"
down_revision: str | None = "wrkeff0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "time_entries",
        sa.Column(
            "verification_state",
            sa.String(length=16),
            server_default="UNVERIFIED",
            nullable=False,
        ),
    )
    op.add_column(
        "time_entries",
        sa.Column(
            "verification_reasons",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
    )
    # Existing rows predate server provenance; label them LEGACY rather than promoting them.
    op.execute(
        "UPDATE time_entries SET verification_reasons = '[\"LEGACY\"]'::jsonb "
        "WHERE verification_state = 'UNVERIFIED'"
    )
    op.create_check_constraint(
        "ck_entries_verification_state",
        "time_entries",
        "verification_state IN ('VERIFIED','UNVERIFIED')",
    )
    op.create_index(
        "ix_entries_verification",
        "time_entries",
        ["tenant_id", "verification_state", "started_at"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_entries_verification", table_name="time_entries")
    op.drop_constraint("ck_entries_verification_state", "time_entries", type_="check")
    op.drop_column("time_entries", "verification_reasons")
    op.drop_column("time_entries", "verification_state")
