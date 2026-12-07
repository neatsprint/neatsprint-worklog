"""Link idle segments to entries and add per-segment review (ADR-025).

Revision ID: wrkreview0001
Revises: wrkidle0001
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "wrkreview0001"
down_revision = "wrkidle0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column(
        "idle_segments",
        "session_id",
        existing_type=postgresql.UUID(as_uuid=True),
        nullable=True,
    )
    op.add_column(
        "idle_segments",
        sa.Column("entry_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.create_foreign_key(
        "fk_idle_entry",
        "idle_segments",
        "time_entries",
        ["entry_id"],
        ["id"],
        ondelete="CASCADE",
    )
    op.add_column(
        "idle_segments", sa.Column("note", sa.String(length=500), nullable=True)
    )
    op.add_column(
        "idle_segments",
        sa.Column(
            "review_state",
            sa.String(length=16),
            nullable=False,
            server_default=sa.text("'PENDING'"),
        ),
    )
    op.add_column(
        "idle_segments",
        sa.Column("reviewed_by", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "idle_segments",
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "idle_segments",
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_check_constraint(
        "ck_idle_review_state",
        "idle_segments",
        "review_state IN ('PENDING','APPROVED','REJECTED')",
    )
    # Entry-linked segments are never zero-length; legacy session-only rows are
    # left alone so the migration cannot fail on historical data.
    op.create_check_constraint(
        "ck_idle_positive",
        "idle_segments",
        "entry_id IS NULL OR idle_seconds > 0",
    )
    op.create_index(
        "ix_idle_entry", "idle_segments", ["tenant_id", "entry_id", "started_at"]
    )

    # Link existing session-scoped segments to their time entry where possible.
    op.execute(
        """
        UPDATE idle_segments s
        SET entry_id = e.id
        FROM time_entries e
        WHERE e.session_id = s.session_id AND s.entry_id IS NULL
        """
    )

    # Collapse duplicate AUTO segments before enforcing the natural key.
    op.execute(
        """
        DELETE FROM idle_segments a
        USING idle_segments b
        WHERE a.entry_id IS NOT NULL
          AND b.entry_id IS NOT NULL
          AND a.resolution = 'AUTO'
          AND b.resolution = 'AUTO'
          AND a.tenant_id = b.tenant_id
          AND a.entry_id = b.entry_id
          AND a.started_at = b.started_at
          AND a.ended_at = b.ended_at
          AND a.id > b.id
        """
    )
    op.create_index(
        "ux_idle_entry_auto",
        "idle_segments",
        ["tenant_id", "entry_id", "started_at", "ended_at"],
        unique=True,
        postgresql_where=sa.text("entry_id IS NOT NULL AND resolution = 'AUTO'"),
    )

    # Materialise a PENDING segment for entries that only carried totals.
    op.execute(
        """
        INSERT INTO idle_segments (
            id, tenant_id, session_id, entry_id, started_at, ended_at,
            idle_seconds, resolution, comment, note, review_state,
            reviewed_by, reviewed_at, updated_at
        )
        SELECT
            gen_random_uuid(),
            e.tenant_id,
            NULL,
            e.id,
            GREATEST(
                e.started_at,
                e.ended_at - make_interval(secs => e.idle_seconds)
            ),
            e.ended_at,
            e.idle_seconds,
            'AUTO',
            COALESCE(
                e.idle_note,
                'IDLE at ' || to_char(
                    GREATEST(
                        e.started_at,
                        e.ended_at - make_interval(secs => e.idle_seconds)
                    ),
                    'HH24:MI'
                )
            ),
            NULL,
            'PENDING',
            NULL,
            NULL,
            now()
        FROM time_entries e
        WHERE e.idle_seconds > 0
          AND e.deleted_at IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM idle_segments s WHERE s.entry_id = e.id
          )
        """
    )


def downgrade() -> None:
    op.execute("DELETE FROM idle_segments WHERE session_id IS NULL")
    op.drop_index("ux_idle_entry_auto", table_name="idle_segments")
    op.drop_index("ix_idle_entry", table_name="idle_segments")
    op.drop_constraint("ck_idle_review_state", "idle_segments", type_="check")
    op.drop_column("idle_segments", "updated_at")
    op.drop_column("idle_segments", "reviewed_at")
    op.drop_column("idle_segments", "reviewed_by")
    op.drop_column("idle_segments", "review_state")
    op.drop_column("idle_segments", "note")
    op.drop_constraint("fk_idle_entry", "idle_segments", type_="foreignkey")
    op.drop_column("idle_segments", "entry_id")
    op.alter_column(
        "idle_segments",
        "session_id",
        existing_type=postgresql.UUID(as_uuid=True),
        nullable=False,
    )
