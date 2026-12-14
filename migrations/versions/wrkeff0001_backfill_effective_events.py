"""Re-emit effective time for entries recorded before the effective-time projection.

Revision ID: wrkeff0001
Revises: wrkreview0001

Entries created before `time_entry.*` carried `effective_seconds` were projected by the
reports service as fully effective, and reviews that happened before the review re-emit
left them that way. This forward-only repair enqueues one `time_entry.updated` event per
affected entry; the normal outbox relay publishes it and reports recalculates the fact.

Only live entries with unapproved idle produce an event, so an all-approved entry (already
correct at tracked duration) is left alone. Legacy totals-only entries with no idle rows
keep their `idle_seconds` deduction, matching the synthetic PENDING segment they show.
"""

from __future__ import annotations

from alembic import op

revision = "wrkeff0001"
down_revision = "wrkreview0001"
branch_labels = None
depends_on = None

BACKFILL = """
WITH effective AS (
    SELECT
        e.id,
        e.tenant_id,
        e.user_id,
        e.project_id,
        e.item_id,
        e.started_at,
        e.duration_seconds,
        e.source,
        LEAST(
            e.duration_seconds,
            CASE
                WHEN count(s.id) = 0 THEN greatest(e.idle_seconds, 0)
                ELSE coalesce(
                    sum(s.idle_seconds) FILTER (WHERE s.review_state <> 'APPROVED'),
                    0
                )
            END
        ) AS deducted
    FROM time_entries e
    LEFT JOIN idle_segments s
        ON s.entry_id = e.id AND s.tenant_id = e.tenant_id
    WHERE e.deleted_at IS NULL AND e.idle_seconds > 0
    GROUP BY
        e.id, e.tenant_id, e.user_id, e.project_id, e.item_id, e.started_at,
        e.duration_seconds, e.source, e.idle_seconds
)
INSERT INTO outbox_events (
    id, tenant_id, actor_id, event_type, event_version, payload, occurred_at,
    published_at, attempts, last_error
)
SELECT
    gen_random_uuid(),
    e.tenant_id,
    e.user_id,
    'time_entry.updated',
    1,
    jsonb_build_object(
        'entry_id', e.id::text,
        'user_id', e.user_id::text,
        'project_id', CASE WHEN e.project_id IS NULL THEN NULL ELSE e.project_id::text END,
        'item_id', CASE WHEN e.item_id IS NULL THEN NULL ELSE e.item_id::text END,
        'started_at', e.started_at,
        'duration_seconds', e.duration_seconds,
        'effective_seconds', e.duration_seconds - e.deducted,
        'source', e.source
    ),
    now(),
    NULL,
    0,
    NULL
FROM effective e
WHERE e.deducted > 0
"""


def upgrade() -> None:
    op.execute(BACKFILL)


def downgrade() -> None:
    # Events are at-least-once and idempotent; there is nothing sensible to retract.
    pass
