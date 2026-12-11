"""Internal entry window (`P3-T06`).

The AI service reads a user's logged time through this internal endpoint; the window must be
half-open so a single day is counted once. A database is not available in unit CI, so the filter
shape is asserted from the compiled SQL instead.
"""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from sqlalchemy.dialects import postgresql

from neatsprint_worklog.api.internal import entries_query

TENANT = uuid4()
USER = uuid4()
FROM = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
BEFORE = datetime(2026, 12, 11, 0, 0, tzinfo=UTC)


def _sql(query: object) -> str:
    return str(query.compile(dialect=postgresql.dialect()))  # type: ignore[attr-defined]


def test_entries_query_always_scopes_tenant_and_skips_deleted() -> None:
    sql = _sql(entries_query(TENANT))
    assert "time_entries.tenant_id =" in sql
    assert "time_entries.deleted_at IS NULL" in sql


def test_user_filter_is_optional() -> None:
    assert "time_entries.user_id =" not in _sql(entries_query(TENANT))
    assert "time_entries.user_id =" in _sql(entries_query(TENANT, user_id=USER))


def test_window_is_half_open() -> None:
    sql = _sql(entries_query(TENANT, user_id=USER, started_from=FROM, started_before=BEFORE))
    assert "time_entries.started_at >=" in sql
    assert "time_entries.started_at <" in sql


def test_no_window_means_every_entry() -> None:
    sql = _sql(entries_query(TENANT, user_id=USER))
    assert "time_entries.started_at >=" not in sql
    assert "time_entries.started_at <" not in sql


def test_project_time_query_groups_by_user_and_orders_by_totals() -> None:
    from neatsprint_worklog.api.internal import project_time_query

    sql = _sql(
        project_time_query(TENANT, uuid4(), started_from=FROM, started_before=BEFORE)
    )
    assert "GROUP BY time_entries.user_id" in sql
    assert "ORDER BY sum(time_entries.duration_seconds) DESC" in sql
    assert "time_entries.project_id =" in sql
    assert "time_entries.started_at >=" in sql
    assert "time_entries.started_at <" in sql
    assert "time_entries.deleted_at IS NULL" in sql