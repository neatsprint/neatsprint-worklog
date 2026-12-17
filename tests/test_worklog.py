from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from neatsprint_lib.auth import Principal
from neatsprint_lib.errors import ApiError

from neatsprint_worklog.api import router as worklog_router
from neatsprint_worklog.api.router import (
    _assert_note_editable,
    _dedupe_idle_segments,
    _effective_seconds,
    _entry_duration,
    _idle_summary,
    _live_seconds,
    _range,
    _resolve_assignment,
    _stop_comment,
    _target_user,
    _verification_for_session,
    _verification_for_sync,
)
from neatsprint_worklog.api.schemas import StopIdleSegment
from neatsprint_worklog.db.models import IdleSegment, WorkSession


def _session(**overrides: object) -> WorkSession:
    values: dict[str, object] = {
        "id": uuid4(),
        "tenant_id": uuid4(),
        "user_id": uuid4(),
        "state": "RUNNING",
        "started_at": datetime(2026, 11, 24, 9, 0, tzinfo=UTC),
        "paused_seconds": 0.0,
        "monotonic_elapsed_seconds": 0.0,
        "client_clock_skew_ms": 0,
    }
    values.update(overrides)
    return WorkSession(**values)


def _principal(user_id: object, permissions: set[str]) -> Principal:
    return Principal(
        user_id=user_id,
        tenant_id=uuid4(),
        session_id=None,
        roles=("MEMBER",),
        permissions=frozenset(permissions),
        jti="test",
    )


def test_live_seconds_counts_wall_time_and_pauses() -> None:
    now = datetime(2026, 11, 24, 9, 10, tzinfo=UTC)
    session = _session()

    assert _live_seconds(session, now) == 600.0

    session.paused_seconds = 60.0
    assert _live_seconds(session, now) == 540.0

    session.state = "PAUSED"
    session.last_heartbeat_at = now - timedelta(seconds=30)
    assert _live_seconds(session, now) == 510.0


def test_stopped_session_reports_recorded_elapsed() -> None:
    session = _session(state="STOPPED", monotonic_elapsed_seconds=42.5)
    assert _live_seconds(session, datetime(2026, 11, 24, 12, 0, tzinfo=UTC)) == 42.5


def test_time_verification_matrix() -> None:
    session = _session(
        last_heartbeat_at=datetime(2026, 11, 24, 9, 0, tzinfo=UTC),
    )
    assert _verification_for_session(session, 500) == ("VERIFIED", [])
    assert _verification_for_session(session, 6000) == ("UNVERIFIED", ["CLOCK_SKEW"])
    no_heartbeat = _session(last_heartbeat_at=None)
    assert _verification_for_session(no_heartbeat, 0) == (
        "UNVERIFIED",
        ["NO_HEARTBEAT"],
    )
    assert _verification_for_sync("MANUAL") == ("UNVERIFIED", ["MANUAL"])
    assert _verification_for_sync("IMPORT") == ("UNVERIFIED", ["IMPORT"])
    assert _verification_for_sync("TIMER") == ("UNVERIFIED", ["OFFLINE_NO_LEASE"])


def test_stop_comment_prefers_the_text_entered_when_stopping() -> None:
    assert _stop_comment("Fixed the login redirect", None) == "Fixed the login redirect"
    assert _stop_comment("  Wrote tests  ", "old") == "Wrote tests"
    assert _stop_comment(None, "set at start") == "set at start"
    assert _stop_comment("", "set at start") == "set at start"


def test_idle_segments_count_in_full_and_carry_the_marker() -> None:
    started = datetime(2026, 11, 24, 14, 32, tzinfo=UTC)
    segment = StopIdleSegment(
        started_at=started,
        ended_at=started + timedelta(minutes=12),
        idle_seconds=720,
    )
    total, note = _idle_summary([segment])
    assert total == 720
    assert note == "IDLE at 14:32"
    assert _idle_summary([]) == (0, None)


def test_entry_duration_rejects_clock_gaming() -> None:
    started = datetime(2026, 11, 24, 9, 0, tzinfo=UTC)
    ended = datetime(2026, 11, 24, 9, 10, tzinfo=UTC)

    assert _entry_duration(started, ended, None) == 600
    with pytest.raises(ApiError):
        _entry_duration(started, ended, 3600)
    with pytest.raises(ApiError):
        _entry_duration(ended, started, 10)


def test_range_defaults_to_seven_days() -> None:
    start, end = _range(None, None)
    assert (end - start) == timedelta(days=7)


def _stub_assignment(
    monkeypatch: pytest.MonkeyPatch,
    *,
    items: dict[object, dict[str, object]],
    sprints: dict[object, dict[str, object]],
    allow_without_sprint: bool,
) -> None:
    async def task_item(request: object, tenant_id: object, item_id: object) -> dict[str, object]:
        if item_id not in items:
            raise ApiError(422, "invalid_item", "missing")
        return items[item_id]

    async def task_sprint(
        request: object, tenant_id: object, sprint_id: object
    ) -> dict[str, object]:
        if sprint_id not in sprints:
            raise ApiError(422, "invalid_sprint", "missing")
        return sprints[sprint_id]

    async def time_policy(request: object, tenant_id: object) -> bool:
        return allow_without_sprint

    monkeypatch.setattr(worklog_router, "_task_item", task_item)
    monkeypatch.setattr(worklog_router, "_task_sprint", task_sprint)
    monkeypatch.setattr(worklog_router, "_time_policy", time_policy)


async def test_item_in_sprint_inherits_sprint_when_none_given(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, sprint, item = uuid4(), uuid4(), uuid4()
    _stub_assignment(
        monkeypatch,
        items={item: {"project_id": str(project), "sprint_id": str(sprint)}},
        sprints={sprint: {"project_id": str(project)}},
        allow_without_sprint=False,
    )

    assert await _resolve_assignment(None, uuid4(), item, None, None) == (project, sprint)  # type: ignore[arg-type]


async def test_selected_sprint_must_contain_the_task(monkeypatch: pytest.MonkeyPatch) -> None:
    project, sprint, other_sprint, item = uuid4(), uuid4(), uuid4(), uuid4()
    _stub_assignment(
        monkeypatch,
        items={item: {"project_id": str(project), "sprint_id": str(other_sprint)}},
        sprints={sprint: {"project_id": str(project)}, other_sprint: {"project_id": str(project)}},
        allow_without_sprint=True,
    )

    with pytest.raises(ApiError) as excinfo:
        await _resolve_assignment(None, uuid4(), item, None, sprint)  # type: ignore[arg-type]
    assert excinfo.value.code == "invalid_item"


async def test_sprint_is_required_when_setting_disallows_no_sprint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, item = uuid4(), uuid4()
    _stub_assignment(
        monkeypatch,
        items={item: {"project_id": str(project), "sprint_id": None}},
        sprints={},
        allow_without_sprint=False,
    )

    with pytest.raises(ApiError) as excinfo:
        await _resolve_assignment(None, uuid4(), item, None, None)  # type: ignore[arg-type]
    assert excinfo.value.code == "sprint_required"


async def test_time_without_sprint_allowed_when_setting_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _stub_assignment(monkeypatch, items={}, sprints={}, allow_without_sprint=True)

    assert await _resolve_assignment(None, uuid4(), None, None, None) == (None, None)  # type: ignore[arg-type]


async def test_sprint_must_belong_to_the_project(monkeypatch: pytest.MonkeyPatch) -> None:
    project, other_project, sprint = uuid4(), uuid4(), uuid4()
    _stub_assignment(
        monkeypatch,
        items={},
        sprints={sprint: {"project_id": str(other_project)}},
        allow_without_sprint=True,
    )

    with pytest.raises(ApiError) as excinfo:
        await _resolve_assignment(None, uuid4(), None, project, sprint)  # type: ignore[arg-type]
    assert excinfo.value.code == "invalid_sprint"


async def test_target_user_requires_view_all_or_team_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    me = uuid4()
    other = uuid4()
    own = _principal(me, {"work:log:view_own"})
    all_view = _principal(me, {"work:log:view_own", "work:log:view_all"})
    team_view = _principal(me, {"work:log:view_own", "work:log:view_team"})

    assert await _target_user(None, own, None) == me  # type: ignore[arg-type]
    assert await _target_user(None, own, me) == me  # type: ignore[arg-type]
    with pytest.raises(ApiError):
        await _target_user(None, own, other)  # type: ignore[arg-type]
    assert await _target_user(None, all_view, other) == other  # type: ignore[arg-type]

    async def team_scope(request: object, tenant_id: object, user_id: object) -> set[object]:
        assert user_id == me
        return {other}

    monkeypatch.setattr(worklog_router, "_team_scope", team_scope)
    assert await _target_user(None, team_view, other) == other  # type: ignore[arg-type]

    async def empty_scope(request: object, tenant_id: object, user_id: object) -> set[object]:
        return set()

    monkeypatch.setattr(worklog_router, "_team_scope", empty_scope)
    with pytest.raises(ApiError):
        await _target_user(None, team_view, other)  # type: ignore[arg-type]


def _idle(seconds: int, state: str) -> IdleSegment:
    started = datetime(2026, 11, 24, 13, 10, tzinfo=UTC)
    return IdleSegment(
        id=uuid4(),
        tenant_id=uuid4(),
        entry_id=uuid4(),
        started_at=started,
        ended_at=started + timedelta(seconds=seconds),
        idle_seconds=seconds,
        resolution="AUTO",
        review_state=state,
    )


def test_effective_seconds_excludes_unapproved_idle() -> None:
    entry = SimpleNamespace(duration_seconds=3600)
    segments = [_idle(600, "PENDING"), _idle(300, "APPROVED"), _idle(120, "REJECTED")]

    assert _effective_seconds(entry, segments) == 3600 - 720  # type: ignore[arg-type]
    assert _effective_seconds(entry, [segments[1]]) == 3600  # type: ignore[arg-type]


def test_effective_seconds_is_clamped_at_zero() -> None:
    entry = SimpleNamespace(duration_seconds=100)
    assert _effective_seconds(entry, [_idle(600, "PENDING")]) == 0  # type: ignore[arg-type]


def test_approved_idle_note_is_locked() -> None:
    with pytest.raises(ApiError) as info:
        _assert_note_editable(_idle(600, "APPROVED"))

    assert info.value.status == 409
    assert info.value.code == "idle_note_locked"


def test_pending_and_rejected_idle_notes_stay_editable() -> None:
    _assert_note_editable(_idle(600, "PENDING"))
    _assert_note_editable(_idle(600, "REJECTED"))


def test_duplicate_idle_segments_are_coalesced() -> None:
    started = datetime(2026, 11, 24, 13, 10, tzinfo=UTC)
    end = started + timedelta(minutes=5)
    first = StopIdleSegment(started_at=started, ended_at=end, idle_seconds=300)
    second = StopIdleSegment(started_at=started, ended_at=end, idle_seconds=320)

    merged = _dedupe_idle_segments([first, second])

    assert len(merged) == 1
    assert merged[0].idle_seconds == 320
