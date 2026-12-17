from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

from neatsprint_worklog.api.router import _export_cells, _export_timezone, _human_duration


def entry(started: datetime, duration: int = 3600, idle: int = 0) -> SimpleNamespace:
    return SimpleNamespace(
        id=uuid4(),
        started_at=started,
        ended_at=started + timedelta(seconds=duration),
        duration_seconds=duration,
        idle_seconds=idle,
        source="TIMER",
        comment="Reviewed feature",
        verification_state="VERIFIED",
        verification_reasons=[],
        project_id=uuid4(),
        item_id=uuid4(),
        sprint_id=uuid4(),
    )


def test_export_cells_use_names_and_local_human_times() -> None:
    started = datetime(2026, 12, 15, 6, 30, tzinfo=UTC)
    zone = timezone(timedelta(minutes=330))
    cells = _export_cells(
        entry(started),
        [],
        project="Authentication",
        item="AUTH · Login",
        sprint="Sprint 1",
        zone=zone,
        zone_label="UTC+05:30",
    )
    assert cells == [
        "2026-12-15",
        "12:00",
        "13:00",
        "1h",
        "1h",
        "Timer",
        "Authentication",
        "AUTH · Login",
        "Sprint 1",
        "Reviewed feature",
        "VERIFIED",
        "",
        "UTC+05:30",
    ]
    assert all(str(started) not in cell for cell in cells)


def test_export_effective_time_excludes_rejected_idle() -> None:
    started = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
    segment = SimpleNamespace(
        started_at=started + timedelta(minutes=10),
        ended_at=started + timedelta(minutes=25),
        idle_seconds=900,
        review_state="REJECTED",
    )
    zone, label = _export_timezone(0)
    cells = _export_cells(
        entry(started, duration=3600, idle=900),
        [segment],
        project="Authentication",
        item="AUTH · Login",
        sprint="Sprint 1",
        zone=zone,
        zone_label=label,
    )
    assert cells[3:5] == ["1h", "45m"]
    assert cells[-1] == "UTC"


def test_duration_and_timezone_formatting() -> None:
    assert _human_duration(0) == "0s"
    assert _human_duration(45) == "45s"
    assert _human_duration(60) == "1m"
    assert _human_duration(3600) == "1h"
    assert _human_duration(5400) == "1h 30m"
    assert _export_timezone(None)[1] == "UTC"
    assert _export_timezone(-300)[1] == "UTC-05:00"
    assert _export_timezone(330)[1] == "UTC+05:30"
