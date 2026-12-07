from __future__ import annotations

from neatsprint_worklog.main import app


def _query_names(path: str) -> set[str]:
    operation = app.openapi()["paths"][path]["get"]
    return {
        parameter["name"]
        for parameter in operation.get("parameters", [])
        if parameter["in"] == "query"
    }


def test_timesheet_accepts_user_and_user_id() -> None:
    # The web and docs use ?user=; older callers used ?user_id=. Both must bind.
    assert {"user", "user_id"} <= _query_names("/api/v1/work/timesheet")


def test_entries_accepts_user_and_user_id() -> None:
    assert {"user", "user_id"} <= _query_names("/api/v1/work/entries")


def test_export_accepts_user_and_user_id() -> None:
    assert {"user", "user_id"} <= _query_names("/api/v1/work/export")
