"""Worklog documents for the assistant (`P3-T08`).

The body builder decides what the assistant can quote, and the owner id decides who may see it, so
both are asserted here.
"""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

from neatsprint_worklog.services.ai_index import (
    ENTRY_PERMISSION,
    ENTRY_SOURCE,
    entry_document,
)


def _entry(**overrides: object) -> SimpleNamespace:
    values: dict[str, object] = {
        "id": uuid4(),
        "user_id": uuid4(),
        "project_id": uuid4(),
        "item_id": uuid4(),
        "started_at": datetime(2026, 12, 11, 9, 30, tzinfo=UTC),
        "duration_seconds": 3_900,
        "idle_seconds": 120,
        "source": "TIMER",
        "comment": "Fixed the SSO callback loop with the IdP team",
        "idle_note": "IDLE at 10:05",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_the_document_is_personal_and_quotes_the_comment() -> None:
    entry = _entry()
    document = entry_document(entry)
    assert document["source"] == ENTRY_SOURCE
    assert document["required_permission"] == ENTRY_PERMISSION
    assert document["owner_id"] == str(entry.user_id)
    assert "65 minutes" in document["content"]
    assert "Fixed the SSO callback loop" in document["content"]
    assert "Idle note: IDLE at 10:05" in document["content"]
    assert "2026-12-11" in document["title"]


def test_an_entry_without_a_comment_is_honest() -> None:
    document = entry_document(_entry(comment=None, idle_note=None))
    assert "(no comment)" in document["content"]
    assert "Idle note:" not in document["content"]


def test_the_title_leads_with_the_date_and_duration() -> None:
    entry = _entry(comment="", duration_seconds=600)
    assert entry_document(entry)["title"] == "2026-12-11 · 10m"


def test_project_and_item_are_optional() -> None:
    document = entry_document(_entry(project_id=None, item_id=None))
    assert "Project:" not in document["content"]
    assert "Item:" not in document["content"]
