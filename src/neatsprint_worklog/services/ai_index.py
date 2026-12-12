"""Index the human half of a time entry for the assistant (`P3-T08`, ADR-046).

The numbers are computed facts; what a person *wrote* is the part worth retrieving - the manual
entry comment and the idle note. Two rules:

* **It is personal.** The document carries ``owner_id``, and retrieval only returns owner-scoped
  documents to their owner, so a manager gets aggregate hours (via the facts endpoint) but never
  another person's written words.
* **Best effort.** Indexing runs after the response and swallows transport errors; a worklog write
  must never fail because the assistant is down.
"""

from __future__ import annotations

import logging
from typing import Any
from uuid import UUID

import httpx

from neatsprint_worklog.settings import Settings

logger = logging.getLogger(__name__)

ENTRY_SOURCE = "worklog.entry"
ENTRY_PERMISSION = "work:log:view_own"


def entry_document(entry: Any) -> dict[str, Any]:
    """The document body for one entry; pure so the shape is unit-tested."""
    minutes = int(entry.duration_seconds) // 60
    lines = [
        f"Work on {entry.started_at.strftime('%Y-%m-%d %H:%M')}",
        f"Duration: {minutes} minutes",
        f"Source: {entry.source}",
    ]
    if getattr(entry, "project_id", None):
        lines.append(f"Project: {entry.project_id}")
    if getattr(entry, "item_id", None):
        lines.append(f"Item: {entry.item_id}")
    if getattr(entry, "idle_seconds", 0):
        lines.append(f"Idle: {int(entry.idle_seconds)} seconds")
    comment = (entry.comment or "").strip()
    note = (getattr(entry, "idle_note", None) or "").strip()
    lines.append("")
    lines.append(comment if comment else "(no comment)")
    if note:
        lines.append(f"Idle note: {note}")
    title_parts = [entry.started_at.strftime("%Y-%m-%d"), f"{minutes}m"]
    if comment:
        title_parts.append(comment[:80])
    return {
        "source": ENTRY_SOURCE,
        "source_id": str(entry.id),
        "title": " · ".join(title_parts),
        "content": "\n".join(lines),
        "required_permission": ENTRY_PERMISSION,
        "project_id": str(entry.project_id) if getattr(entry, "project_id", None) else None,
        "owner_id": str(entry.user_id),
    }


def _headers(settings: Settings) -> dict[str, str]:
    token = settings.service_token or settings.bootstrap_token
    return {"X-Service-Token": token} if token else {}


async def index_entry(settings: Settings, *, tenant_id: UUID, entry: Any) -> None:
    if not settings.ai_index_enabled:
        return
    if not (settings.service_token or settings.bootstrap_token):
        return
    try:
        async with httpx.AsyncClient(timeout=settings.ai_index_timeout_seconds) as client:
            await client.post(
                f"{settings.ai_internal_url}/internal/documents",
                json={"tenant_id": str(tenant_id), **entry_document(entry)},
                headers=_headers(settings),
            )
    except httpx.HTTPError:
        logger.warning("ai_index_failed", extra={"source": ENTRY_SOURCE})


async def remove_entry(settings: Settings, *, tenant_id: UUID, entry_id: UUID) -> None:
    if not settings.ai_index_enabled:
        return
    if not (settings.service_token or settings.bootstrap_token):
        return
    try:
        async with httpx.AsyncClient(timeout=settings.ai_index_timeout_seconds) as client:
            await client.delete(
                f"{settings.ai_internal_url}/internal/documents/{ENTRY_SOURCE}/{entry_id}",
                params={"tenant_id": str(tenant_id)},
                headers=_headers(settings),
            )
    except httpx.HTTPError:
        logger.warning("ai_index_delete_failed", extra={"source": ENTRY_SOURCE})
