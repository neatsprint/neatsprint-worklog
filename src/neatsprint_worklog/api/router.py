"""Worklog API: timer, manual time, sync, timesheet and export."""

from __future__ import annotations

import asyncio
import csv
import io
from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta, timezone
from typing import Annotated, Any
from uuid import NAMESPACE_URL, UUID, uuid5

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, Query, Request
from fastapi.responses import JSONResponse, Response
from neatsprint_lib.auth import Principal, get_principal, require_permission
from neatsprint_lib.db import get_tenant_session
from neatsprint_lib.errors import ApiError
from neatsprint_lib.events import enqueue
from neatsprint_lib.idempotency import (
    fingerprint_payload,
    remember_response,
    replay_if_seen,
)
from neatsprint_lib.ids import new_id
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from neatsprint_worklog.api.schemas import (
    EntryUpdate,
    IdleNoteUpdate,
    IdleReport,
    IdleReview,
    ManualEntry,
    SessionStart,
    SessionStop,
    StopIdleSegment,
    SyncRequest,
)
from neatsprint_worklog.db.models import IdleSegment, TimeEntry, TimeEntryAudit, WorkSession
from neatsprint_worklog.services import agent_policy
from neatsprint_worklog.services.ai_index import index_entry, remove_entry
from neatsprint_worklog.services.storage import presign_get, upload_csv

router = APIRouter(tags=["work"])


@router.get("/ping", tags=["platform"], summary="Service liveness echo")
async def ping() -> dict[str, str]:
    return {"ping": "pong", "service": "worklog"}


SessionDep = Annotated[AsyncSession, Depends(get_tenant_session)]
CurrentPrincipal = Annotated[Principal, Depends(get_principal)]
TimerPerm = Annotated[Principal, Depends(require_permission("work:timer:start"))]
WritePerm = Annotated[Principal, Depends(require_permission("work:log:write"))]
ViewPerm = Annotated[Principal, Depends(require_permission("work:log:view_own"))]
ExportPerm = Annotated[Principal, Depends(require_permission("report:export"))]
ReviewPerm = Annotated[Principal, Depends(require_permission("work:idle:review"))]

EDIT_WINDOW = timedelta(hours=24)
CLOCK_TOLERANCE_SECONDS = 120
CLOCK_SKEW_TOLERANCE_MS = 5000


def envelope(request: Request, data: object, **meta: object) -> dict[str, object]:
    return {
        "data": data,
        "meta": {"request_id": getattr(request.state, "request_id", None), **meta},
    }


def _now() -> datetime:
    return datetime.now(tz=UTC)


def _live_seconds(session: WorkSession, now: datetime) -> float:
    if session.state == "STOPPED":
        return max(0.0, session.monotonic_elapsed_seconds)
    elapsed = (now - session.started_at).total_seconds() - session.paused_seconds
    if session.state == "PAUSED" and session.last_heartbeat_at is not None:
        elapsed -= max(0.0, (now - session.last_heartbeat_at).total_seconds())
    return max(0.0, round(elapsed, 1))


def _verification_for_session(session: WorkSession, skew_ms: int) -> tuple[str, list[str]]:
    """Server-backed timer entries are VERIFIED only when provenance checks pass."""

    reasons: list[str] = []
    if session.last_heartbeat_at is None:
        reasons.append("NO_HEARTBEAT")
    if abs(int(skew_ms)) > CLOCK_SKEW_TOLERANCE_MS:
        reasons.append("CLOCK_SKEW")
    if reasons:
        return "UNVERIFIED", reasons
    return "VERIFIED", []


def _verification_for_sync(source: str) -> tuple[str, list[str]]:
    """Offline/synced entries have no live server session backing them."""

    if source == "MANUAL":
        return "UNVERIFIED", ["MANUAL"]
    if source == "IMPORT":
        return "UNVERIFIED", ["IMPORT"]
    return "UNVERIFIED", ["OFFLINE_NO_LEASE"]


def _stop_comment(supplied: str | None, existing: str | None) -> str | None:
    """The comment entered at stop time wins; otherwise keep the one set at start."""
    text = (supplied or "").strip()
    return text or existing


def _idle_summary(segments: list[StopIdleSegment]) -> tuple[int, str | None]:
    """Full-period idle totals plus the `IDLE at HH:MM` marker for the entry."""
    total = sum(segment.idle_seconds for segment in segments)
    markers = [f"IDLE at {segment.started_at.strftime('%H:%M')}" for segment in segments]
    return total, "; ".join(markers) or None


def session_payload(session: WorkSession, now: datetime | None = None) -> dict[str, object]:
    moment = now or _now()
    return {
        "id": str(session.id),
        "user_id": str(session.user_id),
        "item_id": str(session.item_id) if session.item_id else None,
        "project_id": str(session.project_id) if session.project_id else None,
        "sprint_id": str(session.sprint_id) if session.sprint_id else None,
        "device_id": session.device_id,
        "state": session.state,
        "started_at": session.started_at.isoformat(),
        "ended_at": session.ended_at.isoformat() if session.ended_at else None,
        "elapsed_seconds": _live_seconds(session, moment),
        "comment": session.comment,
    }


def entry_payload(entry: TimeEntry) -> dict[str, object]:
    return {
        "id": str(entry.id),
        "session_id": str(entry.session_id) if entry.session_id else None,
        "user_id": str(entry.user_id),
        "item_id": str(entry.item_id) if entry.item_id else None,
        "project_id": str(entry.project_id) if entry.project_id else None,
        "sprint_id": str(entry.sprint_id) if entry.sprint_id else None,
        "started_at": entry.started_at.isoformat(),
        "ended_at": entry.ended_at.isoformat(),
        "duration_seconds": entry.duration_seconds,
        "idle_seconds": entry.idle_seconds,
        "idle_note": entry.idle_note,
        "source": entry.source,
        "comment": entry.comment,
        "client_id": str(entry.client_id),
        "verification_state": entry.verification_state or "UNVERIFIED",
        "verification_reasons": list(entry.verification_reasons or []),
    }


def idle_segment_payload(segment: IdleSegment) -> dict[str, object]:
    return {
        "id": str(segment.id),
        "entry_id": str(segment.entry_id) if segment.entry_id else None,
        "started_at": segment.started_at.isoformat(),
        "ended_at": segment.ended_at.isoformat(),
        "idle_seconds": segment.idle_seconds,
        "comment": segment.comment,
        "note": segment.note,
        "resolution": segment.resolution,
        "review_state": segment.review_state,
        "reviewed_by": str(segment.reviewed_by) if segment.reviewed_by else None,
        "reviewed_at": segment.reviewed_at.isoformat() if segment.reviewed_at else None,
    }


def _effective_seconds(entry: TimeEntry, segments: list[IdleSegment]) -> int:
    unapproved = sum(
        segment.idle_seconds for segment in segments if segment.review_state != "APPROVED"
    )
    return max(0, entry.duration_seconds - unapproved)


def _synthetic_idle_segment(entry: TimeEntry) -> IdleSegment:
    """Fallback for entries that only carry totals (pre-review or old agents)."""
    started = max(entry.started_at, entry.ended_at - timedelta(seconds=entry.idle_seconds))
    return IdleSegment(
        id=uuid5(NAMESPACE_URL, f"neatsprint:idle:{entry.id}"),
        tenant_id=entry.tenant_id,
        entry_id=entry.id,
        session_id=None,
        started_at=started,
        ended_at=entry.ended_at,
        idle_seconds=entry.idle_seconds,
        resolution="AUTO",
        comment=entry.idle_note or f"IDLE at {started.strftime('%H:%M')}",
        note=None,
        review_state="PENDING",
        reviewed_by=None,
        reviewed_at=None,
        updated_at=entry.ended_at,
    )


def _entry_idle_segments(entry: TimeEntry, segments: list[IdleSegment]) -> list[IdleSegment]:
    if segments:
        return sorted(segments, key=lambda segment: segment.started_at)
    if entry.idle_seconds > 0:
        return [_synthetic_idle_segment(entry)]
    return []


def entry_payload_with_idle(entry: TimeEntry, segments: list[IdleSegment]) -> dict[str, object]:
    payload = entry_payload(entry)
    resolved = _entry_idle_segments(entry, segments)
    payload["idle_segments"] = [idle_segment_payload(segment) for segment in resolved]
    payload["effective_seconds"] = _effective_seconds(entry, resolved)
    return payload


def _dedupe_idle_segments(
    segments: list[StopIdleSegment],
) -> list[StopIdleSegment]:
    merged: dict[tuple[datetime, datetime], StopIdleSegment] = {}
    for segment in segments:
        key = (segment.started_at, segment.ended_at)
        current = merged.get(key)
        if current is None or segment.idle_seconds > current.idle_seconds:
            merged[key] = segment
    return list(merged.values())


def _store_idle_segments(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    entry: TimeEntry,
    session_id: UUID | None,
    segments: list[StopIdleSegment],
    total_idle: int,
    idle_note: str | None,
    fallback_end: datetime,
) -> list[IdleSegment]:
    created: list[IdleSegment] = []
    if segments:
        for segment in segments:
            created.append(
                IdleSegment(
                    tenant_id=tenant_id,
                    entry_id=entry.id,
                    session_id=session_id,
                    started_at=segment.started_at,
                    ended_at=segment.ended_at,
                    idle_seconds=segment.idle_seconds,
                    resolution="AUTO",
                    comment=f"IDLE at {segment.started_at.strftime('%H:%M')}",
                    review_state="PENDING",
                    updated_at=fallback_end,
                )
            )
    elif total_idle > 0:
        total = min(total_idle, entry.duration_seconds)
        started = max(entry.started_at, fallback_end - timedelta(seconds=total))
        created.append(
            IdleSegment(
                tenant_id=tenant_id,
                entry_id=entry.id,
                session_id=session_id,
                started_at=started,
                ended_at=fallback_end,
                idle_seconds=total,
                resolution="AUTO",
                comment=idle_note or f"IDLE at {started.strftime('%H:%M')}",
                review_state="PENDING",
                updated_at=fallback_end,
            )
        )
    session.add_all(created)
    return created


async def _load_segments(
    session: AsyncSession, tenant_id: UUID, entry_ids: list[UUID]
) -> dict[UUID, list[IdleSegment]]:
    if not entry_ids:
        return {}
    rows = (
        await session.execute(
            select(IdleSegment).where(
                IdleSegment.tenant_id == tenant_id,
                IdleSegment.entry_id.in_(entry_ids),
            )
        )
    ).scalars()
    grouped: dict[UUID, list[IdleSegment]] = defaultdict(list)
    for row in rows:
        if row.entry_id is not None:
            grouped[row.entry_id].append(row)
    return grouped


async def _unlinked_session_segments(
    session: AsyncSession, tenant_id: UUID, session_id: UUID
) -> list[IdleSegment]:
    return list(
        (
            await session.execute(
                select(IdleSegment).where(
                    IdleSegment.tenant_id == tenant_id,
                    IdleSegment.session_id == session_id,
                    IdleSegment.entry_id.is_(None),
                )
            )
        ).scalars()
    )


async def _segment_or_404(session: AsyncSession, tenant_id: UUID, segment_id: UUID) -> IdleSegment:
    segment = await session.get(IdleSegment, segment_id)
    if segment is None or segment.tenant_id != tenant_id:
        raise ApiError(404, "idle_segment_not_found", "Idle segment not found.")
    return segment


async def _segment_entry(
    session: AsyncSession, tenant_id: UUID, segment: IdleSegment
) -> TimeEntry | None:
    if segment.entry_id is not None:
        entry = await session.get(TimeEntry, segment.entry_id)
        if entry is not None and entry.tenant_id == tenant_id and entry.deleted_at is None:
            return entry
        return None
    if segment.session_id is not None:
        return (
            (
                await session.execute(
                    select(TimeEntry)
                    .where(
                        TimeEntry.tenant_id == tenant_id,
                        TimeEntry.session_id == segment.session_id,
                        TimeEntry.deleted_at.is_(None),
                    )
                    .order_by(TimeEntry.ended_at.desc())
                )
            )
            .scalars()
            .first()
        )
    return None


async def _open_session(
    session: AsyncSession, tenant_id: UUID, user_id: UUID
) -> WorkSession | None:
    return (
        await session.execute(
            select(WorkSession).where(
                WorkSession.tenant_id == tenant_id,
                WorkSession.user_id == user_id,
                WorkSession.state.in_(("RUNNING", "PAUSED")),
            )
        )
    ).scalar_one_or_none()


async def _task_lookup(
    request: Request,
    tenant_id: UUID,
    path: str,
    *,
    not_found_code: str,
    not_found_message: str,
) -> dict[str, Any]:
    settings = request.app.state.settings
    token = settings.service_token or settings.bootstrap_token
    if not token:
        raise ApiError(503, "dependency_unavailable", "Task validation is not configured.")
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(
                f"{settings.task_internal_url}{path}",
                params={"tenant_id": str(tenant_id)},
                headers={"X-Service-Token": token},
            )
    except httpx.HTTPError as exc:
        raise ApiError(
            503, "dependency_unavailable", "Could not validate the task right now."
        ) from exc
    if response.status_code == 404:
        raise ApiError(422, not_found_code, not_found_message)
    if response.status_code != 200:
        raise ApiError(503, "dependency_unavailable", "Could not validate the task right now.")
    payload = response.json().get("data")
    if not isinstance(payload, dict):
        raise ApiError(503, "dependency_unavailable", "Could not validate the task right now.")
    return payload


async def _task_item(request: Request, tenant_id: UUID, item_id: UUID) -> dict[str, Any]:
    return await _task_lookup(
        request,
        tenant_id,
        f"/internal/items/{item_id}",
        not_found_code="invalid_item",
        not_found_message="That task does not exist in this workspace.",
    )


async def _task_sprint(request: Request, tenant_id: UUID, sprint_id: UUID) -> dict[str, Any]:
    return await _task_lookup(
        request,
        tenant_id,
        f"/internal/sprints/{sprint_id}",
        not_found_code="invalid_sprint",
        not_found_message="That sprint does not exist in this workspace.",
    )


async def _policy(request: Request, tenant_id: UUID) -> dict[str, Any]:
    settings = request.app.state.settings
    token = settings.bootstrap_token
    if not token:
        raise ApiError(503, "dependency_unavailable", "Time policy is not configured.")
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(
                f"{settings.core_internal_url}/internal/tenants/{tenant_id}/time-policy",
                headers={"X-Bootstrap-Token": token},
            )
    except httpx.HTTPError as exc:
        raise ApiError(
            503, "dependency_unavailable", "Could not check the time policy right now."
        ) from exc
    if response.status_code != 200:
        raise ApiError(503, "dependency_unavailable", "Could not check the time policy right now.")
    data = response.json().get("data")
    return data if isinstance(data, dict) else {}


async def _time_policy(request: Request, tenant_id: UUID) -> bool:
    data = await _policy(request, tenant_id)
    return bool(data.get("allow_time_without_sprint"))


async def _team_scope(request: Request, tenant_id: UUID, user_id: UUID) -> set[UUID]:
    """Team-scoped user ids for a reviewer, or 503 when the check cannot run."""
    settings = request.app.state.settings
    token = settings.service_token or settings.bootstrap_token
    if not token:
        raise ApiError(503, "team_scope_unavailable", "Team scoping is not configured.")
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            response = await client.get(
                f"{settings.team_internal_url}/internal/users/{user_id}/scope",
                params={"tenant_id": str(tenant_id)},
                headers={"X-Service-Token": token},
            )
    except httpx.HTTPError as exc:
        raise ApiError(
            503, "team_scope_unavailable", "Could not check your team right now."
        ) from exc
    if response.status_code != 200:
        raise ApiError(503, "team_scope_unavailable", "Could not check your team right now.")
    data = response.json().get("data")
    users = data.get("user_ids") if isinstance(data, dict) else None
    if not isinstance(users, list):
        raise ApiError(503, "team_scope_unavailable", "Could not check your team right now.")
    return {UUID(str(item)) for item in users}


async def _resolve_assignment(
    request: Request,
    tenant_id: UUID,
    item_id: UUID | None,
    project_id: UUID | None,
    sprint_id: UUID | None,
) -> tuple[UUID | None, UUID | None]:
    resolved_project = project_id
    resolved_sprint = sprint_id
    if item_id is not None:
        item = await _task_item(request, tenant_id, item_id)
        item_project = UUID(str(item["project_id"]))
        item_sprint = UUID(str(item["sprint_id"])) if item.get("sprint_id") else None
        if project_id is not None and item_project != project_id:
            raise ApiError(422, "invalid_item", "The task does not belong to that project.")
        if sprint_id is not None and item_sprint != sprint_id:
            raise ApiError(422, "invalid_item", "That task is not in the selected sprint.")
        resolved_project = item_project
        resolved_sprint = item_sprint
    if resolved_sprint is not None:
        sprint = await _task_sprint(request, tenant_id, resolved_sprint)
        sprint_project = UUID(str(sprint["project_id"]))
        if resolved_project is not None and sprint_project != resolved_project:
            raise ApiError(422, "invalid_sprint", "The sprint does not belong to that project.")
        resolved_project = sprint_project
    if resolved_sprint is None and not await _time_policy(request, tenant_id):
        raise ApiError(422, "sprint_required", "Choose a sprint to log time.")
    return resolved_project, resolved_sprint


def _audit(
    session: AsyncSession,
    *,
    entry: TimeEntry,
    actor_id: UUID,
    action: str,
    before: dict[str, object] | None,
    after: dict[str, object] | None,
) -> None:
    session.add(
        TimeEntryAudit(
            tenant_id=entry.tenant_id,
            entry_id=entry.id,
            actor_id=actor_id,
            action=action,
            before=before,
            after=after,
        )
    )


def _assert_edit_window(principal: Principal, entry: TimeEntry) -> None:
    if principal.can("work:log:edit_any"):
        return
    if entry.user_id != principal.user_id:
        raise ApiError(403, "permission_denied", "You can only edit your own time.")
    if _now() - entry.created_at > EDIT_WINDOW:
        raise ApiError(
            403,
            "window_closed",
            "Time entries can only be edited within 24 hours.",
        )


def _entry_duration(started_at: datetime, ended_at: datetime, requested: int | None) -> int:
    span = int((ended_at - started_at).total_seconds())
    if span <= 0:
        raise ApiError(422, "validation_failed", "The end time must follow the start time.")
    duration = requested if requested is not None else span
    if duration <= 0 or duration > span + CLOCK_TOLERANCE_SECONDS:
        raise ApiError(422, "validation_failed", "The duration does not match the time range.")
    return duration


async def _stored_effective_seconds(session: AsyncSession, entry: TimeEntry) -> int:
    """Effective seconds from the entry's idle segments (ADR-025)."""
    segments = list(
        (
            await session.execute(
                select(IdleSegment).where(
                    IdleSegment.tenant_id == entry.tenant_id,
                    IdleSegment.entry_id == entry.id,
                )
            )
        ).scalars()
    )
    return _effective_seconds(entry, _entry_idle_segments(entry, segments))


def _time_event_payload(entry: TimeEntry, effective_seconds: int) -> dict[str, object]:
    """Projection payload for `time_entry.*`; keeps reports aligned with effective time."""
    return {
        "entry_id": str(entry.id),
        "user_id": str(entry.user_id),
        "project_id": str(entry.project_id) if entry.project_id else None,
        "item_id": str(entry.item_id) if entry.item_id else None,
        "started_at": entry.started_at.isoformat(),
        "duration_seconds": entry.duration_seconds,
        "effective_seconds": effective_seconds,
        "source": entry.source,
        "verification_state": entry.verification_state or "UNVERIFIED",
        "verification_reasons": list(entry.verification_reasons or []),
    }


def _add_entry(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    user_id: UUID,
    item_id: UUID | None,
    project_id: UUID | None,
    sprint_id: UUID | None = None,
    started_at: datetime,
    ended_at: datetime,
    duration_seconds: int,
    source: str,
    comment: str | None,
    client_id: UUID,
    session_id: UUID | None = None,
    idle_seconds: int = 0,
    idle_note: str | None = None,
    effective_seconds: int | None = None,
    verification_state: str = "UNVERIFIED",
    verification_reasons: list[str] | None = None,
) -> TimeEntry:
    reasons = list(verification_reasons or [])
    entry = TimeEntry(
        id=new_id(),
        tenant_id=tenant_id,
        session_id=session_id,
        user_id=user_id,
        item_id=item_id,
        project_id=project_id,
        sprint_id=sprint_id,
        started_at=started_at,
        ended_at=ended_at,
        duration_seconds=duration_seconds,
        idle_seconds=idle_seconds,
        idle_note=idle_note,
        source=source,
        comment=comment,
        client_id=client_id,
        verification_state=verification_state,
        verification_reasons=reasons,
    )
    session.add(entry)
    enqueue(
        session,
        event_type="time_entry.recorded",
        tenant_id=tenant_id,
        actor_id=user_id,
        payload={
            "entry_id": str(entry.id),
            "client_id": str(client_id),
            "user_id": str(user_id),
            "item_id": str(item_id) if item_id else None,
            "project_id": str(project_id) if project_id else None,
            "duration_seconds": duration_seconds,
            "effective_seconds": (
                duration_seconds if effective_seconds is None else effective_seconds
            ),
            "source": source,
            "verification_state": verification_state,
            "verification_reasons": reasons,
            "started_at": started_at.isoformat(),
            "ended_at": ended_at.isoformat(),
        },
    )
    return entry


async def _existing_entry(
    session: AsyncSession, tenant_id: UUID, client_id: UUID
) -> TimeEntry | None:
    return (
        await session.execute(
            select(TimeEntry).where(
                TimeEntry.tenant_id == tenant_id,
                TimeEntry.client_id == client_id,
                TimeEntry.deleted_at.is_(None),
            )
        )
    ).scalar_one_or_none()


@router.post("/start", status_code=201, summary="Start a work session")
async def start_session(
    payload: SessionStart, principal: TimerPerm, request: Request, session: SessionDep
) -> Response:
    replay = await replay_if_seen(request, principal, fingerprint=fingerprint_payload(payload))
    if replay is not None:
        return replay
    # The signed device identity wins: an agent cannot claim another desktop, and a web-started
    # session simply has no device. Ownership is checked against Monitoring before anything opens.
    device_id = _start_device(payload.device_id, principal.device_id)
    policy_decision: agent_policy.PolicyDecision | None = None
    device: dict[str, Any] | None = None
    if device_id:
        device = await _assert_owned_device(request, principal, device_id)
        policy_decision = await agent_policy.enforce_device_policy(
            request,
            session=session,
            principal=principal,
            device_id=device_id,
            agent_version=payload.agent_version,
            action="work.session.start",
        )
        agent_policy.enforce_managed_device(device, policy_decision)
    existing = await _open_session(session, principal.tenant_id, principal.user_id)
    _session_conflict(existing, device_id)
    project_id, sprint_id = await _resolve_assignment(
        request, principal.tenant_id, payload.item_id, payload.project_id, payload.sprint_id
    )
    started = _now()
    work_session = WorkSession(
        id=new_id(),
        tenant_id=principal.tenant_id,
        user_id=principal.user_id,
        item_id=payload.item_id,
        project_id=project_id,
        sprint_id=sprint_id,
        device_id=device_id,
        state="RUNNING",
        started_at=started,
        last_heartbeat_at=started,
        comment=payload.comment,
    )
    session.add(work_session)
    enqueue(
        session,
        event_type="work.session_started",
        tenant_id=principal.tenant_id,
        actor_id=principal.user_id,
        payload={
            "session_id": str(work_session.id),
            "item_id": str(payload.item_id) if payload.item_id else None,
            "project_id": str(project_id) if project_id else None,
        },
    )
    await session.commit()
    response = JSONResponse(
        envelope(request, session_payload(work_session, started)),
        status_code=201,
        headers=agent_policy.policy_headers(policy_decision),
    )
    await remember_response(request, response)
    return response


def _start_device(payload_device: str | None, principal_device: UUID | None) -> str | None:
    """Which device a start may claim.

    A device-signed call always uses its own identity; a web token may name a device only if it
    does not contradict an authenticated one. Anything else would let a caller stamp a session
    with another machine.
    """
    own = str(principal_device) if principal_device is not None else None
    requested = (payload_device or "").strip() or None
    if own and requested and requested != own:
        raise ApiError(
            422, "invalid_device", "A timer cannot be started for another device."
        )
    return own or requested


def _session_conflict(existing: WorkSession | None, device_id: str | None) -> None:
    """One open session per user; a second device must not silently take over.

    `session_exists` is the same-device retry (the agent re-opens after a crash and may stop and
    restart its own session). `session_on_other_device` is refused, so the user stops the first
    timer on that desktop or from the phone.
    """
    if existing is None:
        return
    same_device = (existing.device_id or None) == (device_id or None)
    if same_device:
        raise ApiError(
            409,
            "session_exists",
            "A work session is already running. Stop it before starting another.",
        )
    if existing.device_id:
        raise ApiError(
            409,
            "session_on_other_device",
            "A timer is already running on another desktop. Stop it on that desktop or from your "
            "phone first.",
        )
    raise ApiError(
        409,
        "session_on_other_device",
        "A timer is already running from the web app. Stop it there or from your phone first.",
    )


async def _monitoring_device(request: Request, device_id: UUID) -> dict[str, Any]:
    settings = request.app.state.settings
    token = settings.service_token or settings.bootstrap_token
    if not token:
        raise ApiError(
            503, "dependency_unavailable", "Device verification is not configured."
        )
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(
                f"{settings.monitoring_internal_url}/internal/devices/{device_id}",
                headers={"X-Service-Token": token},
            )
    except httpx.HTTPError as exc:
        raise ApiError(
            503, "dependency_unavailable", "Could not verify the desktop right now."
        ) from exc
    if response.status_code == 404:
        raise ApiError(422, "invalid_device", "That desktop is not registered.")
    if response.status_code != 200:
        raise ApiError(
            503, "dependency_unavailable", "Could not verify the desktop right now."
        )
    payload = response.json().get("data")
    if not isinstance(payload, dict):
        raise ApiError(
            503, "dependency_unavailable", "Could not verify the desktop right now."
        )
    return payload


async def _assert_owned_device(
    request: Request, principal: Principal, device_id: str
) -> dict[str, Any]:
    """A device may only ever start sessions for its own user in its own tenant."""
    try:
        parsed = UUID(device_id)
    except ValueError as exc:
        raise ApiError(422, "invalid_device", "That device id is not valid.") from exc
    device = await _monitoring_device(request, parsed)
    if device.get("tenant_id") != str(principal.tenant_id) or device.get(
        "user_id"
    ) != str(principal.user_id):
        raise ApiError(
            422,
            "invalid_device",
            "That desktop belongs to another user. Start the timer on your own device.",
        )
    return device


def _remote_stop_device_id(work_session: WorkSession) -> UUID:
    """The desktop that owns this session, or a 409 explaining why it cannot be asked."""
    if not work_session.device_id:
        raise ApiError(
            409,
            "no_device",
            "This timer was not started on a desktop agent. Stop it from the app that started it.",
        )
    try:
        return UUID(work_session.device_id)
    except ValueError as exc:
        raise ApiError(
            409, "no_device", "This timer is not linked to a desktop agent."
        ) from exc


async def _queue_stop_timer(
    settings: Any, *, tenant_id: UUID, user_id: UUID, device_id: UUID
) -> httpx.Response:
    token = settings.service_token or settings.bootstrap_token
    if not token:
        raise ApiError(
            503, "dependency_unavailable", "Remote timer control is not configured."
        )
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            return await client.post(
                f"{settings.monitoring_internal_url}"
                f"/internal/devices/{device_id}/commands",
                params={"tenant_id": str(tenant_id), "user_id": str(user_id)},
                json={"type": "STOP_TIMER"},
                headers={"X-Service-Token": token},
            )
    except httpx.HTTPError as exc:
        raise ApiError(
            503, "dependency_unavailable", "Could not reach the desktop agent registry."
        ) from exc


@router.post(
    "/timer/stop-remote",
    status_code=202,
    summary="Ask the desktop agent to stop the running timer",
)
async def stop_remote_timer(
    principal: TimerPerm, request: Request, session: SessionDep
) -> JSONResponse:
    """Queue `STOP_TIMER` for the desktop that owns this session (`P2-T11`).

    The phone does not write the time entry: the desktop stops its own timer, so the entry keeps
    the idle segments and the client id it would have had if the user clicked Stop. The agent
    polls commands every 20 seconds, hence `202 Accepted`; if it is offline the command waits and
    is applied when it reconnects.
    """
    work_session = await _open_session(session, principal.tenant_id, principal.user_id)
    if work_session is None:
        raise ApiError(404, "no_active_session", "There is no running work session.")
    device_id = _remote_stop_device_id(work_session)
    response = await _queue_stop_timer(
        request.app.state.settings,
        tenant_id=principal.tenant_id,
        user_id=principal.user_id,
        device_id=device_id,
    )
    if response.status_code == 404:
        raise ApiError(
            409, "device_not_found", "The desktop that started this timer is no longer registered."
        )
    if response.status_code >= 400:
        raise ApiError(
            503, "dependency_unavailable", "Could not ask the desktop agent to stop."
        )
    return JSONResponse(
        envelope(
            request,
            {
                "requested": True,
                "session_id": str(work_session.id),
                "device_id": str(device_id),
            },
        ),
        status_code=202,
    )


@router.post("/stop", summary="Stop the current work session")
async def stop_session(
    payload: SessionStop,
    principal: TimerPerm,
    request: Request,
    session: SessionDep,
    background: BackgroundTasks,
) -> Response:
    replay = await replay_if_seen(request, principal, fingerprint=fingerprint_payload(payload))
    if replay is not None:
        return replay
    work_session = await _open_session(session, principal.tenant_id, principal.user_id)
    if work_session is None:
        raise ApiError(404, "no_active_session", "There is no running work session.")
    now = _now()
    live = _live_seconds(work_session, now)
    requested = payload.elapsed_seconds if payload.elapsed_seconds is not None else live
    requested = max(0.0, float(requested))
    duration = int(min(requested, live + CLOCK_TOLERANCE_SECONDS))
    skew = int((requested - live) * 1000)

    work_session.state = "STOPPED"
    work_session.ended_at = now
    work_session.monotonic_elapsed_seconds = float(duration)
    work_session.client_clock_skew_ms = skew
    comment = _stop_comment(payload.comment, work_session.comment)
    work_session.comment = comment
    client_id = payload.client_id or new_id()
    entry = await _existing_entry(session, principal.tenant_id, client_id)
    if entry is None and duration > 0:
        segments = _dedupe_idle_segments(payload.idle_segments)
        linked: list[IdleSegment] = []
        idle_note: str | None
        if segments:
            idle_seconds = min(sum(segment.idle_seconds for segment in segments), duration)
            idle_note = "; ".join(
                f"IDLE at {segment.started_at.strftime('%H:%M')}" for segment in segments
            )
        elif payload.idle_seconds > 0:
            idle_seconds = min(payload.idle_seconds, duration)
            idle_note = payload.idle_note
        else:
            linked = await _unlinked_session_segments(session, principal.tenant_id, work_session.id)
            idle_seconds = min(sum(segment.idle_seconds for segment in linked), duration)
            idle_note = None
        # New segments start as PENDING; only previously approved ones are already work (ADR-025).
        unapproved = (
            idle_seconds
            if segments or payload.idle_seconds > 0
            else sum(
                segment.idle_seconds
                for segment in linked
                if segment.review_state != "APPROVED"
            )
        )
        verification_state, verification_reasons = _verification_for_session(
            work_session, skew
        )
        entry = _add_entry(
            session,
            tenant_id=principal.tenant_id,
            user_id=principal.user_id,
            item_id=work_session.item_id,
            project_id=work_session.project_id,
            sprint_id=work_session.sprint_id,
            started_at=work_session.started_at,
            ended_at=now,
            duration_seconds=duration,
            source="TIMER",
            comment=comment,
            client_id=client_id,
            session_id=work_session.id,
            idle_seconds=idle_seconds,
            idle_note=idle_note,
            effective_seconds=max(0, duration - min(unapproved, duration)),
            verification_state=verification_state,
            verification_reasons=verification_reasons,
        )
        if segments:
            _store_idle_segments(
                session,
                tenant_id=principal.tenant_id,
                entry=entry,
                session_id=work_session.id,
                segments=segments,
                total_idle=payload.idle_seconds,
                idle_note=payload.idle_note,
                fallback_end=now,
            )
        elif linked:
            for segment in linked:
                segment.entry_id = entry.id
                segment.updated_at = now
        elif idle_seconds > 0:
            _store_idle_segments(
                session,
                tenant_id=principal.tenant_id,
                entry=entry,
                session_id=work_session.id,
                segments=[],
                total_idle=idle_seconds,
                idle_note=payload.idle_note,
                fallback_end=now,
            )
    enqueue(
        session,
        event_type="work.session_stopped",
        tenant_id=principal.tenant_id,
        actor_id=principal.user_id,
        payload={
            "session_id": str(work_session.id),
            "duration_seconds": duration,
            "client_clock_skew_ms": skew,
        },
    )
    await session.commit()
    if entry is not None:
        background.add_task(
            index_entry,
            request.app.state.settings,
            tenant_id=principal.tenant_id,
            entry=entry,
        )
    response = JSONResponse(
        envelope(
            request,
            {
                "session": session_payload(work_session, now),
                "entry": entry_payload(entry) if entry else None,
            },
        )
    )
    await remember_response(request, response)
    return response


@router.post("/pause", summary="Pause the current session")
async def pause_session(
    principal: TimerPerm, request: Request, session: SessionDep
) -> JSONResponse:
    work_session = await _open_session(session, principal.tenant_id, principal.user_id)
    if work_session is None or work_session.state != "RUNNING":
        raise ApiError(409, "not_running", "There is no running work session.")
    work_session.state = "PAUSED"
    work_session.last_heartbeat_at = _now()
    await session.commit()
    return JSONResponse(envelope(request, session_payload(work_session)))


@router.post("/resume", summary="Resume a paused session")
async def resume_session(
    principal: TimerPerm, request: Request, session: SessionDep
) -> JSONResponse:
    work_session = await _open_session(session, principal.tenant_id, principal.user_id)
    if work_session is None or work_session.state != "PAUSED":
        raise ApiError(409, "not_paused", "There is no paused work session.")
    now = _now()
    if work_session.last_heartbeat_at is not None:
        work_session.paused_seconds += max(
            0.0, (now - work_session.last_heartbeat_at).total_seconds()
        )
    work_session.state = "RUNNING"
    work_session.last_heartbeat_at = now
    await session.commit()
    return JSONResponse(envelope(request, session_payload(work_session, now)))


@router.get("/current", summary="Current work session")
async def current_session(
    principal: CurrentPrincipal, request: Request, session: SessionDep
) -> JSONResponse:
    work_session = await _open_session(session, principal.tenant_id, principal.user_id)
    return JSONResponse(envelope(request, session_payload(work_session) if work_session else None))


@router.get("/today", summary="My day totals for the dashboard")
async def today_totals(
    principal: CurrentPrincipal, request: Request, session: SessionDep
) -> JSONResponse:
    work_session = await _open_session(session, principal.tenant_id, principal.user_id)
    day_start = _now().replace(hour=0, minute=0, second=0, microsecond=0)
    rows = list(
        (
            await session.execute(
                select(TimeEntry).where(
                    TimeEntry.tenant_id == principal.tenant_id,
                    TimeEntry.user_id == principal.user_id,
                    TimeEntry.deleted_at.is_(None),
                    TimeEntry.started_at >= day_start,
                )
            )
        ).scalars()
    )
    return JSONResponse(
        envelope(
            request,
            {
                "current": session_payload(work_session) if work_session else None,
                "total_seconds": sum(entry.duration_seconds for entry in rows),
                "idle_seconds": sum(entry.idle_seconds for entry in rows),
            },
        )
    )


@router.post("/idle", summary="Record an idle segment")
async def record_idle(
    payload: IdleReport, principal: TimerPerm, request: Request, session: SessionDep
) -> JSONResponse:
    work_session = await session.get(WorkSession, payload.session_id)
    if (
        work_session is None
        or work_session.tenant_id != principal.tenant_id
        or work_session.user_id != principal.user_id
    ):
        raise ApiError(404, "not_found", "Work session not found.")
    session.add(
        IdleSegment(
            tenant_id=principal.tenant_id,
            session_id=work_session.id,
            started_at=payload.started_at,
            ended_at=payload.ended_at,
            idle_seconds=payload.idle_seconds,
            resolution=payload.resolution,
            comment=payload.comment,
        )
    )
    if payload.resolution in ("ACCEPTED", "TRUNCATED") and work_session.state != "STOPPED":
        live = _live_seconds(work_session, _now())
        work_session.paused_seconds += min(float(payload.idle_seconds), live)
    await session.commit()
    return JSONResponse(envelope(request, session_payload(work_session)))


@router.post("/sync", summary="Batch sync offline time entries")
async def sync_entries(
    payload: SyncRequest,
    principal: WritePerm,
    request: Request,
    session: SessionDep,
    background: BackgroundTasks,
) -> Response:
    replay = await replay_if_seen(request, principal, fingerprint=fingerprint_payload(payload))
    if replay is not None:
        return replay
    sync_policy = await agent_policy.enforce_device_policy(
        request,
        session=session,
        principal=principal,
        device_id=str(principal.device_id) if principal.device_id is not None else None,
        agent_version=payload.agent_version,
        action="work.sync",
    )
    sync_device: dict[str, Any] | None = None
    if principal.device_id is not None and sync_policy is not None:
        if sync_policy.require_managed_devices:
            sync_device = await _monitoring_device(request, principal.device_id)
        agent_policy.enforce_managed_device(sync_device, sync_policy)
    created: list[str] = []
    indexed: list[TimeEntry] = []
    skipped: list[str] = []
    scopes: dict[tuple[UUID | None, UUID | None, UUID | None], tuple[UUID | None, UUID | None]] = {}
    for item in payload.entries:
        if await _existing_entry(session, principal.tenant_id, item.client_id) is not None:
            skipped.append(str(item.client_id))
            continue
        scope_key = (item.item_id, item.project_id, item.sprint_id)
        if scope_key not in scopes:
            scopes[scope_key] = await _resolve_assignment(
                request, principal.tenant_id, item.item_id, item.project_id, item.sprint_id
            )
        project_id, sprint_id = scopes[scope_key]
        duration = _entry_duration(item.started_at, item.ended_at, item.duration_seconds)
        segments = _dedupe_idle_segments(item.idle_segments)
        idle_note: str | None
        if segments:
            idle_seconds = min(sum(segment.idle_seconds for segment in segments), duration)
            idle_note = "; ".join(
                f"IDLE at {segment.started_at.strftime('%H:%M')}" for segment in segments
            )
        else:
            idle_seconds = min(item.idle_seconds, duration)
            idle_note = item.idle_note
        verification_state, verification_reasons = _verification_for_sync(item.source)
        entry = _add_entry(
            session,
            tenant_id=principal.tenant_id,
            user_id=principal.user_id,
            item_id=item.item_id,
            project_id=project_id,
            sprint_id=sprint_id,
            started_at=item.started_at,
            ended_at=item.ended_at,
            duration_seconds=duration,
            source=item.source,
            comment=item.comment,
            client_id=item.client_id,
            idle_seconds=idle_seconds,
            idle_note=idle_note,
            # Offline segments arrive PENDING, so only approved idle survives later reviews.
            effective_seconds=max(0, duration - idle_seconds),
            verification_state=verification_state,
            verification_reasons=verification_reasons,
        )
        if idle_seconds > 0:
            _store_idle_segments(
                session,
                tenant_id=principal.tenant_id,
                entry=entry,
                session_id=None,
                segments=segments,
                total_idle=item.idle_seconds,
                idle_note=item.idle_note,
                fallback_end=item.ended_at,
            )
        created.append(str(entry.id))
        indexed.append(entry)
    await session.commit()
    for entry in indexed:
        background.add_task(
            index_entry,
            request.app.state.settings,
            tenant_id=principal.tenant_id,
            entry=entry,
        )
    response = JSONResponse(
        envelope(request, {"created": created, "skipped": skipped}, count=len(created)),
        headers=agent_policy.policy_headers(sync_policy),
    )
    await remember_response(request, response)
    return response


@router.post("/entries", status_code=201, summary="Add manual time")
async def create_entry(
    payload: ManualEntry,
    principal: WritePerm,
    request: Request,
    session: SessionDep,
    background: BackgroundTasks,
) -> JSONResponse:
    project_id, sprint_id = await _resolve_assignment(
        request, principal.tenant_id, payload.item_id, payload.project_id, payload.sprint_id
    )
    duration = _entry_duration(payload.started_at, payload.ended_at, payload.duration_seconds)
    entry = _add_entry(
        session,
        tenant_id=principal.tenant_id,
        user_id=principal.user_id,
        item_id=payload.item_id,
        project_id=project_id,
        sprint_id=sprint_id,
        started_at=payload.started_at,
        ended_at=payload.ended_at,
        duration_seconds=duration,
        source="MANUAL",
        comment=payload.comment,
        client_id=payload.client_id or new_id(),
        verification_state="UNVERIFIED",
        verification_reasons=["MANUAL"],
    )
    _audit(
        session,
        entry=entry,
        actor_id=principal.user_id,
        action="CREATE",
        before=None,
        after=entry_payload(entry),
    )
    await session.commit()
    background.add_task(
        index_entry, request.app.state.settings, tenant_id=principal.tenant_id, entry=entry
    )
    return JSONResponse(envelope(request, entry_payload(entry)), status_code=201)


@router.get("/entries", summary="List my time entries")
async def list_entries(
    principal: ViewPerm,
    request: Request,
    session: SessionDep,
    from_date: date | None = Query(default=None, alias="from"),
    to_date: date | None = Query(default=None, alias="to"),
    user: UUID | None = Query(default=None),
    user_id: UUID | None = Query(default=None),
    item_id: UUID | None = Query(default=None),
) -> JSONResponse:
    start, end = _range(from_date, to_date)
    target_user = await _target_user(request, principal, user or user_id)
    filters = [
        TimeEntry.tenant_id == principal.tenant_id,
        TimeEntry.user_id == target_user,
        TimeEntry.deleted_at.is_(None),
        TimeEntry.started_at >= start,
        TimeEntry.started_at < end,
    ]
    if item_id:
        filters.append(TimeEntry.item_id == item_id)
    rows = list(
        (
            await session.execute(select(TimeEntry).where(*filters).order_by(TimeEntry.started_at))
        ).scalars()
    )
    segments = await _load_segments(session, principal.tenant_id, [row.id for row in rows])
    return JSONResponse(
        envelope(
            request,
            [entry_payload_with_idle(row, segments.get(row.id, [])) for row in rows],
        )
    )


@router.patch("/entries/{entry_id}", summary="Edit a time entry")
async def update_entry(
    entry_id: UUID,
    payload: EntryUpdate,
    principal: WritePerm,
    request: Request,
    session: SessionDep,
    background: BackgroundTasks,
) -> JSONResponse:
    entry = await session.get(TimeEntry, entry_id)
    if entry is None or entry.tenant_id != principal.tenant_id or entry.deleted_at is not None:
        raise ApiError(404, "not_found", "Time entry not found.")
    _assert_edit_window(principal, entry)
    before = entry_payload(entry)
    old_time = (entry.started_at, entry.ended_at, entry.duration_seconds)
    data = payload.model_dump(exclude_unset=True)
    if {"item_id", "project_id", "sprint_id"} & data.keys():
        if "item_id" in data:
            item_id = data["item_id"]
            project_id = data.get("project_id")
            sprint_id = data.get("sprint_id")
        else:
            item_id = entry.item_id
            project_id = data.get("project_id", entry.project_id)
            sprint_id = data.get("sprint_id", entry.sprint_id)
        entry.item_id = item_id
        entry.project_id, entry.sprint_id = await _resolve_assignment(
            request, principal.tenant_id, item_id, project_id, sprint_id
        )
    if "started_at" in data:
        entry.started_at = data["started_at"]
    if "ended_at" in data:
        entry.ended_at = data["ended_at"]
    if "comment" in data:
        entry.comment = data["comment"]
    entry.duration_seconds = _entry_duration(
        entry.started_at, entry.ended_at, data.get("duration_seconds")
    )
    if entry.verification_state == "VERIFIED" and old_time != (
        entry.started_at,
        entry.ended_at,
        entry.duration_seconds,
    ):
        entry.verification_state = "UNVERIFIED"
        entry.verification_reasons = ["EDITED"]
    _audit(
        session,
        entry=entry,
        actor_id=principal.user_id,
        action="UPDATE",
        before=before,
        after=entry_payload(entry),
    )
    enqueue(
        session,
        event_type="time_entry.updated",
        tenant_id=principal.tenant_id,
        actor_id=principal.user_id,
        payload=_time_event_payload(
            entry, await _stored_effective_seconds(session, entry)
        ),
    )
    await session.commit()
    background.add_task(
        index_entry, request.app.state.settings, tenant_id=principal.tenant_id, entry=entry
    )
    return JSONResponse(envelope(request, entry_payload(entry)))


@router.delete("/entries/{entry_id}", status_code=204, summary="Delete a time entry")
async def delete_entry(
    entry_id: UUID,
    principal: WritePerm,
    request: Request,
    session: SessionDep,
    background: BackgroundTasks,
) -> Response:
    entry = await session.get(TimeEntry, entry_id)
    if entry is None or entry.tenant_id != principal.tenant_id or entry.deleted_at is not None:
        raise ApiError(404, "not_found", "Time entry not found.")
    _assert_edit_window(principal, entry)
    entry.deleted_at = _now()
    _audit(
        session,
        entry=entry,
        actor_id=principal.user_id,
        action="DELETE",
        before=entry_payload(entry),
        after=None,
    )
    enqueue(
        session,
        event_type="time_entry.deleted",
        tenant_id=principal.tenant_id,
        actor_id=principal.user_id,
        payload={"entry_id": str(entry.id), "user_id": str(entry.user_id)},
    )
    await session.commit()
    background.add_task(
        remove_entry,
        request.app.state.settings,
        tenant_id=principal.tenant_id,
        entry_id=entry.id,
    )
    return Response(status_code=204)


def _assert_note_editable(segment: IdleSegment) -> None:
    """An approved idle segment is frozen; a supervisor must reset it to PENDING first."""
    if segment.review_state == "APPROVED":
        raise ApiError(
            409,
            "idle_note_locked",
            "Approved idle time is locked. Ask a supervisor to reset it to pending.",
        )


@router.patch("/idle/{segment_id}", summary="Update the note on an idle segment")
async def update_idle_note(
    segment_id: UUID,
    payload: IdleNoteUpdate,
    principal: CurrentPrincipal,
    request: Request,
    session: SessionDep,
) -> JSONResponse:
    segment = await _segment_or_404(session, principal.tenant_id, segment_id)
    entry = await _segment_entry(session, principal.tenant_id, segment)
    if entry is None or entry.deleted_at is not None:
        raise ApiError(404, "idle_segment_not_found", "Idle segment not found.")
    if entry.user_id != principal.user_id and not principal.can("work:log:edit_any"):
        raise ApiError(403, "permission_denied", "Only the owner can edit the idle note.")
    _assert_note_editable(segment)
    text = (payload.note or "").strip()
    segment.note = text or None
    segment.updated_at = _now()
    await session.commit()
    return JSONResponse(envelope(request, idle_segment_payload(segment)))


@router.post("/idle/{segment_id}/review", summary="Approve or reject an idle segment")
async def review_idle(
    segment_id: UUID,
    payload: IdleReview,
    principal: ReviewPerm,
    request: Request,
    session: SessionDep,
) -> JSONResponse:
    segment = await _segment_or_404(session, principal.tenant_id, segment_id)
    entry = await _segment_entry(session, principal.tenant_id, segment)
    if entry is None or entry.deleted_at is not None:
        raise ApiError(404, "idle_segment_not_found", "Idle segment not found.")
    if entry.user_id == principal.user_id:
        raise ApiError(403, "self_review_forbidden", "You cannot review your own idle time.")
    if not principal.can("work:log:view_all"):
        if not principal.can("work:log:view_team"):
            raise ApiError(403, "permission_denied", "You cannot review this user's time.")
        scope = await _team_scope(request, principal.tenant_id, principal.user_id)
        if entry.user_id not in scope:
            raise ApiError(403, "review_out_of_scope", "That user is not in your team.")
    reviewed_at = _now()
    segment.review_state = payload.state
    segment.reviewed_by = principal.user_id
    segment.reviewed_at = reviewed_at
    segment.updated_at = reviewed_at
    # Approval changes what counts as work, so reports must re-project the entry (ADR-025).
    enqueue(
        session,
        event_type="time_entry.updated",
        tenant_id=principal.tenant_id,
        actor_id=principal.user_id,
        payload=_time_event_payload(
            entry, await _stored_effective_seconds(session, entry)
        ),
    )
    await session.commit()
    return JSONResponse(envelope(request, idle_segment_payload(segment)))


@router.get("/policy", summary="Time logging policy for my tenant")
async def time_policy(principal: ViewPerm, request: Request) -> JSONResponse:
    policy = await _policy(request, principal.tenant_id)
    return JSONResponse(
        envelope(
            request,
            {
                "allow_time_without_sprint": bool(policy.get("allow_time_without_sprint")),
                "idle_threshold_minutes": int(policy.get("idle_threshold_minutes", 5) or 5),
            },
        )
    )


@router.get("/timesheet", summary="Weekly timesheet")
async def timesheet(
    principal: ViewPerm,
    request: Request,
    session: SessionDep,
    from_date: date | None = Query(default=None, alias="from"),
    to_date: date | None = Query(default=None, alias="to"),
    user: UUID | None = Query(default=None),
    user_id: UUID | None = Query(default=None),
) -> JSONResponse:
    start, end = _range(from_date, to_date)
    target_user = await _target_user(request, principal, user or user_id)
    rows = list(
        (
            await session.execute(
                select(TimeEntry)
                .where(
                    TimeEntry.tenant_id == principal.tenant_id,
                    TimeEntry.user_id == target_user,
                    TimeEntry.deleted_at.is_(None),
                    TimeEntry.started_at >= start,
                    TimeEntry.started_at < end,
                )
                .order_by(TimeEntry.started_at)
            )
        ).scalars()
    )
    segments_by_entry = await _load_segments(session, principal.tenant_id, [row.id for row in rows])
    by_day: dict[str, int] = defaultdict(int)
    effective_by_day: dict[str, int] = defaultdict(int)
    by_project: dict[str, int] = defaultdict(int)
    by_item: dict[str, int] = defaultdict(int)
    for entry in rows:
        day = entry.started_at.date().isoformat()
        by_day[day] += entry.duration_seconds
        idle = _entry_idle_segments(entry, segments_by_entry.get(entry.id, []))
        effective_by_day[day] += _effective_seconds(entry, idle)
        if entry.project_id:
            by_project[str(entry.project_id)] += entry.duration_seconds
        if entry.item_id:
            by_item[str(entry.item_id)] += entry.duration_seconds
    return JSONResponse(
        envelope(
            request,
            {
                "from": start.date().isoformat(),
                "to": (end - timedelta(days=1)).date().isoformat(),
                "user_id": str(target_user),
                "total_seconds": sum(by_day.values()),
                "total_effective_seconds": sum(effective_by_day.values()),
                "days": [
                    {
                        "date": day,
                        "seconds": seconds,
                        "effective_seconds": effective_by_day[day],
                    }
                    for day, seconds in sorted(by_day.items())
                ],
                "projects": [
                    {"project_id": project, "seconds": seconds}
                    for project, seconds in sorted(by_project.items())
                ],
                "items": [
                    {"item_id": item, "seconds": seconds}
                    for item, seconds in sorted(by_item.items())
                ],
                "entries": [
                    entry_payload_with_idle(entry, segments_by_entry.get(entry.id, []))
                    for entry in rows
                ],
            },
        )
    )


def _human_duration(seconds: int) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes = remainder // 60
    if hours and minutes:
        return f"{hours}h {minutes}m"
    if hours:
        return f"{hours}h"
    if minutes:
        return f"{minutes}m"
    return f"{total}s"


def _export_timezone(offset_minutes: int | None) -> tuple[timezone, str]:
    minutes = offset_minutes or 0
    zone = timezone(timedelta(minutes=minutes))
    if minutes == 0:
        return zone, "UTC"
    sign = "+" if minutes > 0 else "-"
    hours, rest = divmod(abs(minutes), 60)
    return zone, f"UTC{sign}{hours:02d}:{rest:02d}"


def _export_cells(
    entry: TimeEntry,
    segments: list[IdleSegment],
    *,
    project: str,
    item: str,
    sprint: str,
    zone: timezone,
    zone_label: str,
) -> list[str]:
    resolved = _entry_idle_segments(entry, segments)
    started = entry.started_at.astimezone(zone)
    ended = entry.ended_at.astimezone(zone)
    source = entry.source.capitalize() if entry.source else ""
    return [
        started.strftime("%Y-%m-%d"),
        started.strftime("%H:%M"),
        ended.strftime("%H:%M"),
        _human_duration(entry.duration_seconds),
        _human_duration(_effective_seconds(entry, resolved)),
        source,
        project,
        item,
        sprint,
        entry.comment or "",
        entry.verification_state or "UNVERIFIED",
        ",".join(entry.verification_reasons or []),
        zone_label,
    ]


async def _task_fact(request: Request, tenant_id: UUID, path: str) -> dict[str, Any] | None:
    """Best-effort task lookup for export labels; degraded names are blank, never ids."""
    settings = request.app.state.settings
    token = settings.service_token or settings.bootstrap_token
    if not token:
        return None
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(
                f"{settings.task_internal_url}{path}",
                params={"tenant_id": str(tenant_id)},
                headers={"X-Service-Token": token},
            )
    except httpx.HTTPError:
        return None
    if response.status_code != 200:
        return None
    data = response.json().get("data")
    return data if isinstance(data, dict) else None


async def _task_names(
    request: Request, tenant_id: UUID, ids: set[UUID], kind: str
) -> dict[UUID, str]:
    if not ids:
        return {}

    async def lookup(identifier: UUID) -> tuple[UUID, str]:
        data = await _task_fact(request, tenant_id, f"/internal/{kind}/{identifier}")
        if data is None:
            return identifier, ""
        if kind == "items":
            return identifier, " · ".join(
                str(part) for part in (data.get("key"), data.get("title")) if part
            )
        return identifier, str(data.get("name") or "")

    pairs = await asyncio.gather(*(lookup(identifier) for identifier in sorted(ids, key=str)))
    return dict(pairs)


@router.get("/export", summary="Export a timesheet CSV")
async def export_timesheet(
    principal: ExportPerm,
    request: Request,
    session: SessionDep,
    from_date: date | None = Query(default=None, alias="from"),
    to_date: date | None = Query(default=None, alias="to"),
    user: UUID | None = Query(default=None),
    user_id: UUID | None = Query(default=None),
    tz_offset: int | None = Query(default=None, ge=-840, le=840),
) -> JSONResponse:
    start, end = _range(from_date, to_date)
    target_user = await _target_user(request, principal, user or user_id)
    rows = list(
        (
            await session.execute(
                select(TimeEntry)
                .where(
                    TimeEntry.tenant_id == principal.tenant_id,
                    TimeEntry.user_id == target_user,
                    TimeEntry.deleted_at.is_(None),
                    TimeEntry.started_at >= start,
                    TimeEntry.started_at < end,
                )
                .order_by(TimeEntry.started_at)
            )
        ).scalars()
    )
    segments_by_entry = await _load_segments(
        session, principal.tenant_id, [row.id for row in rows]
    )
    project_names = await _task_names(
        request,
        principal.tenant_id,
        {row.project_id for row in rows if row.project_id is not None},
        "projects",
    )
    item_names = await _task_names(
        request,
        principal.tenant_id,
        {row.item_id for row in rows if row.item_id is not None},
        "items",
    )
    sprint_names = await _task_names(
        request,
        principal.tenant_id,
        {row.sprint_id for row in rows if row.sprint_id is not None},
        "sprints",
    )
    zone, zone_label = _export_timezone(tz_offset)
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer)
    writer.writerow(
        [
            "Date",
            "Started",
            "Ended",
            "Tracked",
            "Effective",
            "Source",
            "Project",
            "Item",
            "Sprint",
            "Comment",
            "Verification",
            "Reasons",
            "Timezone",
        ]
    )
    for entry in rows:
        writer.writerow(
            _export_cells(
                entry,
                segments_by_entry.get(entry.id, []),
                project=project_names.get(entry.project_id, "") if entry.project_id else "",
                item=item_names.get(entry.item_id, "") if entry.item_id else "",
                sprint=sprint_names.get(entry.sprint_id, "") if entry.sprint_id else "",
                zone=zone,
                zone_label=zone_label,
            )
        )
    key = upload_csv(request, str(principal.tenant_id), buffer.getvalue().encode())
    return JSONResponse(
        envelope(
            request,
            {"download_url": presign_get(request, key), "expires_in": 300, "rows": len(rows)},
        )
    )


def _range(from_date: date | None, to_date: date | None) -> tuple[datetime, datetime]:
    end_day = to_date or _now().date()
    start_day = from_date or (end_day - timedelta(days=6))
    if start_day > end_day:
        raise ApiError(422, "validation_failed", "The start date must precede the end date.")
    start = datetime.combine(start_day, time.min, tzinfo=UTC)
    end = datetime.combine(end_day + timedelta(days=1), time.min, tzinfo=UTC)
    return start, end


async def _target_user(request: Request, principal: Principal, user_id: UUID | None) -> UUID:
    if user_id is None or user_id == principal.user_id:
        return principal.user_id
    if principal.can("work:log:view_all"):
        return user_id
    if principal.can("work:log:view_team"):
        scope = await _team_scope(request, principal.tenant_id, principal.user_id)
        if user_id in scope:
            return user_id
        raise ApiError(403, "permission_denied", "That user is not in your team.")
    raise ApiError(403, "permission_denied", "You cannot view another user's time.")
