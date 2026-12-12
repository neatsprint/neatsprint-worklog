"""Internal tenant export/import/purge endpoints (docs/TENANT_LIFECYCLE.md).

Core orchestrates the tenant lifecycle and calls these endpoints with the service token. Every
query goes through :mod:`neatsprint_lib.tenancy`, which binds the session to the target tenant, so
RLS applies even though no user is present. Nothing here is exposed through the gateway.
"""

from __future__ import annotations

import secrets
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse
from neatsprint_lib.db import Base, get_session
from neatsprint_lib.errors import ApiError
from neatsprint_lib.tenancy import export_tenant, import_tenant, purge_tenant, tenant_row_counts
from sqlalchemy import exc as sa_exc
from sqlalchemy.ext.asyncio import AsyncSession

# Outbox rows are transient events, not tenant state, and some databases do not have the table.
FRAMEWORK_TABLES = {"outbox_events"}

router = APIRouter(prefix="/internal", tags=["internal"])
SessionDep = Annotated[AsyncSession, Depends(get_session)]


def _service_guard(
    request: Request, x_service_token: Annotated[str | None, Header()] = None
) -> None:
    settings = request.app.state.settings
    expected = getattr(settings, "service_token", None) or getattr(
        settings, "bootstrap_token", None
    )
    if not expected or not x_service_token or not secrets.compare_digest(x_service_token, expected):
        raise ApiError(401, "unauthenticated", "A service token is required.")


Guard = Annotated[None, Depends(_service_guard)]


def _envelope(request: Request, data: object) -> dict[str, object]:
    return {
        "data": data,
        "meta": {"request_id": getattr(request.state, "request_id", None)},
    }


@router.post("/tenants/{tenant_id}/export", summary="Export one tenant's rows (NDJSON)")
async def export_tenant_rows(
    tenant_id: UUID, request: Request, _: Guard, session: SessionDep
) -> StreamingResponse:
    return StreamingResponse(
        export_tenant(session, tenant_id, metadata=Base.metadata, exclude=FRAMEWORK_TABLES),
        media_type="application/x-ndjson",
    )


@router.post("/tenants/{tenant_id}/import", summary="Load one tenant's rows (NDJSON)")
async def import_tenant_rows(
    tenant_id: UUID, request: Request, _: Guard, session: SessionDep
) -> JSONResponse:
    existing = await tenant_row_counts(
        session, tenant_id, metadata=Base.metadata, exclude=FRAMEWORK_TABLES
    )
    if any(existing.values()):
        raise ApiError(
            409,
            "tenant_not_empty",
            "This service already holds rows for the tenant; purge it first.",
        )
    try:
        counts = await import_tenant(
            session, tenant_id, request.stream(), metadata=Base.metadata, exclude=FRAMEWORK_TABLES
        )
        await session.commit()
    except sa_exc.IntegrityError as exc:
        await session.rollback()
        raise ApiError(
            409,
            "import_conflict",
            "A row in the archive conflicts with existing data.",
        ) from exc
    return JSONResponse(_envelope(request, counts))


@router.delete("/tenants/{tenant_id}", summary="Delete every row owned by one tenant")
async def purge_tenant_rows(
    tenant_id: UUID, request: Request, _: Guard, session: SessionDep
) -> JSONResponse:
    counts = await purge_tenant(
        session, tenant_id, metadata=Base.metadata, exclude=FRAMEWORK_TABLES
    )
    await session.commit()
    return JSONResponse(_envelope(request, counts))
