"""Agent version policy gate for Worklog (ADR-049, IMP-AGT-04).

Worklog evaluates the tenant + platform policy on device-backed session starts and offline
sync requests. Blocked agents receive ``426 agent_upgrade_required`` when enforcement is on;
log-only decisions allow the request but record an audit entry (IAM) and outbox event.
Worklog does not own the Monitoring device row, so every non-compliant start/sync is recorded
rather than deduplicated by state transition.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import httpx
from fastapi import Request
from neatsprint_lib.auth import Principal
from neatsprint_lib.errors import ApiError
from neatsprint_lib.events import enqueue
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

NOTABLE_STATUSES = frozenset({"LOG_ONLY", "UPGRADE_REQUIRED"})


@dataclass(frozen=True)
class PolicyDecision:
    agent_version: str | None
    status: str
    allowed: bool
    enforced: bool
    effective_min_version: str | None
    tenant_min_version: str | None
    enforce_tenant_version: bool
    platform_min_version: str | None
    require_managed_devices: bool = False

    @classmethod
    def from_payload(cls, data: dict[str, Any]) -> PolicyDecision:
        def _optional(key: str) -> str | None:
            value = data.get(key)
            return str(value) if value is not None else None

        return cls(
            agent_version=_optional("agent_version"),
            status=str(data.get("status") or "NOT_CONFIGURED"),
            allowed=bool(data.get("allowed", True)),
            enforced=bool(data.get("enforced", False)),
            effective_min_version=_optional("effective_min_version"),
            tenant_min_version=_optional("tenant_min_version"),
            enforce_tenant_version=bool(data.get("enforce_tenant_version", False)),
            platform_min_version=_optional("platform_min_version"),
            require_managed_devices=bool(data.get("require_managed_devices", False)),
        )

    @property
    def audit_action(self) -> str:
        if self.status == "UPGRADE_REQUIRED":
            return "agent.policy_blocked"
        if self.status == "LOG_ONLY":
            return "agent.policy_logged"
        if self.status == "COMPLIANT":
            return "agent.policy_compliant"
        return "agent.policy_not_configured"

    def after_payload(self, action: str) -> dict[str, object]:
        return {
            "request_action": action,
            "agent_version": self.agent_version,
            "status": self.status,
            "enforced": self.enforced,
            "effective_min_version": self.effective_min_version,
            "tenant_min_version": self.tenant_min_version,
            "enforce_tenant_version": self.enforce_tenant_version,
            "platform_min_version": self.platform_min_version,
            "require_managed_devices": self.require_managed_devices,
        }


def upgrade_error(decision: PolicyDecision) -> ApiError:
    minimum = decision.effective_min_version or "the required version"
    return ApiError(
        426,
        "agent_upgrade_required",
        f"Update NeatSprint Desktop to version {minimum} or later.",
        title="Agent upgrade required",
    )


def policy_headers(decision: PolicyDecision | None) -> dict[str, str] | None:
    if decision is None:
        return None
    return {"X-Agent-Policy": decision.status}


MANAGED_TRUST_LEVELS = frozenset({"MANAGED", "ATTESTED"})


def enforce_managed_device(
    device: dict[str, Any] | None, decision: PolicyDecision | None
) -> None:
    """Reject a timer/sync when the tenant requires a managed device (ADR-049)."""

    if decision is None or not decision.require_managed_devices:
        return
    trust = str((device or {}).get("trust_level") or "STANDARD")
    if trust not in MANAGED_TRUST_LEVELS:
        raise ApiError(
            403,
            "managed_device_required",
            "This workspace requires a managed device. Ask an administrator to approve this "
            "device.",
            title="Managed device required",
        )


async def fetch_policy(
    request: Request, tenant_id: UUID, agent_version: str | None
) -> PolicyDecision:
    settings = request.app.state.settings
    token = settings.bootstrap_token
    if not token:
        raise ApiError(
            503, "dependency_unavailable", "Agent policy check is not configured."
        )
    params = {"agent_version": agent_version} if agent_version is not None else None
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(
                f"{settings.core_internal_url}/internal/tenants/{tenant_id}/agent-policy",
                params=params,
                headers={"X-Bootstrap-Token": token},
            )
    except httpx.HTTPError as exc:
        raise ApiError(
            503, "dependency_unavailable", "Could not check the agent policy right now."
        ) from exc
    if response.status_code != 200:
        raise ApiError(
            503, "dependency_unavailable", "Could not check the agent policy right now."
        )
    data = response.json().get("data")
    if not isinstance(data, dict):
        raise ApiError(
            503, "dependency_unavailable", "Could not check the agent policy right now."
        )
    return PolicyDecision.from_payload(data)


async def send_audit(
    request: Request,
    *,
    principal: Principal,
    device_id: str | None,
    action: str,
    decision: PolicyDecision,
) -> None:
    """Best-effort append to the IAM admin audit log (outbox event is the durable copy)."""

    settings = request.app.state.settings
    token = settings.service_token or settings.bootstrap_token
    if not token:
        return
    body = {
        "actor_id": str(principal.user_id),
        "action": decision.audit_action,
        "target_type": "device",
        "target_id": str(device_id) if device_id is not None else None,
        "after": decision.after_payload(action),
        "source_request_id": getattr(request.state, "request_id", None),
    }
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.post(
                f"{settings.iam_internal_url}/internal/tenants/{principal.tenant_id}/audit",
                json=body,
                headers={"X-Service-Token": token},
            )
        if response.status_code >= 400:
            logger.warning(
                "agent_policy_audit_failed",
                extra={"status": response.status_code, "action": decision.audit_action},
            )
    except httpx.HTTPError:
        logger.warning("agent_policy_audit_failed", extra={"action": decision.audit_action})


async def enforce_device_policy(
    request: Request,
    *,
    session: AsyncSession,
    principal: Principal,
    device_id: str | None,
    agent_version: str | None,
    action: str,
) -> PolicyDecision | None:
    """Evaluate policy for device-backed actions; raise 426 when the agent is blocked."""

    if not device_id:
        return None
    decision = await fetch_policy(request, principal.tenant_id, agent_version)
    if decision.status in NOTABLE_STATUSES:
        enqueue(
            session,
            event_type=decision.audit_action,
            tenant_id=principal.tenant_id,
            actor_id=principal.user_id,
            payload={
                "device_id": str(device_id),
                "user_id": str(principal.user_id),
                **decision.after_payload(action),
            },
        )
        await send_audit(
            request,
            principal=principal,
            device_id=device_id,
            action=action,
            decision=decision,
        )
    if not decision.allowed:
        await session.commit()
        raise upgrade_error(decision)
    return decision
