from __future__ import annotations

from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pytest
from neatsprint_lib.errors import ApiError

from neatsprint_worklog.services import agent_policy


def _payload(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "agent_version": "1.0.0",
        "tenant_min_version": "1.2.0",
        "enforce_tenant_version": False,
        "platform_min_version": None,
        "effective_min_version": "1.2.0",
        "status": "LOG_ONLY",
        "enforced": False,
        "allowed": True,
        "require_managed_devices": False,
    }
    values.update(overrides)
    return values


def _request() -> SimpleNamespace:
    return SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(
                settings=SimpleNamespace(
                    core_internal_url="http://neatsprint-core:8000",
                    iam_internal_url="http://neatsprint-iam:8000",
                    bootstrap_token="bootstrap",
                    service_token="service",
                )
            )
        ),
        state=SimpleNamespace(request_id="req-1"),
    )


def _principal() -> SimpleNamespace:
    return SimpleNamespace(tenant_id=UUID(int=1), user_id=UUID(int=2))


class _Session:
    def __init__(self) -> None:
        self.commits = 0

    async def commit(self) -> None:
        self.commits += 1


class _Response:
    def __init__(self, status_code: int, payload: dict[str, object]) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self) -> dict[str, object]:
        return self._payload


class _Client:
    def __init__(self, response: _Response) -> None:
        self.response = response
        self.calls: list[tuple[str, str, dict[str, object]]] = []

    async def __aenter__(self) -> _Client:
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False

    async def get(self, url: str, **kwargs: object) -> _Response:
        self.calls.append(("GET", url, kwargs))
        return self.response

    async def post(self, url: str, **kwargs: object) -> _Response:
        self.calls.append(("POST", url, kwargs))
        return self.response


async def test_fetch_policy_returns_decision(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _Client(_Response(200, {"data": _payload()}))
    monkeypatch.setattr(agent_policy.httpx, "AsyncClient", lambda *a, **k: client)
    tenant_id = uuid4()
    decision = await agent_policy.fetch_policy(
        _request(), tenant_id, "1.0.0"  # type: ignore[arg-type]
    )
    assert decision.status == "LOG_ONLY"
    assert decision.allowed is True
    assert decision.effective_min_version == "1.2.0"
    method, url, kwargs = client.calls[0]
    assert method == "GET"
    assert url == f"http://neatsprint-core:8000/internal/tenants/{tenant_id}/agent-policy"
    assert kwargs["params"] == {"agent_version": "1.0.0"}
    assert kwargs["headers"] == {"X-Bootstrap-Token": "bootstrap"}


async def test_fetch_policy_maps_dependency_failure_to_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Broken:
        async def __aenter__(self) -> _Broken:
            return self

        async def __aexit__(self, *exc: object) -> bool:
            return False

        async def get(self, *args: object, **kwargs: object) -> _Response:
            raise httpx.ConnectError("down")

    monkeypatch.setattr(agent_policy.httpx, "AsyncClient", lambda *a, **k: _Broken())
    with pytest.raises(ApiError) as error:
        await agent_policy.fetch_policy(
            _request(), uuid4(), "1.0.0"  # type: ignore[arg-type]
        )
    assert error.value.code == "dependency_unavailable"
    assert error.value.status == 503


async def test_enforce_logs_events_and_audit_for_log_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[dict[str, object]] = []
    audits: list[dict[str, object]] = []

    async def fake_fetch(request, tenant_id, agent_version):
        return agent_policy.PolicyDecision.from_payload(_payload())

    async def fake_send_audit(request, *, principal, device_id, action, decision):
        audits.append({"device_id": device_id, "action": decision.audit_action})

    def fake_enqueue(session, **kwargs):
        events.append(kwargs)

    monkeypatch.setattr(agent_policy, "fetch_policy", fake_fetch)
    monkeypatch.setattr(agent_policy, "send_audit", fake_send_audit)
    monkeypatch.setattr(agent_policy, "enqueue", fake_enqueue)
    session = _Session()
    decision = await agent_policy.enforce_device_policy(
        _request(),  # type: ignore[arg-type]
        session=session,  # type: ignore[arg-type]
        principal=_principal(),  # type: ignore[arg-type]
        device_id="device-1",
        agent_version="1.0.0",
        action="work.session.start",
    )
    assert decision is not None and decision.allowed is True
    assert session.commits == 0
    assert events[0]["event_type"] == "agent.policy_logged"
    assert audits[0]["action"] == "agent.policy_logged"
    assert agent_policy.policy_headers(decision) == {"X-Agent-Policy": "LOG_ONLY"}


async def test_enforce_blocks_below_minimum_and_commits_audit_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[dict[str, object]] = []
    audits: list[dict[str, object]] = []

    async def fake_fetch(request, tenant_id, agent_version):
        return agent_policy.PolicyDecision.from_payload(
            _payload(status="UPGRADE_REQUIRED", enforced=True, allowed=False)
        )

    async def fake_send_audit(request, *, principal, device_id, action, decision):
        audits.append({"action": decision.audit_action})

    def fake_enqueue(session, **kwargs):
        events.append(kwargs)

    monkeypatch.setattr(agent_policy, "fetch_policy", fake_fetch)
    monkeypatch.setattr(agent_policy, "send_audit", fake_send_audit)
    monkeypatch.setattr(agent_policy, "enqueue", fake_enqueue)
    session = _Session()
    with pytest.raises(ApiError) as error:
        await agent_policy.enforce_device_policy(
            _request(),  # type: ignore[arg-type]
            session=session,  # type: ignore[arg-type]
            principal=_principal(),  # type: ignore[arg-type]
            device_id="device-1",
            agent_version="1.0.0",
            action="work.sync",
        )
    assert error.value.status == 426
    assert error.value.code == "agent_upgrade_required"
    assert "1.2.0" in (error.value.detail or "")
    assert session.commits == 1
    assert events[0]["event_type"] == "agent.policy_blocked"
    assert audits[0]["action"] == "agent.policy_blocked"


def test_managed_device_requirement_blocks_standard_device() -> None:
    decision = agent_policy.PolicyDecision.from_payload(_payload(require_managed_devices=True))
    with pytest.raises(ApiError) as error:
        agent_policy.enforce_managed_device({"trust_level": "STANDARD"}, decision)
    assert error.value.status == 403
    assert error.value.code == "managed_device_required"

    agent_policy.enforce_managed_device({"trust_level": "MANAGED"}, decision)
    agent_policy.enforce_managed_device({"trust_level": "ATTESTED"}, decision)
    agent_policy.enforce_managed_device(None, None)


async def test_no_device_skips_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_fetch(*args: object, **kwargs: object):
        raise AssertionError("policy should not be fetched without a device")

    monkeypatch.setattr(agent_policy, "fetch_policy", fake_fetch)
    decision = await agent_policy.enforce_device_policy(
        _request(),  # type: ignore[arg-type]
        session=_Session(),  # type: ignore[arg-type]
        principal=_principal(),  # type: ignore[arg-type]
        device_id=None,
        agent_version="1.0.0",
        action="work.session.start",
    )
    assert decision is None
