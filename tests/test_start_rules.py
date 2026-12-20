"""Timer start rules: device ownership and one-timer-per-user (`P2-T11`)."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from neatsprint_lib.auth import Principal
from neatsprint_lib.errors import ApiError

from neatsprint_worklog.api import router as worklog_router
from neatsprint_worklog.api.router import (
    _assert_owned_device,
    _session_conflict,
    _start_device,
)
from neatsprint_worklog.db.models import WorkSession

DEVICE = uuid4()
OTHER = uuid4()


def _session(**overrides: object) -> WorkSession:
    values: dict[str, object] = {
        "id": uuid4(),
        "tenant_id": uuid4(),
        "user_id": uuid4(),
        "device_id": str(DEVICE),
        "state": "RUNNING",
        "started_at": datetime(2026, 12, 10, 9, 0, tzinfo=UTC),
        "paused_seconds": 0.0,
        "monotonic_elapsed_seconds": 0.0,
        "client_clock_skew_ms": 0,
    }
    values.update(overrides)
    return WorkSession(**values)


def _principal(user_id: UUID, tenant_id: UUID, device_id: UUID | None = None) -> Principal:
    return Principal(
        user_id=user_id,
        tenant_id=tenant_id,
        session_id=None,
        roles=("MEMBER",),
        permissions=frozenset({"work:timer:start"}),
        jti="test",
        device_id=device_id,
    )


def test_a_device_signed_call_uses_its_own_device() -> None:
    assert _start_device(None, DEVICE) == str(DEVICE)
    assert _start_device(str(DEVICE), DEVICE) == str(DEVICE)


def test_a_payload_cannot_name_a_different_device_than_the_signer() -> None:
    with pytest.raises(ApiError) as caught:
        _start_device(str(OTHER), DEVICE)
    assert caught.value.status == 422
    assert caught.value.code == "invalid_device"


def test_a_web_token_may_name_an_owned_device_and_blank_means_no_device() -> None:
    assert _start_device(str(DEVICE), None) == str(DEVICE)
    assert _start_device("   ", None) is None
    assert _start_device(None, None) is None


def test_same_device_retry_keeps_the_existing_code() -> None:
    with pytest.raises(ApiError) as caught:
        _session_conflict(_session(device_id=str(DEVICE)), str(DEVICE))
    assert caught.value.status == 409
    assert caught.value.code == "session_exists"


def test_a_second_desktop_is_refused_without_touching_the_first_timer() -> None:
    with pytest.raises(ApiError) as caught:
        _session_conflict(_session(device_id=str(DEVICE)), str(OTHER))
    assert caught.value.code == "session_on_other_device"
    assert "another desktop" in str(caught.value.detail)


def test_a_web_timer_blocks_a_desktop_start() -> None:
    with pytest.raises(ApiError) as caught:
        _session_conflict(_session(device_id=None), str(DEVICE))
    assert caught.value.code == "session_on_other_device"
    assert "web app" in str(caught.value.detail)


def test_no_open_session_has_no_conflict() -> None:
    assert _session_conflict(None, str(DEVICE)) is None


@pytest.mark.asyncio
async def test_an_owned_device_passes_verification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id, user_id = uuid4(), uuid4()
    device_id = uuid4()

    async def fake_device(request: object, parsed: UUID) -> dict[str, object]:
        assert parsed == device_id
        return {
            "tenant_id": str(tenant_id),
            "user_id": str(user_id),
            "trust_level": "STANDARD",
        }

    monkeypatch.setattr(worklog_router, "_monitoring_device", fake_device)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=None)))

    parsed = await _assert_owned_device(request, _principal(user_id, tenant_id), str(device_id))  # type: ignore[arg-type]
    assert parsed["tenant_id"] == str(tenant_id)
    assert parsed["user_id"] == str(user_id)
    assert parsed["trust_level"] == "STANDARD"


@pytest.mark.asyncio
async def test_another_users_device_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id, user_id = uuid4(), uuid4()

    async def fake_device(request: object, parsed: UUID) -> dict[str, object]:
        return {"tenant_id": str(tenant_id), "user_id": str(uuid4())}

    monkeypatch.setattr(worklog_router, "_monitoring_device", fake_device)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=None)))

    with pytest.raises(ApiError) as caught:
        await _assert_owned_device(request, _principal(user_id, tenant_id), str(uuid4()))  # type: ignore[arg-type]
    assert caught.value.status == 422
    assert caught.value.code == "invalid_device"
    assert "another user" in str(caught.value.detail)


@pytest.mark.asyncio
async def test_a_malformed_device_id_is_rejected_before_any_call() -> None:
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=None)))
    with pytest.raises(ApiError) as caught:
        await _assert_owned_device(request, _principal(uuid4(), uuid4()), "desktop-1")  # type: ignore[arg-type]
    assert caught.value.code == "invalid_device"
