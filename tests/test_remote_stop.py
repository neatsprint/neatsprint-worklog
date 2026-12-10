"""Remote timer stop helpers (`P2-T11`)."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pytest
from neatsprint_lib.errors import ApiError

from neatsprint_worklog.api import router as worklog_router
from neatsprint_worklog.api.router import _queue_stop_timer, _remote_stop_device_id
from neatsprint_worklog.db.models import WorkSession

DEVICE = uuid4()
TENANT = UUID(int=7)
USER = UUID(int=9)


def _session(**overrides: object) -> WorkSession:
    values: dict[str, object] = {
        "id": uuid4(),
        "tenant_id": TENANT,
        "user_id": USER,
        "device_id": str(DEVICE),
        "state": "RUNNING",
        "started_at": datetime(2026, 12, 9, 9, 0, tzinfo=UTC),
        "paused_seconds": 0.0,
        "monotonic_elapsed_seconds": 0.0,
        "client_clock_skew_ms": 0,
    }
    values.update(overrides)
    return WorkSession(**values)


def _settings(**overrides: object) -> SimpleNamespace:
    values: dict[str, object] = {
        "service_token": "service-token",
        "bootstrap_token": "bootstrap-token",
        "monitoring_internal_url": "http://neatsprint-monitoring:8000",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


class _FakeClient:
    """Minimal `httpx.AsyncClient` stand-in capturing one POST."""

    def __init__(self, response: httpx.Response | Exception) -> None:
        self.response = response
        self.calls: list[tuple[str, dict[str, object]]] = []

    async def __aenter__(self) -> _FakeClient:
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False

    async def post(self, url: str, **kwargs: object) -> httpx.Response:
        self.calls.append((url, kwargs))
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


def test_device_id_is_taken_from_the_open_session() -> None:
    assert _remote_stop_device_id(_session()) == DEVICE


@pytest.mark.parametrize("device_id", [None, "", "desktop-1", "not-a-uuid"])
def test_sessions_without_a_real_device_are_rejected(device_id: str | None) -> None:
    with pytest.raises(ApiError) as caught:
        _remote_stop_device_id(_session(device_id=device_id))

    assert caught.value.status == 409
    assert caught.value.code == "no_device"


@pytest.mark.asyncio
async def test_stop_command_posts_the_expected_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeClient(httpx.Response(201, json={"data": {"id": "cmd"}}))
    monkeypatch.setattr(worklog_router.httpx, "AsyncClient", lambda timeout: fake)

    response = await _queue_stop_timer(
        _settings(), tenant_id=TENANT, user_id=USER, device_id=DEVICE
    )

    assert response.status_code == 201
    url, kwargs = fake.calls[0]
    assert url == f"http://neatsprint-monitoring:8000/internal/devices/{DEVICE}/commands"
    assert kwargs["params"] == {"tenant_id": str(TENANT), "user_id": str(USER)}
    assert kwargs["json"] == {"type": "STOP_TIMER"}
    assert kwargs["headers"] == {"X-Service-Token": "service-token"}


@pytest.mark.asyncio
async def test_service_token_falls_back_to_the_bootstrap_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeClient(httpx.Response(201, json={"data": {}}))
    monkeypatch.setattr(worklog_router.httpx, "AsyncClient", lambda timeout: fake)

    await _queue_stop_timer(
        _settings(service_token=None), tenant_id=TENANT, user_id=USER, device_id=DEVICE
    )

    assert fake.calls[0][1]["headers"] == {"X-Service-Token": "bootstrap-token"}


@pytest.mark.asyncio
async def test_missing_token_is_reported_as_unconfigured() -> None:
    with pytest.raises(ApiError) as caught:
        await _queue_stop_timer(
            _settings(service_token=None, bootstrap_token=None),
            tenant_id=TENANT,
            user_id=USER,
            device_id=DEVICE,
        )

    assert caught.value.status == 503
    assert caught.value.code == "dependency_unavailable"


@pytest.mark.asyncio
async def test_transport_failure_is_reported_as_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeClient(httpx.ConnectError("down"))
    monkeypatch.setattr(worklog_router.httpx, "AsyncClient", lambda timeout: fake)

    with pytest.raises(ApiError) as caught:
        await _queue_stop_timer(
            _settings(), tenant_id=TENANT, user_id=USER, device_id=DEVICE
        )

    assert caught.value.status == 503
    assert caught.value.code == "dependency_unavailable"
