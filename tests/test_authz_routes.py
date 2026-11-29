from __future__ import annotations

from neatsprint_lib.authz import assert_authorised_routes

from neatsprint_worklog.main import app

PUBLIC_PATHS = {
    "/api/v1/work/ping",
}


def test_every_route_declares_authz() -> None:
    assert_authorised_routes(
        app, public_paths=PUBLIC_PATHS, public_prefixes=("/internal/",)
    )

