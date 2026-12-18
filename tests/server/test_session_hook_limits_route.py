"""``GET /v1/session-hooks/limits``: the hook limits clients validate against."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from omnigent import session_hooks
from omnigent.errors import ErrorCode, OmnigentError
from omnigent.server.auth import AuthProvider
from omnigent.server.routes.harnesses import create_harnesses_router

pytestmark = pytest.mark.asyncio


class _HeaderAuth(AuthProvider):
    """Reads the caller from X-Test-User."""

    def get_user_id(self, request: Any) -> str | None:
        """Return the X-Test-User header.

        :param request: FastAPI request.
        :returns: Header value or ``None``.
        """
        return request.headers.get("X-Test-User")


def _app() -> FastAPI:
    """App with only the harnesses router, behind header auth."""
    app = FastAPI()
    app.include_router(create_harnesses_router(auth_provider=_HeaderAuth()), prefix="/v1")
    return app


async def _limits(headers: dict[str, str]) -> Any:
    """GET the limits route."""
    async with AsyncClient(transport=ASGITransport(app=_app()), base_url="http://test") as client:
        return await client.get("/v1/session-hooks/limits", headers=headers)


async def test_limits_follow_the_session_hooks_constants(monkeypatch: pytest.MonkeyPatch) -> None:
    """Catches the route holding its own copy of a limit, which drifts when a constant changes."""
    changed = {
        "MAX_SESSION_HOOKS": 7,
        "MAX_HOOK_COMMAND_BYTES": 11,
        "MAX_HOOKS_TOTAL_BYTES": 13,
        "MAX_HOOK_MATCHER_BYTES": 17,
        "MIN_HOOK_TIMEOUT_S": 2,
        "MAX_HOOK_TIMEOUT_S": 19,
    }
    for name, value in changed.items():
        monkeypatch.setattr(session_hooks, name, value)
    monkeypatch.setitem(
        session_hooks.HOOK_EVENTS_BY_HARNESS,  # type: ignore[arg-type]
        "codex",
        frozenset({"Stop", "NewEvent"}),
    )

    resp = await _limits({"X-Test-User": "alice@example.com"})

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["max_hooks"] == 7
    assert body["max_command_bytes"] == 11
    assert body["max_total_bytes"] == 13
    assert body["max_matcher_bytes"] == 17
    assert body["timeout_s"] == {"min": 2, "max": 19}
    assert body["events"]["codex"] == ["NewEvent", "Stop"]
    assert body["events"]["claude"] == sorted(session_hooks.CLAUDE_HOOK_EVENTS)
    assert body["events"]["cursor"] == sorted(session_hooks.CURSOR_HOOK_EVENTS)
    assert body["applying_harnesses"] == dict(session_hooks.HOOK_APPLYING_HARNESSES)


async def test_limits_timeout_range_matches_validation() -> None:
    """Catches the published timeout range disagreeing with what session creates accept."""
    body = (await _limits({"X-Test-User": "alice@example.com"})).json()
    low, high = body["timeout_s"]["min"], body["timeout_s"]["max"]
    hook = {"harness": "claude", "event": "Stop", "command": "./x.sh"}
    assert session_hooks.session_hook_errors([{**hook, "timeout_s": low}]) == []
    assert session_hooks.session_hook_errors([{**hook, "timeout_s": high}]) == []
    assert session_hooks.session_hook_errors([{**hook, "timeout_s": low - 1}])
    assert session_hooks.session_hook_errors([{**hook, "timeout_s": high + 1}])


async def test_limits_require_authentication() -> None:
    """Catches the route answering an unauthenticated caller in multi-user mode."""
    with pytest.raises(OmnigentError) as caught:
        await _limits({})
    assert caught.value.code == ErrorCode.UNAUTHORIZED


async def test_claude_accounts_lists_cswap_inventory_for_fork_picker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches the fork picker having no way to learn which accounts it may choose."""
    from omnigent.harnesses.claude_native import cswap

    inventory = cswap.CswapInventory(
        active_account_number=1,
        accounts=(
            cswap.CswapAccountSlot(number=1, email="alice@org-a.com", organization_uuid="org-a"),
            cswap.CswapAccountSlot(
                number=2, email="bob@org-b.com", usage_status="re-login needed"
            ),
        ),
    )

    async def _inventory() -> cswap.CswapInventory:
        return inventory

    monkeypatch.setattr(cswap, "load_cswap_inventory_async", _inventory)
    async with AsyncClient(transport=ASGITransport(app=_app()), base_url="http://test") as client:
        resp = await client.get(
            "/v1/claude-accounts", headers={"X-Test-User": "alice@example.com"}
        )

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["available"] is True
    assert body["active_slot"] == 1
    assert [(a["slot"], a["email"], a["usable"]) for a in body["data"]] == [
        (1, "alice@org-a.com", True),
        (2, "bob@org-b.com", False),
    ]


async def test_claude_accounts_empty_without_cswap(monkeypatch: pytest.MonkeyPatch) -> None:
    """Catches a 500 for servers on machines without cswap instead of an empty picker."""
    from omnigent.harnesses.claude_native import cswap

    async def _no_inventory() -> None:
        return None

    monkeypatch.setattr(cswap, "load_cswap_inventory_async", _no_inventory)
    async with AsyncClient(transport=ASGITransport(app=_app()), base_url="http://test") as client:
        resp = await client.get(
            "/v1/claude-accounts", headers={"X-Test-User": "alice@example.com"}
        )

    assert resp.status_code == 200
    assert resp.json() == {"available": False, "active_slot": None, "data": []}
