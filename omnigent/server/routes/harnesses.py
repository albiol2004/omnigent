"""Read-only routes for installed harness catalog metadata and session-hook limits."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request

from omnigent.harness_plugins import harness_catalog, harness_setup_steps_by_spelling
from omnigent.server.auth import AuthProvider
from omnigent.server.routes._auth_helpers import require_user
from omnigent.session_hooks import session_hook_limits


def create_harnesses_router(*, auth_provider: AuthProvider | None = None) -> APIRouter:
    """Build the router for harness catalog, session-hook limits and Claude account routes."""
    router = APIRouter()

    @router.get("/harnesses")
    async def list_harnesses(request: Request) -> dict[str, Any]:
        require_user(request, auth_provider)
        # ``data`` is the picker catalog (keyed by picker id). ``setup_steps``
        # is a separate map keyed by EVERY harness spelling a session may
        # declare — native wrappers (``codex-native``) and installable ids that
        # aren't picker rows (``opencode``/``qwen``) — so the setup dialog can
        # resolve steps by the harness it actually holds without the picker
        # list gaining non-pickable rows.
        return {
            "data": harness_catalog(),
            "setup_steps": harness_setup_steps_by_spelling(),
        }

    @router.get("/session-hooks/limits")
    async def get_session_hook_limits(request: Request) -> dict[str, Any]:
        """Return the hook events per harness and the caps session creates enforce.

        :param request: FastAPI request (for auth).
        :returns: See :func:`omnigent.session_hooks.session_hook_limits`.
        """
        require_user(request, auth_provider)
        return session_hook_limits()

    @router.get("/claude-accounts")
    async def list_claude_accounts(request: Request) -> dict[str, Any]:
        """List the cswap Claude accounts a fork or rotation can choose from.

        Reads the cswap inventory of the machine this server runs on. Without
        cswap the list is empty and ``available`` is ``false``. Carries no
        credential material.

        :param request: FastAPI request (for auth).
        :returns: ``{"available": bool, "active_slot": int | None, "data": [...]}``
            where each entry has ``slot``, ``email``, ``organization``, ``plan``,
            ``usable``, ``usage_status``, ``five_hour_pct`` and ``seven_day_pct``.
        """
        require_user(request, auth_provider)
        from omnigent.harnesses.claude_native.cswap import (
            account_to_wire,
            load_cswap_inventory_async,
        )

        inventory = await load_cswap_inventory_async()
        if inventory is None:
            return {"available": False, "active_slot": None, "data": []}
        return {
            "available": True,
            "active_slot": inventory.active_account_number,
            "data": [account_to_wire(slot) for slot in inventory.accounts],
        }

    return router
