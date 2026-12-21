"""Routes for installed harness catalog metadata, session-hook limits, and Claude accounts."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from omnigent.harness_plugins import harness_catalog, harness_setup_steps_by_spelling
from omnigent.server.auth import AuthProvider
from omnigent.server.routes._auth_helpers import require_user
from omnigent.session_hooks import session_hook_limits

if TYPE_CHECKING:
    from omnigent.runner.routing import RunnerRouter


def create_harnesses_router(
    *,
    auth_provider: AuthProvider | None = None,
    runner_router: RunnerRouter | None = None,
) -> APIRouter:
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

    @router.post("/claude-accounts/switch")
    async def switch_claude_account(request: Request) -> JSONResponse:
        """Guarded global ``cswap switch`` coordinated across online runners.

        Refuses with HTTP 409 listing live default-profile Claude sessions unless
        ``force=true`` is passed. On ``force=true``, flags affected sessions on
        their runner(s) before mutating the global login so resume fails closed.
        """
        user_id = require_user(request, auth_provider)
        from omnigent.harnesses.claude_native.cswap import parse_account_selector, parse_bool_flag
        from omnigent.runner.native.orchestration import switch_global_claude_cswap_slot

        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            body = None
        if not isinstance(body, dict):
            return JSONResponse(
                status_code=422,
                content={
                    "error": "invalid_claude_account",
                    "detail": "Request body must be a JSON object with slot, email, or target.",
                },
            )
        raw_selector = (
            body.get("target")
            if body.get("target") is not None
            else (
                body.get("slot")
                if body.get("slot") is not None
                else (body.get("index") if body.get("index") is not None else body.get("email"))
            )
        )
        try:
            selector = parse_account_selector(raw_selector)
        except ValueError as exc:
            return JSONResponse(
                status_code=422,
                content={"error": "invalid_claude_account", "detail": str(exc)},
            )
        force = parse_bool_flag(body.get("force"))

        runners = (
            runner_router.online_runner_clients_for_owner(user_id)
            if runner_router is not None
            else []
        )
        if not runners:
            status_code, payload = await switch_global_claude_cswap_slot(selector, force=force)
            return JSONResponse(status_code=status_code, content=payload)

        async def _call_runner(
            runner_id: str,
            client: httpx.AsyncClient,
            req_body: dict[str, object],
            *,
            timeout: float = 40.0,
        ) -> tuple[int, dict[str, Any]]:
            try:
                resp = await client.post(
                    "/v1/claude-accounts/switch",
                    json=req_body,
                    timeout=timeout,
                )
            except httpx.HTTPError as exc:
                return (
                    503,
                    {
                        "error": "runner_unavailable",
                        "detail": (
                            f"Cannot verify live Claude sessions on runner {runner_id}: {exc}"
                        ),
                    },
                )
            try:
                data = resp.json()
            except ValueError:
                data = {}
            if not isinstance(data, dict):
                data = {}
            return resp.status_code, data

        if len(runners) == 1:
            rid, client = runners[0]
            status_code, data = await _call_runner(
                rid, client, {"target": selector, "force": force}
            )
            return JSONResponse(status_code=status_code, content=data)

        # Two-phase multi-runner switch:
        # 1. prepare: fence new default-profile launches on every runner and collect
        #    live default-profile sessions.
        # 2. if none (or force), flag non-last runners (when force) and switch on
        #    the last runner.
        # 3. release: clear fences on every prepared runner (also on failure).
        fence_id = uuid.uuid4().hex
        fenced_runners: list[tuple[str, httpx.AsyncClient]] = []
        blocking: list[str] = []
        seen_blocking: set[str] = set()
        details: list[str] = []
        try:
            for rid, client in runners:
                st, data = await _call_runner(
                    rid, client, {"phase": "prepare", "fence_id": fence_id}
                )
                if not 200 <= st < 300:
                    return JSONResponse(status_code=st, content=data)
                fenced_runners.append((rid, client))
                for sid in data.get("blocking_sessions") or ():
                    if isinstance(sid, str) and sid not in seen_blocking:
                        seen_blocking.add(sid)
                        blocking.append(sid)
                detail = data.get("detail")
                if isinstance(detail, str) and detail:
                    details.append(detail)

            if blocking and not force:
                return JSONResponse(
                    status_code=409,
                    content={
                        "error": "claude_default_profile_in_use",
                        "detail": " | ".join(details)
                        or "Live default-profile Claude sessions block this switch.",
                        "blocking_sessions": blocking,
                    },
                )

            flagged: list[str] = []
            seen_flagged: set[str] = set()
            if force:
                for rid, client in runners[:-1]:
                    st, data = await _call_runner(
                        rid,
                        client,
                        {
                            "target": selector,
                            "force": True,
                            "skip_switch": True,
                            "fence_id": fence_id,
                        },
                    )
                    if not 200 <= st < 300:
                        return JSONResponse(status_code=st, content=data)
                    for sid in data.get("flagged_sessions") or ():
                        if isinstance(sid, str) and sid not in seen_flagged:
                            seen_flagged.add(sid)
                            flagged.append(sid)

            last_rid, last_client = runners[-1]
            last_st, last_data = await _call_runner(
                last_rid,
                last_client,
                {
                    "target": selector,
                    "force": force,
                    "skip_switch": False,
                    "fence_id": fence_id,
                },
            )
            for sid in last_data.get("flagged_sessions") or ():
                if isinstance(sid, str) and sid not in seen_flagged:
                    seen_flagged.add(sid)
                    flagged.append(sid)
            if 200 <= last_st < 300:
                last_data["flagged_sessions"] = flagged
            return JSONResponse(status_code=last_st, content=last_data)
        finally:
            for rid, client in fenced_runners:
                await _call_runner(
                    rid,
                    client,
                    {"phase": "release", "fence_id": fence_id},
                    timeout=10.0,
                )

    return router
