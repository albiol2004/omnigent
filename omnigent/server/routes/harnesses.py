"""Routes for installed harness catalog metadata, session-hook limits, and Claude accounts."""

from __future__ import annotations

import math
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
    switch_safety_margin_s: float = 10.0,
) -> APIRouter:
    """Build the router for harness catalog, session-hook limits and Claude account routes."""
    if not math.isfinite(switch_safety_margin_s) or switch_safety_margin_s <= 0:
        raise ValueError("switch_safety_margin_s must be a finite positive number")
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

        # Coordinated multi-runner switch:
        # 1. prepare: fence new default-profile launches on every runner and record
        #    each runner's fence id and live default-profile sessions.
        # 2. confirm: immediately before flagging/commit, verify every participating
        #    fence is still active, re-list live default-profile sessions, and extend
        #    each fence to cover the switch. Any failure aborts with 409.
        # 3. commit: flag non-last runners (when force) and switch on the last runner.
        # 4. release: clear fences on every prepared runner (also on failure).
        fenced_runners: list[tuple[str, httpx.AsyncClient, str]] = []
        blocking: list[str] = []
        seen_blocking: set[str] = set()
        details: list[str] = []

        def _collect_blocking(data: dict[str, Any]) -> None:
            for sid in data.get("blocking_sessions") or ():
                if isinstance(sid, str) and sid not in seen_blocking:
                    seen_blocking.add(sid)
                    blocking.append(sid)
            detail = data.get("detail")
            if isinstance(detail, str) and detail:
                details.append(detail)

        commit_in_flight = False
        hold_fences = False
        try:
            for rid, client in runners:
                req_fence_id = uuid.uuid4().hex
                # Record before sending so any abort (including prepare timeout or
                # error after the runner acquired its fence) sends an idempotent release.
                fenced_runners.append((rid, client, req_fence_id))
                st, data = await _call_runner(
                    rid, client, {"phase": "prepare", "fence_id": req_fence_id}
                )
                if not 200 <= st < 300:
                    return JSONResponse(status_code=st, content=data)
                raw_fence_id = data.get("fence_id")
                if not isinstance(raw_fence_id, str) or not raw_fence_id:
                    return JSONResponse(
                        status_code=503,
                        content={
                            "error": "runner_invalid_fence",
                            "detail": (
                                f"Runner {rid} did not return a valid switch fence id."
                            ),
                        },
                    )
                fenced_runners[-1] = (rid, client, raw_fence_id)
                _collect_blocking(data)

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

            confirm_expiries: list[float] = []
            for rid, client, runner_fence_id in fenced_runners:
                st, data = await _call_runner(
                    rid,
                    client,
                    {"phase": "confirm", "fence_id": runner_fence_id},
                    timeout=10.0,
                )
                if not 200 <= st < 300:
                    payload = (
                        data
                        if data.get("error")
                        else {
                            "error": "claude_switch_fence_expired",
                            "detail": data.get("detail")
                            or f"Switch fence confirmation failed on runner {rid}.",
                        }
                    )
                    return JSONResponse(status_code=409, content=payload)
                confirmed_fence_id = data.get("fence_id")
                if confirmed_fence_id != runner_fence_id:
                    return JSONResponse(
                        status_code=409,
                        content={
                            "error": "claude_switch_fence_expired",
                            "detail": (
                                f"Switch fence mismatch during confirmation on runner {rid}. "
                                "Please retry the switch."
                            ),
                        },
                    )
                raw_expires_at = data.get("fence_expires_at")
                if (
                    isinstance(raw_expires_at, bool)
                    or not isinstance(raw_expires_at, (int, float))
                    or not math.isfinite(float(raw_expires_at))
                ):
                    return JSONResponse(
                        status_code=409,
                        content={
                            "error": "claude_switch_fence_expired",
                            "detail": (
                                f"Runner {rid} did not return a valid fence expiry during "
                                "confirmation. Please retry the switch."
                            ),
                        },
                    )
                confirm_expiries.append(float(raw_expires_at))
                _collect_blocking(data)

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

            from omnigent.runner.native.orchestration import _CLAUDE_CSWAP_SWITCH_TIMEOUT_S

            commit_deadline = min(confirm_expiries) - switch_safety_margin_s
            switch_timeout_s = min(_CLAUDE_CSWAP_SWITCH_TIMEOUT_S, switch_safety_margin_s * 0.8)

            flagged: list[str] = []
            seen_flagged: set[str] = set()
            if force:
                for rid, client, runner_fence_id in fenced_runners[:-1]:
                    st, data = await _call_runner(
                        rid,
                        client,
                        {
                            "target": selector,
                            "force": True,
                            "skip_switch": True,
                            "fence_id": runner_fence_id,
                            "commit_deadline": commit_deadline,
                        },
                    )
                    if not 200 <= st < 300:
                        return JSONResponse(status_code=st, content=data)
                    for sid in data.get("flagged_sessions") or ():
                        if isinstance(sid, str) and sid not in seen_flagged:
                            seen_flagged.add(sid)
                            flagged.append(sid)

            last_rid, last_client, last_fence_id = fenced_runners[-1]
            commit_in_flight = True
            last_st, last_data = await _call_runner(
                last_rid,
                last_client,
                {
                    "target": selector,
                    "force": force,
                    "skip_switch": False,
                    "fence_id": last_fence_id,
                    "commit_deadline": commit_deadline,
                    "switch_timeout_s": switch_timeout_s,
                },
            )
            commit_in_flight = False
            if last_data.get("fence_held") is True or (
                last_st >= 500 and last_data.get("error") != "claude_cswap_switch_failed"
            ):
                hold_fences = True
            for sid in last_data.get("flagged_sessions") or ():
                if isinstance(sid, str) and sid not in seen_flagged:
                    seen_flagged.add(sid)
                    flagged.append(sid)
            if 200 <= last_st < 300:
                last_data["flagged_sessions"] = flagged
            return JSONResponse(status_code=last_st, content=last_data)
        finally:
            if not hold_fences and not commit_in_flight:
                for rid, client, runner_fence_id in fenced_runners:
                    await _call_runner(
                        rid,
                        client,
                        {"phase": "release", "fence_id": runner_fence_id},
                        timeout=10.0,
                    )

    return router
