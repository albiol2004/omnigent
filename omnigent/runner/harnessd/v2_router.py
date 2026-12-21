"""V2 routing gate, broker policy evaluator, and session runner for ``omg-harnessd``.

Routes migrated harnesses (``opencode``, DeepSeek ``dsh``, ``codex``, ``agy``,
and ``cursor``) through ``omg-harnessd`` ONLY when ``OMNIGENT_HARNESS_V2``
explicitly enables them (with ``deepseek`` additionally gated on
``OMNIGENT_DSH_ACP_ENABLED`` until ACP compatibility fixtures pass). When
``OMNIGENT_HARNESS_V2`` is unset/OFF, :func:`should_route_harness_v2` always
returns ``False`` and v1 adapters stay untouched.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from omnigent.runner.harness_v2_config import (
    is_dsh_acp_flag_enabled,
    is_harness_v2_enabled,
    normalize_v2_harness_id,
)
from omnigent.runner.harnessd.bridge import (
    ApprovalVerdict,
    CancelTurnResult,
    HarnessdSessionBridge,
    PolicyVerdict,
    default_policy_verdict_for_phase,
)
from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.errors import HarnessdDisconnectedError, HarnessdError
from omnigent.runner.harnessd.paths import resolve_socket_path, resolve_token_path
from omnigent.runner.harnessd.protocol import (
    SessionEventEnvelope,
    SessionOpenResult,
    UsageSnapshot,
)
from omnigent.runner.harnessd.pty_proxy import HarnessdPtyHandle
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher

_logger = logging.getLogger(__name__)

# Harnesses eligible for v2 delegation. Claude stays on v1 adapters until M4
# regardless of OMNIGENT_HARNESS_V2=all.
ROUTABLE_V2_HARNESSES: frozenset[str] = frozenset(
    {"opencode", "deepseek", "codex", "agy", "cursor"}
)
# Backwards-compatible alias kept for existing imports.
M2_V2_HARNESSES: frozenset[str] = ROUTABLE_V2_HARNESSES

_DEFAULT_POLICY_EVAL_TIMEOUT_S = 30.0
_TERMINAL_TURN_EVENTS: frozenset[str] = frozenset({"turn.done", "turn.cancelled"})


class LegacyTuiFallbackRequiredError(HarnessdError):
    """Raised when live ``--server <url>`` co-attach requires the legacy v1 adapter."""


def should_route_harness_v2(
    harness_id: str,
    *,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Return whether *harness_id* should route through ``omg-harnessd``.

    Normalizes aliases via :func:`normalize_v2_harness_id`. Always returns
    ``False`` for harnesses outside :data:`ROUTABLE_V2_HARNESSES` and whenever
    ``OMNIGENT_HARNESS_V2`` does not enable the harness. For ``"deepseek"``
    (including ``"dsh"``), ``OMNIGENT_DSH_ACP_ENABLED`` must also be enabled.
    """
    canonical = normalize_v2_harness_id(harness_id)
    if canonical is None or canonical not in ROUTABLE_V2_HARNESSES:
        return False
    if not is_harness_v2_enabled(canonical, env=env):
        return False
    if canonical == "deepseek":
        return is_dsh_acp_flag_enabled(env=env)
    return True


def has_routable_v2_harnesses(env: Mapping[str, str] | None = None) -> bool:
    """Return whether any routable harness is currently eligible for v2 routing."""
    return any(should_route_harness_v2(h, env=env) for h in ROUTABLE_V2_HARNESSES)


class BrokerPolicyEvaluator:
    """Evaluates ``omg-harnessd`` policy requests via broker ``/policies/evaluate``.

    Matches the ``omnigent/runner/policy_proxy.py`` request/response contract and
    fails closed via :func:`default_policy_verdict_for_phase` on HTTP errors,
    network failures, malformed JSON, missing verdicts, or timeouts.
    """

    def __init__(
        self,
        server_client: httpx.AsyncClient,
        *,
        timeout_s: float | None = _DEFAULT_POLICY_EVAL_TIMEOUT_S,
    ) -> None:
        self._server_client = server_client
        self._timeout_s = timeout_s

    async def __call__(
        self,
        session_id: str,
        evaluation_id: str,
        phase: str,
        data: dict[str, Any],
    ) -> PolicyVerdict:
        raw_target = data.get("target") if isinstance(data, Mapping) else None
        event_payload: dict[str, Any] = {
            "type": phase,
            "target": raw_target,
            "data": dict(data) if isinstance(data, Mapping) else {},
        }
        try:
            response = await self._server_client.post(
                f"/v1/sessions/{session_id}/policies/evaluate",
                json={"event": event_payload},
                timeout=self._timeout_s,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - phase-aware fail-closed fallback
            _logger.warning(
                "Broker policy evaluation failed for session=%s eval=%s phase=%s (%s); "
                "using phase-aware fallback",
                session_id,
                evaluation_id,
                phase,
                exc,
            )
            return default_policy_verdict_for_phase(
                phase,
                reason=f"Broker policy evaluation failed for {phase}: {exc}",
            )

        if response.status_code != 200:
            _logger.warning(
                "Broker policy evaluation returned HTTP %d for session=%s eval=%s phase=%s; "
                "using phase-aware fallback",
                response.status_code,
                session_id,
                evaluation_id,
                phase,
            )
            return default_policy_verdict_for_phase(
                phase,
                reason=(
                    f"Broker policy evaluation returned HTTP {response.status_code} for {phase}."
                ),
            )

        try:
            body = response.json()
        except ValueError as exc:
            _logger.warning(
                "Broker policy evaluation returned invalid JSON for session=%s eval=%s phase=%s",
                session_id,
                evaluation_id,
                phase,
            )
            return default_policy_verdict_for_phase(
                phase,
                reason=f"Broker policy evaluation returned invalid JSON for {phase}: {exc}",
            )

        if not isinstance(body, Mapping):
            return default_policy_verdict_for_phase(
                phase,
                reason=f"Broker policy evaluation returned non-object payload for {phase}.",
            )

        action = body.get("result")
        if not isinstance(action, str) or not action:
            action = body.get("action")
        if not isinstance(action, str) or not action:
            return default_policy_verdict_for_phase(
                phase,
                reason=f"Broker policy evaluation response missing verdict action for {phase}.",
            )

        reason = body.get("reason")
        verdict_data = body.get("data")
        return PolicyVerdict(
            action=action,
            reason=str(reason) if isinstance(reason, str) else None,
            data=dict(verdict_data) if isinstance(verdict_data, Mapping) else None,
        )


_RESERVED_AGY_TUI_FLAGS: tuple[str, ...] = (
    "--conversation",
    "--resume",
    "-r",
    "--continue",
    "-c",
    "--gemini-dir",
    "--gemini_dir",
    "--app-data-dir",
    "--app_data_dir",
    "--dangerously-skip-permissions",
)
_ISOLATED_TUI_ENV_KEYS: frozenset[str] = frozenset(
    {
        "OPENCODE_DB",
        "DSH_HOME",
        "CODEX_HOME",
        "AGY_APP_DATA_DIR",
        "AGY_GEMINI_DIR",
        "OMNIGENT_AGY_PATH",
        "CURSOR_CONFIG_DIR",
        "OMNIGENT_CURSOR_PATH",
    }
)


def _validate_isolated_config_dir(env_var: str, value: str, real_subdir: str) -> None:
    """Reject empty *env_var* or paths resolving at/inside ``~/{real_subdir}``."""
    if not value.strip():
        raise ValueError(f"Refusing empty or whitespace-only {env_var}")
    candidate = Path(value).expanduser().resolve(strict=False)
    real_dir = (Path.home() / real_subdir).expanduser().resolve(strict=False)
    if candidate.is_relative_to(real_dir):
        raise ValueError(
            f"Refusing to use real ~/{real_subdir} ({real_dir}) or its descendant "
            f"({candidate}) as isolated {env_var}"
        )


def _validate_isolated_tui_env(env: Mapping[str, str]) -> None:
    """Validate isolated config dir env vars before opening sessions or TUIs."""
    if "CODEX_HOME" in env:
        _validate_isolated_config_dir("CODEX_HOME", env["CODEX_HOME"], ".codex")
    for agy_var in ("AGY_APP_DATA_DIR", "AGY_GEMINI_DIR"):
        if agy_var in env:
            _validate_isolated_config_dir(agy_var, env[agy_var], ".gemini")
    if "CURSOR_CONFIG_DIR" in env:
        _validate_isolated_config_dir("CURSOR_CONFIG_DIR", env["CURSOR_CONFIG_DIR"], ".cursor")


def _extract_isolated_tui_env(env: Mapping[str, str] | None) -> dict[str, str]:
    """Preserve isolated harness/XDG environment variables for detached TUI attach."""
    if not env:
        return {}
    isolated = {
        key: value
        for key, value in env.items()
        if key.startswith("XDG_") or key in _ISOLATED_TUI_ENV_KEYS
    }
    _validate_isolated_tui_env(isolated)
    return isolated


class HarnessdV2SessionRunner:
    """Runs v2-routed harness sessions over ``omg-harnessd``."""

    def __init__(
        self,
        bridge: HarnessdSessionBridge,
        *,
        client: HarnessdClient | None = None,
    ) -> None:
        self._bridge = bridge
        self._client = client if client is not None else bridge.client
        self._session_envs: dict[str, dict[str, str]] = {}
        self._session_harnesses: dict[str, str] = {}
        self._turn_waiters: dict[tuple[str, str], asyncio.Future[SessionEventEnvelope]] = {}
        self._unregister_event = self._client.register_event_listener(self._on_session_event)
        self._unregister_disconnect = self._client.register_disconnect_listener(
            self._on_client_disconnected
        )

    @property
    def bridge(self) -> HarnessdSessionBridge:
        """Underlying :class:`HarnessdSessionBridge`."""
        return self._bridge

    @property
    def client(self) -> HarnessdClient:
        """Underlying :class:`HarnessdClient`."""
        return self._client

    def close(self) -> None:
        """Unregister client listeners and fail any pending turn waiters."""
        self._unregister_event()
        self._unregister_disconnect()
        self._fail_all_waiters(HarnessdDisconnectedError("HarnessdV2SessionRunner closed"))

    async def open_session(
        self,
        session_id: str,
        harness: str,
        cwd: str,
        *,
        env: Mapping[str, str] | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        mcp_config: Mapping[str, Any] | None = None,
        external_session_id: str | None = None,
        account_key: str | None = None,
        tools_key: str | None = None,
        native_usage_baseline: UsageSnapshot | Mapping[str, Any] | None = None,
        cost_control_mode: str | None = None,
    ) -> SessionOpenResult:
        """Open or resume a routable v2 harness session on ``omg-harnessd``."""
        canonical = normalize_v2_harness_id(harness)
        if canonical is None or canonical not in ROUTABLE_V2_HARNESSES:
            raise ValueError(
                f"Unsupported v2 harness {harness!r}; expected one of "
                f"{sorted(ROUTABLE_V2_HARNESSES)}"
            )
        # Validate and extract isolated env before contacting the daemon so a
        # real ~/.codex path is rejected before session.open is sent.
        isolated = _extract_isolated_tui_env(env)

        async def open_bridge_session() -> SessionOpenResult:
            return await self._bridge.open_session(
                session_id,
                canonical,
                cwd,
                env=env,
                model=model,
                reasoning_effort=reasoning_effort,
                account_key=account_key,
                tools_key=tools_key,
                mcp_config=mcp_config,
                native_usage_baseline=native_usage_baseline,
                cost_control_mode=cost_control_mode,
                external_session_id=external_session_id,
            )

        if not self._client.connected:
            await self._client.connect()
        try:
            result = await open_bridge_session()
        except HarnessdDisconnectedError:
            await self._client.connect()
            result = await open_bridge_session()
        # Replace isolated TUI env and harness on every open/reopen so stale
        # OPENCODE_DB/XDG_*/CODEX_HOME never leak.
        self._session_harnesses[session_id] = canonical
        if isolated:
            self._session_envs[session_id] = isolated
        else:
            self._session_envs.pop(session_id, None)
        return result

    async def run_turn(
        self,
        session_id: str,
        turn_id: str,
        prompt: str,
        *,
        input_items: Sequence[Any] | None = None,
        idempotency_key: str | None = None,
        resend: bool | None = None,
    ) -> SessionEventEnvelope:
        """Start a turn via the bridge and await its ``turn.done`` or ``turn.cancelled`` event."""
        key = (session_id, turn_id)
        if key in self._turn_waiters:
            raise ValueError(f"Turn {turn_id!r} for session {session_id!r} is already awaited")
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[SessionEventEnvelope] = loop.create_future()
        self._turn_waiters[key] = waiter
        try:
            await self._bridge.start_turn(
                session_id,
                turn_id,
                prompt,
                input_items=input_items,
                idempotency_key=idempotency_key,
                resend=resend,
            )
            return await waiter
        finally:
            if self._turn_waiters.get(key) is waiter:
                self._turn_waiters.pop(key, None)
            if not waiter.done():
                waiter.cancel()

    async def steer_turn(
        self,
        session_id: str,
        prompt: str,
        *,
        turn_id: str | None = None,
        input_items: Sequence[Any] | None = None,
    ) -> dict[str, Any]:
        """Deliver in-band steering to an active turn on ``omg-harnessd``."""
        target_turn_id = turn_id
        if target_turn_id is None:
            state = self._bridge.get_session(session_id)
            target_turn_id = state.active_turn_id if state is not None else None
        return await self._client.turn_steer(
            session_id,
            prompt,
            turn_id=target_turn_id,
            input_items=input_items,
        )

    async def cancel_turn(
        self,
        session_id: str,
        turn_id: str | None = None,
        *,
        reason: str | None = None,
    ) -> CancelTurnResult:
        """Cancel an active turn through :meth:`HarnessdSessionBridge.cancel_turn`."""
        return await self._bridge.cancel_turn(session_id, turn_id=turn_id, reason=reason)

    async def open_tui_attach(
        self,
        session_id: str,
        *,
        command: str | None = None,
        args: Sequence[str] | None = None,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        cols: int = 80,
        rows: int = 24,
        pty_id: str | None = None,
        external_session_id: str | None = None,
        legacy_server_url_required: bool = False,
    ) -> HarnessdPtyHandle:
        """Open a detached TUI attach PTY via ``omg-harnessd`` ``HarnessdPtyProxy``.

        Raises :class:`LegacyTuiFallbackRequiredError` when
        *legacy_server_url_required* is ``True`` so callers explicitly opt out
        to legacy v1 ``opencode serve``.
        """
        if legacy_server_url_required:
            raise LegacyTuiFallbackRequiredError(
                "Live --server <url> TUI co-attach requires explicit "
                "legacy v1 opencode_native fallback"
            )
        state = self._bridge.get_session(session_id)
        ext_id = external_session_id or (state.external_session_id if state is not None else None)
        effective_cwd = cwd or (state.cwd if state is not None else None) or "."
        session_harness = self._session_harnesses.get(session_id)
        if session_harness is None and state is not None and state.harness:
            session_harness = normalize_v2_harness_id(state.harness)

        if env is not None:
            _validate_isolated_tui_env(env)
        merged_env = dict(self._session_envs.get(session_id, {}))
        if env is not None:
            merged_env.update(env)

        if session_harness == "codex":
            effective_command = command or "codex"
            if args is not None:
                effective_args: list[str] = list(args)
            elif ext_id:
                effective_args = ["resume", ext_id]
            elif command is None:
                raise ValueError(
                    f"Cannot open Codex TUI attach for session {session_id!r} "
                    "without external_session_id"
                )
            else:
                effective_args = []
        elif session_harness == "agy":
            if not ext_id or not ext_id.strip():
                raise ValueError(
                    f"Cannot open Antigravity TUI attach for session {session_id!r} "
                    "without external_session_id"
                )
            effective_command = (
                command
                or merged_env.get("OMNIGENT_AGY_PATH")
                or os.environ.get("OMNIGENT_AGY_PATH")
                or "agy"
            )
            effective_args = ["--conversation", ext_id]
            if merged_env.get("AGY_GEMINI_DIR"):
                effective_args.extend(["--gemini-dir", merged_env["AGY_GEMINI_DIR"]])
            if merged_env.get("AGY_APP_DATA_DIR"):
                effective_args.extend(["--app-data-dir", merged_env["AGY_APP_DATA_DIR"]])
            if args is not None:
                for arg in args:
                    if (
                        arg in _RESERVED_AGY_TUI_FLAGS
                        or arg.startswith("-r")
                        or any(arg.startswith(f"{flag}=") for flag in _RESERVED_AGY_TUI_FLAGS)
                    ):
                        raise ValueError(
                            f"Cannot override Antigravity pinned flag {arg!r} "
                            "in open_tui_attach args"
                        )
                effective_args.extend(args)
        elif session_harness == "cursor":
            raise RuntimeError(
                "Cursor ACP sessions do not support TUI attach "
                "(cursor-agent --resume reads the terminal store, not ACP sessions)"
            )
        else:
            effective_command = command or "opencode"
            if args is not None:
                effective_args = list(args)
            elif ext_id:
                effective_args = ["--session", ext_id]
            elif command is None:
                raise ValueError(
                    f"Cannot open OpenCode TUI attach for session {session_id!r} "
                    "without external_session_id"
                )
            else:
                effective_args = []

        return await self._bridge.pty_proxy.open(
            session_id,
            effective_command,
            effective_cwd,
            cols,
            rows,
            pty_id=pty_id,
            args=effective_args,
            env=merged_env or None,
        )

    def _on_session_event(self, envelope: SessionEventEnvelope) -> None:
        if envelope.event_type not in _TERMINAL_TURN_EVENTS:
            return
        turn_id = envelope.event.get("turn_id")
        if not isinstance(turn_id, str) or not turn_id:
            return
        waiter = self._turn_waiters.get((envelope.session_id, turn_id))
        if waiter is not None and not waiter.done():
            waiter.set_result(envelope)

    def _on_client_disconnected(self, error: BaseException | None) -> None:
        reason = str(error) if error is not None else "omg-harnessd disconnected"
        self._fail_all_waiters(HarnessdDisconnectedError(reason))

    def _fail_all_waiters(self, error: BaseException) -> None:
        for waiter in list(self._turn_waiters.values()):
            if not waiter.done():
                waiter.set_exception(error)
        self._turn_waiters.clear()


class BrokerApprovalProxy:
    """Broker-backed approval proxy calling ``/hooks/native-permission-request``."""

    def __init__(self, server_client: httpx.AsyncClient) -> None:
        self._server_client = server_client

    async def request_approval(
        self,
        session_id: str,
        elicitation_id: str,
        request_digest: str,
        params: dict[str, Any],
        *,
        turn_id: str | None = None,
    ) -> ApprovalVerdict:
        del turn_id
        tool = str(params.get("tool_name") or params.get("tool") or "tool")
        body = {
            "elicitation_id": elicitation_id,
            "agent": "Harness",
            "message": f"Harness wants approval to run {tool}",
            "policy_name": "native_permission",
            "content_preview": json.dumps(
                {"request_digest": request_digest, "params": params},
                sort_keys=True,
                separators=(",", ":"),
            ),
        }
        response = await self._server_client.post(
            f"/v1/sessions/{session_id}/hooks/native-permission-request",
            json=body,
            timeout=None,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"Broker approval hook returned HTTP {response.status_code}: {response.text}"
            )
        if not response.content:
            return ApprovalVerdict(action="cancel")
        parsed = response.json()
        action = str(parsed.get("action", "decline"))
        if action not in ("accept", "decline", "cancel"):
            action = "decline"
        raw_content = parsed.get("content")
        return ApprovalVerdict(
            action=action,  # type: ignore[arg-type]
            content=dict(raw_content) if isinstance(raw_content, Mapping) else None,
        )

    async def cancel_approval(
        self,
        session_id: str,
        elicitation_id: str,
        *,
        reason: str = "daemon_lost",
    ) -> None:
        _logger.debug(
            "Cancelling v2 approval session=%s elicitation=%s reason=%s",
            session_id,
            elicitation_id,
            reason,
            extra={"session_id": session_id},
        )


@dataclass
class HarnessdV2Lifecycle:
    """Owns the runner's live ``omg-harnessd`` client, bridge, and v2 session runner."""

    client: HarnessdClient
    bridge: HarnessdSessionBridge
    runner: HarnessdV2SessionRunner

    async def aclose(self) -> None:
        """Close the runner, bridge, and IPC client in reverse startup order."""
        with contextlib.suppress(Exception):
            self.runner.close()
        with contextlib.suppress(Exception):
            await self.bridge.close()
        with contextlib.suppress(Exception):
            await self.client.close()


async def create_and_start_harnessd_v2_runner(
    *,
    server_client: httpx.AsyncClient,
    event_dispatcher: RunnerEventDispatcher,
    env: Mapping[str, str] | None = None,
    socket_path: Path | str | None = None,
    token_path: Path | str | None = None,
    policy_eval_timeout_s: float | None = _DEFAULT_POLICY_EVAL_TIMEOUT_S,
) -> HarnessdV2Lifecycle | None:
    """Start and return the runner's v2 lifecycle, or ``None`` when v2 is OFF.

    Reads ``OMNIGENT_HARNESS_V2`` live on every call; performs zero path
    resolution and zero daemon I/O when disabled.
    """
    if not has_routable_v2_harnesses(env=env):
        return None

    resolved_socket = (
        Path(socket_path) if socket_path is not None else resolve_socket_path(env=env)
    )
    resolved_token = Path(token_path) if token_path is not None else resolve_token_path(env=env)
    client = HarnessdClient(socket_path=resolved_socket, token_path=resolved_token)
    await client.connect()
    bridge: HarnessdSessionBridge | None = None
    try:
        bridge = HarnessdSessionBridge(
            client,
            event_dispatcher,
            approval_proxy=BrokerApprovalProxy(server_client),
            policy_evaluator=BrokerPolicyEvaluator(server_client, timeout_s=policy_eval_timeout_s),
            policy_eval_timeout_s=policy_eval_timeout_s,
        )
        runner = HarnessdV2SessionRunner(bridge, client=client)
        return HarnessdV2Lifecycle(client=client, bridge=bridge, runner=runner)
    except Exception:
        if bridge is not None:
            with contextlib.suppress(Exception):
                await bridge.close()
        with contextlib.suppress(Exception):
            await client.close()
        raise


__all__ = [
    "M2_V2_HARNESSES",
    "ROUTABLE_V2_HARNESSES",
    "BrokerApprovalProxy",
    "BrokerPolicyEvaluator",
    "HarnessdV2Lifecycle",
    "HarnessdV2SessionRunner",
    "LegacyTuiFallbackRequiredError",
    "create_and_start_harnessd_v2_runner",
    "has_routable_v2_harnesses",
    "should_route_harness_v2",
]
