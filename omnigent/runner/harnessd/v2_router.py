"""V2 routing gate, broker policy evaluator, and session runner for ``omg-harnessd``.

Routes M2-supported harnesses (``opencode`` and DeepSeek ``dsh``) through
``omg-harnessd`` ONLY when ``OMNIGENT_HARNESS_V2`` explicitly enables them
(with ``deepseek`` additionally gated on ``OMNIGENT_DSH_ACP_ENABLED`` until ACP
compatibility fixtures pass). When ``OMNIGENT_HARNESS_V2`` is unset/OFF,
:func:`should_route_harness_v2` always returns ``False`` and v1 adapters stay
untouched.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from typing import Any

import httpx

from omnigent.runner.harness_v2_config import (
    is_dsh_acp_flag_enabled,
    is_harness_v2_enabled,
    normalize_v2_harness_id,
)
from omnigent.runner.harnessd.bridge import (
    CancelTurnResult,
    HarnessdSessionBridge,
    PolicyVerdict,
    default_policy_verdict_for_phase,
)
from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.errors import HarnessdDisconnectedError, HarnessdError
from omnigent.runner.harnessd.protocol import (
    SessionEventEnvelope,
    SessionOpenResult,
    UsageSnapshot,
)
from omnigent.runner.harnessd.pty_proxy import HarnessdPtyHandle

_logger = logging.getLogger(__name__)

# Harnesses eligible for v2 delegation in M2. Claude, Codex, Antigravity, and
# Cursor stay on v1 adapters until M3-M5 regardless of OMNIGENT_HARNESS_V2=all.
M2_V2_HARNESSES: frozenset[str] = frozenset({"opencode", "deepseek"})

_DEFAULT_POLICY_EVAL_TIMEOUT_S = 30.0
_TERMINAL_TURN_EVENTS: frozenset[str] = frozenset({"turn.done", "turn.cancelled"})


class LegacyTuiFallbackRequiredError(HarnessdError):
    """Raised when live ``--server <url>`` co-attach requires the legacy v1 adapter."""


def should_route_harness_v2(
    harness_id: str,
    *,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Return whether *harness_id* should route through ``omg-harnessd`` in M2.

    Normalizes aliases via :func:`normalize_v2_harness_id`. Always returns
    ``False`` for harnesses outside :data:`M2_V2_HARNESSES` and whenever
    ``OMNIGENT_HARNESS_V2`` does not enable the harness. For ``"deepseek"``
    (including ``"dsh"``), ``OMNIGENT_DSH_ACP_ENABLED`` must also be enabled.
    """
    canonical = normalize_v2_harness_id(harness_id)
    if canonical not in M2_V2_HARNESSES:
        return False
    if not is_harness_v2_enabled(canonical, env=env):
        return False
    if canonical == "deepseek":
        return is_dsh_acp_flag_enabled(env=env)
    return True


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


def _extract_isolated_tui_env(env: Mapping[str, str] | None) -> dict[str, str]:
    """Preserve isolated OpenCode/XDG environment variables for detached TUI attach."""
    if not env:
        return {}
    return {
        key: value
        for key, value in env.items()
        if key == "OPENCODE_DB" or key.startswith("XDG_") or key == "DSH_HOME"
    }


class HarnessdV2SessionRunner:
    """Runs M2 v2-routed ``opencode`` and ``deepseek`` sessions over ``omg-harnessd``."""

    def __init__(
        self,
        bridge: HarnessdSessionBridge,
        *,
        client: HarnessdClient | None = None,
    ) -> None:
        self._bridge = bridge
        self._client = client if client is not None else bridge.client
        self._session_envs: dict[str, dict[str, str]] = {}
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
        """Open or resume an ``opencode`` or ``deepseek`` session on ``omg-harnessd``."""
        canonical = normalize_v2_harness_id(harness)
        if canonical not in M2_V2_HARNESSES:
            raise ValueError(
                f"Unsupported M2 v2 harness {harness!r}; expected one of {sorted(M2_V2_HARNESSES)}"
            )
        result = await self._bridge.open_session(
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
        # Replace isolated TUI env on every open/reopen so stale OPENCODE_DB/XDG_* never leak.
        isolated = _extract_isolated_tui_env(env)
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
        effective_command = command or "opencode"
        if args is not None:
            effective_args: list[str] = list(args)
        elif ext_id:
            effective_args = ["--session", ext_id]
        elif command is None:
            raise ValueError(
                f"Cannot open OpenCode TUI attach for session {session_id!r} "
                "without external_session_id"
            )
        else:
            effective_args = []

        merged_env = dict(self._session_envs.get(session_id, {}))
        if env is not None:
            merged_env.update(env)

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


__all__ = [
    "M2_V2_HARNESSES",
    "BrokerPolicyEvaluator",
    "HarnessdV2SessionRunner",
    "LegacyTuiFallbackRequiredError",
    "should_route_harness_v2",
]
