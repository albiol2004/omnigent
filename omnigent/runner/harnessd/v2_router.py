"""V2 routing gate, broker policy evaluator, and session runner for ``omg-harnessd``.

Routes migrated harnesses (``opencode``, DeepSeek ``dsh``, ``codex``, ``claude``,
``agy``, and ``cursor``) through ``omg-harnessd`` according to
``OMNIGENT_HARNESS_V2`` (defaulting to :data:`DEFAULT_V2_HARNESSES` =
``("claude", "codex", "opencode")`` when unset; ``deepseek`` additionally
requires ``OMNIGENT_DSH_ACP_ENABLED``). Explicit rollback values (``""``,
``"0"``, ``"off"``, ``"false"``, ``"no"``, ``"none"``) or per-harness
``"-<harness>"`` opt-outs route cleanly to the untouched v1 adapters.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import time
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import httpx

from omnigent.native.native_policy_hook import (
    _EVALUATE_POLICY_HELD_POLL_FLOOR_S,
    _EVALUATE_POLICY_MAX_RETRY_AFTER_S,
    _EVALUATE_POLICY_RETRY_BUDGET_S,
    _EVALUATE_POLICY_RETRY_INITIAL_BACKOFF_S,
    _EVALUATE_POLICY_RETRY_MAX_BACKOFF_S,
    _UNREACHABLE_OR_TORN_ERRORS,
)
from omnigent.runner.harness_v2_config import (
    is_claude_account_switch_v2_enabled,
    is_dsh_acp_flag_enabled,
    is_harness_v2_enabled,
    normalize_v2_harness_id,
)
from omnigent.runner.harnessd.bridge import (
    ApprovalVerdict,
    CancelTurnResult,
    ChildSessionsListing,
    HarnessdSessionBridge,
    PolicyVerdict,
    default_policy_verdict_for_phase,
)
from omnigent.runner.harnessd.client import DEFAULT_HELLO_TIMEOUT_S, HarnessdClient
from omnigent.runner.harnessd.errors import (
    DAEMON_RESTARTED_MESSAGE,
    DAEMON_UNAVAILABLE_MESSAGE,
    ClaudeAccountSwitchDisabledError,
    ClaudeAccountSwitchForbiddenError,
    HarnessdDisconnectedError,
    HarnessdError,
    HarnessdProtocolError,
    HarnessdSessionNotFoundError,
    HarnessdSocketSecurityError,
    HarnessdTurnStateError,
    is_session_not_open_refusal,
)
from omnigent.runner.harnessd.paths import resolve_socket_path, resolve_token_path
from omnigent.runner.harnessd.protocol import (
    PROTOCOL_VERSION,
    PluginSpec,
    SessionEventEnvelope,
    SessionLaunchConfig,
    SessionOpenResult,
    SessionSwitchAccountResult,
    SettingSource,
    SkillSpec,
    TurnRequestConfig,
    UsageSnapshot,
)
from omnigent.runner.harnessd.pty_proxy import HarnessdPtyHandle
from omnigent.runner.policy_proxy import _ASK_GATE_DELIVERY_READ_TIMEOUT_S
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import (
    HARNESS_V2_CAPABILITY_PREFIX,
    STRUCTURED_HARNESS_V1_CAPABILITY,
)
from omnigent.util.http_retry import bounded_retry_after_seconds

_logger = logging.getLogger(__name__)

# Harnesses eligible for v2 delegation via OMNIGENT_HARNESS_V2.
ROUTABLE_V2_HARNESSES: frozenset[str] = frozenset(
    {"opencode", "deepseek", "codex", "claude", "agy", "cursor"}
)
# Backwards-compatible alias kept for existing imports.
M2_V2_HARNESSES: frozenset[str] = ROUTABLE_V2_HARNESSES

_DEFAULT_POLICY_EVAL_TIMEOUT_S = _ASK_GATE_DELIVERY_READ_TIMEOUT_S
_DEFAULT_RECONNECT_INITIAL_DELAY_S = 0.1
_DEFAULT_RECONNECT_MAX_DELAY_S = 5.0
_DEFAULT_RECONNECT_BACKOFF_FACTOR = 2.0
_DEFAULT_RECONNECT_WAIT_TIMEOUT_S = 10.0
_DEFAULT_MAX_PREWARMED_SESSIONS = 4
_DEFAULT_PREWARM_IDLE_TTL_S = 300.0
_PREWARM_EXCLUDED_LABELS: frozenset[str] = frozenset(
    {
        "omnigent.scheduled_task_origin",
        "omnigent.scheduled_task_run",
        "omnigent.scheduled_task_initial_run",
        "omnigent.scheduled_task_launch",
    }
)
_PREWARM_EXCLUDED_LABEL_PREFIX = "omnigent.pending_scheduled_run."
_CANCEL_APPROVAL_TIMEOUT_S = 5.0
_TERMINAL_TURN_EVENTS: frozenset[str] = frozenset({"turn.done", "turn.cancelled"})
_POLICY_TOOL_ENVELOPE_KEYS: frozenset[str] = frozenset(
    {
        "name",
        "tool_name",
        "tool",
        "target",
        "title",
        "kind",
        "method",
        "hook_event_name",
        "event",
        "arguments",
        "tool_input",
        "raw_input",
        "input",
        "result",
        "tool_response",
        "tool_output",
        "output",
        "raw_output",
        "content",
        "context",
        "request_data",
        "turn_id",
        "turnId",
        "item_id",
        "itemId",
        "thread_id",
        "threadId",
        "tool_use_id",
        "tool_call_id",
        "vendor_session_id",
        "options",
        "status",
        "exit_code",
        "is_error",
        "omnigent_tool_failed",
        "mcp_server",
    }
)


def _first_non_empty_str(*values: object) -> str | None:
    for value in values:
        if isinstance(value, str) and value:
            return value
    return None


def _extract_policy_tool_name(raw_data: Mapping[str, Any]) -> str | None:
    existing_request = raw_data.get("request_data")
    existing_name = existing_request.get("name") if isinstance(existing_request, Mapping) else None
    return _first_non_empty_str(
        raw_data.get("name"),
        raw_data.get("tool_name"),
        raw_data.get("tool"),
        existing_name,
        raw_data.get("target"),
        raw_data.get("title"),
    )


def _extract_policy_tool_arguments(raw_data: Mapping[str, Any]) -> dict[str, Any]:
    existing_request = raw_data.get("request_data")
    existing_args = (
        existing_request.get("arguments") if isinstance(existing_request, Mapping) else None
    )
    for candidate in (
        raw_data.get("arguments"),
        raw_data.get("tool_input"),
        raw_data.get("raw_input"),
        raw_data.get("input"),
        existing_args,
    ):
        if isinstance(candidate, Mapping):
            return dict(candidate)
    return {
        key: value
        for key, value in raw_data.items()
        if key not in _POLICY_TOOL_ENVELOPE_KEYS and value is not None
    }


def _extract_policy_tool_result(raw_data: Mapping[str, Any]) -> Any:
    if raw_data.get("hook_event_name") == "PostToolUseFailure" and "result" not in raw_data:
        return {"error": raw_data.get("error", "")}
    for key in ("result", "tool_response", "tool_output", "output", "raw_output", "content"):
        if key in raw_data and raw_data[key] is not None:
            return raw_data[key]
    return ""


def _is_policy_tool_error(raw_data: Mapping[str, Any]) -> bool:
    if raw_data.get("hook_event_name") == "PostToolUseFailure":
        return True
    if raw_data.get("is_error") is True or raw_data.get("omnigent_tool_failed") is True:
        return True
    exit_code = raw_data.get("exit_code")
    if isinstance(exit_code, int) and not isinstance(exit_code, bool) and exit_code != 0:
        return True
    return raw_data.get("status") == "failed"


def build_broker_policy_event(
    phase: str,
    data: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Build the canonical ``event`` object for ``POST /v1/sessions/{id}/policies/evaluate``.

    Normalizes harness-specific ``policy.evaluate`` payloads (Claude SDK, Codex
    hooks and server-request approvals, OpenCode, Cursor, Antigravity, DeepSeek)
    onto the ``omg-broker`` / ``routes_hooks.py`` contract:

    - ``PHASE_TOOL_CALL``: ``data.name`` + ``data.arguments`` (plus ``target``).
    - ``PHASE_TOOL_RESULT``: ``data.result`` (+ optional ``is_error``) and
      ``request_data.name`` + ``request_data.arguments`` (plus ``target``).
    - ``PHASE_REQUEST``: ``data.text``.
    - ``PHASE_LLM_REQUEST`` / ``PHASE_LLM_RESPONSE``: object ``data``.
    """
    raw_data: Mapping[str, Any] = data if isinstance(data, Mapping) else {}
    raw_context = raw_data.get("context")
    context = dict(raw_context) if isinstance(raw_context, Mapping) else {}

    if phase == "PHASE_TOOL_CALL":
        tool_name = _extract_policy_tool_name(raw_data)
        arguments = _extract_policy_tool_arguments(raw_data)
        event_data: dict[str, Any] = {"arguments": arguments}
        if tool_name is not None:
            event_data["name"] = tool_name
        event: dict[str, Any] = {
            "type": phase,
            "data": event_data,
            "context": context,
        }
        if tool_name is not None:
            event["target"] = tool_name
        return event

    if phase == "PHASE_TOOL_RESULT":
        tool_name = _extract_policy_tool_name(raw_data)
        arguments = _extract_policy_tool_arguments(raw_data)
        result_data: dict[str, Any] = {"result": _extract_policy_tool_result(raw_data)}
        if _is_policy_tool_error(raw_data):
            result_data["is_error"] = True
        event = {
            "type": phase,
            "data": result_data,
            "context": context,
        }
        if tool_name is not None:
            event["target"] = tool_name
            event["request_data"] = {"name": tool_name, "arguments": arguments}
        return event

    if phase == "PHASE_REQUEST":
        raw_text = raw_data.get("text")
        raw_prompt = raw_data.get("prompt")
        if isinstance(raw_text, str):
            text = raw_text
        elif isinstance(raw_prompt, str):
            text = raw_prompt
        elif raw_prompt is not None:
            text = json.dumps(raw_prompt)
        else:
            text = ""
        event = {
            "type": phase,
            "data": {"text": text},
            "context": context,
        }
        target = _first_non_empty_str(raw_data.get("target"))
        if target is not None:
            event["target"] = target
        return event

    event = {
        "type": phase,
        "data": dict(raw_data),
        "context": context,
    }
    target = _first_non_empty_str(raw_data.get("target"))
    if target is not None:
        event["target"] = target
    return event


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


_ALLOWED_POLICY_ACTIONS: frozenset[str] = frozenset(
    {
        "POLICY_ACTION_ALLOW",
        "POLICY_ACTION_DENY",
        "POLICY_ACTION_ASK",
        "POLICY_ACTION_UNSPECIFIED",
    }
)
_APPROVAL_REQUEST_TIMEOUT_S = 86405.0
_APPROVAL_CONNECT_TIMEOUT_S = 30.0
_APPROVAL_RETRY_INITIAL_BACKOFF_S = 1.0
_APPROVAL_RETRY_MAX_BACKOFF_S = 30.0
_APPROVAL_HELD_POLL_FLOOR_S = 10.0


def _parse_retry_after_seconds(header_value: str | None) -> float | None:
    if not header_value:
        return None
    try:
        delay = float(header_value.strip())
    except ValueError:
        return None
    if delay < 0 or delay != delay:
        return None
    return delay


class BrokerPolicyEvaluator:
    """Evaluates ``omg-harnessd`` policy requests via broker ``/policies/evaluate``.

    Matches the ``omnigent/runner/policy_proxy.py`` request/response contract and
    fails closed via :func:`default_policy_verdict_for_phase` on HTTP errors,
    network failures, malformed JSON, missing verdicts, or timeouts.

    For phases that fail closed, an unreachable broker (torn connection, 429, 499, 5xx)
    is retried for ``retry_budget_s`` first, as the V1 hooks do, so a broker restart does
    not refuse the agent's commands. Every attempt carries the same elicitation id, so a
    waiting approval card is re-attached instead of shown twice.
    """

    def __init__(
        self,
        server_client: httpx.AsyncClient,
        *,
        timeout_s: float | None = _DEFAULT_POLICY_EVAL_TIMEOUT_S,
        retry_budget_s: float = _EVALUATE_POLICY_RETRY_BUDGET_S,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._server_client = server_client
        self._timeout_s = timeout_s
        self._retry_budget_s = retry_budget_s
        self._clock = clock
        self._sleep = sleep

    async def _post_with_retry(
        self,
        session_id: str,
        body: dict[str, Any],
        timeout: float | httpx.Timeout | None,
        *,
        retry: bool,
    ) -> httpx.Response:
        """POST the evaluation; return the last response or raise the last error."""
        backoff_s = _EVALUATE_POLICY_RETRY_INITIAL_BACKOFF_S
        deadline = self._clock() + self._retry_budget_s
        while True:
            started = self._clock()
            response: httpx.Response | None = None
            error: Exception | None = None
            delay_s = backoff_s
            try:
                response = await self._server_client.post(
                    f"/v1/sessions/{session_id}/policies/evaluate", json=body, timeout=timeout
                )
            except _UNREACHABLE_OR_TORN_ERRORS as exc:
                error = exc
            else:
                status = response.status_code
                if status not in (429, 499) and status < 500:
                    return response
                if status == 429:
                    delay_s = bounded_retry_after_seconds(
                        response,
                        fallback=backoff_s,
                        max_delay=_EVALUATE_POLICY_MAX_RETRY_AFTER_S,
                    )
            now = self._clock()
            severed = isinstance(error, (httpx.ReadError, httpx.RemoteProtocolError)) or (
                response is not None and response.status_code != 429
            )
            if severed and now - started >= _EVALUATE_POLICY_HELD_POLL_FLOOR_S:
                # The broker was holding an approval: the outage starts now, not before it.
                deadline = now + self._retry_budget_s
                delay_s = backoff_s = _EVALUATE_POLICY_RETRY_INITIAL_BACKOFF_S
            if not retry or now + delay_s >= deadline:
                if error is not None:
                    raise error
                assert response is not None
                return response
            _logger.warning(
                "Broker policy evaluation unavailable for session=%s (%s); retrying in %.1fs",
                session_id,
                error if error is not None else f"HTTP {response.status_code}",  # type: ignore[union-attr]
                delay_s,
            )
            await self._sleep(delay_s)
            backoff_s = min(backoff_s * 2, _EVALUATE_POLICY_RETRY_MAX_BACKOFF_S)

    async def __call__(
        self,
        session_id: str,
        evaluation_id: str,
        phase: str,
        data: dict[str, Any],
    ) -> PolicyVerdict:
        event_payload = build_broker_policy_event(phase, data)
        req_timeout: float | httpx.Timeout | None = (
            httpx.Timeout(self._timeout_s, connect=min(5.0, self._timeout_s))
            if isinstance(self._timeout_s, (int, float))
            else self._timeout_s
        )
        elicitation_key = json.dumps(
            [session_id, evaluation_id, event_payload], sort_keys=True, default=str
        )
        elicitation_id = (
            "elicit_evaluate_" + hashlib.sha256(elicitation_key.encode()).hexdigest()[:32]
        )
        fails_closed = default_policy_verdict_for_phase(phase).action != "POLICY_ACTION_ALLOW"
        try:
            response = await self._post_with_retry(
                session_id,
                {"event": event_payload, "_omnigent_elicitation_id": elicitation_id},
                req_timeout,
                retry=fails_closed,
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

        raw_result = body.get("result")
        raw_action = body.get("action")
        has_result = "result" in body and raw_result is not None
        has_action = "action" in body and raw_action is not None

        if has_result and (not isinstance(raw_result, str) or not raw_result):
            return default_policy_verdict_for_phase(
                phase,
                reason=(
                    f"Broker policy evaluation returned invalid verdict result for {phase}."
                ),
            )
        if has_action and (not isinstance(raw_action, str) or not raw_action):
            return default_policy_verdict_for_phase(
                phase,
                reason=(
                    f"Broker policy evaluation returned invalid verdict action for {phase}."
                ),
            )
        if has_result and has_action and raw_result != raw_action:
            return default_policy_verdict_for_phase(
                phase,
                reason=(
                    f"Broker policy evaluation returned conflicting result/action for {phase}."
                ),
            )

        action = raw_result if has_result else raw_action
        if not isinstance(action, str) or action not in _ALLOWED_POLICY_ACTIONS:
            return default_policy_verdict_for_phase(
                phase,
                reason=(
                    f"Broker policy evaluation response missing valid verdict action for {phase}."
                ),
            )

        reason = body.get("reason")
        raw_data = body.get("data")
        verdict_data: dict[str, Any] | None = (
            dict(raw_data) if isinstance(raw_data, Mapping) else None
        )
        if (
            action == "POLICY_ACTION_ALLOW"
            and response.headers.get("x-omnigent-policy-ask-approved", "").strip().lower()
            == "true"
        ):
            verdict_data = dict(verdict_data) if verdict_data is not None else {}
            verdict_data["ask_approved"] = True
        return PolicyVerdict(
            action=action,
            reason=str(reason) if isinstance(reason, str) else None,
            data=verdict_data,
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
        "CLAUDE_CONFIG_DIR",
        "OMNIGENT_CLAUDE_ACCOUNT_HOME",
        "OMNIGENT_CLAUDE_USER_CONFIG_DIR",
        "OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET",
        "OMNIGENT_CODEX_USER_HOME",
        "AGY_APP_DATA_DIR",
        "AGY_GEMINI_DIR",
        "OMNIGENT_AGY_PATH",
        "CURSOR_CONFIG_DIR",
        "OMNIGENT_CURSOR_PATH",
    }
)


def _validate_user_login_dir(env_var: str, value: str) -> str:
    """Validate and normalize an opt-in user-login directory path.

    Preserves symlink spelling (uses ``os.path.abspath`` rather than
    ``Path.resolve()``) and allows the user's real ``~/.claude`` or ``~/.codex``.
    """
    if not value.strip():
        raise ValueError(f"Refusing empty or whitespace-only {env_var}")
    if "\x00" in value:
        raise ValueError(f"Refusing null byte in {env_var}")
    expanded = Path(value.strip()).expanduser()
    if not expanded.is_absolute():
        raise ValueError(
            f"Refusing relative path {value!r} as {env_var}; an absolute path is required"
        )
    return os.path.abspath(expanded)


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


def _validate_isolated_claude_config_dir(
    claude_config_dir: str,
    *,
    env_var_name: str = "CLAUDE_CONFIG_DIR",
) -> str:
    """Validate and canonicalize an isolated ``CLAUDE_CONFIG_DIR`` path.

    Rejects empty/whitespace values, relative paths (after tilde expansion),
    and paths resolving at or inside ``~/.claude``.
    """
    if not claude_config_dir.strip():
        raise ValueError(f"Refusing empty or whitespace-only {env_var_name}")
    expanded = Path(claude_config_dir).expanduser()
    if not expanded.is_absolute():
        raise ValueError(
            f"Refusing relative path {claude_config_dir!r} as isolated {env_var_name}; "
            "an absolute path is required"
        )
    candidate = expanded.resolve(strict=False)
    real_claude = (Path.home() / ".claude").expanduser().resolve(strict=False)
    if candidate.is_relative_to(real_claude):
        raise ValueError(
            f"Refusing to use real ~/.claude ({real_claude}) or its descendant "
            f"({candidate}) as isolated {env_var_name}"
        )
    return str(candidate)


def _validate_isolated_env(env: Mapping[str, str]) -> dict[str, str]:
    """Validate isolated harness config dirs in *env* and return a canonicalized copy.

    When ``OMNIGENT_CLAUDE_ACCOUNT_HOME`` is present and ``CLAUDE_CONFIG_DIR``
    is missing, populates ``CLAUDE_CONFIG_DIR`` from the canonical account home.
    """
    normalized = dict(env)
    if "CODEX_HOME" in normalized:
        _validate_isolated_config_dir("CODEX_HOME", normalized["CODEX_HOME"], ".codex")
    for agy_var in ("AGY_APP_DATA_DIR", "AGY_GEMINI_DIR"):
        if agy_var in normalized:
            _validate_isolated_config_dir(agy_var, normalized[agy_var], ".gemini")
    if "CURSOR_CONFIG_DIR" in normalized:
        _validate_isolated_config_dir(
            "CURSOR_CONFIG_DIR", normalized["CURSOR_CONFIG_DIR"], ".cursor"
        )
    if "OMNIGENT_CLAUDE_USER_CONFIG_DIR" in normalized:
        normalized["OMNIGENT_CLAUDE_USER_CONFIG_DIR"] = _validate_user_login_dir(
            "OMNIGENT_CLAUDE_USER_CONFIG_DIR",
            normalized["OMNIGENT_CLAUDE_USER_CONFIG_DIR"],
        )
    if "OMNIGENT_CODEX_USER_HOME" in normalized:
        normalized["OMNIGENT_CODEX_USER_HOME"] = _validate_user_login_dir(
            "OMNIGENT_CODEX_USER_HOME",
            normalized["OMNIGENT_CODEX_USER_HOME"],
        )
    canonical_account_home: str | None = None
    if "CLAUDE_CONFIG_DIR" in normalized:
        normalized["CLAUDE_CONFIG_DIR"] = _validate_isolated_claude_config_dir(
            normalized["CLAUDE_CONFIG_DIR"],
            env_var_name="CLAUDE_CONFIG_DIR",
        )
    if "OMNIGENT_CLAUDE_ACCOUNT_HOME" in normalized:
        canonical_account_home = _validate_isolated_claude_config_dir(
            normalized["OMNIGENT_CLAUDE_ACCOUNT_HOME"],
            env_var_name="OMNIGENT_CLAUDE_ACCOUNT_HOME",
        )
        normalized["OMNIGENT_CLAUDE_ACCOUNT_HOME"] = canonical_account_home
    if "CLAUDE_CONFIG_DIR" not in normalized and canonical_account_home is not None:
        normalized["CLAUDE_CONFIG_DIR"] = canonical_account_home
    return normalized


def _extract_isolated_tui_env(env: Mapping[str, str] | None) -> dict[str, str]:
    """Preserve isolated harness/XDG environment variables for detached TUI attach."""
    if not env:
        return {}
    isolated = {
        key: value
        for key, value in env.items()
        if key.startswith("XDG_") or key in _ISOLATED_TUI_ENV_KEYS
    }
    return _validate_isolated_env(isolated)


def should_prewarm_v2_session(
    *,
    harness_name: str | None,
    status: str,
    has_history: bool,
    execution_seen: bool,
    forward_in_flight: bool,
    recovery_turn: str | None,
    has_spec: bool,
    sub_agent_name: str | None = None,
    parent_session_id: str | None = None,
    execution_source: str | None = None,
    labels: Mapping[str, str] | None = None,
    session_adapter_pin: str | None = None,
    external_session_id: str | None = None,
) -> bool:
    """Whether session init should prewarm a new empty user chat on ``omg-harnessd``.

    Skips old chats being viewed, active/recovering chats, sub-agents,
    scheduled/automation runs whose first message is already on the way,
    forks carrying history, and sessions pinned to v1 or resuming a vendor ID.
    """
    if not has_spec or not isinstance(harness_name, str) or not harness_name:
        return False
    if harness_name.strip().lower() == "cursor":
        return False
    if status != "idle" or has_history or execution_seen or forward_in_flight:
        return False
    if recovery_turn not in (None, "none"):
        return False
    if sub_agent_name or parent_session_id:
        return False
    if execution_source == "automation":
        return False
    if external_session_id:
        return False
    if session_adapter_pin == "v1":
        return False
    if labels:
        if labels.get("omnigent.runner.adapter") == "v1":
            return False
        if labels.get("omnigent.fork.carry_history") == "1":
            return False
        if any(
            key in _PREWARM_EXCLUDED_LABELS or key.startswith(_PREWARM_EXCLUDED_LABEL_PREFIX)
            for key in labels
        ):
            return False
    return should_route_harness_v2(harness_name)


def _canonical_launch_params(config: SessionLaunchConfig) -> dict[str, Any]:
    params = config.to_wire_params()
    params.pop("prewarm", None)
    params.pop("native_usage_baseline", None)
    params.pop("session_id", None)
    return params


def _launch_config_fingerprint(config: SessionLaunchConfig) -> str:
    """Digest launch-critical settings so prewarmed sessions invalidate on any change."""
    encoded = json.dumps(
        _canonical_launch_params(config), sort_keys=True, separators=(",", ":"), default=str
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class HarnessdV2SessionRunner:
    """Runs v2-routed harness sessions over ``omg-harnessd``."""

    def __init__(
        self,
        bridge: HarnessdSessionBridge,
        *,
        client: HarnessdClient | None = None,
        reconnect_initial_delay_s: float = _DEFAULT_RECONNECT_INITIAL_DELAY_S,
        reconnect_max_delay_s: float = _DEFAULT_RECONNECT_MAX_DELAY_S,
        reconnect_backoff_factor: float = _DEFAULT_RECONNECT_BACKOFF_FACTOR,
        reconnect_wait_timeout_s: float = _DEFAULT_RECONNECT_WAIT_TIMEOUT_S,
        max_prewarmed_sessions: int = _DEFAULT_MAX_PREWARMED_SESSIONS,
        prewarm_idle_ttl_s: float = _DEFAULT_PREWARM_IDLE_TTL_S,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._bridge = bridge
        self._client = client if client is not None else bridge.client
        self._session_envs: dict[str, dict[str, str]] = {}
        self._session_harnesses: dict[str, str] = {}
        self._session_launch_configs: dict[str, SessionLaunchConfig] = {}
        self._session_open_generations: dict[str, int] = {}
        self._session_reopen_epochs: dict[str, int] = {}
        self._pending_permission_modes: dict[str, str] = {}
        self._prewarmed_sessions: dict[str, tuple[str, float, dict[str, Any]]] = {}
        self._prewarm_tasks: dict[str, asyncio.Task[SessionOpenResult | None]] = {}
        self._prewarm_open_sent: set[str] = set()
        self._session_open_locks: dict[str, asyncio.Lock] = {}
        self._max_prewarmed_sessions = max(0, max_prewarmed_sessions)
        self._prewarm_idle_ttl_s = max(0.0, prewarm_idle_ttl_s)
        self._turn_waiters: dict[tuple[str, str], asyncio.Future[SessionEventEnvelope]] = {}
        self._reconnect_initial_delay_s = reconnect_initial_delay_s
        self._reconnect_max_delay_s = reconnect_max_delay_s
        self._reconnect_backoff_factor = reconnect_backoff_factor
        self._reconnect_wait_timeout_s = reconnect_wait_timeout_s
        self._clock = clock
        self._sleep = sleep
        self._reconnect_task: asyncio.Task[None] | None = None
        self._closed = False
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
        """Unregister client listeners, stop reconnect, and fail any pending turn waiters."""
        self._closed = True
        reconnect_task = self._reconnect_task
        self._reconnect_task = None
        if reconnect_task is not None and not reconnect_task.done():
            reconnect_task.cancel()
        self._unregister_event()
        self._unregister_disconnect()
        self._fail_all_waiters(HarnessdDisconnectedError("HarnessdV2SessionRunner closed"))

    def needs_session_open(
        self,
        session_id: str,
        launch_config: SessionLaunchConfig | None = None,
    ) -> bool:
        """Return whether *session_id* must be opened or reopened on the current connection."""
        if self._bridge.get_session(session_id) is None:
            return True
        if not self._client.connected:
            return True
        if self._session_open_generations.get(session_id) != self._client.connection_generation:
            return True
        prewarmed = self._prewarmed_sessions.get(session_id)
        if prewarmed is not None:
            saved_fp, prewarmed_at, saved_params = prewarmed
            if (self._clock() - prewarmed_at) >= self._prewarm_idle_ttl_s:
                _logger.info(
                    "Prewarmed v2 session %s expired; reopening",
                    session_id,
                    extra={"session_id": session_id},
                )
                return True
            if launch_config is not None:
                new_fp = _launch_config_fingerprint(launch_config)
                if new_fp != saved_fp:
                    new_params = _canonical_launch_params(launch_config)
                    changed_keys = sorted(
                        key
                        for key in set(saved_params) | set(new_params)
                        if saved_params.get(key) != new_params.get(key)
                    )
                    _logger.info(
                        "Prewarmed v2 session %s invalidated by changed keys=%s",
                        session_id,
                        changed_keys,
                        extra={"session_id": session_id},
                    )
                    return True
        return False

    def has_real_session(self, session_id: str) -> bool:
        """Return whether *session_id* has an opened non-prewarmed session."""
        if session_id in self._prewarmed_sessions:
            return False
        return (
            session_id in self._session_launch_configs
            or self._bridge.get_session(session_id) is not None
        )

    def _drop_prewarmed_state(self, session_id: str) -> None:
        self.mark_session_closed(session_id)
        self._session_launch_configs.pop(session_id, None)
        self._session_harnesses.pop(session_id, None)
        self._session_envs.pop(session_id, None)
        self._bridge.discard_session(session_id)

    def mark_session_closed(self, session_id: str) -> None:
        """Record that *session_id* is no longer open in the daemon."""
        self._session_open_generations.pop(session_id, None)
        self._prewarmed_sessions.pop(session_id, None)

    def register_prewarm_task(
        self,
        session_id: str,
        task: asyncio.Task[SessionOpenResult | None],
    ) -> None:
        """Track an in-flight prewarm task so turn startup waits instead of duplicating."""
        self._prewarm_tasks[session_id] = task

        def _cleanup(done: asyncio.Task[SessionOpenResult | None]) -> None:
            if self._prewarm_tasks.get(session_id) is done:
                self._prewarm_tasks.pop(session_id, None)

        task.add_done_callback(_cleanup)

    def cancel_prewarm(self, session_id: str) -> None:
        """Stop waiting on prewarm so the first message never blocks behind it.

        If prewarm has not sent ``session.open`` yet, cancel the task. If
        ``session.open`` is already on the wire, leave it so ``omg-harnessd``
        joins the real open with it in the session queue.
        """
        task = self._prewarm_tasks.pop(session_id, None)
        if task is None or task.done():
            return
        if session_id not in self._prewarm_open_sent:
            task.cancel()

    async def _evict_prewarmed_session(self, session_id: str, *, reason: str) -> None:
        self.mark_session_closed(session_id)
        if self._client.connected:
            with contextlib.suppress(HarnessdError, OSError, TimeoutError):
                await self._client.session_close(session_id, reason=reason)

    async def evict_expired_prewarmed(self) -> list[str]:
        """Close prewarmed sessions that exceeded ``prewarm_idle_ttl_s``."""
        now = self._clock()
        expired = [
            sid
            for sid, (_fp, prewarmed_at, _params) in list(self._prewarmed_sessions.items())
            if (now - prewarmed_at) >= self._prewarm_idle_ttl_s
        ]
        for sid in expired:
            await self._evict_prewarmed_session(sid, reason="prewarm_expired")
        return expired

    async def prewarm_session_config(
        self,
        config: SessionLaunchConfig,
        *,
        match_config: SessionLaunchConfig | None = None,
    ) -> SessionOpenResult | None:
        """Best-effort prewarm of an idle v2 session before its first user message."""
        if self._closed or self._max_prewarmed_sessions <= 0:
            return None
        session_id = config.session_id
        lock = self._session_open_locks.setdefault(session_id, asyncio.Lock())
        async with lock:
            await self.evict_expired_prewarmed()
            if self._closed or session_id in self._turn_waiters:
                return None
            fp = _launch_config_fingerprint(match_config if match_config is not None else config)
            existing = self._prewarmed_sessions.get(session_id)
            if (
                existing is not None
                and existing[0] == fp
                and not self.needs_session_open(session_id)
            ):
                return None
            if (
                existing is None
                and self._bridge.get_session(session_id) is not None
                and not self.needs_session_open(session_id)
            ):
                return None
            while len(self._prewarmed_sessions) >= self._max_prewarmed_sessions:
                oldest_sid = min(
                    self._prewarmed_sessions,
                    key=lambda sid: self._prewarmed_sessions[sid][1],
                )
                if oldest_sid == session_id:
                    break
                await self._evict_prewarmed_session(oldest_sid, reason="prewarm_bound_evicted")
            self._prewarm_open_sent.add(session_id)
            try:
                result = await self.open_session_config(replace(config, prewarm=True))
            except (HarnessdError, OSError, TimeoutError, ValueError) as exc:
                _logger.debug(
                    "Skipping v2 prewarm for session %s (%s)",
                    session_id,
                    type(exc).__name__,
                    extra={"session_id": session_id},
                )
                return None
            finally:
                self._prewarm_open_sent.discard(session_id)
            if not self._closed and session_id not in self._turn_waiters:
                match_cfg = match_config if match_config is not None else config
                self._prewarmed_sessions[session_id] = (
                    fp,
                    self._clock(),
                    _canonical_launch_params(match_cfg),
                )
            return result

    def set_pending_permission_mode(self, session_id: str, mode: str) -> None:
        """Queue an accepted permission/approval mode to be applied on the next turn."""
        self._pending_permission_modes[session_id] = mode
        saved = self._session_launch_configs.get(session_id)
        if saved is not None:
            self._session_launch_configs[session_id] = replace(saved, permission_mode=mode)

    def get_pending_permission_mode(self, session_id: str) -> str | None:
        """Return the queued permission/approval mode for *session_id*, if any."""
        return self._pending_permission_modes.get(session_id)

    async def ensure_connected(self) -> bool:
        """Ensure the ``omg-harnessd`` client is connected, returning ``True`` on success."""
        if self._client.connected:
            return True
        if self._closed:
            return False
        try:
            await self._client.connect()
        except (
            FileNotFoundError,
            OSError,
            HarnessdDisconnectedError,
            HarnessdProtocolError,
            TimeoutError,
        ) as exc:
            _logger.warning("Failed to reconnect to omg-harnessd: %s", exc)
            return False
        except HarnessdSocketSecurityError as exc:
            if not isinstance(exc.__cause__, FileNotFoundError):
                raise
            _logger.warning("Failed to reconnect to omg-harnessd: %s", exc)
            return False
        reconnect_task = self._reconnect_task
        self._reconnect_task = None
        if reconnect_task is not None and not reconnect_task.done():
            current = asyncio.current_task()
            if reconnect_task is not current:
                reconnect_task.cancel()
        return True

    def _schedule_reconnect(self) -> None:
        if self._closed:
            return
        if self._reconnect_task is not None and not self._reconnect_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._reconnect_task = loop.create_task(
            self._reconnect_loop(),
            name="harnessd-v2-reconnect",
        )

    async def _reconnect_loop(self) -> None:
        delay = max(0.0, self._reconnect_initial_delay_s)
        max_delay = max(delay, self._reconnect_max_delay_s)
        factor = max(1.0, self._reconnect_backoff_factor)
        try:
            while not self._closed and not self._client.connected:
                if delay > 0:
                    await self._sleep(delay)
                if self._closed or self._client.connected:
                    return
                if await self.ensure_connected():
                    _logger.info(
                        "Reconnected to omg-harnessd (generation=%d)",
                        self._client.connection_generation,
                    )
                    return
                delay = min(delay * factor, max_delay)
        except asyncio.CancelledError:
            raise
        finally:
            if self._reconnect_task is asyncio.current_task():
                self._reconnect_task = None

    async def wait_for_connected(self, *, timeout_s: float | None = None) -> bool:
        """Wait up to *timeout_s* for ``omg-harnessd`` to accept a connection."""
        if self._client.connected:
            return True
        if self._closed:
            return False
        if await self.ensure_connected():
            return True
        budget = self._reconnect_wait_timeout_s if timeout_s is None else timeout_s
        deadline = self._clock() + max(0.0, budget)
        delay = max(0.0, self._reconnect_initial_delay_s)
        max_delay = max(delay, self._reconnect_max_delay_s)
        factor = max(1.0, self._reconnect_backoff_factor)
        while not self._closed and not self._client.connected:
            remaining = deadline - self._clock()
            if remaining <= 0:
                return False
            wait_s = min(delay, remaining)
            await self._sleep(wait_s)
            if self._closed:
                return False
            if self._client.connected or await self.ensure_connected():
                return True
            delay = min(delay * factor, max_delay) if delay > 0 else 0.0
            if wait_s <= 0 and remaining == deadline - self._clock():
                return False
        return self._client.connected

    async def settle_stale_turn(
        self,
        session_id: str,
        *,
        expected_turn_id: str | None = None,
        reason: str = "daemon_lost",
        emit_status: bool = True,
    ) -> None:
        """Invalidate a stale open generation, unblock waiters, and settle the dead turn."""
        self._session_open_generations.pop(session_id, None)
        self._fail_session_waiters(
            session_id,
            HarnessdDisconnectedError(DAEMON_RESTARTED_MESSAGE),
            turn_id=expected_turn_id,
        )
        await self._bridge.settle_stale_turn(
            session_id,
            expected_turn_id=expected_turn_id,
            reason=reason,
            emit_status=emit_status,
        )

    def has_active_turn(self, session_id: str) -> bool:
        """Return whether *session_id* currently has an active turn on the bridge."""
        if self.needs_session_open(session_id):
            return False
        state = self._bridge.get_session(session_id)
        return bool(state is not None and state.active_turn_id)

    def v2_availability_reason(self, harness_id: str) -> str | None:
        """Return ``None`` when ``omg-harnessd`` can run *harness_id*, else a reason string."""
        canonical = normalize_v2_harness_id(harness_id)
        if canonical is None or canonical not in ROUTABLE_V2_HARNESSES:
            return f"harness {harness_id!r} is not a routable v2 harness"
        if not self._client.connected:
            return "omg-harnessd client is not connected"
        hello = self._client.hello_result
        if hello is None:
            return "omg-harnessd hello handshake has not completed"
        if hello.protocol_version != PROTOCOL_VERSION:
            return (
                f"omg-harnessd protocol version {hello.protocol_version} "
                f"does not match expected {PROTOCOL_VERSION}"
            )
        if STRUCTURED_HARNESS_V1_CAPABILITY not in hello.capabilities:
            return (
                f"omg-harnessd does not advertise required capability "
                f"{STRUCTURED_HARNESS_V1_CAPABILITY!r}"
            )
        required_cap = f"{HARNESS_V2_CAPABILITY_PREFIX}{canonical}"
        if required_cap not in hello.capabilities:
            return (
                f"omg-harnessd does not advertise capability {required_cap!r} "
                f"(capabilities={list(hello.capabilities)})"
            )
        return None

    async def open_session_config(self, config: SessionLaunchConfig) -> SessionOpenResult:
        """Open or resume a routable v2 session from a typed :class:`SessionLaunchConfig`."""
        return await self.open_session(
            config.session_id,
            config.harness,
            config.cwd,
            env=config.env,
            model=config.model,
            reasoning_effort=config.reasoning_effort,
            mcp_config=config.mcp_config,
            external_session_id=config.external_session_id,
            account_key=config.account_key,
            tools_key=config.tools_key,
            native_usage_baseline=config.native_usage_baseline,
            cost_control_mode=config.cost_control_mode,
            system_prompt=config.system_prompt,
            append_system_prompt=config.append_system_prompt,
            instructions=config.instructions,
            skills=config.skills,
            plugins=config.plugins,
            setting_sources=config.setting_sources,
            permission_mode=config.permission_mode,
            sandbox_mode=config.sandbox_mode,
            approval_policy=config.approval_policy,
            additional_dirs=config.additional_dirs,
            prewarm=config.prewarm,
        )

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
        system_prompt: str | None = None,
        append_system_prompt: str | None = None,
        instructions: Sequence[str] | None = None,
        skills: Sequence[SkillSpec] | None = None,
        plugins: Sequence[PluginSpec] | None = None,
        setting_sources: Sequence[SettingSource] | None = None,
        permission_mode: str | None = None,
        sandbox_mode: str | None = None,
        approval_policy: str | None = None,
        additional_dirs: Sequence[str] | None = None,
        prewarm: bool = False,
    ) -> SessionOpenResult:
        """Open or resume a routable v2 harness session on ``omg-harnessd``."""
        canonical = normalize_v2_harness_id(harness)
        if canonical is None or canonical not in ROUTABLE_V2_HARNESSES:
            raise ValueError(
                f"Unsupported v2 harness {harness!r}; expected one of "
                f"{sorted(ROUTABLE_V2_HARNESSES)}"
            )
        # Validate and canonicalize env before contacting the daemon so a real
        # ~/.codex or ~/.claude (or relative) path is rejected before session.open.
        forward_env = _validate_isolated_env(env) if env is not None else None
        isolated = _extract_isolated_tui_env(forward_env)

        async def open_bridge_session() -> SessionOpenResult:
            return await self._bridge.open_session(
                session_id,
                canonical,
                cwd,
                env=forward_env,
                model=model,
                reasoning_effort=reasoning_effort,
                account_key=account_key,
                tools_key=tools_key,
                mcp_config=mcp_config,
                native_usage_baseline=native_usage_baseline,
                cost_control_mode=cost_control_mode,
                external_session_id=external_session_id,
                system_prompt=system_prompt,
                append_system_prompt=append_system_prompt,
                instructions=instructions,
                skills=skills,
                plugins=plugins,
                setting_sources=setting_sources,
                permission_mode=permission_mode,
                sandbox_mode=sandbox_mode,
                approval_policy=approval_policy,
                additional_dirs=additional_dirs,
                prewarm=prewarm,
            )

        is_known_session = self.has_real_session(session_id)
        if not self._client.connected:
            if is_known_session:
                if not await self.wait_for_connected():
                    raise HarnessdDisconnectedError(DAEMON_UNAVAILABLE_MESSAGE)
            else:
                if session_id in self._prewarmed_sessions:
                    self._drop_prewarmed_state(session_id)
                await self._client.connect()
        try:
            result = await open_bridge_session()
        except HarnessdDisconnectedError:
            if is_known_session:
                if not await self.wait_for_connected():
                    raise HarnessdDisconnectedError(DAEMON_UNAVAILABLE_MESSAGE) from None
            else:
                if session_id in self._prewarmed_sessions:
                    self._drop_prewarmed_state(session_id)
                await self._client.connect()
            result = await open_bridge_session()
        # Replace isolated TUI env and harness on every open/reopen so stale
        # OPENCODE_DB/XDG_*/CODEX_HOME never leak.
        self._session_harnesses[session_id] = canonical
        if isolated:
            self._session_envs[session_id] = isolated
        else:
            self._session_envs.pop(session_id, None)
        saved_ext_id = external_session_id if prewarm else (
            result.external_session_id or external_session_id
        )
        self._session_launch_configs[session_id] = SessionLaunchConfig(
            session_id=session_id,
            harness=canonical,
            cwd=cwd,
            env=dict(forward_env) if forward_env is not None else None,
            model=model,
            reasoning_effort=reasoning_effort,
            account_key=account_key,
            tools_key=tools_key,
            mcp_config=dict(mcp_config) if mcp_config is not None else None,
            native_usage_baseline=native_usage_baseline,
            cost_control_mode=cost_control_mode,
            external_session_id=saved_ext_id,
            system_prompt=system_prompt,
            append_system_prompt=append_system_prompt,
            instructions=tuple(instructions) if instructions is not None else None,
            skills=tuple(skills) if skills is not None else None,
            plugins=tuple(plugins) if plugins is not None else None,
            setting_sources=tuple(setting_sources) if setting_sources is not None else None,
            permission_mode=permission_mode,
            sandbox_mode=sandbox_mode,
            approval_policy=approval_policy,
            additional_dirs=tuple(additional_dirs) if additional_dirs is not None else None,
        )
        self._session_open_generations[session_id] = self._client.connection_generation
        self._session_reopen_epochs[session_id] = (
            self._session_reopen_epochs.get(session_id, 0) + 1
        )
        if not prewarm:
            self._prewarmed_sessions.pop(session_id, None)
        return result

    async def run_turn_config(self, config: TurnRequestConfig) -> SessionEventEnvelope:
        """Start a turn from a typed :class:`TurnRequestConfig` and await completion."""
        return await self.run_turn(
            config.session_id,
            config.turn_id,
            config.prompt,
            input_items=config.input_items,
            model=config.model,
            reasoning_effort=config.reasoning_effort,
            permission_mode=config.permission_mode,
            idempotency_key=config.idempotency_key,
            input_stable_id=config.input_stable_id,
            resend=config.resend,
        )

    def _saved_resume_config(self, session_id: str) -> SessionLaunchConfig | None:
        saved_config = self._session_launch_configs.get(session_id)
        if saved_config is None:
            return None
        state = self._bridge.get_session(session_id)
        ext_id = (
            state.resume_external_session_id(saved_config.external_session_id)
            if state is not None
            else saved_config.external_session_id
        )
        return (
            replace(saved_config, external_session_id=ext_id)
            if ext_id != saved_config.external_session_id
            else saved_config
        )

    async def run_turn(
        self,
        session_id: str,
        turn_id: str,
        prompt: str,
        *,
        input_items: Sequence[Any] | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        permission_mode: str | None = None,
        idempotency_key: str | None = None,
        input_stable_id: str | None = None,
        resend: bool | None = None,
    ) -> SessionEventEnvelope:
        """Start a turn via the bridge and await its ``turn.done`` or ``turn.cancelled`` event."""
        if session_id in self._prewarmed_sessions:
            saved_pw = self._session_launch_configs.get(session_id)
            if saved_pw is not None and self._client.connected:
                await self.open_session_config(replace(saved_pw, prewarm=False))
            else:
                self._prewarmed_sessions.pop(session_id, None)
        if not self._client.connected:
            if not await self.wait_for_connected():
                raise HarnessdDisconnectedError(DAEMON_UNAVAILABLE_MESSAGE)
        if self._session_open_generations.get(session_id) != self._client.connection_generation:
            resume_config = self._saved_resume_config(session_id)
            if resume_config is not None:
                await self.open_session_config(resume_config)
        effective_permission_mode = permission_mode
        consumed_pending_mode: str | None = None
        if effective_permission_mode is None:
            consumed_pending_mode = self._pending_permission_modes.pop(session_id, None)
            effective_permission_mode = consumed_pending_mode
        key = (session_id, turn_id)
        if key in self._turn_waiters:
            if consumed_pending_mode is not None:
                self._pending_permission_modes.setdefault(session_id, consumed_pending_mode)
            raise ValueError(f"Turn {turn_id!r} for session {session_id!r} is already awaited")
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[SessionEventEnvelope] = loop.create_future()
        self._turn_waiters[key] = waiter
        try:
            reopen_epoch_before = self._session_reopen_epochs.get(session_id, 0)
            try:
                await self._bridge.start_turn(
                    session_id,
                    turn_id,
                    prompt,
                    input_items=input_items,
                    model=model,
                    reasoning_effort=reasoning_effort,
                    permission_mode=effective_permission_mode,
                    idempotency_key=idempotency_key,
                    input_stable_id=input_stable_id,
                    resend=resend,
                )
            except (HarnessdSessionNotFoundError, HarnessdTurnStateError) as exc:
                if not is_session_not_open_refusal(exc):
                    raise
                # Serialize concurrent reopens so two refused turn.start calls only open once.
                lock = self._session_open_locks.setdefault(session_id, asyncio.Lock())
                async with lock:
                    if self._session_reopen_epochs.get(session_id, 0) == reopen_epoch_before:
                        resume_config = self._saved_resume_config(session_id)
                        if resume_config is None:
                            raise
                        _logger.warning(
                            "v2 turn.start refused because session %s is not open (%s); "
                            "reopening once and retrying turn %s",
                            session_id,
                            exc,
                            turn_id,
                            extra={"session_id": session_id},
                        )
                        self.mark_session_closed(session_id)
                        await self.open_session_config(resume_config)
                await self._bridge.start_turn(
                    session_id,
                    turn_id,
                    prompt,
                    input_items=input_items,
                    model=model,
                    reasoning_effort=reasoning_effort,
                    permission_mode=effective_permission_mode,
                    idempotency_key=idempotency_key,
                    input_stable_id=input_stable_id,
                    resend=resend,
                )
            return await waiter
        except BaseException:
            if consumed_pending_mode is not None:
                self._pending_permission_modes.setdefault(session_id, consumed_pending_mode)
            raise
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
        model: str | None = None,
        reasoning_effort: str | None = None,
        permission_mode: str | None = None,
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
            model=model,
            reasoning_effort=reasoning_effort,
            permission_mode=permission_mode,
        )

    async def set_model(self, session_id: str, model: str) -> dict[str, Any]:
        """Update the active model for *session_id* on ``omg-harnessd``."""
        if not self._client.connected:
            await self._client.connect()
        try:
            return await self._client.session_set_model(session_id, model)
        except HarnessdDisconnectedError:
            await self._client.connect()
            return await self._client.session_set_model(session_id, model)

    async def set_effort(self, session_id: str, reasoning_effort: str | None) -> dict[str, Any]:
        """Update or clear the reasoning effort for *session_id* on ``omg-harnessd``."""
        if not self._client.connected:
            await self._client.connect()
        normalized = reasoning_effort if reasoning_effort else ""
        try:
            return await self._client.session_set_effort(session_id, normalized)
        except HarnessdDisconnectedError:
            await self._client.connect()
            return await self._client.session_set_effort(session_id, normalized)

    async def compact_session(self, session_id: str) -> dict[str, Any]:
        """Trigger manual compaction for *session_id* on ``omg-harnessd``."""
        if not self._client.connected:
            await self._client.connect()
        try:
            return await self._client.session_compact(session_id)
        except HarnessdDisconnectedError:
            await self._client.connect()
            return await self._client.session_compact(session_id)

    async def cancel_turn(
        self,
        session_id: str,
        turn_id: str | None = None,
        *,
        reason: str | None = None,
    ) -> CancelTurnResult:
        """Cancel an active turn through :meth:`HarnessdSessionBridge.cancel_turn`."""
        return await self._bridge.cancel_turn(session_id, turn_id=turn_id, reason=reason)

    def _build_tui_env(
        self,
        session_id: str,
        env: Mapping[str, str] | None,
        *,
        require_claude_config_dir: bool,
    ) -> dict[str, str]:
        merged_env = _validate_isolated_env(self._session_envs.get(session_id, {}))
        if env is not None:
            override_env = _validate_isolated_env(env)
            if (
                "CLAUDE_CONFIG_DIR" in override_env
                or "OMNIGENT_CLAUDE_ACCOUNT_HOME" in override_env
            ):
                merged_env.pop("OMNIGENT_CLAUDE_USER_CONFIG_DIR", None)
                merged_env.pop("OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET", None)
            elif (
                "OMNIGENT_CLAUDE_USER_CONFIG_DIR" in override_env
                and "OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET" not in override_env
            ):
                merged_env.pop("OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET", None)
            merged_env.update(override_env)
        has_claude_config = bool(
            merged_env.get("CLAUDE_CONFIG_DIR")
            or merged_env.get("OMNIGENT_CLAUDE_USER_CONFIG_DIR")
        )
        if require_claude_config_dir and not has_claude_config:
            raise ValueError("Claude TUI attach/fallback requires an isolated CLAUDE_CONFIG_DIR")
        if (
            not merged_env.get("CLAUDE_CONFIG_DIR")
            and merged_env.get("OMNIGENT_CLAUDE_USER_CONFIG_DIR")
        ):
            if merged_env.get("OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET") == "1":
                merged_env.pop("CLAUDE_CONFIG_DIR", None)
            else:
                merged_env["CLAUDE_CONFIG_DIR"] = merged_env["OMNIGENT_CLAUDE_USER_CONFIG_DIR"]
        return merged_env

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
        fallback: bool = False,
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
        ext_id = external_session_id or (
            state.resume_external_session_id() if state is not None else None
        )
        effective_cwd = cwd or (state.cwd if state is not None else None) or "."
        session_harness = self._session_harnesses.get(session_id)
        if session_harness is None and state is not None and state.harness:
            session_harness = normalize_v2_harness_id(state.harness)
        merged_env = self._build_tui_env(session_id, env, require_claude_config_dir=False)
        if session_harness == "claude":
            effective_command = command or "claude"
            if args is not None:
                effective_args: list[str] = list(args)
            elif ext_id:
                effective_args = ["--resume", ext_id]
            elif command is None:
                if fallback:
                    effective_args = []
                else:
                    raise ValueError(
                        f"Cannot open Claude TUI attach for session {session_id!r} "
                        "without external_session_id"
                    )
            else:
                effective_args = []
        elif session_harness == "codex":
            effective_command = command or "codex"
            if args is not None:
                effective_args = list(args)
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

        if (
            session_harness == "claude" or Path(effective_command).name == "claude"
        ) and not (
            merged_env.get("CLAUDE_CONFIG_DIR")
            or merged_env.get("OMNIGENT_CLAUDE_USER_CONFIG_DIR")
        ):
            raise ValueError("Claude TUI attach/fallback requires an isolated CLAUDE_CONFIG_DIR")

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

    async def open_tui_fallback(
        self,
        session_id: str,
        *,
        cwd: str,
        env: Mapping[str, str] | None = None,
        cols: int = 80,
        rows: int = 24,
        command: str | None = None,
        args: Sequence[str] | None = None,
    ) -> HarnessdPtyHandle:
        """Open a detached PTY for interactive Claude TUI fallback via ``pty.open``.

        Uses ``--resume <external_session_id>`` when known, otherwise launches a
        fresh interactive ``claude`` CLI in *cwd* with isolated ``CLAUDE_CONFIG_DIR``.
        """
        state = self._bridge.get_session(session_id)
        session_harness = self._session_harnesses.get(session_id)
        if session_harness is None and state is not None and state.harness:
            session_harness = normalize_v2_harness_id(state.harness)
        ext_id = state.resume_external_session_id() if state is not None else None
        if session_harness in (None, "claude"):
            effective_command = command or "claude"
            if args is not None:
                effective_args: Sequence[str] | None = args
            elif ext_id:
                effective_args = ["--resume", ext_id]
            else:
                effective_args = []
            self._build_tui_env(session_id, env, require_claude_config_dir=True)
            return await self.open_tui_attach(
                session_id,
                command=effective_command,
                args=effective_args,
                cwd=cwd,
                env=env,
                cols=cols,
                rows=rows,
                external_session_id=ext_id,
                fallback=True,
            )
        return await self.open_tui_attach(
            session_id,
            command=command,
            args=args,
            cwd=cwd,
            env=env,
            cols=cols,
            rows=rows,
            external_session_id=ext_id,
            fallback=True,
        )

    async def switch_claude_account(
        self,
        session_id: str,
        *,
        target_claude_config_dir: str,
        initiated_by: str,
        target_account_id: str | None = None,
        probe_prompt: str | None = None,
        target_model: str | None = None,
        env: Mapping[str, str] | None = None,
    ) -> SessionSwitchAccountResult:
        """Execute a user-initiated Claude account switch when the flag is enabled.

        Checks ``OMNIGENT_CLAUDE_ACCOUNT_SWITCH_V2`` first, then enforces
        ``initiated_by == "user"``, Claude harness ownership, and an isolated
        ``target_claude_config_dir`` before contacting ``omg-harnessd``.
        """
        if not is_claude_account_switch_v2_enabled(env=env):
            raise ClaudeAccountSwitchDisabledError(
                "Claude account switching is disabled; enable "
                "OMNIGENT_CLAUDE_ACCOUNT_SWITCH_V2 to opt in."
            )
        if initiated_by != "user":
            raise ClaudeAccountSwitchForbiddenError(
                "Automatic Claude account switching is forbidden "
                f"(initiated_by={initiated_by!r}); only user-initiated switches are permitted."
            )
        state = self._bridge.get_session(session_id)
        session_harness = self._session_harnesses.get(session_id)
        if session_harness is None and state is not None and state.harness:
            session_harness = normalize_v2_harness_id(state.harness)
        if session_harness != "claude":
            raise ValueError(
                f"Claude account switch requires a 'claude' session; "
                f"session {session_id!r} has harness {session_harness!r}"
            )
        canonical_target_dir = _validate_isolated_claude_config_dir(
            target_claude_config_dir,
            env_var_name="CLAUDE_CONFIG_DIR",
        )
        result = await self._client.session_switch_account(
            session_id,
            target_claude_config_dir=canonical_target_dir,
            initiated_by=initiated_by,
            target_account_id=target_account_id,
            probe_prompt=probe_prompt,
            target_model=target_model,
        )
        if result.switched and not result.rolled_back:
            session_env = self._session_envs.setdefault(session_id, {})
            session_env.pop("OMNIGENT_CLAUDE_USER_CONFIG_DIR", None)
            session_env.pop("OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET", None)
            session_env["CLAUDE_CONFIG_DIR"] = canonical_target_dir
            if (
                state is not None
                and result.external_session_id
                and result.external_session_id not in state.rejected_external_session_ids
            ):
                state.external_session_id = result.external_session_id
        return result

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
        for sid in list(self._prewarmed_sessions):
            self._drop_prewarmed_state(sid)
        self._fail_all_waiters(HarnessdDisconnectedError(reason))
        self._schedule_reconnect()

    def _fail_session_waiters(
        self,
        session_id: str,
        error: BaseException,
        *,
        turn_id: str | None = None,
    ) -> None:
        for key, waiter in list(self._turn_waiters.items()):
            sid, tid = key
            if sid != session_id:
                continue
            if turn_id is not None and tid != turn_id:
                continue
            self._turn_waiters.pop(key, None)
            if not waiter.done():
                waiter.set_exception(error)

    def _fail_all_waiters(self, error: BaseException) -> None:
        for waiter in list(self._turn_waiters.values()):
            if not waiter.done():
                waiter.set_exception(error)
        self._turn_waiters.clear()


_AGY_OTHER_COMPANION_SUFFIX = "_other"


@dataclass(frozen=True)
class _AgySchemaQuestion:
    key: str
    question_text: str
    is_multi_select: bool
    has_choices: bool
    label_to_const: dict[str, str]
    consts: frozenset[str]


def _unique_choice_label(label: str, taken: Mapping[str, str]) -> str:
    """Number a repeated label: the answer comes back as the label, so each must be distinct."""
    unique, n = label, 1
    while unique in taken:
        n += 1
        unique = f"{label} ({n})"
    return unique


def _extract_schema_choice_options(
    field: Mapping[str, Any],
) -> tuple[list[dict[str, str]], dict[str, str], frozenset[str]]:
    """Return ``(ui_options, label_to_const, consts)`` from a JSON-Schema field."""
    target = field.get("items") if field.get("type") == "array" else field
    if not isinstance(target, Mapping):
        return [], {}, frozenset()
    options: list[dict[str, str]] = []
    label_to_const: dict[str, str] = {}
    consts: set[str] = set()
    for list_key in ("oneOf", "anyOf"):
        entries = target.get(list_key)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if isinstance(entry, str):
                if entry in consts:
                    continue
                consts.add(entry)
                label = _unique_choice_label(entry, label_to_const)
                options.append({"label": label})
                label_to_const[label] = entry
            elif isinstance(entry, Mapping):
                const_val = entry.get("const")
                if not isinstance(const_val, str):
                    continue
                title = entry.get("title")
                label = _unique_choice_label(
                    title if isinstance(title, str) and title else const_val, label_to_const
                )
                consts.add(const_val)
                options.append({"label": label})
                label_to_const[label] = const_val
        if consts:
            return options, label_to_const, frozenset(consts)
    enum_vals = target.get("enum")
    if isinstance(enum_vals, list):
        enum_names = target.get("enumNames")
        for idx, const_val in enumerate(enum_vals):
            if not isinstance(const_val, str):
                continue
            label = const_val
            if isinstance(enum_names, list) and idx < len(enum_names):
                candidate = enum_names[idx]
                if isinstance(candidate, str) and candidate:
                    label = candidate
            label = _unique_choice_label(label, label_to_const)
            consts.add(const_val)
            options.append({"label": label})
            label_to_const[label] = const_val
    return options, label_to_const, frozenset(consts)


def _parse_agy_ask_question_schema(
    params: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[_AgySchemaQuestion]] | None:
    """Parse an ``agy_ask_question`` ``elicitation_form`` into UI questions and reverse map."""
    if params.get("kind") != "elicitation_form":
        return None
    metadata = params.get("metadata")
    if not isinstance(metadata, Mapping) or metadata.get("source") != "agy_ask_question":
        return None
    schema = params.get("requested_schema")
    if not isinstance(schema, Mapping):
        return None
    properties = schema.get("properties")
    if not isinstance(properties, Mapping):
        return None

    ui_questions: list[dict[str, Any]] = []
    schema_questions: list[_AgySchemaQuestion] = []
    for raw_key, raw_field in properties.items():
        key = str(raw_key)
        if (
            key.endswith(_AGY_OTHER_COMPANION_SUFFIX)
            and key[: -len(_AGY_OTHER_COMPANION_SUFFIX)] in properties
        ):
            continue
        if not isinstance(raw_field, Mapping):
            continue
        options, label_to_const, consts = _extract_schema_choice_options(raw_field)
        has_choices = bool(consts)
        is_multi_select = raw_field.get("type") == "array"
        companion = properties.get(f"{key}{_AGY_OTHER_COMPANION_SUFFIX}")
        has_companion = isinstance(companion, Mapping) and companion.get("type") == "string"
        if not has_choices and raw_field.get("type") != "string":
            continue
        title = raw_field.get("title")
        description = raw_field.get("description")
        question_text = (
            title
            if isinstance(title, str) and title
            else description
            if isinstance(description, str) and description
            else key
        )
        ui_entry: dict[str, Any] = {
            "id": key,
            "question": question_text,
            "options": options,
            "multiSelect": is_multi_select,
            "isOther": has_companion if has_choices else True,
        }
        if not has_choices:
            ui_entry["textInput"] = {"default": ""}
        ui_questions.append(ui_entry)
        schema_questions.append(
            _AgySchemaQuestion(
                key=key,
                question_text=question_text,
                is_multi_select=is_multi_select,
                has_choices=has_choices,
                label_to_const=label_to_const,
                consts=consts,
            )
        )
    if not ui_questions:
        return None
    return ui_questions, schema_questions


def _map_agy_answer_value(raw_value: Any, spec: _AgySchemaQuestion) -> Any:
    if not spec.has_choices:
        return raw_value
    if spec.is_multi_select:
        entries = raw_value if isinstance(raw_value, list) else [raw_value]
        mapped: list[Any] = []
        for entry in entries:
            if isinstance(entry, str):
                # Prefer label match: the web form submits display labels, not consts.
                if entry in spec.label_to_const:
                    mapped.append(spec.label_to_const[entry])
                elif entry in spec.consts or entry.strip():
                    mapped.append(entry)
            elif entry is not None:
                mapped.append(entry)
        return mapped
    if isinstance(raw_value, str):
        if raw_value in spec.label_to_const:
            return spec.label_to_const[raw_value]
        if raw_value in spec.consts:
            return raw_value
    return raw_value


def _map_agy_ask_question_verdict_content(
    raw_content: Mapping[str, Any],
    schema_questions: Sequence[_AgySchemaQuestion],
) -> dict[str, Any]:
    mapped_content: dict[str, Any] = {}
    consumed_keys: set[str] = set()
    for spec in schema_questions:
        if spec.key in raw_content:
            value = raw_content[spec.key]
            consumed_keys.add(spec.key)
        elif spec.question_text in raw_content:
            value = raw_content[spec.question_text]
            consumed_keys.add(spec.question_text)
        else:
            continue
        if value is None:
            continue
        mapped_content[spec.key] = _map_agy_answer_value(value, spec)
    for extra_key, extra_val in raw_content.items():
        if extra_key not in consumed_keys and extra_val is not None:
            mapped_content[extra_key] = extra_val
    return mapped_content


_CURSOR_QUESTION_FALLBACK_SKIP = "__ask_question_skip__"


@dataclass(frozen=True)
class _CursorSchemaQuestion:
    key: str
    question_text: str
    is_multi_select: bool
    label_to_id: dict[str, str]
    ids: frozenset[str]


def _parse_cursor_question_params(
    params: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[_CursorSchemaQuestion]] | None:
    """Parse Cursor ``ask_question`` or fallback-question params into UI cards and reverse map."""
    if params.get("kind") != "question":
        return None
    schema = params.get("requested_schema")
    raw_questions = schema.get("questions") if isinstance(schema, Mapping) else None
    if isinstance(raw_questions, list) and raw_questions:
        ui_questions: list[dict[str, Any]] = []
        cursor_questions: list[_CursorSchemaQuestion] = []
        for raw_q in raw_questions:
            if not isinstance(raw_q, Mapping):
                return None
            qid = raw_q.get("id")
            prompt = raw_q.get("question") or raw_q.get("prompt")
            raw_options = raw_q.get("options")
            if (
                not isinstance(qid, str)
                or not qid
                or not isinstance(prompt, str)
                or not prompt
                or not isinstance(raw_options, list)
                or not raw_options
            ):
                return None
            ui_options: list[dict[str, str]] = []
            label_to_id: dict[str, str] = {}
            ids: set[str] = set()
            for raw_opt in raw_options:
                if not isinstance(raw_opt, Mapping):
                    return None
                opt_id = raw_opt.get("id")
                opt_label = raw_opt.get("label")
                if not isinstance(opt_id, str) or not opt_id or not isinstance(opt_label, str):
                    return None
                label = _unique_choice_label(opt_label or opt_id, label_to_id)
                ui_options.append({"label": label})
                label_to_id[label] = opt_id
                ids.add(opt_id)
            is_multi = raw_q.get("multiSelect") is True or raw_q.get("allowMultiple") is True
            ui_questions.append(
                {
                    "id": qid,
                    "question": prompt,
                    "options": ui_options,
                    "multiSelect": is_multi,
                    # Cursor rejects any option id not in the offered list.
                    "isOther": False,
                }
            )
            cursor_questions.append(
                _CursorSchemaQuestion(
                    key=qid,
                    question_text=prompt,
                    is_multi_select=is_multi,
                    label_to_id=label_to_id,
                    ids=frozenset(ids),
                )
            )
        return ui_questions, cursor_questions

    raw_options = params.get("options")
    if not isinstance(raw_options, list) or not any(
        isinstance(opt, Mapping) and opt.get("optionId") == _CURSOR_QUESTION_FALLBACK_SKIP
        for opt in raw_options
    ):
        return None
    ui_options = []
    label_to_id = {}
    ids = set()
    for raw_opt in raw_options:
        if not isinstance(raw_opt, Mapping):
            continue
        opt_id = raw_opt.get("optionId")
        if not isinstance(opt_id, str) or not opt_id or opt_id == _CURSOR_QUESTION_FALLBACK_SKIP:
            continue
        raw_label = raw_opt.get("name") or raw_opt.get("label") or opt_id
        label = _unique_choice_label(str(raw_label), label_to_id)
        ui_options.append({"label": label})
        label_to_id[label] = opt_id
        ids.add(opt_id)
    if not ui_options:
        return None
    raw_prompt = params.get("message") or params.get("title") or params.get("tool_name")
    prompt = (
        raw_prompt.strip()
        if isinstance(raw_prompt, str) and raw_prompt.strip()
        else "Choose an option"
    )
    return (
        [
            {
                "id": "optionId",
                "question": prompt,
                "options": ui_options,
                "multiSelect": False,
                "isOther": False,
            }
        ],
        [
            _CursorSchemaQuestion(
                key="optionId",
                question_text=prompt,
                is_multi_select=False,
                label_to_id=label_to_id,
                ids=frozenset(ids),
            )
        ],
    )


def _map_cursor_question_verdict_content(
    raw_content: Mapping[str, Any],
    schema_questions: Sequence[_CursorSchemaQuestion],
) -> dict[str, Any]:
    mapped_content: dict[str, Any] = {}
    consumed_keys: set[str] = set()
    for spec in schema_questions:
        if spec.key in raw_content:
            value = raw_content[spec.key]
            consumed_keys.add(spec.key)
        elif spec.question_text in raw_content:
            value = raw_content[spec.question_text]
            consumed_keys.add(spec.question_text)
        else:
            continue
        if value is None:
            continue
        if spec.is_multi_select:
            entries = value if isinstance(value, list) else [value]
            mapped_list: list[Any] = []
            for entry in entries:
                if isinstance(entry, str):
                    mapped_list.append(spec.label_to_id.get(entry, entry))
                elif entry is not None:
                    mapped_list.append(entry)
            mapped_content[spec.key] = mapped_list
        elif isinstance(value, str):
            mapped_content[spec.key] = spec.label_to_id.get(value, value)
        else:
            mapped_content[spec.key] = value
    for extra_key, extra_val in raw_content.items():
        if extra_key not in consumed_keys and extra_val is not None:
            mapped_content[extra_key] = extra_val
    return mapped_content


def _parse_cursor_plan_params(params: Mapping[str, Any]) -> tuple[str, dict[str, Any]] | None:
    """Parse Cursor ``create_plan`` params into a card title and ``exit_plan_mode`` payload."""
    if params.get("kind") != "plan":
        return None
    raw_input = params.get("input")
    plan_input = dict(raw_input) if isinstance(raw_input, Mapping) else {}
    raw_plan = plan_input.get("plan")
    if not isinstance(raw_plan, str) or not raw_plan.strip():
        raw_prompt = params.get("prompt")
        if not isinstance(raw_prompt, str) or not raw_prompt.strip():
            return None
        plan_input["plan"] = raw_prompt
    raw_title = params.get("title")
    title = (
        raw_title.strip()
        if isinstance(raw_title, str) and raw_title.strip()
        else "Cursor Plan"
    )
    return title, plan_input


class BrokerApprovalProxy:
    """Broker-backed approval proxy calling broker approval/elicitation hooks.

    Retries transient network errors, 5xx responses, and 429 rate limits using
    the same ``elicitation_id`` (so the broker re-parks the same approval card
    instead of creating a second one) with exponential backoff up to the 24h
    limit. Declines with a clear reason only on permanent 4xx refusal, a
    malformed answer, or retry budget exhaustion.
    """

    def __init__(
        self,
        server_client: httpx.AsyncClient,
        *,
        timeout_s: float = _APPROVAL_REQUEST_TIMEOUT_S,
        connect_timeout_s: float = _APPROVAL_CONNECT_TIMEOUT_S,
        initial_backoff_s: float = _APPROVAL_RETRY_INITIAL_BACKOFF_S,
        max_backoff_s: float = _APPROVAL_RETRY_MAX_BACKOFF_S,
        held_poll_floor_s: float = _APPROVAL_HELD_POLL_FLOOR_S,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._server_client = server_client
        self._timeout_s = timeout_s
        self._connect_timeout_s = connect_timeout_s
        self._initial_backoff_s = initial_backoff_s
        self._max_backoff_s = max_backoff_s
        self._held_poll_floor_s = held_poll_floor_s
        self._clock = clock
        self._sleep = sleep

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
        parsed_agy_question = _parse_agy_ask_question_schema(params)
        agy_questions: list[_AgySchemaQuestion] | None = None
        cursor_questions: list[_CursorSchemaQuestion] | None = None
        is_cursor = elicitation_id.startswith("elicit_cursor_")
        parsed_cursor_question = _parse_cursor_question_params(params) if is_cursor else None
        parsed_cursor_plan = (
            _parse_cursor_plan_params(params)
            if is_cursor and parsed_cursor_question is None
            else None
        )
        if parsed_agy_question is not None:
            ui_questions, agy_questions = parsed_agy_question
            body: dict[str, Any] = {
                "elicitation_id": elicitation_id,
                "params": {
                    "mode": "form",
                    "message": "Antigravity needs your input",
                    "requestedSchema": None,
                    "url": None,
                    "phase": "agy_ask_question",
                    "policy_name": "agy_native_ask_question",
                    "ask_user_question": {"questions": ui_questions},
                },
            }
            url = f"/v1/sessions/{session_id}/hooks/antigravity-elicitation-request"
        elif parsed_cursor_question is not None:
            ui_questions, cursor_questions = parsed_cursor_question
            raw_title = params.get("title")
            message = (
                raw_title.strip()
                if isinstance(raw_title, str) and raw_title.strip()
                else "Cursor is asking a question"
            )
            body = {
                "elicitation_id": elicitation_id,
                "operation_type": "question",
                "message": message,
                "ask_user_question": {"questions": ui_questions},
                "content_preview": "AskUserQuestion("
                + json.dumps({"questions": ui_questions})
                + ")",
            }
            url = f"/v1/sessions/{session_id}/hooks/cursor-permission-request"
        elif parsed_cursor_plan is not None:
            plan_title, plan_input = parsed_cursor_plan
            body = {
                "elicitation_id": elicitation_id,
                "operation_type": "plan",
                "message": plan_title,
                "exit_plan_mode": plan_input,
            }
            url = f"/v1/sessions/{session_id}/hooks/cursor-permission-request"
        else:
            tool = str(params.get("tool_name") or params.get("tool") or "tool")
            raw_message = params.get("message")
            raw_title = params.get("title")
            if isinstance(raw_message, str) and raw_message.strip():
                message = raw_message.strip()
            elif isinstance(raw_title, str) and raw_title.strip():
                message = raw_title.strip()
            else:
                subject = "Cursor" if is_cursor else "Harness"
                message = f"{subject} wants approval to run {tool}"
            content_preview = json.dumps(
                {"request_digest": request_digest, "params": params},
                sort_keys=True,
                separators=(",", ":"),
            )
            if is_cursor:
                body = {
                    "elicitation_id": elicitation_id,
                    "operation_type": "tool",
                    "message": message,
                    "content_preview": content_preview,
                }
                url = f"/v1/sessions/{session_id}/hooks/cursor-permission-request"
            else:
                body = {
                    "elicitation_id": elicitation_id,
                    "agent": "Harness",
                    "message": message,
                    "policy_name": "native_permission",
                    "content_preview": content_preview,
                }
                url = f"/v1/sessions/{session_id}/hooks/native-permission-request"
        if elicitation_id.startswith(
            ("elicit_agy_", "elicit_cursor_", "elicit_codex_", "elicit_claude_")
        ):
            # They get the refusal as the call's result and carry on; don't stop the turn.
            body["interrupt_on_decline"] = False
        req_timeout = httpx.Timeout(
            self._timeout_s,
            connect=min(self._connect_timeout_s, self._timeout_s),
        )
        deadline = self._clock() + max(0.0, self._timeout_s)
        backoff_s = max(0.0, self._initial_backoff_s)
        response: httpx.Response | None = None

        while True:
            attempt_started = self._clock()
            retry_after_s: float | None = None
            try:
                response = await self._server_client.post(
                    url,
                    json=body,
                    timeout=req_timeout,
                )
            except asyncio.CancelledError:
                raise
            except httpx.HTTPError as exc:
                _logger.warning(
                    "Broker approval request failed transiently for session=%s "
                    "elicitation=%s (%s); retrying with same elicitation_id",
                    session_id,
                    elicitation_id,
                    type(exc).__name__,
                )
                response = None
            held_s = self._clock() - attempt_started

            if response is not None:
                if response.status_code == 200:
                    break
                if response.status_code in (408, 429):
                    retry_after_s = _parse_retry_after_seconds(
                        response.headers.get("retry-after")
                    )
                    _logger.warning(
                        "Broker approval request transient HTTP %d for "
                        "session=%s elicitation=%s; retrying with same elicitation_id",
                        response.status_code,
                        session_id,
                        elicitation_id,
                    )
                elif response.status_code >= 500:
                    _logger.warning(
                        "Broker approval request returned HTTP %d for "
                        "session=%s elicitation=%s; retrying with same elicitation_id",
                        response.status_code,
                        session_id,
                        elicitation_id,
                    )
                else:
                    # Permanent 4xx refusal — never log raw response body.
                    reason = f"Approval request rejected by broker (HTTP {response.status_code})"
                    _logger.warning(
                        "Broker approval request permanently refused for "
                        "session=%s elicitation=%s status=%d",
                        session_id,
                        elicitation_id,
                        response.status_code,
                    )
                    return ApprovalVerdict(action="decline", content={"reason": reason})

            delay_s = max(backoff_s, retry_after_s or 0.0)
            now = self._clock()
            if now >= deadline or now + delay_s > deadline:
                reason = (
                    "Approval request timed out after retrying transient broker "
                    "errors up to the 24h limit"
                )
                _logger.warning(
                    "Broker approval request retry budget exhausted for "
                    "session=%s elicitation=%s",
                    session_id,
                    elicitation_id,
                )
                return ApprovalVerdict(action="decline", content={"reason": reason})

            await self._sleep(delay_s)
            if held_s >= self._held_poll_floor_s:
                backoff_s = max(0.0, self._initial_backoff_s)
            else:
                backoff_s = min(
                    max(backoff_s * 2.0, self._initial_backoff_s),
                    max(self._max_backoff_s, self._initial_backoff_s),
                )

        if not response.content:
            return ApprovalVerdict(
                action="cancel",
                content={"reason": "Approval request expired or went unanswered"},
            )
        try:
            parsed = response.json()
        except ValueError:
            reason = "Approval broker returned malformed JSON response"
            _logger.warning(
                "Broker approval request returned invalid JSON for session=%s elicitation=%s",
                session_id,
                elicitation_id,
            )
            return ApprovalVerdict(action="decline", content={"reason": reason})
        if not isinstance(parsed, Mapping):
            reason = "Approval broker returned non-object response"
            _logger.warning(
                "Broker approval request returned non-object JSON for session=%s elicitation=%s",
                session_id,
                elicitation_id,
            )
            return ApprovalVerdict(action="decline", content={"reason": reason})
        raw_action = parsed.get("action")
        if raw_action not in ("accept", "decline", "cancel"):
            reason = "Approval broker returned invalid approval action"
            _logger.warning(
                "Broker approval request returned invalid action for session=%s elicitation=%s",
                session_id,
                elicitation_id,
            )
            return ApprovalVerdict(action="decline", content={"reason": reason})
        raw_content = parsed.get("content")
        mapped_content: dict[str, Any] | None = (
            dict(raw_content) if isinstance(raw_content, Mapping) else None
        )
        if raw_action == "accept" and mapped_content is not None:
            if agy_questions:
                mapped_content = _map_agy_ask_question_verdict_content(
                    mapped_content, agy_questions
                )
            elif cursor_questions:
                mapped_content = _map_cursor_question_verdict_content(
                    mapped_content, cursor_questions
                )
        return ApprovalVerdict(action=raw_action, content=mapped_content)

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
        try:
            response = await self._server_client.post(
                f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
                json={"action": "cancel"},
                timeout=_CANCEL_APPROVAL_TIMEOUT_S,
            )
            if response.status_code not in (200, 202, 404, 409):
                _logger.warning(
                    "Unexpected status %s cancelling v2 approval session=%s elicitation=%s",
                    response.status_code,
                    session_id,
                    elicitation_id,
                    extra={"session_id": session_id},
                )
        except (httpx.HTTPError, RuntimeError, TimeoutError):
            _logger.warning(
                "Failed to cancel v2 approval session=%s elicitation=%s reason=%s",
                session_id,
                elicitation_id,
                reason,
                exc_info=True,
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


async def list_all_child_sessions(
    server_client: httpx.AsyncClient,
    session_id: str,
) -> ChildSessionsListing:
    """Page through all child sessions, flagging incomplete enumeration instead of truncating."""
    children: list[dict[str, Any]] = []
    after: str | None = None
    seen_cursors: set[str] = set()
    encoded = urllib.parse.quote(session_id, safe="")
    while True:  # ends: every page needs a cursor not seen before
        params: dict[str, Any] = {"limit": 100}
        if after is not None:
            params["after"] = after
        response = await server_client.get(
            f"/v1/sessions/{encoded}/child_sessions",
            params=params,
            timeout=10.0,
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, Mapping):
            return ChildSessionsListing(children, complete=False)
        data = payload.get("data")
        if not isinstance(data, list):
            return ChildSessionsListing(children, complete=False)
        for item in data:
            if isinstance(item, Mapping):
                children.append(dict(item))
        has_more = payload.get("has_more")
        if has_more is False:
            return ChildSessionsListing(children, complete=True)
        if has_more is not True or not data:
            return ChildSessionsListing(children, complete=False)
        last_id = payload.get("last_id")
        if not isinstance(last_id, str) or not last_id:
            last_item = data[-1]
            last_id = last_item.get("id") if isinstance(last_item, Mapping) else None
        if (
            not isinstance(last_id, str)
            or not last_id
            or last_id == after
            or last_id in seen_cursors
        ):
            return ChildSessionsListing(children, complete=False)
        seen_cursors.add(last_id)
        after = last_id


async def create_and_start_harnessd_v2_runner(
    *,
    server_client: httpx.AsyncClient,
    event_dispatcher: RunnerEventDispatcher,
    env: Mapping[str, str] | None = None,
    socket_path: Path | str | None = None,
    token_path: Path | str | None = None,
    policy_eval_timeout_s: float | None = _DEFAULT_POLICY_EVAL_TIMEOUT_S,
    hello_timeout_s: float | None = DEFAULT_HELLO_TIMEOUT_S,
) -> HarnessdV2Lifecycle | None:
    """Start and return the runner's v2 lifecycle, or ``None`` when v2 is OFF.

    Reads ``OMNIGENT_HARNESS_V2`` live on every call; performs zero path
    resolution and zero daemon I/O when disabled.
    """
    if not has_routable_v2_harnesses(env=env):
        return None

    client: HarnessdClient | None = None
    bridge: HarnessdSessionBridge | None = None
    try:
        resolved_socket = (
            Path(socket_path) if socket_path is not None else resolve_socket_path(env=env)
        )
        resolved_token = (
            Path(token_path) if token_path is not None else resolve_token_path(env=env)
        )
        client = HarnessdClient(
            socket_path=resolved_socket,
            token_path=resolved_token,
            hello_timeout_s=hello_timeout_s,
        )
        await client.connect()

        async def _post_session_event(
            session_id: str, event_payload: dict[str, Any]
        ) -> dict[str, Any] | None:
            response = await server_client.post(
                f"/v1/sessions/{session_id}/events",
                json=event_payload,
                timeout=10.0,
            )
            response.raise_for_status()
            if not response.content:
                return None
            parsed = response.json()
            return dict(parsed) if isinstance(parsed, Mapping) else None

        async def _list_child_sessions(session_id: str) -> ChildSessionsListing:
            return await list_all_child_sessions(server_client, session_id)

        async def _post_model_report(session_id: str, event_payload: dict[str, Any]) -> None:
            await _post_session_event(session_id, event_payload)

        async def _post_external_session_id(session_id: str, external_session_id: str) -> bool:
            response = await server_client.patch(
                f"/v1/sessions/{urllib.parse.quote(session_id, safe='')}",
                params={"include_usage": "false"},
                json={"external_session_id": external_session_id},
                timeout=10.0,
            )
            # Broker refuses overwriting a different write-once external_session_id with 400;
            # latch off permanent 4xx rejections (except 429) like V1's forwarder.
            if 400 <= response.status_code < 500 and response.status_code != 429:
                _logger.warning(
                    "Broker rejected external_session_id PATCH (%s); "
                    "session=%s external_session_id=%s",
                    response.status_code,
                    session_id,
                    external_session_id,
                    extra={"session_id": session_id},
                )
                return False
            response.raise_for_status()
            return True

        bridge = HarnessdSessionBridge(
            client,
            event_dispatcher,
            approval_proxy=BrokerApprovalProxy(server_client),
            policy_evaluator=BrokerPolicyEvaluator(server_client, timeout_s=policy_eval_timeout_s),
            model_report_poster=_post_model_report,
            session_event_poster=_post_session_event,
            child_sessions_lister=_list_child_sessions,
            external_session_id_poster=_post_external_session_id,
            policy_eval_timeout_s=policy_eval_timeout_s,
            auto_handle_disconnect=True,
        )
        runner = HarnessdV2SessionRunner(bridge, client=client)
        return HarnessdV2Lifecycle(client=client, bridge=bridge, runner=runner)
    except Exception as exc:  # noqa: BLE001 - isolate V2 startup so V1 remains available
        if bridge is not None:
            with contextlib.suppress(Exception):
                await bridge.close()
        if client is not None:
            with contextlib.suppress(Exception):
                await client.close()
        _logger.warning(
            "omg-harnessd unavailable at startup (%s: %s); "
            "new v2 sessions will fall back to the v1 adapter",
            type(exc).__name__,
            exc,
        )
        return None


__all__ = [
    "M2_V2_HARNESSES",
    "ROUTABLE_V2_HARNESSES",
    "BrokerApprovalProxy",
    "BrokerPolicyEvaluator",
    "HarnessdV2Lifecycle",
    "HarnessdV2SessionRunner",
    "LegacyTuiFallbackRequiredError",
    "build_broker_policy_event",
    "create_and_start_harnessd_v2_runner",
    "has_routable_v2_harnesses",
    "list_all_child_sessions",
    "should_route_harness_v2",
]
