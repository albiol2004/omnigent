"""Session bridge connecting ``HarnessdClient`` to Python runner broker interfaces.

Bridges ``omg-harnessd`` stream events onto :class:`RunnerEventDispatcher` with
broker-committed ``ackFloor`` advancement, disconnected approval proxying and
reattach replay, fail-closed/fail-open policy sidecar evaluation, clock-injected
cancel/interrupt deadlines, daemon-loss recovery admission, startup
reconciliation, and detached PTY proxying.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import json
import logging
import time
from bisect import bisect_left, bisect_right
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

import httpx

from omnigent.native.input_diagnostics import input_attributes
from omnigent.runner.harness_v2_config import normalize_v2_harness_id
from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.errors import (
    DAEMON_RESTARTED_MESSAGE,
    HarnessdDisconnectedError,
    HarnessdError,
    HarnessdTurnStateError,
    is_dead_session_or_turn_error,
)
from omnigent.runner.harnessd.protocol import (
    CANCEL_HARD_DEADLINE_S,
    CANCEL_INTERRUPT_WINDOW_S,
    MAX_PROCESS_LOSS,
    ApprovalAction,
    ApprovalRequestPayload,
    PluginSpec,
    PolicyEvaluatePayload,
    ReconcileResult,
    SessionAttachResult,
    SessionEventEnvelope,
    SessionLaunchConfig,
    SessionOpenResult,
    SettingSource,
    SkillSpec,
    TurnRequestConfig,
    UsageSnapshot,
    monotonic_merge_usage,
    parse_usage_baseline,
)
from omnigent.runner.harnessd.pty_proxy import HarnessdPtyProxy
from omnigent.runner.transports.ws_tunnel.event_delivery import (
    RunnerEventDispatcher,
    _is_applied_ack,
)
from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame

_logger = logging.getLogger(__name__)

_BROKER_SESSION_STATUS_VALUES: frozenset[str] = frozenset({"idle", "running", "waiting", "failed"})
_TURN_STATUS_IDLE_OUTCOMES: frozenset[str] = frozenset({"completed", "cancelled", "done"})
_TURN_STATUS_FAILED_OUTCOMES: frozenset[str] = frozenset({"error", "policy_denied"})


def is_user_turn_item(item: object) -> bool:
    """Return True for a native user message ``turn.item`` across all v2 harnesses."""
    if not isinstance(item, Mapping):
        return False
    if item.get("kind") == "user_message" or item.get("type") == "userMessage":
        return True
    return item.get("type") == "text" and item.get("role") == "user"


def _user_content_fingerprint(content: Sequence[Any]) -> tuple[str, int]:
    """Return ``(normalized_text, attachment_count)`` for normalized user content blocks."""
    texts: list[str] = []
    attachments = 0
    for block in content:
        if not isinstance(block, Mapping):
            continue
        btype = block.get("type")
        if btype in ("text", "input_text") and isinstance(block.get("text"), str):
            texts.append(block["text"])
        elif isinstance(btype, str):
            attachments += 1
    return ("\n".join(texts).strip(), attachments)


def _is_orphan_unknown_turn_status(event: Mapping[str, Any]) -> bool:
    """Return True when ``turn.status`` uses the sentinel ``unknown`` turn id for active state."""
    turn_id = event.get("turn_id")
    stripped = turn_id.strip() if isinstance(turn_id, str) else ""
    if stripped != "unknown":
        return False
    raw_status = str(event.get("status", ""))
    return (
        raw_status != "idle"
        and raw_status != "failed"
        and raw_status not in _TURN_STATUS_IDLE_OUTCOMES
        and raw_status not in _TURN_STATUS_FAILED_OUTCOMES
    )


def _normalize_turn_status(raw_status: str, turn_id: Any) -> str:
    """Normalize a daemon ``turn.status`` string onto a broker session status."""
    if raw_status in _BROKER_SESSION_STATUS_VALUES:
        return raw_status
    if raw_status in _TURN_STATUS_IDLE_OUTCOMES:
        return "idle"
    if raw_status in _TURN_STATUS_FAILED_OUTCOMES:
        return "failed"
    # Informational mid-turn statuses keep an active turn running instead of flipping idle.
    stripped_turn_id = turn_id.strip() if isinstance(turn_id, str) else ""
    if stripped_turn_id and stripped_turn_id != "unassigned":
        return "running"
    return "idle"


POLICY_ACTION_ALLOW = "POLICY_ACTION_ALLOW"
POLICY_ACTION_DENY = "POLICY_ACTION_DENY"

# All three M2 enforcement phases fail closed on errors, timeouts, or stalls.
HARNESSD_FAIL_CLOSED_PHASES: frozenset[str] = frozenset(
    {
        "PHASE_REQUEST",
        "PHASE_TOOL_CALL",
        "PHASE_TOOL_RESULT",
    }
)
_HARNESSD_FAIL_OPEN_PHASES: frozenset[str] = frozenset(
    {
        "PHASE_LLM_REQUEST",
        "PHASE_LLM_RESPONSE",
    }
)


@dataclass(frozen=True)
class ApprovalVerdict:
    """Verdict returned by the broker approval hook proxy."""

    action: ApprovalAction
    content: dict[str, Any] | None = None
    verdict_seq: int | None = None


class ApprovalProxy(Protocol):
    """Injectable broker approval proxy (e.g. ``/hooks/*-request`` long-poll)."""

    async def request_approval(
        self,
        session_id: str,
        elicitation_id: str,
        request_digest: str,
        params: dict[str, Any],
        *,
        turn_id: str | None = None,
    ) -> ApprovalVerdict: ...

    async def cancel_approval(
        self,
        session_id: str,
        elicitation_id: str,
        *,
        reason: str = "daemon_lost",
    ) -> None: ...


@dataclass(frozen=True)
class PolicyVerdict:
    """Verdict returned by the broker policy sidecar evaluator."""

    action: str
    reason: str | None = None
    data: dict[str, Any] | None = None


PolicyEvaluator = Callable[
    [str, str, str, dict[str, Any]],
    Awaitable[PolicyVerdict | Mapping[str, Any]],
]


@dataclass(frozen=True)
class RecoveryAdmissionResult:
    """Decision returned by ``POST /v1/sessions/{id}/recovery/admit``."""

    admitted: bool
    reason: str | None = None
    recovery_id: str | None = None


RecoveryAdmitter = Callable[
    [str, str | None, int],
    Awaitable[RecoveryAdmissionResult | bool | Mapping[str, Any]],
]

ColdResumeHandler = Callable[[str, str | None], Awaitable[None]]
SettingsAppliedHandler = Callable[[str, str | None, str | None], Awaitable[None] | None]
ModelReportPoster = Callable[[str, dict[str, Any]], Awaitable[None]]
SessionEventPoster = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any] | None]]


def _is_child_turn_status_event(event: Mapping[str, Any]) -> bool:
    """Return True if a ``turn.status`` event carries child/subagent attribution."""
    subagent_id = event.get("subagent_id")
    if isinstance(subagent_id, str) and subagent_id:
        return True
    detail = event.get("detail")
    if isinstance(detail, Mapping):
        child_session_id = detail.get("child_session_id")
        if isinstance(child_session_id, str) and child_session_id:
            return True
    raw_status = event.get("status")
    return isinstance(raw_status, str) and raw_status.startswith("child_")


@dataclass(frozen=True)
class ChildSessionsListing:
    """Result of enumerating a parent session's child sessions."""

    children: Sequence[Mapping[str, Any]]
    complete: bool = True


class _IncompleteChildListingError(RuntimeError):
    """Raised when child-session enumeration did not complete authoritatively."""


ChildSessionsLister = Callable[
    [str],
    Awaitable[ChildSessionsListing | Sequence[Mapping[str, Any]]],
]
ExternalSessionIdPoster = Callable[[str, str], Awaitable[bool | None]]

_HTTP_RETRY_BASE_S = 1.0
_HTTP_RETRY_MAX_S = 30.0
# About 13 minutes of plain 5xx answers before one event is given up.
_HTTP_MAX_RETRIES = 30
_MAX_PENDING_HTTP_EVENTS = 4096
_INDEFINITE_RETRY_HTTP_STATUSES: frozenset[int] = frozenset({408, 429, 502, 503, 504})
_EXTERNAL_SESSION_ID_RETRY_BASE_S = 1.0
_EXTERNAL_SESSION_ID_RETRY_MAX_S = 60.0
_EXTERNAL_SESSION_ID_EVENT_TYPES: frozenset[str] = frozenset(
    {"ready", "session.ready", "session.external_session_id", "turn.status"}
)
_EXTERNAL_SESSION_ID_ONLY_EVENT_TYPES: frozenset[str] = frozenset(
    {"ready", "session.ready", "session.external_session_id"}
)


@dataclass(frozen=True)
class CancelTurnResult:
    """Outcome of :meth:`HarnessdSessionBridge.cancel_turn`."""

    session_id: str
    turn_id: str | None
    stage: Literal["interrupted", "cancelled", "deadline_exceeded", "already_inactive"]
    emitted_synthetic_status: bool


@dataclass(frozen=True)
class DaemonLossOutcome:
    """Per-session settlement summary from :meth:`HarnessdSessionBridge.handle_daemon_lost`."""

    session_id: str
    cancelled_elicitation_ids: tuple[str, ...]
    emitted_failed_turn_id: str | None
    process_loss_count: int
    limit_exceeded: bool
    recovery_admitted: bool
    cold_resume_external_session_id: str | None


def default_policy_verdict_for_phase(
    phase: str,
    *,
    reason: str | None = None,
) -> PolicyVerdict:
    """Return the phase-aware fallback verdict when policy evaluation fails or times out.

    ``HARNESSD_FAIL_CLOSED_PHASES`` (``PHASE_REQUEST``, ``PHASE_TOOL_CALL``,
    ``PHASE_TOOL_RESULT``) and unknown phases fail CLOSED with ``POLICY_ACTION_DENY``.
    Only advisory LLM phases (``PHASE_LLM_REQUEST``, ``PHASE_LLM_RESPONSE``) fail
    OPEN with ``POLICY_ACTION_ALLOW``.
    """
    if phase in _HARNESSD_FAIL_OPEN_PHASES:
        return PolicyVerdict(action=POLICY_ACTION_ALLOW, reason=None)
    return PolicyVerdict(
        action=POLICY_ACTION_DENY,
        reason=reason or f"Policy evaluation unavailable; failing closed for {phase}.",
    )


def _has_non_empty_content(raw_content: Any) -> bool:
    """Return True if a Codex message ``content`` list has any non-empty payload."""
    if not isinstance(raw_content, list):
        return False
    for block in raw_content:
        if not isinstance(block, Mapping):
            continue
        text = block.get("text")
        if isinstance(text, str):
            if text.strip():
                return True
            continue
        if isinstance(block.get("type"), str):
            return True
    return False


def _is_empty_started_codex_message(raw_item: Any) -> bool:
    """Return True only for empty ``phase="started"`` Codex message placeholders."""
    if not isinstance(raw_item, Mapping) or raw_item.get("phase") != "started":
        return False
    if raw_item.get("type") not in ("agentMessage", "userMessage"):
        return False
    text = raw_item.get("text")
    if isinstance(text, str) and text.strip():
        return False
    return not _has_non_empty_content(raw_item.get("content"))


def _stable_codex_message_source_id(
    raw_item: Mapping[str, Any],
    *,
    source_id: str,
    turn_id: str | None,
    event_item_id: str | None = None,
) -> str:
    """Keep Codex message ``source_id`` stable across ``started`` and ``completed`` phases."""
    if raw_item.get("type") in ("agentMessage", "userMessage") and raw_item.get("phase") in (
        "started",
        "completed",
    ):
        for candidate in (raw_item.get("item_id"), raw_item.get("id"), event_item_id):
            if isinstance(candidate, str) and candidate.strip():
                item_id = candidate.strip()
                return f"{turn_id}:{item_id}" if isinstance(turn_id, str) and turn_id else item_id
        phase = str(raw_item["phase"])
        suffix = f":{phase}"
        if source_id.endswith(suffix) and len(source_id) > len(suffix):
            return source_id[: -len(suffix)]
    return source_id


def _strip_injected_fork_preamble(
    text: str,
    injected_prefix: str | None,
) -> tuple[str, bool]:
    """Remove only the exact fork-history prefix this runner added to the turn."""
    if not injected_prefix or not text.startswith(injected_prefix):
        return text, False
    return text[len(injected_prefix) :], True


def _normalize_codex_user_content(
    raw_content: Any,
    *,
    raw_text: Any = None,
    injected_fork_preamble: str | None = None,
) -> list[dict[str, Any]]:
    """Convert Codex ``userMessage`` content blocks to broker ``input_text`` blocks."""
    blocks: list[dict[str, Any]] = []
    checked_first_text = False
    # The runner hands over tuples, harnessd events carry lists.
    if isinstance(raw_content, (list, tuple)):
        for block in raw_content:
            if not isinstance(block, Mapping):
                continue
            btype = block.get("type")
            if btype in ("text", "input_text") and isinstance(block.get("text"), str):
                raw_block_text = block["text"]
                if not checked_first_text:
                    checked_first_text = True
                    text, did_strip = _strip_injected_fork_preamble(
                        raw_block_text, injected_fork_preamble
                    )
                    if did_strip and not text:
                        continue
                else:
                    text = raw_block_text
                blocks.append({"type": "input_text", "text": text})
            elif isinstance(btype, str):
                blocks.append(dict(block))
    if not blocks and isinstance(raw_text, str) and raw_text:
        text, _did_strip = _strip_injected_fork_preamble(raw_text, injected_fork_preamble)
        if text:
            blocks.append({"type": "input_text", "text": text})
    return blocks


_TEXT_DELTA_CHANNELS: frozenset[str] = frozenset({"text", "output_text", "output"})
_CODEX_TOOL_ITEM_TYPES: frozenset[str] = frozenset(
    {
        "commandExecution",
        "fileChange",
        "webSearch",
        "imageView",
        "imageGeneration",
        "mcpToolCall",
    }
)
_TERMINAL_TOOL_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled", "error"})
_MAX_BROKER_TURN_EDGE_ID_LENGTH = 128


def _clamp_identifier(value: str, max_len: int) -> str:
    """Deterministically clamp an identifier to *max_len* code points with a SHA-256 suffix."""
    if len(value) <= max_len:
        return value
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]
    suffix = f":{digest}"
    if max_len <= len(suffix):
        return digest[:max_len]
    return f"{value[: max_len - len(suffix)]}{suffix}"


def _stringify_json_compact(value: Any) -> str:
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value if value is not None else {}, separators=(",", ":"))
    except (TypeError, ValueError):
        return str(value)


def _strip_inline_image_data(value: Any) -> Any:
    if isinstance(value, list):
        return [_strip_inline_image_data(item) for item in value]
    if not isinstance(value, Mapping):
        return value
    if (
        value.get("type") == "image"
        and isinstance(value.get("source"), Mapping)
        and value["source"].get("type") == "base64"
    ):
        return {"type": "image", "omitted": True}
    return {k: _strip_inline_image_data(v) for k, v in value.items()}


def _claude_tool_result_output(raw_item: Mapping[str, Any]) -> str:
    content = raw_item.get("content")
    if content is not None:
        if isinstance(content, str):
            return content
        return _stringify_json_compact(_strip_inline_image_data(content))
    tool_use_result = raw_item.get("tool_use_result")
    if tool_use_result is None:
        tool_use_result = raw_item.get("toolUseResult")
    if tool_use_result is not None:
        if isinstance(tool_use_result, str):
            return tool_use_result
        return _stringify_json_compact(_strip_inline_image_data(tool_use_result))
    return ""


def _extract_mcp_output_text(raw_item: Mapping[str, Any]) -> str:
    err = raw_item.get("error")
    if err is not None:
        if isinstance(err, str):
            return err
        if isinstance(err, Mapping) and isinstance(err.get("message"), str):
            return err["message"]
        return _stringify_json_compact(err)
    result = raw_item.get("result")
    if result is None:
        return ""
    if isinstance(result, str):
        return result
    if isinstance(result, Mapping) and isinstance(result.get("content"), list):
        parts = [
            block["text"]
            for block in result["content"]
            if isinstance(block, Mapping)
            and block.get("type") == "text"
            and isinstance(block.get("text"), str)
        ]
        if parts:
            return "\n".join(parts)
    return _stringify_json_compact(result)


def _build_codex_tool_pair(
    raw_item: Mapping[str, Any],
) -> tuple[str, str, dict[str, Any], str] | None:
    """Return ``(call_id, name, arguments, output)`` for a completed Codex tool item."""
    call_id = raw_item.get("id") or raw_item.get("item_id")
    if not isinstance(call_id, str) or not call_id:
        return None
    item_type = raw_item.get("type")
    if item_type == "commandExecution":
        command = raw_item.get("command")
        if not isinstance(command, str) or not command:
            return None
        args: dict[str, Any] = {"command": command}
        cwd = raw_item.get("cwd")
        if isinstance(cwd, str) and cwd:
            args["cwd"] = cwd
        output_raw = raw_item.get("aggregatedOutput")
        output = output_raw if isinstance(output_raw, str) else ""
        exit_code = raw_item.get("exitCode")
        if isinstance(exit_code, int) and not isinstance(exit_code, bool) and exit_code != 0:
            suffix = f"[exit code: {exit_code}]"
            output = f"{output}\n{suffix}" if output else suffix
        return call_id, "shell", args, output
    if item_type == "fileChange":
        changes = raw_item.get("changes")
        if not isinstance(changes, list) or not changes:
            return None
        lines: list[str] = []
        for change in changes:
            if not isinstance(change, Mapping):
                continue
            kind_obj = change.get("kind")
            kind_type = kind_obj.get("type") if isinstance(kind_obj, Mapping) else None
            label = kind_type if isinstance(kind_type, str) and kind_type else "change"
            lines.append(f"{label} {change.get('path', '')}")
        return call_id, "apply_patch", {"changes": changes}, "\n".join(lines)
    if item_type == "webSearch":
        action = raw_item.get("action")
        raw_queries = action.get("queries") if isinstance(action, Mapping) else None
        queries = (
            [q for q in raw_queries if isinstance(q, str) and q]
            if isinstance(raw_queries, list)
            else []
        )
        query = raw_item.get("query")
        if not queries and isinstance(query, str) and query:
            queries = [query]
        if not queries:
            return None
        return call_id, "web_search", {"query": queries[0]}, "\n".join(queries)
    if item_type == "imageView":
        path = raw_item.get("path")
        if not isinstance(path, str) or not path:
            return None
        return call_id, "view_image", {"path": path}, path
    if item_type == "imageGeneration":
        status = raw_item.get("status")
        if not isinstance(status, str) or not status:
            return None
        args = {}
        revised = raw_item.get("revisedPrompt")
        if isinstance(revised, str) and revised:
            args["revised_prompt"] = revised
        lines = [f"status: {status}"]
        saved = raw_item.get("savedPath")
        if isinstance(saved, str) and saved:
            lines.append(f"saved to {saved}")
        return call_id, "generate_image", args, "\n".join(lines)
    if item_type == "mcpToolCall":
        tool = raw_item.get("tool")
        if not isinstance(tool, str) or not tool:
            return None
        server = raw_item.get("server")
        name = f"{server}__{tool}" if isinstance(server, str) and server else tool
        raw_args = raw_item.get("arguments")
        args = dict(raw_args) if isinstance(raw_args, Mapping) else {}
        return call_id, name, args, _extract_mcp_output_text(raw_item)
    return None


def _make_tool_pair_payloads(
    *,
    agent: str,
    call_id: str,
    name: str,
    arguments: Any,
    output: str,
    source_id: str,
    turn_id: str | None,
    response_id: str | None,
    include_output: bool,
) -> list[dict[str, Any]]:
    base_source = (
        source_id[: -len(":completed")] if source_id.endswith(":completed") else source_id
    )
    call_data: dict[str, Any] = {
        "item_type": "function_call",
        "item_data": {
            "agent": agent,
            "name": name,
            "arguments": _stringify_json_compact(arguments),
            "call_id": call_id,
        },
        "source_id": _clamp_identifier(f"{base_source}:call", 256),
    }
    if response_id is not None:
        call_data["response_id"] = response_id
    if isinstance(turn_id, str) and turn_id:
        call_data["turn_id"] = turn_id
    if not include_output:
        return [call_data]
    out_data: dict[str, Any] = {
        "item_type": "function_call_output",
        "item_data": {
            "call_id": call_id,
            "output": output,
        },
        "source_id": _clamp_identifier(f"{base_source}:output", 256),
    }
    if response_id is not None:
        out_data["response_id"] = response_id
    if isinstance(turn_id, str) and turn_id:
        out_data["turn_id"] = turn_id
    return [call_data, out_data]


def _normalize_turn_items_for_broker(
    raw_item: Mapping[str, Any],
    *,
    source_id: str,
    turn_id: str | None,
    event_item_id: str | None = None,
    harness: str | None = None,
    injected_fork_preamble: str | None = None,
) -> list[dict[str, Any]]:
    """Normalize an ACP, Codex, or Claude ``turn.item`` payload to ``omg-broker``'s schema.

    Payloads that already specify ``item_type`` and ``item_data`` pass through
    unchanged so M1 ``fake-harness-child`` and existing callers stay verbatim.
    """
    data: dict[str, Any] = dict(raw_item)
    cleaned_harness = harness.strip() if isinstance(harness, str) and harness.strip() else None
    if "item_type" in data and isinstance(data.get("item_data"), dict):
        data["source_id"] = _stable_codex_message_source_id(
            raw_item,
            source_id=source_id,
            turn_id=turn_id,
            event_item_id=event_item_id,
        )
        if isinstance(turn_id, str) and "turn_id" not in data:
            data["turn_id"] = turn_id
        return [data]

    canonical_harness = normalize_v2_harness_id(harness) if isinstance(harness, str) else None
    is_claude = canonical_harness == "claude" or source_id.startswith("claude:")
    kind = data.get("kind")
    item_type_tag = data.get("type")
    phase = data.get("phase")
    response_id = data.get("response_id")
    if not isinstance(response_id, str) or not response_id.strip():
        response_id = f"resp_{turn_id}" if isinstance(turn_id, str) and turn_id else None

    if isinstance(item_type_tag, str) and item_type_tag in _CODEX_TOOL_ITEM_TYPES:
        if phase == "started":
            return []
        pair = _build_codex_tool_pair(data)
        if pair is None:
            return []
        call_id, name, args, output = pair
        return _make_tool_pair_payloads(
            agent=cleaned_harness or "codex",
            call_id=call_id,
            name=name,
            arguments=args,
            output=output,
            source_id=source_id,
            turn_id=turn_id,
            response_id=response_id,
            include_output=True,
        )

    if item_type_tag == "slash_command":
        name = str(data.get("name", "")).strip() or "command"
        kind_val = data.get("kind") if data.get("kind") in ("skill", "command") else "command"
        item_data: dict[str, Any] = {
            "agent": str(data.get("agent") or cleaned_harness or "claude"),
            "kind": kind_val,
            "name": name,
            "arguments": str(data.get("arguments", "")),
        }
        if isinstance(data.get("output"), str):
            item_data["output"] = data["output"]
        normalized = {
            "item_type": "slash_command",
            "item_data": item_data,
            "source_id": _clamp_identifier(source_id, 256),
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        if isinstance(turn_id, str):
            normalized["turn_id"] = turn_id
        return [normalized]

    if item_type_tag == "tool_use":
        call_id = (
            data.get("tool_use_id")
            or data.get("id")
            or data.get("item_id")
            or event_item_id
            or source_id
        )
        raw_agent = data.get("agent")
        model = data.get("model")
        agent = (
            raw_agent
            if isinstance(raw_agent, str) and raw_agent
            else model
            if isinstance(model, str) and model
            else (cleaned_harness or "claude")
        )
        normalized: dict[str, Any] = {
            "item_type": "function_call",
            "item_data": {
                "agent": agent,
                "name": str(data.get("name", "")),
                "arguments": _stringify_json_compact(data.get("input", {})),
                "call_id": str(call_id),
            },
            "source_id": _clamp_identifier(source_id, 256),
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        if isinstance(turn_id, str):
            normalized["turn_id"] = turn_id
        return [normalized]

    if item_type_tag == "tool_result" or kind == "tool_result":
        call_id = (
            data.get("tool_use_id")
            or data.get("call_id")
            or data.get("item_id")
            or event_item_id
            or source_id
        )
        normalized = {
            "item_type": "function_call_output",
            "item_data": {
                "call_id": str(call_id),
                "output": _claude_tool_result_output(data),
            },
            "source_id": _clamp_identifier(source_id, 256),
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        if isinstance(turn_id, str):
            normalized["turn_id"] = turn_id
        return [normalized]

    if kind == "tool_call":
        status = data.get("status") if isinstance(data.get("status"), str) else None
        has_output = data.get("output") is not None or data.get("raw_output") is not None
        is_terminal = status is not None and status in _TERMINAL_TOOL_STATUSES
        if status is not None and not is_terminal and not has_output:
            return []
        call_id = (
            data.get("tool_call_id")
            or data.get("call_id")
            or data.get("id")
            or event_item_id
            or source_id
        )
        name = next(
            (
                str(candidate)
                for candidate in (data.get("name"), data.get("title"), data.get("tool_kind"))
                if isinstance(candidate, str) and candidate
            ),
            "tool",
        )
        raw_output = (
            data.get("output") if data.get("output") is not None else data.get("raw_output")
        )
        output_str = "" if raw_output is None else _stringify_json_compact(raw_output)
        raw_input = data.get("input")
        args_obj = (
            dict(raw_input)
            if isinstance(raw_input, Mapping)
            else ({"value": raw_input} if raw_input is not None else {})
        )
        raw_agent = data.get("agent")
        agent = (
            raw_agent
            if isinstance(raw_agent, str) and raw_agent
            else (canonical_harness or cleaned_harness or "opencode")
        )
        return _make_tool_pair_payloads(
            agent=agent,
            call_id=str(call_id),
            name=name,
            arguments=args_obj,
            output=output_str,
            source_id=source_id,
            turn_id=turn_id,
            response_id=response_id,
            include_output=is_terminal or has_output,
        )

    if kind == "assistant_message" or (
        item_type_tag == "text" and data.get("role") == "assistant"
    ):
        text = str(data.get("text", ""))
        model = data.get("model")
        raw_agent = data.get("agent")
        if is_claude:
            agent = (
                raw_agent
                if isinstance(raw_agent, str) and raw_agent
                else model
                if isinstance(model, str) and model
                else "claude"
            )
        else:
            agent = model if isinstance(model, str) and model else (cleaned_harness or "opencode")
        normalized = {
            "item_type": "message",
            "item_data": {
                "role": "assistant",
                "agent": agent,
                "content": [{"type": "output_text", "text": text}],
            },
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        data = normalized
    elif kind == "user_message" or (item_type_tag == "text" and data.get("role") == "user"):
        raw_text = data.get("text")
        if isinstance(raw_text, str):
            raw_text, _did_strip = _strip_injected_fork_preamble(raw_text, injected_fork_preamble)
        normalized = {
            "item_type": "message",
            "item_data": {
                "role": "user",
                "content": _normalize_codex_user_content(
                    data.get("content") or data.get("input_items"),
                    raw_text=raw_text,
                    injected_fork_preamble=injected_fork_preamble,
                ),
            },
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        data = normalized
    elif kind == "thinking" or item_type_tag == "thinking":
        raw_thinking = data.get("thinking")
        if not isinstance(raw_thinking, str):
            raw_thinking = data.get("text")
        thinking_text = raw_thinking if isinstance(raw_thinking, str) else ""
        raw_agent = data.get("agent")
        model = data.get("model")
        default_agent = (
            "claude" if is_claude else (canonical_harness or cleaned_harness or "opencode")
        )
        agent = (
            raw_agent
            if isinstance(raw_agent, str) and raw_agent
            else model
            if isinstance(model, str) and model
            else default_agent
        )
        normalized = {
            "item_type": "reasoning",
            "item_data": {
                "agent": agent,
                "summary": [],
                "content": [{"type": "reasoning_text", "text": thinking_text}],
            },
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        data = normalized
    elif item_type_tag == "agentMessage":
        raw_text = data.get("text")
        if isinstance(raw_text, str) and raw_text:
            content = [{"type": "output_text", "text": raw_text}]
        elif isinstance(data.get("content"), list) and data["content"]:
            content = [dict(block) for block in data["content"] if isinstance(block, Mapping)]
        else:
            content = [{"type": "output_text", "text": ""}]
        model = data.get("model")
        agent = model if isinstance(model, str) and model else (cleaned_harness or "codex")
        normalized = {
            "item_type": "message",
            "item_data": {
                "role": "assistant",
                "agent": agent,
                "content": content,
            },
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        data = normalized
    elif item_type_tag == "userMessage":
        normalized = {
            "item_type": "message",
            "item_data": {
                "role": "user",
                "content": _normalize_codex_user_content(
                    data.get("content"),
                    raw_text=data.get("text"),
                ),
            },
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        data = normalized
    elif isinstance(item_type_tag, str) and "phase" in data:
        normalized = {
            "item_type": "native_tool",
            "item_data": {"item": dict(raw_item)},
        }
        if response_id is not None:
            normalized["response_id"] = response_id
        data = normalized

    data["source_id"] = _stable_codex_message_source_id(
        raw_item,
        source_id=source_id,
        turn_id=turn_id,
        event_item_id=event_item_id,
    )
    if isinstance(turn_id, str) and "turn_id" not in data:
        data["turn_id"] = turn_id
    return [data]


@dataclass
class _UsageVector:
    uncached_input: int = 0
    output: int = 0
    cache_read: int = 0
    cache_write: int = 0
    cost: float = 0.0


def _non_neg_int_value(value: Any, default: int = 0) -> int:
    if isinstance(value, bool) or value is None:
        return default
    if isinstance(value, int):
        return value if value >= 0 else default
    if isinstance(value, float) and value.is_integer() and value >= 0:
        return int(value)
    return default


def _non_neg_float_value(value: Any, default: float = 0.0) -> float:
    if isinstance(value, bool) or value is None:
        return default
    if isinstance(value, (int, float)):
        val = float(value)
        if val == val and val not in (float("inf"), float("-inf")) and val >= 0.0:
            return val
    return default


def _infer_input_includes_cache_read(
    event: Mapping[str, Any],
    raw_input: int,
    raw_cache_read: int,
    harness: str | None,
) -> bool:
    explicit = event.get("input_includes_cache_read")
    if isinstance(explicit, bool):
        return explicit
    if raw_input < raw_cache_read:
        return False
    canonical = normalize_v2_harness_id(harness) if isinstance(harness, str) else None
    if canonical == "claude":
        return False
    return True


def _infer_usage_scope(
    event: Mapping[str, Any], harness: str | None
) -> Literal["per_model", "session"]:
    explicit = event.get("usage_scope")
    if explicit in ("per_model", "session"):
        return explicit
    canonical = normalize_v2_harness_id(harness) if isinstance(harness, str) else None
    if canonical in ("codex", "opencode", "acp", "agy", "cursor", "deepseek"):
        return "session"
    return "per_model"


def _normalize_usage_vector(
    raw_input: int,
    raw_output: int,
    raw_cache_read: int,
    raw_cache_write: int,
    raw_cost: float,
    *,
    input_includes_cache_read: bool,
) -> _UsageVector:
    if input_includes_cache_read:
        cache_read = min(raw_cache_read, raw_input)
        return _UsageVector(
            uncached_input=raw_input - cache_read,
            output=raw_output,
            cache_read=cache_read,
            cache_write=raw_cache_write,
            cost=raw_cost,
        )
    return _UsageVector(
        uncached_input=raw_input,
        output=raw_output,
        cache_read=raw_cache_read,
        cache_write=raw_cache_write,
        cost=raw_cost,
    )


class SessionUsageAccumulator:
    """Tracks monotonic session-wide cumulative usage across models.

    The broker treats ``cumulative_*`` fields on ``external_session_usage`` as
    session-wide running totals and attributes the positive step from its
    stored baseline to ``event.model``. This accumulator converts per-model
    cumulative reports (Claude) and session-wide reports (Codex/ACP) into a
    single monotonic session-wide running total with ``cumulative_input_tokens``
    always inclusive of ``cumulative_cache_read_input_tokens``.
    """

    def __init__(self) -> None:
        self._by_model: dict[str, _UsageVector] = {}
        self._session_total = _UsageVector()

    def seed_model_usage(self, usage_by_model: Mapping[str, Mapping[str, Any]]) -> None:
        """Seed per-model high-water marks from a broker ``usage_by_model`` snapshot."""
        rebuilt = _UsageVector()
        for model, raw in usage_by_model.items():
            if not isinstance(model, str) or not model or not isinstance(raw, Mapping):
                continue
            raw_in = _non_neg_int_value(raw.get("input_tokens"))
            raw_out = _non_neg_int_value(raw.get("output_tokens"))
            raw_cr = _non_neg_int_value(
                raw.get("cache_read_input_tokens", raw.get("cache_read_tokens"))
            )
            raw_cc = _non_neg_int_value(
                raw.get("cache_creation_input_tokens", raw.get("cache_write_tokens"))
            )
            raw_cost = _non_neg_float_value(raw.get("total_cost_usd", raw.get("cost_usd")))
            vec = _normalize_usage_vector(
                raw_in,
                raw_out,
                raw_cr,
                raw_cc,
                raw_cost,
                input_includes_cache_read=bool(raw.get("input_includes_cache_read", False)),
            )
            prev = self._by_model.get(model, _UsageVector())
            merged = _UsageVector(
                uncached_input=max(prev.uncached_input, vec.uncached_input),
                output=max(prev.output, vec.output),
                cache_read=max(prev.cache_read, vec.cache_read),
                cache_write=max(prev.cache_write, vec.cache_write),
                cost=max(prev.cost, vec.cost),
            )
            self._by_model[model] = merged
            rebuilt.uncached_input += merged.uncached_input
            rebuilt.output += merged.output
            rebuilt.cache_read += merged.cache_read
            rebuilt.cache_write += merged.cache_write
            rebuilt.cost += merged.cost
        self._session_total = _UsageVector(
            uncached_input=max(self._session_total.uncached_input, rebuilt.uncached_input),
            output=max(self._session_total.output, rebuilt.output),
            cache_read=max(self._session_total.cache_read, rebuilt.cache_read),
            cache_write=max(self._session_total.cache_write, rebuilt.cache_write),
            cost=max(self._session_total.cost, rebuilt.cost),
        )

    def apply(
        self,
        event: Mapping[str, Any],
        *,
        harness: str | None = None,
    ) -> tuple[bool, dict[str, int | float]]:
        """Fold one ``usage.report`` event and return ``(advanced, cumulative_fields)``."""
        raw_in = _non_neg_int_value(
            event.get("cumulative_input_tokens", event.get("input_tokens"))
        )
        raw_out = _non_neg_int_value(
            event.get("cumulative_output_tokens", event.get("output_tokens"))
        )
        raw_cr = _non_neg_int_value(
            event.get("cumulative_cache_read_input_tokens", event.get("cache_read_tokens"))
        )
        raw_cc = _non_neg_int_value(
            event.get(
                "cumulative_cache_creation_input_tokens",
                event.get("cache_write_tokens"),
            )
        )
        raw_cost = _non_neg_float_value(event.get("cumulative_cost_usd", event.get("cost_usd")))
        input_includes_cr = _infer_input_includes_cache_read(event, raw_in, raw_cr, harness)
        scope = _infer_usage_scope(event, harness)
        incoming = _normalize_usage_vector(
            raw_in,
            raw_out,
            raw_cr,
            raw_cc,
            raw_cost,
            input_includes_cache_read=input_includes_cr,
        )

        advanced = False
        if scope == "session":
            next_total = _UsageVector(
                uncached_input=max(self._session_total.uncached_input, incoming.uncached_input),
                output=max(self._session_total.output, incoming.output),
                cache_read=max(self._session_total.cache_read, incoming.cache_read),
                cache_write=max(self._session_total.cache_write, incoming.cache_write),
                cost=max(self._session_total.cost, incoming.cost),
            )
            advanced = (
                next_total.uncached_input > self._session_total.uncached_input
                or next_total.output > self._session_total.output
                or next_total.cache_read > self._session_total.cache_read
                or next_total.cache_write > self._session_total.cache_write
                or next_total.cost > self._session_total.cost
            )
            self._session_total = next_total
        else:
            raw_model = event.get("model")
            model = raw_model if isinstance(raw_model, str) else ""
            prev = self._by_model.get(model, _UsageVector())
            next_model = _UsageVector(
                uncached_input=max(prev.uncached_input, incoming.uncached_input),
                output=max(prev.output, incoming.output),
                cache_read=max(prev.cache_read, incoming.cache_read),
                cache_write=max(prev.cache_write, incoming.cache_write),
                cost=max(prev.cost, incoming.cost),
            )
            d_in = max(0, next_model.uncached_input - prev.uncached_input)
            d_out = max(0, next_model.output - prev.output)
            d_cr = max(0, next_model.cache_read - prev.cache_read)
            d_cc = max(0, next_model.cache_write - prev.cache_write)
            d_cost = max(0.0, next_model.cost - prev.cost)
            advanced = d_in > 0 or d_out > 0 or d_cr > 0 or d_cc > 0 or d_cost > 0
            if advanced:
                self._by_model[model] = next_model
                self._session_total = _UsageVector(
                    uncached_input=self._session_total.uncached_input + d_in,
                    output=self._session_total.output + d_out,
                    cache_read=self._session_total.cache_read + d_cr,
                    cache_write=self._session_total.cache_write + d_cc,
                    cost=self._session_total.cost + d_cost,
                )

        return advanced, {
            "cumulative_input_tokens": (
                self._session_total.uncached_input + self._session_total.cache_read
            ),
            "cumulative_output_tokens": self._session_total.output,
            "cumulative_cache_read_input_tokens": self._session_total.cache_read,
            "cumulative_cache_creation_input_tokens": self._session_total.cache_write,
            "cumulative_cost_usd": self._session_total.cost,
        }


def _failure_fields(
    error: dict[str, Any],
    *,
    input_id: str | None = None,
) -> dict[str, Any]:
    """Return the status fields that carry a failed turn's reason.

    The broker shows the user ``output``, as the v1 forwarders send it. Without it the
    reason is lost, or replaced with the assistant's last message for Codex.
    """
    err = dict(error)
    if input_id is not None:
        err.setdefault("input_id", input_id)
    fields: dict[str, Any] = {"error": err}
    message = error.get("message")
    if isinstance(message, str) and message.strip():
        fields["output"] = message
    if error.get("code") == "authentication_required":
        fields["reauth_required"] = True
    return fields


def translate_session_events(
    envelope: SessionEventEnvelope,
    *,
    harness: str | None = None,
    usage_accumulator: SessionUsageAccumulator | None = None,
    injected_fork_preamble: str | None = None,
    turn_input_id: str | None = None,
) -> list[dict[str, Any]]:
    """Translate a daemon ``session.event`` into zero or more broker ``event.batch`` payloads."""
    event = envelope.event
    event_type = envelope.event_type

    if event_type == "turn.item":
        source_id = event.get("source_id")
        if not isinstance(source_id, str) or not source_id:
            return []
        raw_item = event.get("item")
        if _is_empty_started_codex_message(raw_item):
            return []
        turn_id = event.get("turn_id")
        event_item_id = event.get("item_id")
        effective_harness = harness
        if not (isinstance(effective_harness, str) and effective_harness.strip()):
            raw_harness = event.get("harness")
            if isinstance(raw_harness, str) and raw_harness.strip():
                effective_harness = raw_harness
        items = _normalize_turn_items_for_broker(
            raw_item if isinstance(raw_item, Mapping) else {},
            source_id=source_id,
            turn_id=turn_id if isinstance(turn_id, str) else None,
            event_item_id=event_item_id if isinstance(event_item_id, str) else None,
            harness=effective_harness,
            injected_fork_preamble=injected_fork_preamble,
        )
        return [{"type": "external_conversation_item", "data": data} for data in items]

    if event_type == "turn.delta":
        channel = event.get("channel")
        if isinstance(channel, str) and channel and channel not in _TEXT_DELTA_CHANNELS:
            return []
        delta_data: dict[str, Any] = {"delta": str(event.get("delta", ""))}
        if isinstance(event.get("turn_id"), str):
            delta_data["turn_id"] = event["turn_id"]
        message_id = next(
            (
                candidate
                for candidate in (
                    event.get("message_id"),
                    event.get("item_id"),
                    event.get("turn_id"),
                )
                if isinstance(candidate, str) and candidate
            ),
            None,
        )
        if message_id is not None:
            delta_data["message_id"] = message_id
        if isinstance(event.get("item_id"), str):
            delta_data["item_id"] = event["item_id"]
        if isinstance(channel, str):
            delta_data["channel"] = channel
        return [{"type": "external_output_text_delta", "data": delta_data}]

    if event_type == "turn.status":
        raw_subagent_id = event.get("subagent_id")
        if not (
            isinstance(raw_subagent_id, str) and raw_subagent_id
        ) and _is_child_turn_status_event(event):
            return []
        if _is_orphan_unknown_turn_status(event):
            return []
        raw_status = str(event.get("status", "running"))
        normalized = _normalize_turn_status(raw_status, event.get("turn_id"))
        status_data: dict[str, Any] = {"status": normalized}
        if normalized != raw_status:
            status_data["turn_outcome"] = raw_status
        if isinstance(event.get("turn_id"), str):
            status_data["turn_id"] = event["turn_id"]
        if isinstance(event.get("turn_edge_id"), str):
            status_data["turn_edge_id"] = event["turn_edge_id"]
        if isinstance(event.get("detail"), dict):
            status_data["detail"] = dict(event["detail"])
        return [{"type": "external_session_status", "data": status_data}]

    if event_type == "turn.done":
        raw_status = str(event.get("status", "completed"))
        broker_status = "failed" if raw_status == "failed" else "idle"
        done_data: dict[str, Any] = {
            "status": broker_status,
            "turn_outcome": raw_status,
            "turn_id": str(event.get("turn_id", "")),
            "turn_edge_id": str(event.get("turn_edge_id", "")),
        }
        if raw_status == "completed":
            done_data["turn_completed"] = True
        if isinstance(event.get("error"), dict):
            done_data.update(_failure_fields(event["error"], input_id=turn_input_id))
        return [{"type": "external_session_status", "data": done_data}]

    if event_type == "turn.cancelled":
        turn_id = str(event.get("turn_id", ""))
        turn_edge_id = str(event.get("turn_edge_id", ""))
        cancel_data: dict[str, Any] = {
            "status": "idle",
            "cancelled": True,
            "turn_outcome": "cancelled",
            "turn_id": turn_id,
            "turn_edge_id": turn_edge_id,
        }
        if isinstance(event.get("reason"), str):
            cancel_data["reason"] = event["reason"]
        marker_source_id = _clamp_identifier(
            f"interrupt:{turn_id or turn_edge_id or 'unknown'}",
            256,
        )
        marker_item: dict[str, Any] = {
            "type": "external_conversation_item",
            "data": {
                "item_type": "message",
                "item_data": {
                    "role": "user",
                    "content": [{"type": "input_text", "text": "[Request interrupted by user]"}],
                },
                "source_id": marker_source_id,
                **({"turn_id": turn_id, "response_id": f"resp_{turn_id}"} if turn_id else {}),
            },
        }
        return [marker_item, {"type": "external_session_status", "data": cancel_data}]

    if event_type == "session.model_reported":
        model = event.get("model")
        if not isinstance(model, str) or not model.strip() or model == "<synthetic>":
            return []
        return [
            {
                "type": "external_model_change",
                "data": {
                    "model": model,
                    "switched": bool(event.get("switched", False)),
                },
            }
        ]

    if event_type == "usage.report":
        cumulative = bool(event.get("cumulative", True))
        input_tokens = _non_neg_int_value(event.get("input_tokens"))
        output_tokens = _non_neg_int_value(event.get("output_tokens"))
        cache_read_tokens = _non_neg_int_value(event.get("cache_read_tokens"))
        cache_write_tokens = _non_neg_int_value(event.get("cache_write_tokens"))
        cost_usd = _non_neg_float_value(event.get("cost_usd"))
        usage_seq = _non_neg_int_value(event.get("usage_seq"))
        model = str(event.get("model", ""))
        context_tokens = event.get("context_tokens")
        has_context_tokens = (
            isinstance(context_tokens, int)
            and not isinstance(context_tokens, bool)
            and context_tokens >= 0
        )
        context_window = event.get("context_window")
        has_context_window = (
            isinstance(context_window, int)
            and not isinstance(context_window, bool)
            and context_window > 0
        )
        usage_data: dict[str, Any] = {
            "usage_seq": usage_seq,
            "model": model,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cache_read_tokens": cache_read_tokens,
            "cache_write_tokens": cache_write_tokens,
            "cost_usd": cost_usd,
            "cumulative": cumulative,
        }
        if cumulative:
            if usage_accumulator is not None:
                advanced, totals = usage_accumulator.apply(event, harness=harness)
                if not advanced and not has_context_tokens and not has_context_window:
                    return []
                if advanced:
                    usage_data.update(totals)
            else:
                includes_cr = _infer_input_includes_cache_read(
                    event, input_tokens, cache_read_tokens, harness
                )
                effective_input = input_tokens if includes_cr else input_tokens + cache_read_tokens
                effective_cache_read = (
                    min(cache_read_tokens, input_tokens) if includes_cr else cache_read_tokens
                )
                usage_data["cumulative_input_tokens"] = effective_input
                usage_data["cumulative_output_tokens"] = output_tokens
                usage_data["cumulative_cache_read_input_tokens"] = effective_cache_read
                usage_data["cumulative_cache_creation_input_tokens"] = cache_write_tokens
                usage_data["cumulative_cost_usd"] = cost_usd
        if has_context_tokens:
            usage_data["context_tokens"] = context_tokens
        if has_context_window:
            usage_data["context_window"] = context_window
        raw_edge_id = event.get("turn_edge_id")
        if isinstance(raw_edge_id, str) and raw_edge_id.strip():
            edge_id = raw_edge_id.strip()
            model_trimmed = model.strip()
            if model_trimmed and not edge_id.endswith(f":{model_trimmed}"):
                edge_id = f"{edge_id}:{model_trimmed}"
            if usage_seq >= 0 and not edge_id.endswith(f":seq{usage_seq}"):
                edge_id = f"{edge_id}:seq{usage_seq}"
            usage_data["turn_edge_id"] = _clamp_identifier(
                edge_id, _MAX_BROKER_TURN_EDGE_ID_LENGTH
            )
        if "reconciled" in event:
            usage_data["reconciled"] = bool(event["reconciled"])
        return [{"type": "external_session_usage", "data": usage_data}]

    return []


def translate_session_event(
    envelope: SessionEventEnvelope,
    *,
    harness: str | None = None,
) -> dict[str, Any] | None:
    """Translate a daemon ``session.event`` into a single broker ``event.batch`` payload.

    Returns ``None`` for control/sidecar/PTY events or skipped items. Prefer
    :func:`translate_session_events` when a single event may expand into a tool
    call/output pair.
    """
    events = translate_session_events(envelope, harness=harness)
    return events[0] if events else None


class AckFloorTracker:
    """Tracks per-session monotonic ``seq`` commits as coalesced ranges."""

    def __init__(self, initial_floor: int = 0) -> None:
        self.floor = initial_floor
        self.acked_floor = initial_floor
        self._uncommitted: set[int] = set()
        # Sorted, disjoint, non-adjacent inclusive intervals strictly above floor + 1.
        self._committed_ranges: list[tuple[int, int]] = []

    def _is_in_committed_ranges(self, seq: int) -> bool:
        ranges = self._committed_ranges
        idx = bisect_right(ranges, seq, key=lambda item: item[0]) - 1
        return idx >= 0 and ranges[idx][0] <= seq <= ranges[idx][1]

    def _advance_floor(self) -> None:
        while self._committed_ranges and self._committed_ranges[0][0] <= self.floor + 1:
            _, hi = self._committed_ranges.pop(0)
            if hi > self.floor:
                self.floor = hi
                self._uncommitted = {seq for seq in self._uncommitted if seq > self.floor}

    def _add_committed_range(self, lo: int, hi: int) -> None:
        if hi <= self.floor:
            return
        if lo <= self.floor:
            lo = self.floor + 1
        if lo > hi:
            return
        ranges = self._committed_ranges
        idx = bisect_left(ranges, lo, key=lambda item: item[0])
        if idx > 0 and ranges[idx - 1][1] + 1 >= lo:
            idx -= 1
            lo = ranges[idx][0]
            hi = max(hi, ranges[idx][1])
            end = idx + 1
        else:
            end = idx
        while end < len(ranges) and ranges[end][0] <= hi + 1:
            hi = max(hi, ranges[end][1])
            end += 1
        ranges[idx:end] = [(lo, hi)]
        self._advance_floor()

    def seed_floor(self, ack_floor: int) -> None:
        """Raise the known durable floor after ``session.open`` or ``session.attach``."""
        if ack_floor > self.floor:
            self.floor = ack_floor
        if ack_floor > self.acked_floor:
            self.acked_floor = ack_floor
        self._uncommitted = {seq for seq in self._uncommitted if seq > self.floor}
        self._advance_floor()

    def register(self, seq: int) -> bool:
        """Track *seq* as uncommitted if it is strictly above the current committed floor."""
        if seq <= self.floor or self._is_in_committed_ranges(seq):
            return False
        self._uncommitted.add(seq)
        return True

    def mark_committed(self, seq: int) -> int:
        """Mark *seq* committed and return the highest contiguous committed floor."""
        if seq <= self.floor:
            return self.floor
        self._uncommitted.discard(seq)
        self._add_committed_range(seq, seq)
        return self.floor

    def mark_internal_gap(
        self,
        start_seq: int,
        end_seq: int,
        *,
        blocked_until: int = 0,
    ) -> int:
        """Close non-stream journal gaps (e.g. internal ``*.verdict`` records).

        ``omg-harnessd`` allocates monotonic ``seq`` numbers for internal-only journal
        records (``approval.verdict``, ``approval.cancel``, ``policy.verdict``) that are
        never emitted as UDS ``session.event`` notifications. Only sequences absent from
        ``_uncommitted`` and strictly above ``blocked_until`` are closed, so neither earlier
        uncommitted stream events nor an unreplayed reopen tail can ever be skipped.
        """
        if blocked_until > self.floor:
            return self.floor
        lower = max(start_seq, self.floor + 1, blocked_until + 1)
        upper = end_seq - 1
        if lower > upper:
            return self.floor
        blockers = sorted(seq for seq in self._uncommitted if lower <= seq <= upper)
        cursor = lower
        for blocker in blockers:
            if cursor < blocker:
                self._add_committed_range(cursor, blocker - 1)
            cursor = blocker + 1
        if cursor <= upper:
            self._add_committed_range(cursor, upper)
        return self.floor

    def is_committed(self, seq: int) -> bool:
        """Return whether *seq* is already committed at or above the contiguous floor."""
        return seq <= self.floor or self._is_in_committed_ranges(seq)

    def has_uncommitted(self) -> bool:
        """Return whether any tracked ``seq`` above ``floor`` is still uncommitted."""
        return bool(self._uncommitted or self._committed_ranges)


@dataclass
class _TrackedBrokerEvent:
    seq: int
    payload: dict[str, Any]


def _http_status_code(exc: BaseException) -> int | None:
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int) and not isinstance(status, bool):
        return status
    return None


def _is_permanent_http_error(exc: BaseException) -> bool:
    """Return True for non-retryable 4xx HTTP errors (excluding 408 and 429)."""
    status = _http_status_code(exc)
    return status is not None and 400 <= status < 500 and status not in (408, 429)


def _is_indefinite_retry_http_error(exc: BaseException) -> bool:
    """Return True for network/timeout errors, 408/429/502/503/504, and incomplete listings."""
    if isinstance(exc, (TimeoutError, ConnectionError, _IncompleteChildListingError)):
        return True
    if isinstance(exc, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)):
        return True
    status = _http_status_code(exc)
    return status in _INDEFINITE_RETRY_HTTP_STATUSES


def _extract_subagent_id_from_child_summary(child: Mapping[str, Any]) -> str | None:
    """Extract the native sub-agent id from a broker ``child_sessions`` summary."""
    labels = child.get("labels")
    if not isinstance(labels, Mapping):
        return None
    for key in (
        "omnigent.claude_native.subagent_id",
        "omnigent.codex_native.subagent_thread_id",
        "omnigent.antigravity_native.subagent_cascade_id",
    ):
        value = labels.get(key)
        if isinstance(value, str) and value:
            return value
    return None


@dataclass
class _PendingHttpEvent:
    """One ordered per-session HTTP delivery operation."""

    seq: int | None
    kind: str
    run: Callable[[], Awaitable[bool]]
    payload: dict[str, Any] | None = None
    subagent_id: str | None = None
    on_permanent_drop: Callable[[], Awaitable[None]] | None = None
    attempts: int = 0
    rejected_attempts: int = 0  # answers that count towards giving the event up
    next_retry_at: float = 0.0


@dataclass
class _OpenApproval:
    elicitation_id: str
    request_digest: str
    turn_id: str | None = None
    task: asyncio.Task[None] | None = None
    pending_seqs: set[int] = field(default_factory=set)


@dataclass
class _OpenPolicy:
    evaluation_id: str
    phase: str
    turn_id: str | None = None
    task: asyncio.Task[None] | None = None
    pending_seqs: set[int] = field(default_factory=set)


@dataclass
class SessionBridgeState:
    """Per-session bridge bookkeeping."""

    session_id: str
    harness: str | None = None
    cwd: str | None = None
    external_session_id: str | None = None
    active_turn_id: str | None = None
    pending_start_turn_ids: set[str] = field(default_factory=set)
    # In-memory only: after a runner restart during a turn the id is missing ("unconfirmed").
    turn_input_ids: dict[str, str] = field(default_factory=dict)
    pending_turn_input_id_pops: dict[int, str] = field(default_factory=dict)
    settled_before_start_turn_ids: set[str] = field(default_factory=set)
    settled_lost_turn_ids: deque[str] = field(default_factory=lambda: deque(maxlen=16))
    status: str = "idle"
    process_loss_count: int = 0
    latest_seq: int = 0
    last_stream_seq: int = 0
    highest_stream_seq_seen: int = 0
    unreplayed_tail_until: int = 0
    open_in_flight: int = 0
    buffered_open_events: list[SessionEventEnvelope] = field(default_factory=list)
    last_usage: UsageSnapshot | None = None
    usage_accumulator: SessionUsageAccumulator = field(default_factory=SessionUsageAccumulator)
    injected_fork_preambles: dict[str, str] = field(default_factory=dict)
    persisted_user_message_sources: set[str] = field(default_factory=set)
    persisted_user_message_fingerprints: deque[tuple[str, str, int]] = field(
        default_factory=lambda: deque(maxlen=8)
    )
    effort_cleared_reported: bool = False
    halted: bool = False
    halted_reason: str | None = None
    ack_tracker: AckFloorTracker = field(default_factory=AckFloorTracker)
    last_broker_committed_seq: int = 0
    ack_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    pending_forward_seqs: set[int] = field(default_factory=set)
    submitted_by_id: dict[int, int] = field(default_factory=dict)
    submitted_fifo: deque[_TrackedBrokerEvent] = field(default_factory=deque)
    remaining_events_by_seq: dict[int, int] = field(default_factory=dict)
    forward_queue: asyncio.Queue[list[tuple[int, dict[str, Any], str | None]] | None] = field(
        default_factory=asyncio.Queue
    )
    forward_task: asyncio.Task[None] | None = None
    turn_unwind_events: dict[str | None, asyncio.Event] = field(default_factory=dict)
    subagent_child_ids: dict[str, str] = field(default_factory=dict)
    pending_child_events: dict[str, deque[SessionEventEnvelope]] = field(default_factory=dict)
    child_events_overflowed: bool = False
    last_item_id: str | None = None
    model_options: list[dict[str, Any]] = field(default_factory=list)
    slash_commands: list[dict[str, Any]] = field(default_factory=list)
    http_queue: deque[_PendingHttpEvent] = field(default_factory=deque)
    http_queued_seqs: set[int] = field(default_factory=set)
    http_queue_overflowed: bool = False
    http_task: asyncio.Task[None] | None = None
    http_wake: asyncio.Event = field(default_factory=asyncio.Event)
    http_idle: asyncio.Event = field(default_factory=asyncio.Event)
    http_retry_active: bool = False
    http_resolve_inflight: bool = False
    observed_external_session_id: str | None = None
    reported_external_session_id: str | None = None
    rejected_external_session_ids: set[str] = field(default_factory=set)
    pending_external_session_id: str | None = None
    external_session_id_failures: int = 0
    external_session_id_retry_at: float = 0.0

    def __post_init__(self) -> None:
        self.http_idle.set()

    @property
    def pending_model_reports(self) -> list[tuple[int, dict[str, Any]]]:
        """Read-only view of queued HTTP ``external_model_change`` entries."""
        return [
            (item.seq, item.payload)
            for item in self.http_queue
            if item.kind == "model_report" and item.seq is not None and item.payload is not None
        ]

    def resume_external_session_id(self, fallback: str | None = None) -> str | None:
        """Return the preferred non-rejected external session id for resume."""
        if (
            self.reported_external_session_id
            and self.reported_external_session_id not in self.rejected_external_session_ids
        ):
            return self.reported_external_session_id
        if (
            self.external_session_id
            and self.external_session_id not in self.rejected_external_session_ids
            and self.external_session_id != self.pending_external_session_id
        ):
            return self.external_session_id
        if fallback and fallback not in self.rejected_external_session_ids:
            return fallback
        return None


async def _await_any(awaitable: Awaitable[Any]) -> Any:
    return await awaitable


async def _await_rpc_and_unwind(
    rpc_coro: Awaitable[Any],
    unwind_event: asyncio.Event,
    deadline: float,
    *,
    clock: Callable[[], float],
    sleep: Callable[[float], Awaitable[None]],
) -> Literal["unwound", "timed_out"]:
    """Race *rpc_coro* and *unwind_event* against *deadline* using injected clock/sleep."""
    rpc_task: asyncio.Task[Any] = asyncio.create_task(_await_any(rpc_coro))
    unwind_task: asyncio.Task[bool] = asyncio.create_task(unwind_event.wait())
    remaining = max(0.0, deadline - clock())
    timer_task: asyncio.Task[Any] = asyncio.create_task(_await_any(sleep(remaining)))
    rpc_completed = False
    try:
        while True:
            if unwind_event.is_set():
                return "unwound"
            active: set[asyncio.Task[Any]] = {unwind_task, timer_task}
            if not rpc_completed:
                active.add(rpc_task)
            done, _pending = await asyncio.wait(
                active,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if unwind_task in done:
                return "unwound"
            if not rpc_completed and rpc_task in done:
                rpc_completed = True
                rpc_task.result()
                if timer_task in done:
                    return "timed_out"
                continue
            if timer_task in done:
                return "timed_out"
    finally:
        for task in (rpc_task, unwind_task, timer_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(rpc_task, unwind_task, timer_task, return_exceptions=True)


def _normalize_policy_verdict(
    raw: PolicyVerdict | Mapping[str, Any],
    phase: str,
) -> PolicyVerdict:
    if isinstance(raw, PolicyVerdict):
        if not raw.action:
            return default_policy_verdict_for_phase(phase)
        return raw
    action = raw.get("action")
    if not isinstance(action, str) or not action:
        action = raw.get("result")
    if not isinstance(action, str) or not action:
        return default_policy_verdict_for_phase(phase)
    reason = raw.get("reason")
    data = raw.get("data")
    return PolicyVerdict(
        action=action,
        reason=str(reason) if isinstance(reason, str) else None,
        data=dict(data) if isinstance(data, Mapping) else None,
    )


def _normalize_recovery_admission(
    raw: RecoveryAdmissionResult | bool | Mapping[str, Any],
) -> RecoveryAdmissionResult:
    if isinstance(raw, RecoveryAdmissionResult):
        return raw
    if isinstance(raw, bool):
        return RecoveryAdmissionResult(admitted=raw)
    admitted = raw.get("admitted") is True
    reason = raw.get("reason")
    recovery_id = raw.get("recovery_id")
    return RecoveryAdmissionResult(
        admitted=admitted,
        reason=str(reason) if isinstance(reason, str) else None,
        recovery_id=str(recovery_id) if isinstance(recovery_id, str) else None,
    )


class HarnessdSessionBridge:
    """Bridges ``omg-harnessd`` UDS sessions onto Python runner broker primitives."""

    def __init__(
        self,
        client: HarnessdClient,
        dispatcher: RunnerEventDispatcher,
        *,
        approval_proxy: ApprovalProxy | None = None,
        policy_evaluator: PolicyEvaluator | None = None,
        admit_recovery: RecoveryAdmitter | None = None,
        cold_resume_handler: ColdResumeHandler | None = None,
        on_settings_applied: SettingsAppliedHandler | None = None,
        model_report_poster: ModelReportPoster | None = None,
        session_event_poster: SessionEventPoster | None = None,
        child_sessions_lister: ChildSessionsLister | None = None,
        external_session_id_poster: ExternalSessionIdPoster | None = None,
        pty_proxy: HarnessdPtyProxy | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        interrupt_window_s: float = CANCEL_INTERRUPT_WINDOW_S,
        hard_cancel_deadline_s: float = CANCEL_HARD_DEADLINE_S,
        policy_timeout_s: float | None = None,
        policy_eval_timeout_s: float | None = None,
        http_retry_base_s: float = _HTTP_RETRY_BASE_S,
        http_retry_max_s: float = _HTTP_RETRY_MAX_S,
        http_max_retries: int = _HTTP_MAX_RETRIES,
        max_pending_http_events: int = _MAX_PENDING_HTTP_EVENTS,
        auto_handle_disconnect: bool = False,
    ) -> None:
        if policy_eval_timeout_s is not None and policy_timeout_s is not None:
            raise ValueError("Pass only one of policy_eval_timeout_s or policy_timeout_s")
        self._client = client
        self._dispatcher = dispatcher
        self._approval_proxy = approval_proxy
        self._policy_evaluator = policy_evaluator
        self._admit_recovery = admit_recovery
        self._cold_resume_handler = cold_resume_handler
        self._on_settings_applied = on_settings_applied
        self._model_report_poster = model_report_poster
        self._session_event_poster = session_event_poster
        self._child_sessions_lister = child_sessions_lister
        self._external_session_id_poster = external_session_id_poster
        self._http_retry_base_s = http_retry_base_s
        self._http_retry_max_s = http_retry_max_s
        self._http_max_retries = max(1, http_max_retries)
        self._max_pending_http_events = max(1, max_pending_http_events)
        self._pty_proxy = (
            pty_proxy
            if pty_proxy is not None
            else HarnessdPtyProxy(client, attach_to_client=False)
        )
        self._clock = clock
        self._sleep = sleep
        self._interrupt_window_s = interrupt_window_s
        self._hard_cancel_deadline_s = hard_cancel_deadline_s
        self._policy_timeout_s = (
            policy_eval_timeout_s if policy_eval_timeout_s is not None else policy_timeout_s
        )

        self._sessions: dict[str, SessionBridgeState] = {}
        self._open_approvals: dict[tuple[str, str], _OpenApproval] = {}
        self._resolved_approvals: set[tuple[str, str]] = set()
        self._open_policies: dict[tuple[str, str], _OpenPolicy] = {}
        self._resolved_policies: set[tuple[str, str]] = set()
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._external_session_id_tasks: dict[str, asyncio.Task[None]] = {}
        self._external_session_id_attempt_done: dict[str, asyncio.Event] = {}
        self._external_session_id_in_flight: set[str] = set()
        self._child_to_parent_session: dict[str, str] = {}
        self._tunnel_supports_model_change: bool | None = None

        self._unregister_event = client.register_event_listener(self._on_session_event)
        self._unregister_applied = dispatcher.register_applied_listener(self._on_ack_applied)
        self._unregister_disconnect: Callable[[], None] | None = (
            client.register_disconnect_listener(self._on_client_disconnected)
            if auto_handle_disconnect
            else None
        )

    @property
    def client(self) -> HarnessdClient:
        """Underlying :class:`HarnessdClient`."""
        return self._client

    @property
    def dispatcher(self) -> RunnerEventDispatcher:
        """Underlying :class:`RunnerEventDispatcher`."""
        return self._dispatcher

    @property
    def pty_proxy(self) -> HarnessdPtyProxy:
        """Detached PTY proxy for ``direct_attach`` integration."""
        return self._pty_proxy

    def get_session(self, session_id: str) -> SessionBridgeState | None:
        """Return tracked state for *session_id*, if registered."""
        return self._sessions.get(session_id)

    def discard_session(self, session_id: str) -> None:
        """Drop tracked bridge state for *session_id* (used for stale prewarms)."""
        self._sessions.pop(session_id, None)

    def was_turn_loss_settled(self, session_id: str, turn_id: str | None) -> bool:
        """Return whether *turn_id* was already settled as lost/failed by the bridge."""
        if not turn_id:
            return False
        state = self._sessions.get(session_id)
        return bool(state is not None and turn_id in state.settled_lost_turn_ids)

    def _ensure_session(self, session_id: str) -> SessionBridgeState:
        state = self._sessions.get(session_id)
        if state is None:
            state = SessionBridgeState(session_id=session_id)
            self._sessions[session_id] = state
        return state

    def _track_task(self, task: asyncio.Task[Any]) -> None:
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def reset_session_external_ids(self, session_id: str) -> None:
        """Clear cached external session ids after an in-place agent or harness switch."""
        state = self._sessions.get(session_id)
        if state is None:
            return
        state.external_session_id = None
        state.reported_external_session_id = None
        state.observed_external_session_id = None
        state.pending_external_session_id = None
        state.rejected_external_session_ids.clear()
        state.external_session_id_failures = 0
        state.external_session_id_retry_at = 0.0

    def rebind_session(self, session_id: str) -> int:
        """Clear local and dispatcher terminal halts after a session is rebound."""
        state = self._ensure_session(session_id)
        state.halted = False
        state.halted_reason = None
        return self._dispatcher.rebind_session(session_id)

    def record_injected_fork_preamble(
        self, session_id: str, turn_id: str, preamble_prefix: str
    ) -> None:
        """Record the exact fork-history prefix prepended to *turn_id* for provenance stripping."""
        if not preamble_prefix:
            return
        state = self._ensure_session(session_id)
        if len(state.injected_fork_preambles) >= 32:
            oldest = next(iter(state.injected_fork_preambles))
            state.injected_fork_preambles.pop(oldest, None)
        state.injected_fork_preambles[turn_id] = preamble_prefix

    def has_turn_user_message(self, session_id: str, turn_id: str) -> bool:
        """Return whether a turn's user message is saved or still being saved."""
        state = self._sessions.get(session_id)
        return state is not None and (
            f"acp:{turn_id}:user:0" in state.persisted_user_message_sources
        )

    async def persist_turn_user_message(
        self,
        session_id: str,
        turn_id: str,
        prompt: str,
        *,
        input_items: Sequence[Any] | None = None,
        timeout_s: float = 0.5,
    ) -> bool:
        """Persist a turn's user message once without blocking failure reporting."""
        state = self._ensure_session(session_id)
        content = _normalize_codex_user_content(
            input_items,
            raw_text=prompt,
            injected_fork_preamble=state.injected_fork_preambles.get(turn_id),
        )
        if not content:
            return False
        source_id = f"acp:{turn_id}:user:0"
        if source_id in state.persisted_user_message_sources:
            return False
        if state.halted or self._dispatcher.is_session_halted(session_id):
            return False
        payload: dict[str, Any] = {
            "type": "external_conversation_item",
            "data": {
                "item_type": "message",
                "item_data": {"role": "user", "content": content},
                "source_id": source_id,
                "turn_id": turn_id,
            },
        }
        state.persisted_user_message_sources.add(source_id)
        fingerprint = (turn_id, *_user_content_fingerprint(content))
        if fingerprint in state.persisted_user_message_fingerprints:
            state.persisted_user_message_fingerprints.remove(fingerprint)
        state.persisted_user_message_fingerprints.append(fingerprint)

        def _rollback_persisted() -> None:
            state.persisted_user_message_sources.discard(source_id)
            with contextlib.suppress(ValueError):
                state.persisted_user_message_fingerprints.remove(fingerprint)

        async def _submit() -> bool:
            try:
                ack = await self._dispatcher.submit(session_id, [payload])
            except asyncio.CancelledError:
                _rollback_persisted()
                raise
            except Exception:
                _rollback_persisted()
                _logger.warning(
                    "Could not persist user message for refused turn session=%s turn=%s",
                    session_id,
                    turn_id,
                    exc_info=True,
                    extra={"session_id": session_id},
                )
                return False
            if not _is_applied_ack(ack, 1):
                _rollback_persisted()
                _logger.warning(
                    "Broker did not apply user message for refused turn "
                    "session=%s turn=%s outcome=%s status=%s applied=%s",
                    session_id,
                    turn_id,
                    ack.outcome,
                    ack.status,
                    ack.applied,
                    extra={"session_id": session_id},
                )
                return False
            return True

        task = asyncio.create_task(
            _submit(),
            name=f"harnessd-persist-user-{session_id}-{turn_id}",
        )
        self._track_task(task)
        try:
            return await asyncio.wait_for(asyncio.shield(task), timeout=timeout_s)
        except TimeoutError:
            _logger.warning(
                "Timed out waiting %.2fs to persist user message session=%s turn=%s; "
                "continuing in background",
                timeout_s,
                session_id,
                turn_id,
                extra={"session_id": session_id},
            )
            return False

    async def open_session_config(self, config: SessionLaunchConfig) -> SessionOpenResult:
        """Open or reattach a session from a typed :class:`SessionLaunchConfig`."""
        return await self.open_session(
            config.session_id,
            config.harness,
            config.cwd,
            env=config.env,
            model=config.model,
            reasoning_effort=config.reasoning_effort,
            account_key=config.account_key,
            tools_key=config.tools_key,
            mcp_config=config.mcp_config,
            native_usage_baseline=config.native_usage_baseline,
            cost_control_mode=config.cost_control_mode,
            external_session_id=config.external_session_id,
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
        account_key: str | None = None,
        tools_key: str | None = None,
        mcp_config: Mapping[str, Any] | None = None,
        native_usage_baseline: UsageSnapshot | Mapping[str, Any] | None = None,
        cost_control_mode: str | None = None,
        external_session_id: str | None = None,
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
        """Open or reattach a session on ``omg-harnessd`` and seed local bridge state."""
        defer_register = prewarm and session_id not in self._sessions
        state = (
            SessionBridgeState(session_id=session_id)
            if defer_register
            else self._ensure_session(session_id)
        )
        if state.harness is not None and state.harness != harness:
            self.reset_session_external_ids(session_id)
        state.harness = harness
        state.cwd = cwd
        baseline_snap: UsageSnapshot | None = None
        if native_usage_baseline is not None:
            baseline_snap = parse_usage_baseline(native_usage_baseline)
            if baseline_snap is None:
                _logger.warning(
                    "Ignoring malformed native_usage_baseline on session.open for %s",
                    session_id,
                )
            else:
                state.last_usage = monotonic_merge_usage(state.last_usage, baseline_snap)

        state.open_in_flight += 1
        open_released = False
        lost_turn_to_settle: tuple[bool, str | None] = (False, None)
        try:
            result = await self._client.session_open(
                session_id,
                harness,
                cwd,
                env=env,
                model=model,
                reasoning_effort=reasoning_effort,
                account_key=account_key,
                tools_key=tools_key,
                mcp_config=mcp_config,
                native_usage_baseline=baseline_snap,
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

            if defer_register:
                existing_state = self._sessions.get(session_id)
                if existing_state is None:
                    self._sessions[session_id] = state
                else:
                    state = existing_state

            if not prewarm and (not result.reattached or result.external_session_id is not None):
                if (
                    result.external_session_id
                    and result.external_session_id in state.rejected_external_session_ids
                ):
                    state.external_session_id = state.reported_external_session_id
                else:
                    state.external_session_id = result.external_session_id
                    if state.external_session_id:
                        self._schedule_external_session_id_report(state, state.external_session_id)
            if not result.reattached:
                state.submitted_by_id.clear()
                state.submitted_fifo.clear()
                state.pending_forward_seqs.clear()
                if state.active_turn_id is not None or state.status == "running":
                    lost_turn_to_settle = (True, state.active_turn_id)
                    state.status = "failed"
                state.active_turn_id = None
                if result.latest_seq < state.ack_tracker.floor:
                    # Fresh/ephemeral daemon journal restarted below our previous floor;
                    # reset tracking so new events are not dropped as already-committed.
                    # Terminal events still waiting for a replay went with the old journal.
                    for seq in list(state.pending_turn_input_id_pops):
                        self._pop_turn_input_id_for_seq(state, seq)
                    state.ack_tracker = AckFloorTracker(result.ack_floor)
                    state.last_broker_committed_seq = 0
                    state.unreplayed_tail_until = 0
                    state.highest_stream_seq_seen = result.latest_seq
                    state.latest_seq = result.latest_seq
                    state.last_stream_seq = result.ack_floor
                else:
                    state.ack_tracker.seed_floor(result.ack_floor)
                    state.latest_seq = max(state.latest_seq, result.latest_seq)
                    state.last_stream_seq = max(state.last_stream_seq, result.ack_floor)
            else:
                state.ack_tracker.seed_floor(result.ack_floor)
                state.latest_seq = max(state.latest_seq, result.latest_seq)
            state.process_loss_count = max(state.process_loss_count, result.process_loss_count)

            needs_tail_replay = result.latest_seq > result.ack_floor
            if needs_tail_replay:
                # Pin the unreplayed tail barrier BEFORE awaiting so concurrent live
                # events (> latest_seq) cannot bridge (ack_floor, latest_seq] as gaps.
                state.unreplayed_tail_until = max(state.unreplayed_tail_until, result.latest_seq)
                state.last_stream_seq = result.ack_floor
            elif result.reattached:
                state.last_stream_seq = max(state.last_stream_seq, result.ack_floor)
        except Exception:
            state.open_in_flight = max(0, state.open_in_flight - 1)
            open_released = True
            if self._sessions.get(session_id) is state:
                await self._drain_buffered_open_events(state)
            raise
        finally:
            if not open_released:
                state.open_in_flight = max(0, state.open_in_flight - 1)

        if lost_turn_to_settle[0]:
            await self._settle_session_loss(
                state,
                reason="session_not_reattached",
                forced_lost_turn_id=lost_turn_to_settle[1],
                emit_status=True,
                increment_loss_count=True,
                run_recovery=False,
            )

        await self._drain_buffered_open_events(state)

        if needs_tail_replay:
            await self.attach_session(
                session_id,
                ack_floor=result.ack_floor,
                account_key=account_key,
                tools_key=tools_key,
                native_usage_baseline=baseline_snap,
            )
        return result

    async def attach_session(
        self,
        session_id: str,
        *,
        ack_floor: int | None = None,
        account_key: str | None = None,
        tools_key: str | None = None,
        native_usage_baseline: UsageSnapshot | Mapping[str, Any] | None = None,
    ) -> SessionAttachResult:
        """Reattach to a kept daemon session, reconcile usage, and replay open gates.

        Open approvals are replayed with the exact ``(elicitation_id, request_digest)``
        so the broker re-parks the same card or returns its cached early verdict with
        zero duplicates. Buffered ``session.event`` notifications (including
        ``usage.report``) with ``seq > effective_ack_floor`` stream through the normal
        broker-committed ``ackFloor`` pipeline.
        """
        state = self._ensure_session(session_id)
        effective_floor = state.ack_tracker.acked_floor if ack_floor is None else ack_floor
        baseline_snap: UsageSnapshot | None = None
        if native_usage_baseline is not None:
            baseline_snap = parse_usage_baseline(native_usage_baseline)
            if baseline_snap is None:
                _logger.warning(
                    "Ignoring malformed native_usage_baseline on session.attach for %s",
                    session_id,
                )

        result = await self._client.session_attach(
            session_id,
            ack_floor=effective_floor,
            account_key=account_key,
            tools_key=tools_key,
            native_usage_baseline=baseline_snap,
        )
        state.ack_tracker.seed_floor(result.ack_floor)
        state.last_stream_seq = result.ack_floor
        state.latest_seq = max(state.latest_seq, result.latest_seq)
        if result.reconciled_usage is not None or baseline_snap is not None:
            state.last_usage = monotonic_merge_usage(
                state.last_usage,
                baseline_snap,
                result.reconciled_usage,
            )

        if state.unreplayed_tail_until > 0:
            # Fence behind session.attach's replay flush so every pre-attach live event
            # and every replayed stream event is registered before lifting the tail barrier.
            await self._client.ping()
            await self._client.flush_events()
            state.unreplayed_tail_until = 0
            if state.highest_stream_seq_seen > result.ack_floor + 1:
                state.ack_tracker.mark_internal_gap(
                    result.ack_floor + 1,
                    state.highest_stream_seq_seen,
                )
            state.last_stream_seq = max(state.last_stream_seq, state.highest_stream_seq_seen)

        if (
            state.ack_tracker.floor > state.ack_tracker.acked_floor
            and state.last_broker_committed_seq > state.ack_tracker.acked_floor
        ):
            await self._send_ack_floor_if_advanced(state)

        for approval in result.open_approvals:
            self._dispatch_approval_request(session_id, approval, seq=None)
        for policy in result.open_policies:
            self._dispatch_policy_evaluate(session_id, policy, seq=None)

        return result

    async def start_turn_config(self, config: TurnRequestConfig) -> dict[str, Any]:
        """Start a turn from a typed :class:`TurnRequestConfig`."""
        return await self.start_turn(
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

    async def start_turn(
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
    ) -> dict[str, Any]:
        """Start a turn on ``omg-harnessd`` and track it as active."""
        state = self._ensure_session(session_id)
        prior_active_turn_id = state.active_turn_id
        prior_status = state.status
        state.active_turn_id = turn_id
        state.status = "running"
        validated_input_id = input_attributes({"input_stable_id": input_stable_id}).get(
            "input_stable_id"
        )
        if isinstance(validated_input_id, str):
            state.turn_input_ids[turn_id] = validated_input_id
        else:
            state.turn_input_ids.pop(turn_id, None)
        state.pending_start_turn_ids.add(turn_id)
        state.settled_before_start_turn_ids.discard(turn_id)
        state.turn_unwind_events.pop(turn_id, None)
        state.turn_unwind_events.pop(None, None)
        try:
            result = await self._client.turn_start(
                session_id,
                turn_id,
                prompt,
                input_items=input_items,
                model=model,
                reasoning_effort=reasoning_effort,
                permission_mode=permission_mode,
                idempotency_key=idempotency_key,
                resend=resend,
            )
        except BaseException as exc:
            state.pending_start_turn_ids.discard(turn_id)
            already_settled = turn_id in state.settled_before_start_turn_ids
            state.settled_before_start_turn_ids.discard(turn_id)
            if not already_settled:
                state.turn_input_ids.pop(turn_id, None)
            if is_dead_session_or_turn_error(exc):
                if state.active_turn_id == turn_id or state.active_turn_id == prior_active_turn_id:
                    state.active_turn_id = None
                    state.status = "failed"
            elif not already_settled and state.active_turn_id == turn_id:
                state.active_turn_id = prior_active_turn_id
                state.status = prior_status
            raise
        state.pending_start_turn_ids.discard(turn_id)
        state.settled_before_start_turn_ids.discard(turn_id)
        return result

    async def cancel_turn(
        self,
        session_id: str,
        turn_id: str | None = None,
        reason: str | None = None,
    ) -> CancelTurnResult:
        """Cancel an active turn with a 3s ``turn.interrupt`` window and 5s hard deadline.

        Uses the injected ``clock`` and ``sleep`` (zero real sleeps in tests). If the
        daemon fails to emit ``turn.cancelled`` or ``turn.done`` within the hard
        deadline, emits a synthetic terminal cancel ``external_session_status`` onto
        :class:`RunnerEventDispatcher`.
        """
        state = self._ensure_session(session_id)
        target_turn_id = turn_id if turn_id is not None else state.active_turn_id
        unwind_event = state.turn_unwind_events.setdefault(target_turn_id, asyncio.Event())
        start_time = self._clock()
        interrupt_deadline = start_time + self._interrupt_window_s
        hard_deadline = start_time + self._hard_cancel_deadline_s

        try:
            interrupt_outcome = await _await_rpc_and_unwind(
                self._client.turn_interrupt(session_id, turn_id=target_turn_id),
                unwind_event,
                interrupt_deadline,
                clock=self._clock,
                sleep=self._sleep,
            )
        except HarnessdTurnStateError:
            pop_turn_id = target_turn_id if target_turn_id is not None else state.active_turn_id
            if pop_turn_id is not None:
                state.turn_input_ids.pop(pop_turn_id, None)
            if target_turn_id is None or state.active_turn_id == target_turn_id:
                state.active_turn_id = None
                state.status = "idle"
            return CancelTurnResult(
                session_id=session_id,
                turn_id=target_turn_id,
                stage="already_inactive",
                emitted_synthetic_status=False,
            )
        except HarnessdDisconnectedError:
            await self._emit_synthetic_cancel_status(
                state,
                turn_id=target_turn_id,
                reason=reason or "daemon_disconnected",
            )
            return CancelTurnResult(
                session_id=session_id,
                turn_id=target_turn_id,
                stage="deadline_exceeded",
                emitted_synthetic_status=True,
            )

        if interrupt_outcome == "unwound":
            return CancelTurnResult(
                session_id=session_id,
                turn_id=target_turn_id,
                stage="interrupted",
                emitted_synthetic_status=False,
            )

        try:
            cancel_outcome = await _await_rpc_and_unwind(
                self._client.turn_cancel(
                    session_id,
                    turn_id=target_turn_id,
                    reason=reason,
                ),
                unwind_event,
                hard_deadline,
                clock=self._clock,
                sleep=self._sleep,
            )
        except HarnessdTurnStateError:
            pop_turn_id = target_turn_id if target_turn_id is not None else state.active_turn_id
            if pop_turn_id is not None:
                state.turn_input_ids.pop(pop_turn_id, None)
            if target_turn_id is None or state.active_turn_id == target_turn_id:
                state.active_turn_id = None
                state.status = "idle"
            return CancelTurnResult(
                session_id=session_id,
                turn_id=target_turn_id,
                stage="already_inactive",
                emitted_synthetic_status=False,
            )
        except HarnessdDisconnectedError:
            await self._emit_synthetic_cancel_status(
                state,
                turn_id=target_turn_id,
                reason=reason or "daemon_disconnected",
            )
            return CancelTurnResult(
                session_id=session_id,
                turn_id=target_turn_id,
                stage="deadline_exceeded",
                emitted_synthetic_status=True,
            )

        if cancel_outcome == "unwound":
            return CancelTurnResult(
                session_id=session_id,
                turn_id=target_turn_id,
                stage="cancelled",
                emitted_synthetic_status=False,
            )

        await self._emit_synthetic_cancel_status(
            state,
            turn_id=target_turn_id,
            reason=reason or "cancel_deadline_exceeded",
        )
        return CancelTurnResult(
            session_id=session_id,
            turn_id=target_turn_id,
            stage="deadline_exceeded",
            emitted_synthetic_status=True,
        )

    async def _post_session_interrupted(
        self,
        session_id: str,
        *,
        turn_id: str | None,
    ) -> None:
        if self._session_event_poster is None:
            return
        data: dict[str, Any] = {}
        if isinstance(turn_id, str) and turn_id:
            data["response_id"] = f"resp_{turn_id}"
        try:
            await self._session_event_poster(
                session_id,
                {"type": "external_session_interrupted", "data": data},
            )
        except Exception:
            _logger.warning(
                "Failed to post external_session_interrupted for session=%s turn=%s",
                session_id,
                turn_id,
                exc_info=True,
            )

    async def _emit_synthetic_cancel_status(
        self,
        state: SessionBridgeState,
        *,
        turn_id: str | None,
        reason: str,
    ) -> None:
        pop_turn_id = turn_id if turn_id is not None else state.active_turn_id
        if pop_turn_id is not None:
            state.turn_input_ids.pop(pop_turn_id, None)
        if turn_id is None or state.active_turn_id == turn_id:
            state.active_turn_id = None
            state.status = "idle"
        if state.halted or self._dispatcher.is_session_halted(state.session_id):
            return
        await self._post_session_interrupted(state.session_id, turn_id=turn_id)
        edge_target = turn_id or state.session_id
        payload: dict[str, Any] = {
            "type": "external_session_status",
            "data": {
                "status": "idle",
                "cancelled": True,
                "turn_outcome": "cancelled",
                "turn_id": turn_id or "",
                "turn_edge_id": f"cancel-deadline:{edge_target}",
                "reason": reason,
            },
        }
        ack = await self._dispatcher.submit(state.session_id, [payload])
        self._check_terminal_ack(state, ack)

    async def reconcile_on_startup(
        self,
        *,
        known_sessions: Sequence[Mapping[str, Any]] | None = None,
    ) -> ReconcileResult:
        """Run ``daemon.reconcile`` on startup/reconnect and settle any orphaned sessions."""
        if known_sessions is None:
            payload_sessions: list[dict[str, Any]] = []
            for session_id, state in self._sessions.items():
                pending_elicitations = [
                    elicit_id for (sid, elicit_id) in self._open_approvals if sid == session_id
                ]
                payload_sessions.append(
                    {
                        "session_id": session_id,
                        "status": state.status,
                        "pending_elicitation_ids": pending_elicitations,
                    }
                )
        else:
            payload_sessions = [dict(item) for item in known_sessions]

        result = await self._client.reconcile(known_sessions=payload_sessions)
        for orphan in result.orphaned_sessions:
            state = self._ensure_session(orphan.session_id)
            state.process_loss_count = max(state.process_loss_count, orphan.process_loss_count)
            state.active_turn_id = None
            state.status = "failed"
            self._clear_turn_input_ids(state)

            await self._cancel_open_approvals_and_policies(
                state,
                reason=orphan.reason or "reconcile_orphan",
                extra_elicitations=orphan.cancelled_elicitation_ids,
            )

            if not state.halted and not self._dispatcher.is_session_halted(orphan.session_id):
                status_payload: dict[str, Any] = {
                    "type": "external_session_status",
                    "data": {
                        "status": "failed",
                        "turn_edge_id": f"reconcile-orphan:{orphan.session_id}",
                        "reason": orphan.reason,
                        **_failure_fields(
                            {"code": "daemon_lost", "message": DAEMON_RESTARTED_MESSAGE}
                        ),
                    },
                }
                ack = await self._dispatcher.submit(orphan.session_id, [status_payload])
                self._check_terminal_ack(state, ack)

        return result

    async def _cancel_open_approvals_and_policies(
        self,
        state: SessionBridgeState,
        *,
        reason: str,
        extra_elicitations: Sequence[str] = (),
        turn_id: str | None = None,
    ) -> tuple[str, ...]:
        session_id = state.session_id
        for key, open_policy in list(self._open_policies.items()):
            if key[0] != session_id:
                continue
            if (
                turn_id is not None
                and open_policy.turn_id is not None
                and open_policy.turn_id != turn_id
            ):
                continue
            self._open_policies.pop(key, None)
            if open_policy.task is not None and not open_policy.task.done():
                open_policy.task.cancel()
            self._settle_local_seqs(state, open_policy.pending_seqs)

        cancelled_elicitations: list[str] = list(extra_elicitations)
        for sid, elicit_id in list(self._open_approvals):
            if sid != session_id:
                continue
            existing = self._open_approvals.get((sid, elicit_id))
            if (
                turn_id is not None
                and existing is not None
                and existing.turn_id is not None
                and existing.turn_id != turn_id
            ):
                continue
            self._resolved_approvals.add((sid, elicit_id))
            open_entry = self._open_approvals.pop((sid, elicit_id), None)
            if open_entry is not None:
                if open_entry.task is not None and not open_entry.task.done():
                    open_entry.task.cancel()
                self._settle_local_seqs(state, open_entry.pending_seqs)
            if elicit_id not in cancelled_elicitations:
                cancelled_elicitations.append(elicit_id)

        if self._approval_proxy is not None:
            for elicit_id in cancelled_elicitations:
                await self._approval_proxy.cancel_approval(
                    session_id,
                    elicit_id,
                    reason=reason,
                )
        return tuple(cancelled_elicitations)

    async def _settle_session_loss(
        self,
        state: SessionBridgeState,
        *,
        reason: str,
        expected_turn_id: str | None = None,
        forced_lost_turn_id: str | None = None,
        emit_status: bool = True,
        increment_loss_count: bool = True,
        run_recovery: bool = False,
    ) -> DaemonLossOutcome:
        session_id = state.session_id
        cancelled_elicitations = await self._cancel_open_approvals_and_policies(
            state,
            reason=reason,
        )

        if forced_lost_turn_id is not None or (
            expected_turn_id is not None and state.active_turn_id == expected_turn_id
        ):
            had_active_turn = True
            failed_turn_id = (
                forced_lost_turn_id if forced_lost_turn_id is not None else state.active_turn_id
            )
        elif expected_turn_id is not None:
            had_active_turn = False
            failed_turn_id = None
        else:
            had_active_turn = state.active_turn_id is not None or state.status == "running"
            failed_turn_id = state.active_turn_id

        limit_exceeded = False
        recovery_admitted = False
        cold_resume_id: str | None = None

        if had_active_turn:
            already_settled = (
                failed_turn_id is not None and failed_turn_id in state.settled_lost_turn_ids
            )
            if increment_loss_count and not already_settled:
                state.process_loss_count += 1
            state.active_turn_id = None
            state.status = "failed"
            self._signal_turn_unwound(state, failed_turn_id)
            failed_input_id = (
                state.turn_input_ids.pop(failed_turn_id, None)
                if failed_turn_id is not None
                else None
            )

            if emit_status and not already_settled:
                if failed_turn_id is not None:
                    state.settled_lost_turn_ids.append(failed_turn_id)
                if not state.halted and not self._dispatcher.is_session_halted(session_id):
                    fail_payload: dict[str, Any] = {
                        "type": "external_session_status",
                        "data": {
                            "status": "failed",
                            "turn_id": failed_turn_id or "",
                            "turn_edge_id": (
                                f"daemon-loss:{failed_turn_id or session_id}:"
                                f"{state.process_loss_count}"
                            ),
                            "reason": reason,
                            **_failure_fields(
                                {"code": "daemon_lost", "message": DAEMON_RESTARTED_MESSAGE},
                                input_id=failed_input_id,
                            ),
                        },
                    }
                    ack = await self._dispatcher.submit(session_id, [fail_payload])
                    self._check_terminal_ack(state, ack)

            if run_recovery:
                if state.process_loss_count >= MAX_PROCESS_LOSS:
                    limit_exceeded = True
                elif self._admit_recovery is not None:
                    try:
                        raw_admission = await self._admit_recovery(
                            session_id,
                            state.resume_external_session_id(),
                            state.process_loss_count,
                        )
                        admission = _normalize_recovery_admission(raw_admission)
                        recovery_admitted = admission.admitted
                    except Exception:
                        _logger.warning(
                            "Recovery admission failed for session %s; skipping cold resume",
                            session_id,
                            exc_info=True,
                        )
                        recovery_admitted = False

                    if recovery_admitted:
                        cold_resume_id = state.resume_external_session_id()
                        if self._cold_resume_handler is not None:
                            await self._cold_resume_handler(session_id, cold_resume_id)

        return DaemonLossOutcome(
            session_id=session_id,
            cancelled_elicitation_ids=cancelled_elicitations,
            emitted_failed_turn_id=failed_turn_id if had_active_turn else None,
            process_loss_count=state.process_loss_count,
            limit_exceeded=limit_exceeded,
            recovery_admitted=recovery_admitted,
            cold_resume_external_session_id=cold_resume_id,
        )

    async def settle_stale_turn(
        self,
        session_id: str,
        *,
        expected_turn_id: str | None = None,
        reason: str = "daemon_lost",
        emit_status: bool = True,
    ) -> DaemonLossOutcome | None:
        """Clear a dead turn on *session_id*, cancel its approvals, and settle status once."""
        state = self._sessions.get(session_id)
        if state is None:
            return None
        return await self._settle_session_loss(
            state,
            reason=reason,
            expected_turn_id=expected_turn_id,
            emit_status=emit_status,
            increment_loss_count=True,
            run_recovery=False,
        )

    async def handle_daemon_lost(
        self,
        reason: str = "daemon_disconnected",
    ) -> list[DaemonLossOutcome]:
        """Settle all active turns, open approvals, and PTYs after daemon crash/disconnect.

        Cancels open broker approval cards, emits terminal ``failed`` status for active
        turns, enforces ``MAX_PROCESS_LOSS = 3``, queries ``admit_recovery`` for sessions
        below the cap, and invokes ``cold_resume_handler`` when admitted.
        """
        await self._pty_proxy.handle_daemon_lost(reason)

        # Cancel in-flight policy evaluator tasks so they cannot deliver to a dead daemon.
        for key, open_policy in list(self._open_policies.items()):
            self._open_policies.pop(key, None)
            if open_policy.task is not None and not open_policy.task.done():
                open_policy.task.cancel()
            pol_state = self._sessions.get(key[0])
            if pol_state is not None:
                self._settle_local_seqs(pol_state, open_policy.pending_seqs)

        outcomes: list[DaemonLossOutcome] = []
        for state in list(self._sessions.values()):
            outcomes.append(
                await self._settle_session_loss(
                    state,
                    reason=reason,
                    emit_status=True,
                    increment_loss_count=True,
                    run_recovery=True,
                )
            )
        return outcomes

    async def forward_event_batch(
        self,
        session_id: str,
        envelopes: Sequence[SessionEventEnvelope],
    ) -> EventAckFrame | None:
        """Translate and submit a batch of daemon events as one broker ``event.batch``.

        Tracks every envelope's ``seq`` before submitting so partial prefix
        ``Ack(outcome="applied", applied=k)`` advances ``ackFloor`` only through the
        committed prefix without ever skipping uncommitted ``seq`` values.
        """
        state = self._ensure_session(session_id)
        if state.halted or self._dispatcher.is_session_halted(session_id):
            state.halted = True
            self._clear_turn_input_ids(state)
            return self._dispatcher.halted_ack(session_id)

        batch_entries: list[tuple[int, dict[str, Any]]] = []
        for envelope in envelopes:
            state.latest_seq = max(state.latest_seq, envelope.seq)
            self._update_session_state_from_envelope(state, envelope)
            self._maybe_report_external_session_id_from_envelope(state, envelope)
            raw_turn_id = envelope.event.get("turn_id")
            if envelope.event_type == "turn.cancelled":
                await self._post_session_interrupted(
                    session_id,
                    turn_id=raw_turn_id if isinstance(raw_turn_id, str) else None,
                )
            turn_input_id = (
                state.turn_input_ids.get(raw_turn_id) if isinstance(raw_turn_id, str) else None
            )
            broker_events = translate_session_events(
                envelope,
                harness=state.harness,
                turn_input_id=turn_input_id,
            )
            if not broker_events:
                if isinstance(raw_turn_id, str) and envelope.event_type in (
                    "turn.done",
                    "turn.cancelled",
                ):
                    state.turn_input_ids.pop(raw_turn_id, None)
                continue
            state.ack_tracker.register(envelope.seq)
            state.remaining_events_by_seq[envelope.seq] = len(broker_events)
            self._record_pending_turn_input_id_pop(
                state, envelope.seq, envelope.event_type, raw_turn_id
            )
            for broker_event in broker_events:
                batch_entries.append((envelope.seq, broker_event))

        if not batch_entries:
            return None

        return await self._submit_tracked_batch(state, batch_entries)

    async def flush(self) -> None:
        """Await all pending event-client dispatches, forwarding queues, and background tasks."""
        await self._client.flush_events()
        for state in list(self._sessions.values()):
            if state.open_in_flight == 0:
                await self._drain_buffered_open_events(state)
            await state.forward_queue.join()
            await self._flush_http_queue(state)
            if state.pending_external_session_id is not None:
                await self._flush_pending_external_session_id(state)
        while self._background_tasks:
            pending = [task for task in self._background_tasks if not task.done()]
            if not pending:
                break
            await asyncio.gather(*pending, return_exceptions=True)

    async def close(self) -> None:
        """Unregister callbacks and cancel all bridge background tasks cleanly."""
        self._unregister_event()
        self._unregister_applied()
        if self._unregister_disconnect is not None:
            self._unregister_disconnect()
            self._unregister_disconnect = None
        self._pty_proxy.detach()

        tasks: list[asyncio.Task[Any]] = list(self._background_tasks)
        tasks.extend(self._external_session_id_tasks.values())
        self._external_session_id_tasks.clear()
        self._external_session_id_attempt_done.clear()
        self._external_session_id_in_flight.clear()
        for state in self._sessions.values():
            if state.forward_task is not None and not state.forward_task.done():
                state.forward_task.cancel()
                tasks.append(state.forward_task)
            if state.http_task is not None and not state.http_task.done():
                state.http_task.cancel()
                tasks.append(state.http_task)
            state.http_idle.set()
            state.persisted_user_message_fingerprints.clear()
            self._clear_turn_input_ids(state)
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._background_tasks.clear()

    # ── Internal event & ACK pipeline ──────────────────────────────────

    async def _on_client_disconnected(self, error: BaseException | None) -> None:
        reason = str(error) if error is not None else "daemon_disconnected"
        await self.handle_daemon_lost(reason=reason)

    async def _drain_buffered_open_events(self, state: SessionBridgeState) -> None:
        while state.open_in_flight == 0 and state.buffered_open_events:
            buffered_env = state.buffered_open_events.pop(0)
            await self._process_session_event(state, buffered_env)

    async def _on_session_event(self, envelope: SessionEventEnvelope) -> None:
        state = self._ensure_session(envelope.session_id)
        if state.open_in_flight > 0:
            state.buffered_open_events.append(envelope)
            return
        await self._drain_buffered_open_events(state)
        if state.open_in_flight > 0:
            state.buffered_open_events.append(envelope)
            return
        await self._process_session_event(state, envelope)

    async def _process_session_event(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
    ) -> None:
        session_id = envelope.session_id
        tail_barrier_active = state.unreplayed_tail_until > 0
        if not tail_barrier_active and envelope.seq > state.last_stream_seq + 1:
            state.ack_tracker.mark_internal_gap(
                max(state.ack_tracker.floor, state.last_stream_seq) + 1,
                envelope.seq,
                blocked_until=state.unreplayed_tail_until,
            )
        state.highest_stream_seq_seen = max(state.highest_stream_seq_seen, envelope.seq)
        if not tail_barrier_active or envelope.seq <= state.unreplayed_tail_until:
            state.last_stream_seq = max(state.last_stream_seq, envelope.seq)
        state.latest_seq = max(state.latest_seq, envelope.seq)
        event_type = envelope.event_type

        if state.ack_tracker.is_committed(envelope.seq):
            return

        if event_type == "turn.status" and _is_child_turn_status_event(envelope.event):
            raw_subagent_id = envelope.event.get("subagent_id")
            if not (isinstance(raw_subagent_id, str) and raw_subagent_id):
                state.ack_tracker.register(envelope.seq)
                self._commit_local_seq(state, envelope.seq)
                return

        self._update_session_state_from_envelope(state, envelope)
        self._maybe_report_external_session_id_from_envelope(state, envelope)

        if event_type in ("pty.output", "pty.exit"):
            state.ack_tracker.register(envelope.seq)
            await self._pty_proxy.handle_event(envelope)
            self._commit_local_seq(state, envelope.seq)
            return

        if event_type == "approval.request":
            state.ack_tracker.register(envelope.seq)
            payload = ApprovalRequestPayload.from_dict(envelope.event)
            self._dispatch_approval_request(session_id, payload, seq=envelope.seq)
            return

        if event_type == "approval.verdict_applied":
            state.ack_tracker.register(envelope.seq)
            elicit_id = envelope.event.get("elicitation_id")
            if isinstance(elicit_id, str):
                key = (session_id, elicit_id)
                self._resolved_approvals.add(key)
                open_entry = self._open_approvals.pop(key, None)
                if open_entry is not None:
                    if open_entry.task is not None and not open_entry.task.done():
                        open_entry.task.cancel()
                    self._settle_local_seqs(state, open_entry.pending_seqs)
            self._commit_local_seq(state, envelope.seq)
            return

        if event_type == "policy.evaluate":
            state.ack_tracker.register(envelope.seq)
            policy_payload = PolicyEvaluatePayload.from_dict(envelope.event)
            self._dispatch_policy_evaluate(session_id, policy_payload, seq=envelope.seq)
            return

        if event_type == "policy.verdict_applied":
            state.ack_tracker.register(envelope.seq)
            eval_id = envelope.event.get("evaluation_id")
            if isinstance(eval_id, str):
                key = (session_id, eval_id)
                self._resolved_policies.add(key)
                open_policy = self._open_policies.pop(key, None)
                if open_policy is not None:
                    if open_policy.task is not None and not open_policy.task.done():
                        open_policy.task.cancel()
                    self._settle_local_seqs(state, open_policy.pending_seqs)
            self._commit_local_seq(state, envelope.seq)
            return

        if event_type == "session.settings_applied":
            state.ack_tracker.register(envelope.seq)
            model = envelope.event.get("model")
            effort = envelope.event.get("reasoning_effort")
            perm_mode = envelope.event.get("permission_mode")
            approval_mode = envelope.event.get("approval_mode")
            initial_obs = envelope.event.get("initial_observation")
            poster = self._session_event_poster
            settings_payloads: list[dict[str, Any]] = []
            effort_action: Literal["set", "clear"] | None = None
            if poster is not None:
                if isinstance(perm_mode, str) and perm_mode in {
                    "acceptEdits",
                    "auto",
                    "bypassPermissions",
                    "default",
                    "dontAsk",
                    "plan",
                }:
                    settings_payloads.append(
                        {
                            "type": "external_permission_mode_change",
                            "data": {
                                "permission_mode": perm_mode,
                                "initial_observation": (
                                    bool(initial_obs) if initial_obs is not None else True
                                ),
                            },
                        }
                    )
                if isinstance(approval_mode, str) and approval_mode in {
                    "approve-for-me",
                    "ask-for-approval",
                    "full-access",
                    "read-only",
                }:
                    settings_payloads.append(
                        {
                            "type": "external_codex_approval_mode_change",
                            "data": {"approval_mode": approval_mode},
                        }
                    )
                if isinstance(effort, str) and effort in {
                    "none",
                    "minimal",
                    "low",
                    "medium",
                    "high",
                    "xhigh",
                    "max",
                    "ultra",
                }:
                    effort_action = "set"
                    settings_payloads.append(
                        {
                            "type": "external_reasoning_effort_change",
                            "data": {"reasoning_effort": effort},
                        }
                    )
                elif (
                    "reasoning_effort" in envelope.event
                    and effort is None
                    and perm_mode is None
                    and approval_mode is None
                    and initial_obs is None
                ):
                    effort_action = "clear"
            if (settings_payloads or effort_action == "clear") and poster is not None:
                posted_count = 0

                async def _post_settings() -> bool:
                    nonlocal posted_count
                    while posted_count < len(settings_payloads):
                        payload = settings_payloads[posted_count]
                        try:
                            await poster(session_id, payload)
                        except Exception as exc:
                            if (
                                payload.get("type") == "external_permission_mode_change"
                                and _http_status_code(exc) == 501
                            ):
                                _logger.warning(
                                    "Broker does not support external_permission_mode_change "
                                    "for session=%s (HTTP 501); skipping",
                                    session_id,
                                )
                            else:
                                raise
                        posted_count += 1
                    if effort_action == "set":
                        state.effort_cleared_reported = False
                    elif effort_action == "clear" and not state.effort_cleared_reported:
                        await poster(
                            session_id,
                            {
                                "type": "external_reasoning_effort_change",
                                "data": {"reasoning_effort": None},
                            },
                        )
                        state.effort_cleared_reported = True
                    if self._on_settings_applied is not None:
                        maybe_awaitable = self._on_settings_applied(
                            session_id,
                            model if isinstance(model, str) else None,
                            effort if isinstance(effort, str) else None,
                        )
                        if inspect.isawaitable(maybe_awaitable):
                            await maybe_awaitable
                    return True

                self._enqueue_http_event(
                    state, envelope.seq, "session.settings_applied", _post_settings
                )
                return
            if self._on_settings_applied is not None:
                maybe_awaitable = self._on_settings_applied(
                    session_id,
                    model if isinstance(model, str) else None,
                    effort if isinstance(effort, str) else None,
                )
                if inspect.isawaitable(maybe_awaitable):
                    await maybe_awaitable
            self._commit_local_seq(state, envelope.seq)
            return

        if event_type == "session.model_options":
            state.ack_tracker.register(envelope.seq)
            raw_models = envelope.event.get("models")
            if isinstance(raw_models, list):
                state.model_options = [dict(m) for m in raw_models if isinstance(m, Mapping)]
                canonical = normalize_v2_harness_id(state.harness) if state.harness else None
                poster = self._session_event_poster
                if (
                    poster is not None
                    and state.model_options
                    and canonical not in ("claude", "codex", "agy")
                ):
                    models_snapshot = list(state.model_options)

                    async def _post_model_options() -> bool:
                        await poster(
                            session_id,
                            {
                                "type": "external_model_options",
                                "data": {"models": models_snapshot},
                            },
                        )
                        return True

                    self._enqueue_http_event(
                        state, envelope.seq, "session.model_options", _post_model_options
                    )
                    return
            self._commit_local_seq(state, envelope.seq)
            return

        if event_type == "session.commands":
            state.ack_tracker.register(envelope.seq)
            raw_cmds = envelope.event.get("commands")
            if isinstance(raw_cmds, list):
                state.slash_commands = [dict(c) for c in raw_cmds if isinstance(c, Mapping)]
            self._commit_local_seq(state, envelope.seq)
            return

        if event_type == "session.title":
            state.ack_tracker.register(envelope.seq)
            raw_title = envelope.event.get("title")
            poster = self._session_event_poster
            if not isinstance(raw_title, str) or not raw_title.strip() or poster is None:
                self._commit_local_seq(state, envelope.seq)
                return
            title_text = raw_title.strip()

            async def _post_title() -> bool:
                await poster(
                    session_id,
                    {"type": "external_session_title", "data": {"title": title_text}},
                )
                return True

            self._enqueue_http_event(state, envelope.seq, "session.title", _post_title)
            return

        if event_type == "session.background_work":
            state.ack_tracker.register(envelope.seq)
            poster = self._session_event_poster
            if poster is None:
                self._commit_local_seq(state, envelope.seq)
                return
            bg_data: dict[str, Any] = {
                "running": bool(envelope.event.get("running", False)),
                "background_task_count": int(envelope.event.get("background_task_count", 0)),
            }
            raw_tasks = envelope.event.get("background_tasks")
            if isinstance(raw_tasks, list):
                bg_data["background_tasks"] = raw_tasks

            async def _post_bg() -> bool:
                await poster(
                    session_id,
                    {"type": "external_background_work", "data": bg_data},
                )
                return True

            self._enqueue_http_event(state, envelope.seq, "session.background_work", _post_bg)
            return

        if event_type == "compaction.status":
            state.ack_tracker.register(envelope.seq)
            self._handle_compaction_status(state, envelope)
            return

        if event_type == "session.todos":
            state.ack_tracker.register(envelope.seq)
            raw_todos = envelope.event.get("todos")
            poster = self._session_event_poster
            if not isinstance(raw_todos, list) or poster is None:
                self._commit_local_seq(state, envelope.seq)
                return

            async def _post_todos() -> bool:
                await poster(
                    session_id,
                    {"type": "external_session_todos", "data": {"todos": raw_todos}},
                )
                return True

            self._enqueue_http_event(state, envelope.seq, "session.todos", _post_todos)
            return

        if event_type == "subagent.started":
            state.ack_tracker.register(envelope.seq)
            self._handle_subagent_started(state, envelope)
            return

        if event_type == "subagent.status":
            state.ack_tracker.register(envelope.seq)
            self._handle_subagent_status(state, envelope)
            return

        if event_type == "mcp.status":
            state.ack_tracker.register(envelope.seq)
            self._commit_local_seq(state, envelope.seq)
            return

        if event_type in _EXTERNAL_SESSION_ID_ONLY_EVENT_TYPES:
            state.ack_tracker.register(envelope.seq)
            self._commit_local_seq(state, envelope.seq)
            return

        raw_subagent_id = envelope.event.get("subagent_id")
        target_session_id: str | None = None
        if isinstance(raw_subagent_id, str) and raw_subagent_id:
            target_session_id = state.subagent_child_ids.get(raw_subagent_id)
            if target_session_id is None:
                self._hold_child_event(state, raw_subagent_id, envelope)
                return

        await self._forward_resolved_envelope(state, envelope, target_session_id)

    async def _forward_resolved_envelope(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
        target_session_id: str | None,
    ) -> None:
        session_id = state.session_id
        event_type = envelope.event_type
        if event_type == "turn.cancelled":
            raw_turn_id = envelope.event.get("turn_id")
            await self._post_session_interrupted(
                session_id,
                turn_id=raw_turn_id if isinstance(raw_turn_id, str) else None,
            )

        raw_turn_id_for_preamble = envelope.event.get("turn_id")
        injected_prefix = (
            state.injected_fork_preambles.get(raw_turn_id_for_preamble)
            if isinstance(raw_turn_id_for_preamble, str)
            else None
        )
        raw_ev_source_id = envelope.event.get("source_id")
        if (
            target_session_id is None
            and event_type == "turn.item"
            and isinstance(raw_ev_source_id, str)
            and raw_ev_source_id in state.persisted_user_message_sources
        ):
            state.ack_tracker.register(envelope.seq)
            self._commit_local_seq(state, envelope.seq)
            return
        turn_input_id = (
            state.turn_input_ids.get(raw_turn_id_for_preamble)
            if isinstance(raw_turn_id_for_preamble, str)
            else None
        )
        broker_events = translate_session_events(
            envelope,
            harness=state.harness,
            usage_accumulator=state.usage_accumulator,
            injected_fork_preamble=injected_prefix,
            turn_input_id=turn_input_id,
        )
        if not broker_events:
            if isinstance(raw_turn_id_for_preamble, str) and event_type in (
                "turn.done",
                "turn.cancelled",
            ):
                state.turn_input_ids.pop(raw_turn_id_for_preamble, None)
            if event_type in (
                "turn.item",
                "turn.delta",
                "session.model_reported",
                "usage.report",
            ) or (event_type == "turn.status" and _is_orphan_unknown_turn_status(envelope.event)):
                state.ack_tracker.register(envelope.seq)
                self._commit_local_seq(state, envelope.seq)
            return
        if (
            target_session_id is None
            and event_type == "turn.item"
            and state.persisted_user_message_fingerprints
            and is_user_turn_item(envelope.event.get("item"))
            and any(
                isinstance((data := ev.get("data")), Mapping)
                and isinstance((ev_turn_id := data.get("turn_id")), str)
                and isinstance((item_data := data.get("item_data")), Mapping)
                and isinstance((content := item_data.get("content")), list)
                and (ev_turn_id, *_user_content_fingerprint(content))
                in state.persisted_user_message_fingerprints
                for ev in broker_events
            )
        ):
            state.ack_tracker.register(envelope.seq)
            self._commit_local_seq(state, envelope.seq)
            return
        if target_session_id is None and event_type == "turn.item":
            raw_source_id = envelope.event.get("source_id")
            if isinstance(raw_source_id, str) and raw_source_id:
                state.last_item_id = raw_source_id
            ev_item = envelope.event.get("item")
            if (
                isinstance(ev_item, Mapping)
                and ev_item.get("kind") == "user_message"
                and isinstance(raw_source_id, str)
                and raw_source_id
            ):
                state.persisted_user_message_sources.add(raw_source_id)
        if event_type == "session.model_reported" and self._model_report_poster is not None:
            state.ack_tracker.register(envelope.seq)
            use_http = self._tunnel_supports_model_change is False or (
                self._tunnel_supports_model_change is None and not self._dispatcher.is_ready
            )
            if use_http:
                self._enqueue_pending_model_report(state, envelope.seq, broker_events[0])
                return
        if state.halted or self._dispatcher.is_session_halted(session_id):
            state.halted = True
            self._clear_turn_input_ids(state)
            return
        if envelope.seq in state.pending_forward_seqs:
            return

        state.ack_tracker.register(envelope.seq)
        state.pending_forward_seqs.add(envelope.seq)
        state.remaining_events_by_seq[envelope.seq] = len(broker_events)
        self._record_pending_turn_input_id_pop(
            state, envelope.seq, event_type, raw_turn_id_for_preamble
        )
        state.forward_queue.put_nowait(
            [(envelope.seq, ev, target_session_id) for ev in broker_events]
        )
        if state.forward_task is None or state.forward_task.done():
            state.forward_task = asyncio.create_task(
                self._session_forward_loop(state),
                name=f"harnessd-forward-{session_id}",
            )

    def _handle_compaction_status(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
    ) -> None:
        raw_status = envelope.event.get("status")
        poster = self._session_event_poster
        if raw_status not in ("in_progress", "completed", "failed") or poster is None:
            self._commit_local_seq(state, envelope.seq)
            return
        compact_data: dict[str, Any] | None = None
        if raw_status == "completed":
            raw_summary = envelope.event.get("summary")
            summary = (
                raw_summary
                if isinstance(raw_summary, str) and raw_summary.strip()
                else "Conversation compacted"
            )
            raw_tokens = envelope.event.get("token_count")
            token_count = (
                int(raw_tokens)
                if isinstance(raw_tokens, (int, float))
                and not isinstance(raw_tokens, bool)
                and raw_tokens >= 0
                else 0
            )
            compact_data = {
                "summary": summary,
                "last_item_id": state.last_item_id or "compact",
                "token_count": token_count,
            }
            raw_model = envelope.event.get("model")
            if isinstance(raw_model, str) and raw_model.strip():
                compact_data["model"] = raw_model.strip()

        status_posted = False

        async def _post_compaction() -> bool:
            nonlocal status_posted
            if not status_posted:
                await poster(
                    state.session_id,
                    {"type": "external_compaction_status", "data": {"status": raw_status}},
                )
                status_posted = True
            if compact_data is not None:
                await poster(
                    state.session_id,
                    {"type": "compaction", "data": compact_data},
                )
            return True

        self._enqueue_http_event(state, envelope.seq, "compaction.status", _post_compaction)

    def _build_subagent_start_payload(self, event: Mapping[str, Any]) -> dict[str, Any] | None:
        harness = str(event.get("harness") or "")
        subagent_id = event.get("subagent_id")
        if not isinstance(subagent_id, str) or not subagent_id:
            return None
        if harness == "claude":
            agent_type = event.get("agent_type")
            data: dict[str, Any] = {
                "subagent_id": subagent_id,
                "agent_type": (
                    agent_type if isinstance(agent_type, str) and agent_type else "subagent"
                ),
                "description": (
                    str(event["description"]) if isinstance(event.get("description"), str) else ""
                ),
            }
            tool_use_id = event.get("tool_use_id")
            if isinstance(tool_use_id, str) and tool_use_id:
                data["tool_use_id"] = tool_use_id
            return {"type": "external_subagent_start", "data": data}
        if harness == "codex":
            data = {"thread_id": subagent_id}
            for field_name in (
                "parent_thread_id",
                "tool_call_id",
                "agent_nickname",
                "agent_role",
                "prompt",
            ):
                val = event.get(field_name)
                if isinstance(val, str) and val:
                    data[field_name] = val
            return {"type": "external_codex_subagent_start", "data": data}
        if harness == "agy":
            data = {"cascade_id": subagent_id}
            for source, target in (
                ("tool_call_id", "tool_call_id"),
                ("agent_role", "role"),
                ("agent_type", "agent_type"),
            ):
                val = event.get(source)
                if isinstance(val, str) and val:
                    data[target] = val
            return {"type": "external_antigravity_subagent_start", "data": data}
        return None

    def _handle_subagent_started(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
    ) -> None:
        payload = self._build_subagent_start_payload(envelope.event)
        subagent_id = envelope.event.get("subagent_id")
        poster = self._session_event_poster
        if (
            payload is None
            or not isinstance(subagent_id, str)
            or not subagent_id
            or poster is None
        ):
            self._commit_local_seq(state, envelope.seq)
            return

        async def _post_subagent_start() -> bool:
            body = await poster(state.session_id, payload)
            child_session_id = body.get("child_session_id") if isinstance(body, Mapping) else None
            if not isinstance(child_session_id, str) or not child_session_id:
                raise RuntimeError(
                    f"{payload['type']} response missing child_session_id "
                    f"for session={state.session_id} subagent={subagent_id}"
                )
            state.subagent_child_ids[subagent_id] = child_session_id
            self._child_to_parent_session[child_session_id] = state.session_id
            await self._drain_pending_child_events(state, subagent_id, child_session_id)
            return True

        async def _on_subagent_start_dropped() -> None:
            self._drop_pending_child_events(
                state,
                subagent_id,
                reason=f"{payload['type']} permanently rejected",
            )

        self._enqueue_http_event(
            state,
            envelope.seq,
            "subagent.started",
            _post_subagent_start,
            subagent_id=subagent_id,
            on_permanent_drop=_on_subagent_start_dropped,
        )

    def _handle_subagent_status(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
    ) -> None:
        subagent_id = envelope.event.get("subagent_id")
        if not isinstance(subagent_id, str) or not subagent_id:
            self._commit_local_seq(state, envelope.seq)
            return
        child_session_id = state.subagent_child_ids.get(subagent_id)
        if child_session_id is None:
            self._hold_child_event(state, subagent_id, envelope)
            return
        self._forward_subagent_status(state, envelope, child_session_id)

    def _forward_subagent_status(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
        child_session_id: str,
    ) -> None:
        poster = self._session_event_poster
        if envelope.event.get("idle") is True and poster is not None:

            async def _post_subagent_idle() -> bool:
                await poster(
                    child_session_id,
                    {"type": "subagent.status", "data": {"idle": True}},
                )
                return True

            self._enqueue_http_event(state, envelope.seq, "subagent.status", _post_subagent_idle)
            return
        raw_status = str(envelope.event.get("status") or "idle")
        normalized = raw_status if raw_status in _BROKER_SESSION_STATUS_VALUES else "idle"
        if state.halted or self._dispatcher.is_session_halted(child_session_id):
            return
        if envelope.seq in state.pending_forward_seqs:
            return
        payload = {"type": "external_session_status", "data": {"status": normalized}}
        state.pending_forward_seqs.add(envelope.seq)
        state.remaining_events_by_seq[envelope.seq] = 1
        state.forward_queue.put_nowait([(envelope.seq, payload, child_session_id)])
        if state.forward_task is None or state.forward_task.done():
            state.forward_task = asyncio.create_task(
                self._session_forward_loop(state),
                name=f"harnessd-forward-{state.session_id}",
            )

    def _update_session_state_from_envelope(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
    ) -> None:
        event = envelope.event
        event_type = envelope.event_type
        if event_type == "turn.status":
            if _is_child_turn_status_event(event) or _is_orphan_unknown_turn_status(event):
                return
            raw_status = str(event.get("status", ""))
            turn_id = event.get("turn_id")
            if raw_status == "running":
                state.status = "running"
                if isinstance(turn_id, str):
                    state.active_turn_id = turn_id
            elif raw_status in ("idle", "waiting"):
                state.status = raw_status
                state.process_loss_count = 0
                if raw_status == "idle":
                    state.active_turn_id = None
            elif raw_status in _TURN_STATUS_IDLE_OUTCOMES:
                state.status = "idle"
                state.process_loss_count = 0
                state.active_turn_id = None
            elif raw_status == "failed" or raw_status in _TURN_STATUS_FAILED_OUTCOMES:
                state.status = "failed"
                state.active_turn_id = None
            elif raw_status and _normalize_turn_status(raw_status, turn_id) == "running":
                state.status = "running"
                if isinstance(turn_id, str):
                    state.active_turn_id = turn_id
        elif event_type == "turn.done":
            turn_id = event.get("turn_id")
            raw_status = str(event.get("status", "completed"))
            if isinstance(turn_id, str) and turn_id in state.pending_start_turn_ids:
                state.settled_before_start_turn_ids.add(turn_id)
            state.active_turn_id = None
            if raw_status == "failed":
                state.status = "failed"
            else:
                state.status = "idle"
                state.process_loss_count = 0
            tid = turn_id if isinstance(turn_id, str) else None
            self._signal_turn_unwound(state, tid)
            if tid is not None and (
                any(
                    sid == state.session_id and (entry.turn_id is None or entry.turn_id == tid)
                    for (sid, _), entry in self._open_approvals.items()
                )
                or any(
                    sid == state.session_id and (entry.turn_id is None or entry.turn_id == tid)
                    for (sid, _), entry in self._open_policies.items()
                )
            ):
                self._track_task(
                    asyncio.create_task(
                        self._cancel_open_approvals_and_policies(
                            state,
                            reason="turn_done",
                            turn_id=tid,
                        ),
                        name=f"harnessd-cancel-approvals-{state.session_id}-{tid}",
                    )
                )
        elif event_type == "turn.cancelled":
            turn_id = event.get("turn_id")
            if isinstance(turn_id, str) and turn_id in state.pending_start_turn_ids:
                state.settled_before_start_turn_ids.add(turn_id)
            state.active_turn_id = None
            state.status = "idle"
            tid = turn_id if isinstance(turn_id, str) else None
            self._signal_turn_unwound(state, tid)
            if tid is not None and (
                any(
                    sid == state.session_id and (entry.turn_id is None or entry.turn_id == tid)
                    for (sid, _), entry in self._open_approvals.items()
                )
                or any(
                    sid == state.session_id and (entry.turn_id is None or entry.turn_id == tid)
                    for (sid, _), entry in self._open_policies.items()
                )
            ):
                self._track_task(
                    asyncio.create_task(
                        self._cancel_open_approvals_and_policies(
                            state,
                            reason="turn_cancelled",
                            turn_id=tid,
                        ),
                        name=f"harnessd-cancel-approvals-{state.session_id}-{tid}",
                    )
                )
        elif event_type == "usage.report":
            snap = parse_usage_baseline(event)
            if snap is not None:
                state.last_usage = monotonic_merge_usage(state.last_usage, snap)

    def _signal_turn_unwound(self, state: SessionBridgeState, turn_id: str | None) -> None:
        for key in (turn_id, None):
            event = state.turn_unwind_events.get(key)
            if event is not None:
                event.set()

    async def _session_forward_loop(self, state: SessionBridgeState) -> None:
        while True:
            items = await state.forward_queue.get()
            try:
                if items is None:
                    return
                if state.halted or self._dispatcher.is_session_halted(state.session_id):
                    state.halted = True
                    self._clear_turn_input_ids(state)
                    continue
                grouped: list[tuple[str, list[tuple[int, dict[str, Any]]]]] = []
                for seq, payload, target_override in items:
                    target = target_override or state.session_id
                    if grouped and grouped[-1][0] == target:
                        grouped[-1][1].append((seq, payload))
                    else:
                        grouped.append((target, [(seq, payload)]))
                for target_sid, group_entries in grouped:
                    await self._submit_tracked_batch(
                        state,
                        group_entries,
                        target_session_id=target_sid,
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                _logger.exception("Forward loop error for session %s", state.session_id)
            finally:
                state.forward_queue.task_done()

    def _pending_http_count(self, state: SessionBridgeState) -> int:
        return len(state.http_queue)

    def _pending_child_event_count(self, state: SessionBridgeState) -> int:
        return sum(len(entries) for entries in state.pending_child_events.values())

    def _has_pending_subagent_start(self, state: SessionBridgeState, subagent_id: str) -> bool:
        return any(
            item.kind == "subagent.started" and item.subagent_id == subagent_id
            for item in state.http_queue
        )

    def _hold_child_event(
        self,
        state: SessionBridgeState,
        subagent_id: str,
        envelope: SessionEventEnvelope,
    ) -> None:
        state.ack_tracker.register(envelope.seq)
        bucket = state.pending_child_events.get(subagent_id)
        if bucket is not None and any(existing.seq == envelope.seq for existing in bucket):
            return
        if self._pending_child_event_count(state) >= self._max_pending_http_events:
            if not state.child_events_overflowed:
                state.child_events_overflowed = True
                _logger.warning(
                    "Pending child event buffer reached bound %d for session=%s; "
                    "leaving event seq=%d uncommitted for daemon replay",
                    self._max_pending_http_events,
                    state.session_id,
                    envelope.seq,
                )
            return
        if bucket is None:
            bucket = deque()
            state.pending_child_events[subagent_id] = bucket
        bucket.append(envelope)
        if not self._has_pending_subagent_start(state, subagent_id):
            self._schedule_subagent_resolve(state)

    async def _drain_pending_child_events(
        self,
        state: SessionBridgeState,
        subagent_id: str,
        child_session_id: str,
    ) -> None:
        pending = state.pending_child_events.pop(subagent_id, None)
        if not pending:
            return
        if self._pending_child_event_count(state) < self._max_pending_http_events:
            state.child_events_overflowed = False
        while pending:
            child_env = pending.popleft()
            if state.ack_tracker.is_committed(child_env.seq):
                continue
            if child_env.event_type == "subagent.status":
                self._forward_subagent_status(state, child_env, child_session_id)
            else:
                await self._forward_resolved_envelope(state, child_env, child_session_id)

    def _drop_pending_child_events(
        self,
        state: SessionBridgeState,
        subagent_id: str,
        *,
        reason: str,
    ) -> None:
        pending = state.pending_child_events.pop(subagent_id, None)
        if not pending:
            return
        if self._pending_child_event_count(state) < self._max_pending_http_events:
            state.child_events_overflowed = False
        while pending:
            child_env = pending.popleft()
            _logger.warning(
                "Dropping child event %s seq=%d for subagent_id=%s in session=%s (%s)",
                child_env.event_type,
                child_env.seq,
                subagent_id,
                state.session_id,
                reason,
            )
            self._commit_local_seq(state, child_env.seq)

    def _schedule_subagent_resolve(self, state: SessionBridgeState) -> None:
        lister = self._child_sessions_lister
        if lister is None or state.http_resolve_inflight:
            return
        state.http_resolve_inflight = True

        async def _resolve_children() -> bool:
            listing = await lister(state.session_id)
            if isinstance(listing, ChildSessionsListing):
                children: Sequence[Mapping[str, Any]] = listing.children
                complete = listing.complete
            else:
                children = listing
                complete = True
            resolved_pairs: list[tuple[str, str]] = []
            for child in children:
                if not isinstance(child, Mapping):
                    continue
                child_id = child.get("id")
                native_id = _extract_subagent_id_from_child_summary(child)
                if (
                    isinstance(child_id, str)
                    and child_id
                    and isinstance(native_id, str)
                    and native_id
                ):
                    state.subagent_child_ids[native_id] = child_id
                    self._child_to_parent_session[child_id] = state.session_id
                    resolved_pairs.append((native_id, child_id))
            for native_id, child_id in resolved_pairs:
                await self._drain_pending_child_events(state, native_id, child_id)
            unresolved = [
                sid
                for sid, bucket in state.pending_child_events.items()
                if bucket and not self._has_pending_subagent_start(state, sid)
            ]
            if (
                unresolved
                and complete
                and not (state.http_queue_overflowed or state.child_events_overflowed)
            ):
                # Authoritative complete listing with no pending start: child does not exist.
                for sid in unresolved:
                    self._drop_pending_child_events(state, sid, reason="no such child session")
                unresolved = []
            if unresolved:
                reason = "listing incomplete" if not complete else "pending buffer overflowed"
                raise _IncompleteChildListingError(
                    f"Child sessions still unresolved for session={state.session_id} "
                    f"({reason}): {', '.join(unresolved)}"
                )
            state.http_resolve_inflight = False
            return True

        async def _on_resolve_dropped() -> None:
            state.http_resolve_inflight = False
            for sid in list(state.pending_child_events):
                if not self._has_pending_subagent_start(state, sid):
                    self._drop_pending_child_events(
                        state,
                        sid,
                        reason="child_sessions lookup permanently refused",
                    )

        self._enqueue_http_event(
            state,
            None,
            "subagent.resolve",
            _resolve_children,
            on_permanent_drop=_on_resolve_dropped,
            bypass_bound=True,
        )

    def _enqueue_http_event(
        self,
        state: SessionBridgeState,
        seq: int | None,
        kind: str,
        run: Callable[[], Awaitable[bool]],
        *,
        payload: dict[str, Any] | None = None,
        subagent_id: str | None = None,
        on_permanent_drop: Callable[[], Awaitable[None]] | None = None,
        bypass_bound: bool = False,
    ) -> bool:
        if seq is not None:
            if state.ack_tracker.is_committed(seq) or seq in state.http_queued_seqs:
                return False
        if not bypass_bound and self._pending_http_count(state) >= self._max_pending_http_events:
            # Stays registered: a reopen would otherwise close this seq as a journal gap.
            if seq is not None:
                state.ack_tracker.register(seq)
            if not state.http_queue_overflowed:
                state.http_queue_overflowed = True
                _logger.warning(
                    "HTTP event queue reached bound %d for session=%s; "
                    "holding event %s seq=%s uncommitted for daemon replay",
                    self._max_pending_http_events,
                    state.session_id,
                    kind,
                    seq,
                )
            return False
        item = _PendingHttpEvent(
            seq=seq,
            kind=kind,
            run=run,
            payload=payload,
            subagent_id=subagent_id,
            on_permanent_drop=on_permanent_drop,
        )
        state.http_queue.append(item)
        if seq is not None:
            state.http_queued_seqs.add(seq)
        if not state.http_retry_active:
            state.http_idle.clear()
            state.http_wake.set()
        self._ensure_http_worker(state)
        return True

    def _ensure_http_worker(self, state: SessionBridgeState) -> None:
        if state.http_task is None or state.http_task.done():
            state.http_task = asyncio.create_task(
                self._session_http_loop(state),
                name=f"harnessd-http-{state.session_id}",
            )

    async def _flush_http_queue(self, state: SessionBridgeState) -> None:
        if not state.http_queue:
            return
        self._ensure_http_worker(state)
        if state.http_retry_active:
            state.http_idle.clear()
        state.http_wake.set()
        await state.http_idle.wait()

    async def _wait_http_retry(self, state: SessionBridgeState, delay: float) -> None:
        state.http_retry_active = True
        state.http_wake.clear()
        state.http_idle.set()
        sleep_task: asyncio.Task[Any] = asyncio.create_task(_await_any(self._sleep(delay)))
        wake_task: asyncio.Task[bool] = asyncio.create_task(state.http_wake.wait())
        try:
            await asyncio.wait(
                {sleep_task, wake_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            state.http_retry_active = False
            if state.http_queue:
                state.http_idle.clear()
            for task in (sleep_task, wake_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(sleep_task, wake_task, return_exceptions=True)

    async def _drop_http_head_item(
        self,
        state: SessionBridgeState,
        item: _PendingHttpEvent,
        *,
        previous_floor: int,
        message: str,
        exc: BaseException,
    ) -> None:
        _logger.warning(
            "%s %s for session=%s seq=%s (status=%s): %s",
            message,
            item.kind,
            state.session_id,
            item.seq,
            _http_status_code(exc),
            exc,
        )
        if state.http_queue and state.http_queue[0] is item:
            state.http_queue.popleft()
        if item.seq is not None:
            state.http_queued_seqs.discard(item.seq)
            self._commit_local_seq(state, item.seq)
        if item.on_permanent_drop is not None:
            await item.on_permanent_drop()
        if self._pending_http_count(state) < self._max_pending_http_events:
            state.http_queue_overflowed = False
        if state.ack_tracker.floor > previous_floor:
            await self._send_ack_floor_if_advanced(state)

    async def _session_http_loop(self, state: SessionBridgeState) -> None:
        try:
            while True:
                if not state.http_queue:
                    state.http_idle.set()
                    return
                state.http_idle.clear()
                item = state.http_queue[0]
                previous_floor = state.ack_tracker.floor
                try:
                    should_commit = await item.run()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 - classify permanent 4xx vs retryable
                    if _is_permanent_http_error(exc):
                        await self._drop_http_head_item(
                            state,
                            item,
                            previous_floor=previous_floor,
                            message="Broker permanently rejected",
                            exc=exc,
                        )
                        continue

                    item.attempts += 1
                    indefinite = _is_indefinite_retry_http_error(exc)
                    if not indefinite:
                        item.rejected_attempts += 1
                    if indefinite or item.rejected_attempts < self._http_max_retries:
                        delay = min(
                            self._http_retry_base_s * 2 ** min(item.attempts - 1, 16),
                            self._http_retry_max_s,
                        )
                        item.next_retry_at = self._clock() + delay
                        attempt_label = (
                            f"attempt {item.attempts}"
                            if indefinite
                            else f"attempt {item.rejected_attempts}/{self._http_max_retries}"
                        )
                        _logger.warning(
                            "Transient error posting %s for session=%s seq=%s "
                            "(%s); retrying in %.1fs: %s",
                            item.kind,
                            state.session_id,
                            item.seq,
                            attempt_label,
                            delay,
                            exc,
                        )
                        await self._wait_http_retry(state, delay)
                        continue

                    await self._drop_http_head_item(
                        state,
                        item,
                        previous_floor=previous_floor,
                        message=f"Exhausted {self._http_max_retries} retries posting",
                        exc=exc,
                    )
                    continue

                if state.http_queue and state.http_queue[0] is item:
                    state.http_queue.popleft()
                if item.seq is not None:
                    state.http_queued_seqs.discard(item.seq)
                    if should_commit:
                        self._commit_local_seq(state, item.seq)
                if self._pending_http_count(state) < self._max_pending_http_events:
                    state.http_queue_overflowed = False
                if state.ack_tracker.floor > previous_floor:
                    await self._send_ack_floor_if_advanced(state)
        finally:
            if not state.http_queue:
                state.http_idle.set()

    def _enqueue_pending_model_report(
        self,
        state: SessionBridgeState,
        seq: int,
        payload: dict[str, Any],
    ) -> None:
        poster = self._model_report_poster
        if poster is None:
            self._commit_local_seq(state, seq)
            return
        data = payload.get("data")
        switched = isinstance(data, Mapping) and data.get("switched") is True
        if not switched:
            # Legacy brokers (0.4.1) adopt HTTP model reports into model_override
            # when no pick is pending, so never send switched=false over HTTP.
            _logger.debug(
                "Suppressing observational external_model_change (switched=false) "
                "over HTTP fallback for session=%s seq=%d",
                state.session_id,
                seq,
            )
            self._commit_local_seq(state, seq)
            return

        async def _post_model() -> bool:
            await poster(state.session_id, payload)
            return True

        self._enqueue_http_event(
            state,
            seq,
            "model_report",
            _post_model,
            payload=payload,
        )

    def _maybe_report_external_session_id_from_envelope(
        self,
        state: SessionBridgeState,
        envelope: SessionEventEnvelope,
    ) -> None:
        event_type = envelope.event_type
        if event_type in ("subagent.started", "subagent.status"):
            return
        if event_type not in _EXTERNAL_SESSION_ID_EVENT_TYPES:
            return
        # Sub-agent threads must never overwrite the parent session's external_session_id.
        raw_subagent_id = envelope.event.get("subagent_id")
        if isinstance(raw_subagent_id, str) and raw_subagent_id:
            return
        raw_ext_id = envelope.event.get("external_session_id")
        if not isinstance(raw_ext_id, str):
            return
        ext_id = raw_ext_id.strip()
        if not ext_id:
            return
        if ext_id in state.rejected_external_session_ids:
            return
        state.observed_external_session_id = ext_id
        if self._external_session_id_poster is None:
            state.external_session_id = ext_id
            return
        if state.external_session_id is None:
            state.external_session_id = ext_id
        self._schedule_external_session_id_report(state, ext_id)

    def _schedule_external_session_id_report(
        self,
        state: SessionBridgeState,
        raw_ext_id: str,
    ) -> None:
        if self._external_session_id_poster is None:
            return
        ext_id = raw_ext_id.strip()
        if (
            not ext_id
            or ext_id == state.reported_external_session_id
            or ext_id in state.rejected_external_session_ids
        ):
            return
        sid = state.session_id
        existing_task = self._external_session_id_tasks.get(sid)
        if (
            state.pending_external_session_id == ext_id
            and existing_task is not None
            and not existing_task.done()
        ):
            return
        if existing_task is not None and not existing_task.done():
            existing_task.cancel()
        state.pending_external_session_id = ext_id
        state.external_session_id_failures = 0
        state.external_session_id_retry_at = 0.0
        self._external_session_id_in_flight.add(sid)
        self._external_session_id_attempt_done[sid] = asyncio.Event()
        task = asyncio.create_task(
            self._report_external_session_id_loop(state, ext_id),
            name=f"harnessd-external-id-{sid}",
        )
        self._external_session_id_tasks[sid] = task

    def _finish_external_id_attempt(self, session_id: str) -> None:
        self._external_session_id_in_flight.discard(session_id)
        attempt_done = self._external_session_id_attempt_done.get(session_id)
        if attempt_done is not None:
            attempt_done.set()

    async def _flush_pending_external_session_id(self, state: SessionBridgeState) -> None:
        sid = state.session_id
        if sid in self._external_session_id_in_flight:
            attempt_done = self._external_session_id_attempt_done.get(sid)
            if attempt_done is not None:
                await attempt_done.wait()

    async def _report_external_session_id_loop(
        self,
        state: SessionBridgeState,
        target_id: str,
    ) -> None:
        sid = state.session_id
        poster = self._external_session_id_poster
        current = asyncio.current_task()
        if poster is None:
            if self._external_session_id_tasks.get(sid) is current:
                self._finish_external_id_attempt(sid)
                self._external_session_id_tasks.pop(sid, None)
            return
        try:
            while state.pending_external_session_id == target_id:
                self._external_session_id_in_flight.add(sid)
                attempt_done = self._external_session_id_attempt_done.get(sid)
                if attempt_done is None or attempt_done.is_set():
                    self._external_session_id_attempt_done[sid] = asyncio.Event()
                try:
                    outcome = await poster(sid, target_id)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    if state.pending_external_session_id != target_id:
                        return
                    state.external_session_id_failures += 1
                    delay = min(
                        _EXTERNAL_SESSION_ID_RETRY_BASE_S
                        * 2 ** min(state.external_session_id_failures - 1, 16),
                        _EXTERNAL_SESSION_ID_RETRY_MAX_S,
                    )
                    state.external_session_id_retry_at = self._clock() + delay
                    _logger.warning(
                        "Transient error reporting external_session_id=%s for session=%s; "
                        "retrying in %.1fs",
                        target_id,
                        sid,
                        delay,
                        exc_info=True,
                    )
                    if self._external_session_id_tasks.get(sid) is current:
                        self._finish_external_id_attempt(sid)
                    await self._sleep(delay)
                    continue
                if state.pending_external_session_id != target_id:
                    return
                if outcome is False:
                    state.rejected_external_session_ids.add(target_id)
                    if state.external_session_id == target_id:
                        state.external_session_id = state.reported_external_session_id
                else:
                    state.reported_external_session_id = target_id
                    state.external_session_id = target_id
                state.pending_external_session_id = None
                state.external_session_id_failures = 0
                state.external_session_id_retry_at = 0.0
                return
        finally:
            if self._external_session_id_tasks.get(sid) is current:
                self._finish_external_id_attempt(sid)
                self._external_session_id_tasks.pop(sid, None)

    async def _submit_tracked_batch(
        self,
        state: SessionBridgeState,
        entries: Sequence[tuple[int, dict[str, Any]]],
        *,
        target_session_id: str | None = None,
    ) -> EventAckFrame | None:
        dispatch_session_id = target_session_id or state.session_id
        payloads: list[dict[str, Any]] = []
        for seq, payload in entries:
            payloads.append(payload)
            state.submitted_by_id[id(payload)] = seq
            state.submitted_fifo.append(_TrackedBrokerEvent(seq=seq, payload=payload))

        try:
            ack = await self._dispatcher.submit(dispatch_session_id, payloads)
        except ConnectionError:
            # Best-effort preview delta dropped while tunnel was disconnected.
            self._discard_uncommitted_entries(state, payloads)
            return None
        except Exception:
            self._discard_uncommitted_entries(state, payloads)
            raise
        finally:
            for seq, _ in entries:
                state.pending_forward_seqs.discard(seq)

        if dispatch_session_id == state.session_id:
            self._check_terminal_ack(state, ack)
        if ack.outcome == "applied":
            if any(ev.get("type") == "external_model_change" for ev in payloads[: ack.applied]):
                self._tunnel_supports_model_change = True
            if ack.error is None:
                applied_seqs = {seq for seq, _ in entries[: ack.applied]} - {
                    seq for seq, _ in entries[ack.applied :]
                }
                for seq in applied_seqs:
                    self._pop_turn_input_id_for_seq(state, seq)
            return ack

        if (
            ack.outcome == "rejected"
            and ack.status == 422
            and ack.error is not None
            and "not allowed on runner tunnel" in ack.error
            and ack.applied < len(entries)
            and entries[ack.applied][1].get("type") == "external_model_change"
            and self._model_report_poster is not None
        ):
            self._tunnel_supports_model_change = False
            self._discard_uncommitted_entries(state, payloads[ack.applied :])
            model_seq, model_payload = entries[ack.applied]
            previous_floor = state.ack_tracker.floor
            self._enqueue_pending_model_report(state, model_seq, model_payload)
            if state.ack_tracker.floor > previous_floor:
                await self._send_ack_floor_if_advanced(state)
            remainder = entries[ack.applied + 1 :]
            if remainder:
                return await self._submit_tracked_batch(
                    state,
                    remainder,
                    target_session_id=dispatch_session_id,
                )
            return ack

        if not ack.retryable and ack.outcome != "retry":
            for seq, _ in entries:
                self._pop_turn_input_id_for_seq(state, seq)
        self._discard_uncommitted_entries(state, payloads)
        return ack

    def _record_pending_turn_input_id_pop(
        self,
        state: SessionBridgeState,
        seq: int,
        event_type: str,
        turn_id: Any,
    ) -> None:
        if (
            isinstance(turn_id, str)
            and event_type in ("turn.done", "turn.cancelled")
            and turn_id in state.turn_input_ids
        ):
            state.pending_turn_input_id_pops[seq] = turn_id

    def _pop_turn_input_id_for_seq(self, state: SessionBridgeState, seq: int) -> None:
        turn_id = state.pending_turn_input_id_pops.pop(seq, None)
        if turn_id is not None:
            state.turn_input_ids.pop(turn_id, None)

    def _clear_turn_input_ids(self, state: SessionBridgeState) -> None:
        state.turn_input_ids.clear()
        state.pending_turn_input_id_pops.clear()

    def _discard_uncommitted_entries(
        self,
        state: SessionBridgeState,
        payloads: Sequence[dict[str, Any]],
    ) -> None:
        payload_ids = {id(payload) for payload in payloads}
        for payload_id in payload_ids:
            state.submitted_by_id.pop(payload_id, None)
        if state.submitted_fifo:
            state.submitted_fifo = deque(
                entry for entry in state.submitted_fifo if id(entry.payload) not in payload_ids
            )

    def _check_terminal_ack(self, state: SessionBridgeState, ack: EventAckFrame) -> None:
        if ack.outcome in ("moved", "not_found") or ack.status in (409, 404):
            state.halted = True
            state.halted_reason = ack.outcome or str(ack.status)
            self._clear_turn_input_ids(state)
            self._drain_halted_queue(state)

    def _drain_halted_queue(self, state: SessionBridgeState) -> None:
        while True:
            try:
                state.forward_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                state.forward_queue.task_done()
        state.pending_forward_seqs.clear()

    async def _on_ack_applied(
        self,
        session_id: str,
        _batch_id: str,
        committed_events: list[dict[str, Any]],
        ack: EventAckFrame,
    ) -> None:
        # Advance ackFloor ONLY on explicit broker-committed v2 `outcome="applied"`.
        if (
            ack.outcome != "applied"
            or ack.error is not None
            or ack.status in (404, 409)
            or ack.applied <= 0
        ):
            return

        state = self._sessions.get(session_id)
        if state is None:
            parent_id = self._child_to_parent_session.get(session_id)
            if parent_id is not None:
                state = self._sessions.get(parent_id)
        if state is None or state.halted:
            return

        count = min(ack.applied, len(committed_events))
        committed_seqs: list[int] = []
        for event in committed_events[:count]:
            seq = state.submitted_by_id.pop(id(event), None)
            if seq is not None:
                self._pop_fifo_entry(state, event, seq)
                committed_seqs.append(seq)
            else:
                matched_seq = self._pop_fifo_by_value(state, event)
                if matched_seq is not None:
                    committed_seqs.append(matched_seq)

        if not committed_seqs:
            return

        previous_floor = state.ack_tracker.floor
        for seq in committed_seqs:
            remaining = state.remaining_events_by_seq.get(seq)
            if remaining is not None:
                if remaining > 1:
                    state.remaining_events_by_seq[seq] = remaining - 1
                    continue
                state.remaining_events_by_seq.pop(seq, None)
            state.ack_tracker.mark_committed(seq)
            self._pop_turn_input_id_for_seq(state, seq)
        state.last_broker_committed_seq = max(
            state.last_broker_committed_seq,
            max(committed_seqs),
        )

        if state.ack_tracker.floor > previous_floor:
            await self._send_ack_floor_if_advanced(state)

    def _pop_fifo_entry(
        self,
        state: SessionBridgeState,
        payload: dict[str, Any],
        seq: int,
    ) -> None:
        for idx, entry in enumerate(state.submitted_fifo):
            if id(entry.payload) == id(payload) and entry.seq == seq:
                del state.submitted_fifo[idx]
                return

    def _pop_fifo_by_value(
        self,
        state: SessionBridgeState,
        payload: dict[str, Any],
    ) -> int | None:
        for idx, entry in enumerate(state.submitted_fifo):
            if entry.payload == payload:
                del state.submitted_fifo[idx]
                state.submitted_by_id.pop(id(entry.payload), None)
                return entry.seq
        return None

    def _commit_local_seq(self, state: SessionBridgeState, seq: int) -> None:
        # Local-only control events never advance daemon ackFloor on their own;
        # they only clear their seq so a later broker-committed Ack(outcome="applied")
        # can advance the contiguous floor cleanly.
        state.ack_tracker.mark_committed(seq)

    def _settle_local_seqs(self, state: SessionBridgeState, seqs: set[int]) -> None:
        if not seqs:
            return
        for seq in sorted(seqs):
            self._commit_local_seq(state, seq)
        seqs.clear()

    async def _send_ack_floor_if_advanced(self, state: SessionBridgeState) -> None:
        async with state.ack_lock:
            target_floor = state.ack_tracker.floor
            if target_floor <= state.ack_tracker.acked_floor:
                return
            if not self._client.connected:
                return
            try:
                ack_result = await self._client.session_ack(state.session_id, target_floor)
            except HarnessdError:
                _logger.warning(
                    "Failed to advance daemon ack_floor=%d for session %s",
                    target_floor,
                    state.session_id,
                    exc_info=True,
                )
                return
            state.ack_tracker.acked_floor = max(
                state.ack_tracker.acked_floor,
                ack_result.ack_floor,
            )

    # ── Approvals & disconnected permissions ───────────────────────────

    def _dispatch_approval_request(
        self,
        session_id: str,
        payload: ApprovalRequestPayload,
        *,
        seq: int | None,
    ) -> None:
        key = (session_id, payload.elicitation_id)
        if key in self._resolved_approvals:
            if seq is not None:
                self._commit_local_seq(self._ensure_session(session_id), seq)
            return
        existing = self._open_approvals.get(key)
        if existing is not None and existing.request_digest == payload.request_digest:
            if seq is not None:
                existing.pending_seqs.add(seq)
            return
        carried_seqs: set[int] = set()
        if existing is not None:
            carried_seqs.update(existing.pending_seqs)
            if existing.task is not None and not existing.task.done():
                existing.task.cancel()
        if seq is not None:
            carried_seqs.add(seq)

        open_entry = _OpenApproval(
            elicitation_id=payload.elicitation_id,
            request_digest=payload.request_digest,
            turn_id=payload.turn_id,
            pending_seqs=carried_seqs,
        )
        self._open_approvals[key] = open_entry

        if self._approval_proxy is None:
            return

        task = asyncio.create_task(
            self._run_approval_proxy(session_id, payload, open_entry),
            name=f"harnessd-approval-{session_id}-{payload.elicitation_id}",
        )
        open_entry.task = task
        self._track_task(task)

    async def _post_approval_decline_notice(
        self,
        session_id: str,
        elicitation_id: str,
        reason: str,
    ) -> None:
        if self._session_event_poster is None:
            return
        state = self._sessions.get(session_id)
        agent_name = state.harness if state is not None and state.harness else "omnigent"
        try:
            await self._session_event_poster(
                session_id,
                {
                    "type": "external_conversation_item",
                    "data": {
                        "item_type": "message",
                        "item_data": {
                            "role": "assistant",
                            "agent": agent_name,
                            "content": [
                                {
                                    "type": "output_text",
                                    "text": f"Approval declined: {reason}",
                                }
                            ],
                        },
                        "source_id": f"approval_decline:{elicitation_id}",
                    },
                },
            )
        except Exception:
            _logger.warning(
                "Failed to post approval decline notice for session=%s elicitation=%s",
                session_id,
                elicitation_id,
                exc_info=True,
            )

    async def _run_approval_proxy(
        self,
        session_id: str,
        payload: ApprovalRequestPayload,
        open_entry: _OpenApproval,
    ) -> None:
        assert self._approval_proxy is not None
        key = (session_id, payload.elicitation_id)
        try:
            verdict = await self._approval_proxy.request_approval(
                session_id,
                payload.elicitation_id,
                payload.request_digest,
                payload.params,
                turn_id=payload.turn_id,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _logger.exception(
                "Approval proxy failed for session=%s elicitation=%s (%s); failing closed",
                session_id,
                payload.elicitation_id,
                type(exc).__name__,
            )
            verdict = ApprovalVerdict(
                action="decline",
                content={
                    "reason": f"Approval proxy error ({type(exc).__name__}); declined fail-closed"
                },
            )

        if key in self._resolved_approvals:
            state = self._sessions.get(session_id)
            if state is not None:
                self._settle_local_seqs(state, open_entry.pending_seqs)
            return

        decline_reason: str | None = None
        if verdict.action != "accept" and isinstance(verdict.content, Mapping):
            raw_reason = verdict.content.get("reason")
            if isinstance(raw_reason, str) and raw_reason.strip():
                decline_reason = raw_reason.strip()

        try:
            await self._client.approval_verdict(
                session_id,
                payload.elicitation_id,
                payload.request_digest,
                verdict.action,
                content=verdict.content,
                verdict_seq=verdict.verdict_seq,
            )
            self._resolved_approvals.add(key)
            if self._open_approvals.get(key) is open_entry:
                self._open_approvals.pop(key, None)
            state = self._sessions.get(session_id)
            if state is not None:
                self._settle_local_seqs(state, open_entry.pending_seqs)
        except asyncio.CancelledError:
            raise
        except HarnessdError:
            _logger.warning(
                "Could not deliver approval verdict for session=%s elicitation=%s",
                session_id,
                payload.elicitation_id,
                exc_info=True,
            )
            return

        if decline_reason is not None:
            await self._post_approval_decline_notice(
                session_id,
                payload.elicitation_id,
                decline_reason,
            )

    # ── Policy sidecar ─────────────────────────────────────────────────

    def _dispatch_policy_evaluate(
        self,
        session_id: str,
        payload: PolicyEvaluatePayload,
        *,
        seq: int | None,
    ) -> None:
        key = (session_id, payload.evaluation_id)
        if key in self._resolved_policies:
            if seq is not None:
                self._commit_local_seq(self._ensure_session(session_id), seq)
            return
        existing = self._open_policies.get(key)
        if existing is not None:
            if seq is not None:
                existing.pending_seqs.add(seq)
            return
        pending_seqs = {seq} if seq is not None else set()
        open_policy = _OpenPolicy(
            evaluation_id=payload.evaluation_id,
            phase=payload.phase,
            turn_id=payload.turn_id,
            pending_seqs=pending_seqs,
        )
        self._open_policies[key] = open_policy
        task = asyncio.create_task(
            self._run_policy_evaluation(session_id, payload, open_policy),
            name=f"harnessd-policy-{session_id}-{payload.evaluation_id}",
        )
        open_policy.task = task
        self._track_task(task)

    async def _run_policy_evaluation(
        self,
        session_id: str,
        payload: PolicyEvaluatePayload,
        open_policy: _OpenPolicy,
    ) -> None:
        key = (session_id, payload.evaluation_id)
        try:
            if self._policy_evaluator is None:
                verdict = default_policy_verdict_for_phase(payload.phase)
            else:
                try:
                    raw_verdict = await self._invoke_policy_evaluator(session_id, payload)
                    verdict = _normalize_policy_verdict(raw_verdict, payload.phase)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 - phase-aware fail-closed/open fallback
                    _logger.warning(
                        "Policy evaluation failed for session=%s eval=%s phase=%s (%s); "
                        "using phase-aware fallback",
                        session_id,
                        payload.evaluation_id,
                        payload.phase,
                        exc,
                    )
                    verdict = default_policy_verdict_for_phase(
                        payload.phase,
                        reason=f"Policy evaluation failed for {payload.phase}: {exc}",
                    )

            if key in self._resolved_policies:
                state = self._sessions.get(session_id)
                if state is not None:
                    self._settle_local_seqs(state, open_policy.pending_seqs)
                return
            await self._client.policy_verdict(
                session_id,
                payload.evaluation_id,
                payload.phase,
                verdict.action,
                reason=verdict.reason,
                data=verdict.data,
            )
            self._resolved_policies.add(key)
            state = self._sessions.get(session_id)
            if state is not None:
                self._settle_local_seqs(state, open_policy.pending_seqs)
        except asyncio.CancelledError:
            raise
        except HarnessdError:
            _logger.warning(
                "Could not deliver policy verdict for session=%s eval=%s",
                session_id,
                payload.evaluation_id,
                exc_info=True,
            )
        finally:
            if self._open_policies.get(key) is open_policy:
                self._open_policies.pop(key, None)

    async def _invoke_policy_evaluator(
        self,
        session_id: str,
        payload: PolicyEvaluatePayload,
    ) -> PolicyVerdict | Mapping[str, Any]:
        assert self._policy_evaluator is not None
        coro = self._policy_evaluator(
            session_id,
            payload.evaluation_id,
            payload.phase,
            payload.data,
        )
        if self._policy_timeout_s is None:
            return await coro
        eval_task: asyncio.Task[PolicyVerdict | Mapping[str, Any]] = asyncio.create_task(
            _await_any(coro)
        )
        timer_task: asyncio.Task[Any] = asyncio.create_task(
            _await_any(self._sleep(self._policy_timeout_s))
        )
        try:
            done, pending = await asyncio.wait(
                {eval_task, timer_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if eval_task in done:
                return eval_task.result()
            raise TimeoutError(
                f"Policy evaluation {payload.evaluation_id} timed out after "
                f"{self._policy_timeout_s}s"
            )
        except asyncio.CancelledError:
            eval_task.cancel()
            timer_task.cancel()
            await asyncio.gather(eval_task, timer_task, return_exceptions=True)
            raise


__all__ = [
    "HARNESSD_FAIL_CLOSED_PHASES",
    "POLICY_ACTION_ALLOW",
    "POLICY_ACTION_DENY",
    "AckFloorTracker",
    "ApprovalProxy",
    "ApprovalVerdict",
    "CancelTurnResult",
    "ChildSessionsListing",
    "ColdResumeHandler",
    "DaemonLossOutcome",
    "ExternalSessionIdPoster",
    "HarnessdSessionBridge",
    "ModelReportPoster",
    "PolicyEvaluator",
    "PolicyVerdict",
    "RecoveryAdmissionResult",
    "RecoveryAdmitter",
    "SessionBridgeState",
    "SessionEventPoster",
    "SessionUsageAccumulator",
    "SettingsAppliedHandler",
    "default_policy_verdict_for_phase",
    "translate_session_event",
    "translate_session_events",
]
