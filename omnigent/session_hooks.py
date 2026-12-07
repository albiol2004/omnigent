"""Per-session agent hooks a session's owner adds on create.

Shared by the server (create-time validation), the host (it hands the hooks
to the runner it spawns) and the harness launchers (they append the hooks for
their harness after Omnigent's own, in the session's private config). The
hook commands are as sensitive as env values: nothing here logs or echoes them.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping, MutableMapping, Sequence
from typing import Any, Literal

SessionHookHarness = Literal["claude", "codex", "cursor"]

MAX_SESSION_HOOKS = 100
MAX_HOOK_COMMAND_BYTES = 8 * 1024
# Of the JSON-encoded list: stays under the 65,535-byte MySQL BLOB even if incompressible.
MAX_HOOKS_TOTAL_BYTES = 63 * 1024
MIN_HOOK_TIMEOUT_S = 1
MAX_HOOK_TIMEOUT_S = 600
MAX_HOOK_MATCHER_BYTES = 1024

#: Runner environment variable carrying the hooks (JSON list) from the host to
#: the harness launchers. Set by the host after the session env, so a session
#: cannot set it itself (``OMNIGENT_*`` names are reserved). The runner moves it
#: into memory at start (:func:`capture_session_hooks`) and it is a runner
#: secret (``RUNNER_AUTH_SECRET_ENV_VARS``), so no pane, tool, MCP server or
#: hook process inherits it.
SESSION_HOOKS_ENV_VAR = "OMNIGENT_SESSION_HOOKS"

#: Harnesses that apply the session's hooks of their family; the rest ignore them.
HOOK_APPLYING_HARNESSES: Mapping[str, SessionHookHarness] = {
    "claude-native": "claude",
    "codex-native": "codex",
    "cursor-native": "cursor",
    "cursor": "cursor",
}
#: Hook family of every harness that could run a family's hooks.
_HOOK_FAMILY_BY_HARNESS: Mapping[str, SessionHookHarness] = {
    **HOOK_APPLYING_HARNESSES,
    "claude": "claude",
    "claude-sdk": "claude",
    "codex": "codex",
}

# The hooks JSON this process took out of its environment (see capture_session_hooks).
_captured_hooks_json: str | None = None

UNSUPPORTED_HOST_MESSAGE = (
    "This session has agent hooks and its host is too old to apply them. "
    "Update omnigent on the host and reconnect it."
)

# Hook events each CLI accepts, read from the hook-event tables of the CLIs
# Omnigent launches (Claude Code 2.1.337, codex-cli 0.174.0, cursor-agent
# 2026.12.04). An unknown event could make the CLI reject the whole config,
# Omnigent's own hooks included, so anything else is refused at create.
CLAUDE_HOOK_EVENTS: frozenset[str] = frozenset(
    {
        "PreToolUse",
        "PostToolUse",
        "PostToolUseFailure",
        "PostToolBatch",
        "Notification",
        "UserPromptSubmit",
        "UserPromptExpansion",
        "SessionStart",
        "SessionEnd",
        "Stop",
        "StopFailure",
        "Interrupt",
        "SubagentStart",
        "SubagentStop",
        "PreCompact",
        "PostCompact",
        "PreModelSwitch",
        "PostModelSwitch",
        "PermissionRequest",
        "PermissionDenied",
        "Setup",
        "TeammateIdle",
        "TaskCreated",
        "TaskCompleted",
        "Elicitation",
        "ElicitationResult",
        "ConfigChange",
        "WorktreeCreate",
        "WorktreeRemove",
        "InstructionsLoaded",
        "CwdChanged",
        "FileChanged",
        "DirectoryAdded",
        "MessageDisplay",
        "PreSkillShellCommand",
    }
)
CODEX_HOOK_EVENTS: frozenset[str] = frozenset(
    {
        "SessionStart",
        "SessionEnd",
        "UserPromptSubmit",
        "PreToolUse",
        "PermissionRequest",
        "PostToolUse",
        "PreCompact",
        "PostCompact",
        "SubagentStart",
        "SubagentStop",
        "Stop",
    }
)
CURSOR_HOOK_EVENTS: frozenset[str] = frozenset(
    {
        "sessionStart",
        "sessionEnd",
        "preToolUse",
        "postToolUse",
        "postToolUseFailure",
        "beforeShellExecution",
        "afterShellExecution",
        "beforeMCPExecution",
        "afterMCPExecution",
        "beforeReadFile",
        "afterFileEdit",
        "beforeSubmitPrompt",
        "afterAgentResponse",
        "afterAgentThought",
        "preCompact",
        "subagentStart",
        "subagentStop",
        "stop",
    }
)
HOOK_EVENTS_BY_HARNESS: Mapping[str, frozenset[str]] = {
    "claude": CLAUDE_HOOK_EVENTS,
    "codex": CODEX_HOOK_EVENTS,
    "cursor": CURSOR_HOOK_EVENTS,
}


def session_hook_limits() -> dict[str, Any]:
    """The limits :func:`session_hook_errors` enforces, for clients to check against.

    :returns: ``{events: {harness: [event, ...]}, applying_harnesses, max_hooks,
        max_command_bytes, max_total_bytes, max_matcher_bytes, timeout_s: {min, max}}``.
    """
    return {
        "events": {harness: sorted(events) for harness, events in HOOK_EVENTS_BY_HARNESS.items()},
        "applying_harnesses": dict(HOOK_APPLYING_HARNESSES),
        "max_hooks": MAX_SESSION_HOOKS,
        "max_command_bytes": MAX_HOOK_COMMAND_BYTES,
        "max_total_bytes": MAX_HOOKS_TOTAL_BYTES,
        "max_matcher_bytes": MAX_HOOK_MATCHER_BYTES,
        "timeout_s": {"min": MIN_HOOK_TIMEOUT_S, "max": MAX_HOOK_TIMEOUT_S},
    }


def session_hook_errors(hooks: Sequence[Mapping[str, Any]]) -> list[tuple[int | None, str]]:
    """Check requested hooks without echoing any command.

    :param hooks: Hooks as dicts, e.g. ``[{"harness": "claude", "event": "Stop",
        "matcher": None, "command": "./notify.sh", "timeout_s": 30}]``.
    :returns: ``(hook index or None, message)`` per problem; empty when valid.
    """
    errors: list[tuple[int | None, str]] = []
    if len(hooks) > MAX_SESSION_HOOKS:
        errors.append((None, f"hooks may hold at most {MAX_SESSION_HOOKS} entries"))
    for index, hook in enumerate(hooks):
        harness = hook.get("harness")
        event = hook.get("event")
        events = HOOK_EVENTS_BY_HARNESS.get(str(harness))
        if events is None:
            errors.append((index, "harness must be one of claude, codex, cursor"))
        elif event not in events:
            errors.append(
                (
                    index,
                    f"unknown {harness} hook event {event!r}; expected one of "
                    + ", ".join(sorted(events)),
                )
            )
        command = hook.get("command")
        if not isinstance(command, str) or not command.strip():
            errors.append((index, "command must be a non-empty string"))
        else:
            if len(command.encode()) > MAX_HOOK_COMMAND_BYTES:
                errors.append((index, f"command exceeds {MAX_HOOK_COMMAND_BYTES} bytes"))
            if "\x00" in command:
                errors.append((index, "command may not contain NUL"))
        matcher = hook.get("matcher")
        if matcher is not None:
            if len(str(matcher).encode()) > MAX_HOOK_MATCHER_BYTES:
                errors.append((index, f"matcher exceeds {MAX_HOOK_MATCHER_BYTES} bytes"))
            if "\x00" in str(matcher):
                errors.append((index, "matcher may not contain NUL"))
        timeout_s = hook.get("timeout_s")
        if timeout_s is not None and not MIN_HOOK_TIMEOUT_S <= timeout_s <= MAX_HOOK_TIMEOUT_S:
            errors.append((index, f"timeout_s must be {MIN_HOOK_TIMEOUT_S}-{MAX_HOOK_TIMEOUT_S}"))
    if len(json.dumps(list(hooks))) > MAX_HOOKS_TOTAL_BYTES:
        errors.append((None, f"hooks exceed {MAX_HOOKS_TOTAL_BYTES} bytes when JSON-encoded"))
    return errors


def usable_session_hooks(hooks: object) -> list[dict[str, Any]]:
    """Keep only well-formed, valid hooks, whatever a (newer) server sent.

    :param hooks: Hooks from a launch frame or the runner env, e.g. a list of dicts.
    :returns: The valid hooks, each with ``harness``, ``event``, ``matcher``,
        ``command`` and ``timeout_s``.
    """
    if not isinstance(hooks, list):
        return []
    usable: list[dict[str, Any]] = []
    for raw in hooks[:MAX_SESSION_HOOKS]:
        if not isinstance(raw, dict):
            continue
        hook = {
            "harness": raw.get("harness"),
            "event": raw.get("event"),
            "matcher": raw.get("matcher"),
            "command": raw.get("command"),
            "timeout_s": raw.get("timeout_s"),
        }
        if hook["matcher"] is not None and not isinstance(hook["matcher"], str):
            continue
        timeout_s = hook["timeout_s"]
        if timeout_s is not None and (
            isinstance(timeout_s, bool) or not isinstance(timeout_s, int)
        ):
            continue
        if not session_hook_errors([hook]):
            usable.append(hook)
    return usable


def unapplied_hooks_harness(hooks: Sequence[Mapping[str, Any]], harness: str | None) -> str | None:
    """The agent's harness when it would silently skip hooks of its own family.

    :param hooks: Requested hooks, e.g. ``[{"harness": "codex", ...}]``.
    :param harness: The agent's canonical harness, e.g. ``"codex"`` (SDK);
        ``"auto"`` or ``None`` (not decided yet) never refuses.
    :returns: *harness* when it cannot apply hooks sent for its family, e.g.
        ``"codex"`` for Codex hooks on the Codex SDK; else ``None``. Hooks for
        another family (one list per repo) are fine.
    """
    if harness is None or harness in HOOK_APPLYING_HARNESSES:
        return None
    family = _HOOK_FAMILY_BY_HARNESS.get(harness)
    if family is not None and any(hook.get("harness") == family for hook in hooks):
        return harness
    return None


def capture_session_hooks(environ: MutableMapping[str, str] | None = None) -> None:
    """Move the hooks out of the process environment into this process's memory.

    Called at runner start (and by the Cursor SDK harness before it spawns
    anything), so nothing the process starts later inherits the commands. A
    relaunch in the same process still applies them from memory.

    :param environ: Environment to take them from; ``None`` uses :data:`os.environ`.
    """
    global _captured_hooks_json
    raw = (os.environ if environ is None else environ).pop(SESSION_HOOKS_ENV_VAR, None)
    if raw is not None:
        _captured_hooks_json = raw


def session_hooks_spawn_env(harness: str) -> dict[str, str]:
    """The hooks to hand a harness subprocess explicitly (runner env secrets are stripped).

    :param harness: The subprocess's canonical harness, e.g. ``"cursor"``.
    :returns: ``{SESSION_HOOKS_ENV_VAR: <json>}`` with that harness family's
        hooks when it applies them in-process (Cursor SDK), else ``{}``.
    """
    if harness != "cursor":
        return {}
    hooks = runner_session_hooks("cursor")
    return {SESSION_HOOKS_ENV_VAR: json.dumps(hooks)} if hooks else {}


def runner_session_hooks(
    harness: SessionHookHarness, env: Mapping[str, str] | None = None
) -> list[dict[str, Any]]:
    """The session's hooks for *harness*, as the host handed them to this runner.

    :param harness: ``"claude"``, ``"codex"`` or ``"cursor"``.
    :param env: Environment to read; ``None`` reads the hooks this process
        captured (:func:`capture_session_hooks`, done here if still pending).
    :returns: The valid hooks for *harness*, in request order; empty when none.
    """
    if env is None:
        capture_session_hooks()
        raw = _captured_hooks_json
    else:
        raw = env.get(SESSION_HOOKS_ENV_VAR)
    if not raw:
        return []
    try:
        decoded = json.loads(raw)
    except ValueError:
        return []
    return [hook for hook in usable_session_hooks(decoded) if hook["harness"] == harness]


def claude_style_hook_entries(
    hooks: Sequence[Mapping[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Claude Code / Codex ``hooks`` entries for *hooks*, grouped by event.

    :param hooks: Hooks of one harness, from :func:`runner_session_hooks`.
    :returns: ``{event: [{"matcher"?: ..., "hooks": [{"type": "command", ...}]}]}``.
    """
    entries: dict[str, list[dict[str, Any]]] = {}
    for hook in hooks:
        command: dict[str, Any] = {"type": "command", "command": hook["command"]}
        if hook.get("timeout_s") is not None:
            command["timeout"] = hook["timeout_s"]
        entry: dict[str, Any] = {"hooks": [command]}
        if hook.get("matcher") is not None:
            entry["matcher"] = hook["matcher"]
        entries.setdefault(str(hook["event"]), []).append(entry)
    return entries


def hook_wrapper_script(command: str) -> str:
    """A ``/bin/sh`` script running *command*, for runners that exec hooks without a shell.

    :param command: The hook's shell command, e.g. ``"./scripts/check.sh --strict"``.
    :returns: Script text.
    """
    return f"#!/bin/sh\n{command}\n"
