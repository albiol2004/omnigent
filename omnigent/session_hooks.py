"""Per-session agent hooks a session's owner adds on create.

Shared by the server (create-time validation), the host (it hands the hooks
to the runner it spawns) and the harness launchers (they append the hooks for
their harness after Omnigent's own, in the session's private config). The
hook commands are as sensitive as env values: nothing here logs or echoes them.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping, Sequence
from typing import Any, Literal

SessionHookHarness = Literal["claude", "codex", "cursor"]

MAX_SESSION_HOOKS = 100
MAX_HOOK_COMMAND_BYTES = 8 * 1024
# Of the JSON-encoded list: stays under the 65,535-byte MySQL BLOB even if incompressible.
MAX_HOOKS_TOTAL_BYTES = 63 * 1024
MAX_HOOK_TIMEOUT_S = 600
MAX_HOOK_MATCHER_BYTES = 1024

#: Runner environment variable carrying the hooks (JSON list) from the host to
#: the harness launchers. Set by the host after the session env, so a session
#: cannot set it itself (``OMNIGENT_*`` names are reserved).
SESSION_HOOKS_ENV_VAR = "OMNIGENT_SESSION_HOOKS"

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
        if timeout_s is not None and not 1 <= timeout_s <= MAX_HOOK_TIMEOUT_S:
            errors.append((index, f"timeout_s must be 1-{MAX_HOOK_TIMEOUT_S}"))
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


def runner_session_hooks(
    harness: SessionHookHarness, env: Mapping[str, str] | None = None
) -> list[dict[str, Any]]:
    """The session's hooks for *harness*, read from the runner environment.

    :param harness: ``"claude"``, ``"codex"`` or ``"cursor"``.
    :param env: Environment to read; ``None`` uses :data:`os.environ`.
    :returns: The valid hooks for *harness*, in request order; empty when none.
    """
    raw = (os.environ if env is None else env).get(SESSION_HOOKS_ENV_VAR)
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
