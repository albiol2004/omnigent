"""A route that forwards to a runner cannot skip the one runner-error mapper.

Source-level guard: every function under ``omnigent/server`` that POSTs a control event,
session init or terminal ensure to a runner must read the answer through
``runner_outcome`` (or sit in the reviewed allowlist below), and the pinned-account
parser may only be called from that module. A new forwarding function fails here until
it is mapped or its exemption is justified.
"""

from __future__ import annotations

import ast
from pathlib import Path

SERVER = Path(__file__).resolve().parents[2] / "omnigent" / "server"

MAPPER_CALLS = {
    "raise_if_pinned",
    "runner_failure",
    "pinned_refusal_detail",
    "classify_runner_answer",
    "raise_for_runner_answer",
}

# Functions that return the runner's answer for their caller (routes) to read; each must
# itself call the mapper, so a route using one gets the mapping by construction.
FORWARDERS = {
    "_forward_session_change_to_runner_impl",
    "_stop_session_via_runner_impl",
    "_forward_event_to_runner",
    "_forward_native_terminal_message",
    "_dispatch_skill_slash_command_to_runner",
    "_post_codex_goal_event_to_runner",
    "_ensure_runner_session_initialized",
    "_proxy_post_to_runner",
    "_proxy_delete_to_runner",
    "_proxy_put_to_runner",
    "_proxy_patch_to_runner",
}

# Raw control POSTs that deliberately skip the mapper, with the reason.
EXEMPT = {
    "_forward_approval_to_runner": "best-effort approval delivery; a failure is only logged",
    "_notify_runner_of_bundled_child": "best-effort cache priming for a child session",
    "_forward_codex_side_chat_turn": "errors go through _codex_side_chat_runner_error",
    "_resume_codex_side_chat": "errors go through _codex_side_chat_runner_error",
    "_ensure_native_terminal_ready": "outcome built by the terminal-failure delegate",
    "_post_ensure": "outcome built by the terminal-failure delegate",
    "_post_initialize": "returns the response to _ensure_runner_session_initialized",
    "register_core_routes": "nested handlers audited through their named functions",
    "register_resources_routes": "nested handlers go through the _proxy_*_to_runner forwarders",
    "stage_session_terminal_file": "host file staging; carries no account state",
    "register_events_routes": "interrupt and side-chat posts only",
    "_post_event_impl": "interrupt and side-chat posts only",
}

# Mapper-aware helpers the exempt functions delegate to; they must keep calling it.
DELEGATES = {"_codex_side_chat_runner_error", "_native_terminal_failure_from_runner_response"}


def _called_names(node: ast.AST) -> set[str]:
    names: set[str] = set()
    for child in ast.walk(node):
        if isinstance(child, ast.Call):
            func = child.func
            names.add(func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", ""))
    return names


def _functions() -> list[tuple[Path, ast.AST]]:
    found = []
    for path in sorted(SERVER.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                found.append((path, node))
    return found


def _posts_control_event(function: ast.AST) -> bool:
    """Whether *function* sends an event, session init, terminal ensure or resource write."""
    for child in ast.walk(function):
        if (
            isinstance(child, ast.Call)
            and isinstance(child.func, ast.Attribute)
            and child.func.attr in {"post", "put", "patch", "delete", "request"}
            and "runner" in ast.unparse(child.func.value)
            and child.args
            and not isinstance(child.args[0], ast.Constant | ast.JoinedStr)
        ):
            # A URL held in a variable cannot be matched by spelling, so it always counts.
            return True
        if (
            isinstance(child, ast.Call)
            and isinstance(child.func, ast.Attribute)
            and child.func.attr == "post"
            and "client" in ast.unparse(child.func.value)
            and child.args
        ):
            target = ast.unparse(child.args[0])
            if (
                "/v1/sessions" in target and (target.endswith(("/events'", "'/v1/sessions'")))
            ) or "resources/terminals" in target:
                return True
    return False


def test_every_runner_control_post_goes_through_the_mapper() -> None:
    """Catches a new function POSTing to a runner and handing its raw status to the caller."""
    unmapped = sorted(
        f"{path.relative_to(SERVER)}:{node.name}"
        for path, node in _functions()
        if _posts_control_event(node)
        and not (_called_names(node) & MAPPER_CALLS)
        and node.name not in EXEMPT
    )
    assert unmapped == []


def test_forwarders_and_delegates_still_call_the_mapper() -> None:
    """Catches a forwarder losing its mapper call while routes keep trusting it."""
    seen: dict[str, bool] = {}
    for _path, node in _functions():
        if node.name in FORWARDERS | DELEGATES:
            seen[node.name] = bool(_called_names(node) & MAPPER_CALLS)
    assert set(seen) == FORWARDERS | DELEGATES
    assert [name for name, mapped in seen.items() if not mapped] == []


def test_the_exemption_list_has_no_stale_entries() -> None:
    """Catches an exemption surviving the function it excused."""
    posting = {node.name for _path, node in _functions() if _posts_control_event(node)}
    assert sorted(set(EXEMPT) - posting) == []


def test_only_the_mapper_module_parses_pinned_account_refusals() -> None:
    """Catches a route re-implementing the pinned-account check instead of using the mapper."""
    allowed = {"runner_outcome.py", "runner_session_init.py"}
    offenders = sorted(
        str(path.relative_to(SERVER))
        for path in SERVER.rglob("*.py")
        if path.name not in allowed
        and {"pinned_account_refusal", "pinned_account_refusal_from_response"}
        & _called_names(ast.parse(path.read_text()))
    )
    assert offenders == []
