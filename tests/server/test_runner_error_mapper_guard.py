"""No code path can read a runner's answer without the one runner-error mapper.

Source-level guard over ``omnigent/server``. Every call that sends a request to a session
runner (``runner_client.post/get/put/patch/delete/send``, whatever the URL is spelled like and
whether it is a control event, a session init, a resource read or a download) is a *site*.
The answer of each site must flow into a ``runner_outcome`` mapper call in the same function,
or the function must sit in the reviewed allowlist below with its reason. The check is per
site, not per function, so a second runner call added to a function that already maps one
(an event handler's interrupt, a ``function_call_output`` relay) cannot hide behind it.

The pinned-account parser may only be called from the mapper module.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

SERVER = Path(__file__).resolve().parents[2] / "omnigent" / "server"

MAPPER_CALLS = {
    "raise_if_pinned",
    "runner_failure",
    "pinned_refusal_detail",
    "classify_runner_answer",
    "raise_for_runner_answer",
}

# How code names an HTTP client bound to a session's runner (a router lookup or a variable).
RUNNER_CLIENT = re.compile(r"(^|\.)(_?runner_client|routed\.client|forwarding_client)$")

SEND_METHODS = {"get", "post", "put", "patch", "delete", "request", "send", "stream"}

# Functions whose runner answer is read without the mapper, with the reason.
EXEMPT = {
    "_forward_approval_to_runner": "best-effort approval delivery; a failure is only logged",
    "_notify_runner_of_bundled_child": "best-effort cache priming for a child session",
    "_forward_codex_side_chat_turn": "errors go through _codex_side_chat_runner_error",
    "_resume_codex_side_chat": "errors go through _codex_side_chat_runner_error",
    "_post_ensure": "outcome built by the terminal-failure delegate",
    "_post_initialize": "returns the response to _ensure_runner_session_initialized",
    "stage_session_terminal_file": "refusals go through its own runner_refusal mapper",
    "_resource_snapshot": "best-effort terminal snapshot inside the SSE stream",
    "delete_session": "best-effort runner-side cleanup of a session being deleted",
    "_release_unreturned_runner_session": "best-effort cleanup of an unreturned fork",
    "_archive_stop": "best-effort runner-session teardown while archiving",
    "_handle_mcp_tools_list": "MCP tool result for the agent, not a session route",
    "_handle_mcp_tools_call": "MCP tool result for the agent, not a session route",
    "_load_model_options": "model catalog read; failure falls back to the static catalog",
    "_load_runner_catalog": "model catalog read; failure falls back to the static catalog",
    "_resolve_skill_meta_text_via_runner": "skill text read; failure falls back to no text",
    "_relay_runner_stream_once": "event relay stream; its own reconnect logic owns failures",
    "_run_runner_status_probe": "liveness probe; any failure reads as not live",
    "__call__": "background title generation; a failed forward just skips the title",
    "_reset_runner_session_agent_cache": "best-effort cache reset after an MCP edit",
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


def _names_in(node: ast.AST) -> set[str]:
    return {child.id for child in ast.walk(node) if isinstance(child, ast.Name)}


def _is_runner_send(call: ast.Call) -> bool:
    """Whether *call* sends a request to a runner (not a dict ``get`` or a websocket send)."""
    if not (isinstance(call.func, ast.Attribute) and call.func.attr in SEND_METHODS):
        return False
    receiver = ast.unparse(call.func.value)
    return bool(RUNNER_CLIENT.search(receiver)) and bool(call.args or call.keywords)


class _Function:
    """One function and the runner sites that belong to it, not to a nested function."""

    def __init__(self, path: Path, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        self.path = path
        self.node = node
        self.sites: list[ast.Call] = []
        self.parents: dict[ast.AST, ast.AST] = {}


def _functions() -> list[_Function]:
    found: list[_Function] = []

    def visit(path: Path, node: ast.AST, owner: _Function | None) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                current = _Function(path, child)
                found.append(current)
                visit(path, child, current)
                continue
            if owner is not None:
                owner.parents[child] = node
                if isinstance(child, ast.Call) and _is_runner_send(child):
                    owner.sites.append(child)
            visit(path, child, owner)

    for path in sorted(SERVER.rglob("*.py")):
        visit(path, ast.parse(path.read_text()), None)
    return found


def _answer_names(function: _Function, site: ast.Call) -> set[str]:
    """Names holding the site's answer: its assignment targets and what is derived from them."""
    node: ast.AST = site
    while node in function.parents and not isinstance(function.parents[node], ast.stmt):
        node = function.parents[node]
    statement = function.parents.get(node)
    names: set[str] = set()
    if isinstance(statement, ast.Assign):
        names = {
            t.id
            for target in statement.targets
            for t in ast.walk(target)
            if isinstance(t, ast.Name)
        }
    elif isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
        names = {statement.target.id}
    # ``answer = Wrapper(resp.status_code, resp.text)`` carries resp on to ``answer``.
    grown = True
    while grown:
        grown = False
        for stmt in ast.walk(function.node):
            if isinstance(stmt, ast.Assign) and _names_in(stmt.value) & names:
                for target in stmt.targets:
                    for name in _names_in(target) - names:
                        names.add(name)
                        grown = True
    return names


def _is_mapped(function: _Function, site: ast.Call) -> bool:
    """Whether the site's answer reaches a mapper call (or the site is one's argument)."""
    answer = _answer_names(function, site)
    for call in ast.walk(function.node):
        if not isinstance(call, ast.Call):
            continue
        func = call.func
        name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
        if name not in MAPPER_CALLS:
            continue
        arguments = [*call.args, *(keyword.value for keyword in call.keywords)]
        if any(site is inner for argument in arguments for inner in ast.walk(argument)):
            return True
        if any(_names_in(argument) & answer for argument in arguments):
            return True
    return False


def _unmapped_sites() -> list[str]:
    return sorted(
        f"{function.path.relative_to(SERVER)}:{site.lineno} {function.node.name}"
        for function in _functions()
        for site in function.sites
        if function.node.name not in EXEMPT and not _is_mapped(function, site)
    )


def test_every_runner_call_reads_its_answer_through_the_mapper() -> None:
    """Catches any runner request (event, GET, download, init) whose answer skips the mapper."""
    assert _unmapped_sites() == []


def test_the_guard_covers_event_handlers_and_get_proxies() -> None:
    """Catches the scan going blind to f-string URLs, GETs or the big event handler."""
    seen = {
        (function.node.name, site.func.attr)  # type: ignore[attr-defined]
        for function in _functions()
        for site in function.sites
    }
    assert ("_post_event_impl", "post") in seen
    assert ("_proxy_get_session_resources_to_runner", "get") in seen
    assert ("_proxy_get_to_runner", "get") in seen
    assert ("_stream_download_from_runner", "send") in seen


def test_a_second_runner_call_in_a_mapped_function_is_still_caught() -> None:
    """Catches per-function accounting: one mapped call must not excuse an unmapped neighbour."""
    source = (
        "async def handler(runner_client):\n"
        "    mapped = await runner_client.post(f'/v1/sessions/{1}/events', json={})\n"
        "    raise_if_pinned(mapped)\n"
        "    bypass = await runner_client.post(f'/v1/sessions/{1}/events', json={})\n"
        "    return bypass.status_code < 400\n"
    )
    tree = ast.parse(source)
    function = _Function(Path("x.py"), tree.body[0])  # type: ignore[arg-type]
    for node in ast.walk(tree.body[0]):
        for child in ast.iter_child_nodes(node):
            function.parents[child] = node
            if isinstance(child, ast.Call) and _is_runner_send(child):
                function.sites.append(child)
    assert [_is_mapped(function, site) for site in function.sites] == [True, False]


def test_the_exemption_list_has_no_stale_entries() -> None:
    """Catches an exemption surviving the runner call it excused."""
    sending = {function.node.name for function in _functions() if function.sites}
    assert sorted(set(EXEMPT) - sending) == []


def test_exempt_delegates_still_call_the_mapper() -> None:
    """Catches a delegate that exempt functions rely on losing its mapper call."""
    seen = {
        function.node.name: bool(_called_names(function.node) & MAPPER_CALLS)
        for function in _functions()
        if function.node.name in DELEGATES
    }
    assert set(seen) == DELEGATES
    assert [name for name, mapped in seen.items() if not mapped] == []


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
