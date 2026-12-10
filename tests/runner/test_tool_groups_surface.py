"""``tool_groups:`` on the runner side: the native relay and the dispatch gate.

Native harnesses see only the relay surface, and every other harness is held
to the spec's registered surface at dispatch, so a disabled group must vanish
from both — not just from ``ToolManager``.
"""

from __future__ import annotations

import asyncio
import json
from unittest.mock import MagicMock

import pytest

from omnigent.inner.datamodel import OSEnvSpec
from omnigent.runner.tool_dispatch import (
    _ungranted_tool_reason,
    build_native_relay_tool_schemas,
    execute_tool,
)
from omnigent.spec.types import MEMORY_TOOL_NAMES, AgentSpec, ToolGroupsConfig
from omnigent.tools.manager import ToolManager

_ALL_OFF = ToolGroupsConfig(
    browser=False,
    scheduled_tasks=False,
    comments=False,
    policies=False,
    agent_discovery=False,
    memory=False,
    files=False,
)
_ALL_ON = ToolGroupsConfig(files=True)
_FILE_TOOL_NAMES = frozenset({"sys_files_upload", "sys_files_list", "sys_files_download"})


def _spec(groups: ToolGroupsConfig) -> AgentSpec:
    """A minimal spec with the given tool groups."""
    return AgentSpec(spec_version=1, skills_filter="none", tool_groups=groups)


def _registered(spec: AgentSpec) -> set[str]:
    """Names ``ToolManager`` registers for *spec*."""
    return {s["function"]["name"] for s in ToolManager(spec).get_tool_schemas()}


def _gated() -> frozenset[str]:
    """Tools the seven groups control, derived from registration itself."""
    gated = frozenset(_registered(_spec(_ALL_ON)) - _registered(_spec(_ALL_OFF)))
    assert len(gated) == 35, sorted(gated)
    return gated


def _relay_names(spec: AgentSpec) -> set[str]:
    """Names the native relay advertises for *spec*."""
    return {schema["name"] for schema in build_native_relay_tool_schemas(spec)}


def test_native_relay_carries_every_group_but_files_by_default() -> None:
    """
    Without a ``tool_groups:`` block the relay advertises every gated tool but
    the file tools, which an agent turns on with ``files: true``.
    """
    assert _gated() >= MEMORY_TOOL_NAMES | _FILE_TOOL_NAMES
    default_names = _relay_names(_spec(ToolGroupsConfig()))
    missing = (_gated() - _FILE_TOOL_NAMES) - default_names
    assert not missing, f"relay dropped {sorted(missing)} by default"
    assert not (default_names & _FILE_TOOL_NAMES), sorted(default_names & _FILE_TOOL_NAMES)
    assert _relay_names(_spec(_ALL_ON)) >= _FILE_TOOL_NAMES


def test_native_relay_drops_disabled_groups() -> None:
    """
    With every group off the relay advertises none of the gated tools but
    keeps the keyless session reads and ``sys_cancel_task``.
    """
    names = _relay_names(_spec(_ALL_OFF))
    assert not (_gated() & names), f"relay still advertises {sorted(_gated() & names)}"
    assert {"sys_session_list", "sys_session_get_info", "sys_cancel_task"} <= names


def test_dispatch_refuses_a_disabled_group_tool() -> None:
    """A model that calls a disabled tool anyway is refused, not executed."""
    enabled_spec = _spec(_ALL_ON)
    trimmed_spec = _spec(_ALL_OFF)
    for name in sorted(_gated()):
        assert _ungranted_tool_reason(name, enabled_spec) is None, name
        reason = _ungranted_tool_reason(name, trimmed_spec)
        assert reason is not None and "not enabled for this agent" in reason, name
    default_spec = _spec(ToolGroupsConfig())
    for name in sorted(_FILE_TOOL_NAMES):
        reason = _ungranted_tool_reason(name, default_spec)
        assert reason is not None and "not enabled for this agent" in reason, name


def test_spec_less_relay_and_dispatch_leave_the_file_tools_off() -> None:
    """
    When the runner can't resolve a session's spec it can't see a
    ``files: true`` opt-in, so the relay leaves the file tools out and dispatch
    refuses them, while the always-on session reads still work.
    """
    spec_less = {schema["name"] for schema in build_native_relay_tool_schemas(None)}
    assert not (spec_less & _FILE_TOOL_NAMES), sorted(spec_less & _FILE_TOOL_NAMES)
    assert {"sys_session_list", "sys_session_get_info"} <= spec_less
    for name in sorted(_FILE_TOOL_NAMES):
        reason = _ungranted_tool_reason(name, None)
        assert reason is not None and "is not enabled" in reason, name
    assert _ungranted_tool_reason("sys_session_get_info", None) is None


def test_git_tool_requires_explicit_opt_in() -> None:
    """A session without git authority must not advertise or dispatch sys_git."""
    disabled = _spec(ToolGroupsConfig())
    enabled = _spec(ToolGroupsConfig(git=True))
    assert "sys_git" not in _relay_names(disabled)
    assert _ungranted_tool_reason("sys_git", disabled) is not None
    assert "sys_git" in _relay_names(enabled)
    assert _ungranted_tool_reason("sys_git", enabled) is None


@pytest.mark.asyncio
async def test_os_group_cannot_expose_or_dispatch_host_mutators() -> None:
    """Disabled host mutators must not escape through relay, direct or async dispatch."""
    all_os = {"sys_os_read", "sys_os_write", "sys_os_edit", "sys_os_shell"}
    disabled = _spec(ToolGroupsConfig(os=False))
    assert not _relay_names(disabled) & all_os
    for manager in (None, MagicMock()):
        kwargs = {
            "agent_spec": disabled,
            "effective_harness": "claude-sdk",
            "mcp_manager": manager,
        }
        direct = await execute_tool(tool_name="sys_os_shell", arguments="{}", **kwargs)
        assert "not enabled" in direct
        result = await execute_tool(
            tool_name="sys_call_async",
            arguments=json.dumps({"tool": "sys_os_shell", "args": "{}"}),
            session_inbox=asyncio.Queue(),
            session_async_tasks={},
            **kwargs,
        )
        assert "not enabled" in result


def test_os_group_does_not_register_non_native_mutators() -> None:
    spec = AgentSpec(spec_version=1, os_env=OSEnvSpec(), tool_groups=ToolGroupsConfig(os=False))
    names = set(ToolManager(spec, os_env_schema_only=True).get_tool_names())
    assert names & {"sys_os_read", "sys_os_write", "sys_os_edit", "sys_os_shell"} == {
        "sys_os_read"
    }


def test_failed_spec_resolution_refuses_host_mutators_but_none_keeps_defaults() -> None:
    from omnigent.runner.tool_dispatch import _os_tool_refusal

    for name in (
        "sys_os_write",
        "sys_os_edit",
        "sys_os_shell",
        "sys_terminal_launch",
        "sys_terminal_send",
    ):
        assert _ungranted_tool_reason(name, None, resolution_failed=True)
        assert _ungranted_tool_reason(name, None) is None
    assert _os_tool_refusal("sys_os_read", None, resolution_failed=True) is None


@pytest.mark.asyncio
async def test_disabled_os_group_refuses_host_terminal_through_all_dispatch_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.inner.datamodel import TerminalEnvSpec

    monkeypatch.setattr("omnigent.runtime.get_terminal_registry", lambda: MagicMock())
    spec = AgentSpec(
        spec_version=1,
        terminals={"bash": TerminalEnvSpec(command="bash")},
        tool_groups=ToolGroupsConfig(os=False),
    )
    assert not {"sys_terminal_launch", "sys_terminal_send"} & _relay_names(spec)
    for manager in (None, MagicMock()):
        for name in ("sys_terminal_launch", "sys_terminal_send"):
            assert "not enabled" in await execute_tool(
                tool_name=name, arguments="{}", agent_spec=spec, mcp_manager=manager
            )


def test_failed_spec_lookup_does_not_advertise_relay_mutators() -> None:
    mutators = {
        "sys_os_write",
        "sys_os_edit",
        "sys_os_shell",
        "sys_terminal_launch",
        "sys_terminal_send",
    }
    failed = {
        schema["name"] for schema in build_native_relay_tool_schemas(None, resolution_failed=True)
    }
    assert failed
    assert not failed & mutators


@pytest.mark.asyncio
async def test_relay_startup_does_not_advertise_mutators_after_lookup_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    import httpx

    from omnigent.errors import ErrorCode, OmnigentError
    from omnigent.harnesses.claude_native import bridge
    from omnigent.runner import app as runner_app

    captured = {}
    original_register = runner_app.register_resource_routes

    def register(*args: object, **kwargs: object) -> object:
        captured["ensure"] = kwargs["_ensure_comment_relay_started"]
        return original_register(*args, **kwargs)

    monkeypatch.setattr(runner_app, "register_resource_routes", register)
    relay = MagicMock()
    start = MagicMock(return_value=relay)
    monkeypatch.setattr(bridge, "start_tool_relay", start)
    monkeypatch.setattr(bridge, "post_tools_changed", lambda *args, **kwargs: None)

    async def resolver(agent_id: str, session_id: str | None) -> None:
        raise OmnigentError("failed", code=ErrorCode.INTERNAL_ERROR)

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"agent_id": "agent"})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="http://server"
    ) as client:
        runner_app.create_runner_app(server_client=client, spec_resolver=resolver)
        await captured["ensure"]("conv_relay", explicit_bridge_dir=tmp_path, await_notify=True)
    names = {schema["name"] for schema in start.call_args.kwargs["tools"]}
    mutators = {
        "sys_os_write",
        "sys_os_edit",
        "sys_os_shell",
        "sys_terminal_launch",
        "sys_terminal_send",
    }
    assert not names & mutators
