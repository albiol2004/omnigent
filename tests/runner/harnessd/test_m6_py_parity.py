"""Targeted M6 Python v2 parity tests across claude, codex, and opencode."""

from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from omnigent.errors import OmnigentError
from omnigent.runner.app import _extract_v2_prompt, create_runner_app
from omnigent.runner.harness_v2_config import HARNESS_V2_ENV_VAR
from omnigent.runner.harnessd import (
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
)
from omnigent.runner.harnessd.config_resolver import (
    extract_v2_prompt_and_input_items,
    resolve_v2_configs,
    resolve_v2_mcp_config,
    resolve_v2_model,
    resolve_v2_permission_settings,
    resolve_v2_usage_baseline,
)
from omnigent.runner.harnessd.errors import (
    DAEMON_RESTARTED_MESSAGE,
    RPC_ERR_SESSION_NOT_FOUND,
    RPC_ERR_TURN_STATE,
    HarnessdDisconnectedError,
    HarnessdRpcError,
    HarnessdSessionNotFoundError,
    HarnessdTurnStateError,
)
from omnigent.runner.native.orchestration import ResolvedSpec
from omnigent.runner.resource_routes import WS_CLOSE_TERMINAL_NOT_FOUND
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.spec.types import AgentSpec, ExecutorSpec, MCPServerConfig, SkillSpec
from omnigent.stores.conversation_store import (
    CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY,
    PROJECT_IDENTITY_LABEL_KEY,
    ROLE_APPROVAL_REQUIRED_LABEL_KEY,
)
from tests.runner.harnessd._fake_daemon import FakeClock, FakeHarnessdServer
from tests.runner.harnessd.test_v2_router import _ConcurrentFakeHarnessdServer

_V2_CAPS: tuple[str, ...] = (
    "structured-harness-v1",
    "event-ack-v2",
    "harness-v2:claude",
    "harness-v2:codex",
    "harness-v2:opencode",
)
_V2_BROKER_BODY: dict[str, Any] = {"labels": {"omnigent.runner.adapter": "v2"}}


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


class _NoV1ProcessManager:
    """Stub process manager that fails loudly if v1 ``get_client`` is called."""

    def __init__(self) -> None:
        self.get_client_calls = 0

    def set_respawn_hook(self, _hook: Any) -> None:
        pass

    def clear_in_flight(self, _session_id: str) -> None:
        pass

    def has_active_turn(self, _session_id: str) -> bool:
        return False

    def has_session(self, _session_id: str) -> bool:
        return False

    def registered_client(self, _session_id: str) -> None:
        return None

    async def get_client(self, *_args: Any, **_kwargs: Any) -> Any:
        self.get_client_calls += 1
        raise AssertionError("v1 process_manager.get_client must not be called for v2 turns")


class _FakeAsgiWebSocket:
    """Minimal in-loop WebSocket fake driving FastAPI/Starlette attach handlers directly."""

    def __init__(self, incoming: list[dict[str, Any]]) -> None:
        self._incoming = list(incoming)
        self.accepted = False
        self.closed_code: int | None = None
        self.closed_reason: str | None = None
        self.sent_bytes: list[bytes] = []

    async def accept(self) -> None:
        self.accepted = True

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed_code = code
        self.closed_reason = reason

    async def send_bytes(self, data: bytes) -> None:
        self.sent_bytes.append(data)

    async def receive(self) -> dict[str, Any]:
        if self._incoming:
            return self._incoming.pop(0)
        return {"type": "websocket.disconnect", "code": 1000}


def _make_resolved_spec(
    bundle_dir: Path,
    *,
    harness: str,
    model: str = "test-model-1",
    instructions: str = "Follow strict repository rules.",
    skills_filter: str | list[str] = "all",
    permission_mode: str | None = None,
) -> ResolvedSpec:
    skills_dir = bundle_dir / "skills" / "review"
    skills_dir.mkdir(parents=True, exist_ok=True)
    executor_config: dict[str, Any] = {"harness": harness}
    if permission_mode is not None:
        executor_config["permission_mode"] = permission_mode
    spec = AgentSpec(
        spec_version=1,
        name="parity-agent",
        description="Test parity agent",
        instructions=instructions,
        executor=ExecutorSpec(
            type="omnigent",
            model=model,
            config=executor_config,
        ),
        skills=[
            SkillSpec(
                name="review",
                description="Review code",
                content="# Review skill body",
                skill_dir=skills_dir,
            )
        ],
        mcp_servers=[
            MCPServerConfig(
                name="docs",
                transport="http",
                url="https://docs.example/mcp",
                headers={"X-Test": "1"},
            ),
            MCPServerConfig(
                name="local-tools",
                transport="stdio",
                command="python3",
                args=["-m", "example_mcp"],
                env={"FOO": "bar"},
            ),
        ],
        skills_filter=skills_filter,
    )
    return ResolvedSpec(spec=spec, workdir=bundle_dir)


def _complete_turn_handler(server: FakeHarnessdServer) -> Any:
    async def _handle(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        await server.emit_session_event(
            sid,
            1,
            {"type": "turn.delta", "turn_id": tid, "delta": "ok"},
            writer=writer,
        )
        await server.emit_session_event(
            sid,
            2,
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": f"edge-{tid}",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    return _handle


@pytest.mark.parametrize(
    ("harness_name", "canonical", "expected_mcp_key", "expected_permission", "launch_args"),
    [
        (
            "claude-native",
            "claude",
            "mcpServers",
            "acceptEdits",
            ["--permission-mode", "acceptEdits"],
        ),
        (
            "codex-native",
            "codex",
            "mcp_servers",
            "ask-for-approval",
            ["--sandbox", "workspace-write", "--ask-for-approval", "on-request"],
        ),
        (
            "opencode-native",
            "opencode",
            "omnigent",
            None,
            None,
        ),
    ],
)
async def test_v2_session_open_and_turn_start_full_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    harness_name: str,
    canonical: str,
    expected_mcp_key: str,
    expected_permission: str | None,
    launch_args: list[str] | None,
) -> None:
    """Items 1, 2, 3, 4, 5, 6, 8 arrive on session.open and turn.start for all 3 harnesses."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, canonical)
    bundle_dir = tmp_path / f"bundle-{canonical}"
    bundle_dir.mkdir()
    skills_filter: str | list[str] = "none" if canonical == "claude" else "all"
    resolved_spec = _make_resolved_spec(
        bundle_dir,
        harness=harness_name,
        model=f"{canonical}-default-model",
        skills_filter=skills_filter,
    )

    session_id = f"sess-parity-{canonical}"
    snapshot_payload: dict[str, Any] = {
        "id": session_id,
        "agent_id": "agent-parity",
        "workspace": str(tmp_path / "work"),
        "external_session_id": f"ext-{canonical}-resume-1",
        "model_override": f"{canonical}-override-model",
        "reasoning_effort": "high",
        "cost_control_mode_override": "on",
        "terminal_launch_args": launch_args,
        "native_usage_baseline": {
            "cumulative_input_tokens": 120,
            "cumulative_output_tokens": 45,
            "cumulative_cache_read_input_tokens": 30,
            "cumulative_cost_usd": 0.42,
        },
        "labels": {"omnigent.runner.adapter": "v2"},
    }

    async def _spec_resolver(_agent_id: str, _sid: str | None = None) -> ResolvedSpec:
        return resolved_spec

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=snapshot_payload))
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                spec_resolver=_spec_resolver,
                harnessd_v2_runner=runner,
            )
            try:
                img_b64 = base64.b64encode(b"fake-png-bytes").decode("ascii")
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": harness_name,
                            "agent_id": "agent-parity",
                            "system_prompt": "Top-level system prompt.",
                            "content": [
                                {"type": "text", "text": "Inspect this image"},
                                {
                                    "type": "input_image",
                                    "image_url": f"data:image/png;base64,{img_b64}",
                                },
                            ],
                        },
                    )
                assert resp.status_code == 200
                assert process_manager.get_client_calls == 0

                open_call = next(p for m, p in server.received_calls if m == "session.open")
                # 1. MCP config includes both declared spec servers and the Omnigent MCP server.
                mcp_config = open_call["mcp_config"]
                assert expected_mcp_key in mcp_config
                if canonical == "claude":
                    assert "omnigent" in mcp_config["mcpServers"]
                    assert "docs" in mcp_config["mcpServers"]
                    assert "local-tools" in mcp_config["mcpServers"]
                    assert open_call["setting_sources"] == []
                elif canonical == "codex":
                    assert "omnigent" in mcp_config["mcp_servers"]
                    assert "docs" in mcp_config["mcp_servers"]
                    assert "local-tools" in mcp_config["mcp_servers"]
                    assert open_call["sandbox_mode"] == "workspace-write"
                    assert open_call["approval_policy"] == "on-request"
                else:
                    assert "omnigent" in mcp_config
                    assert "docs" in mcp_config
                    assert "local-tools" in mcp_config

                # 2. Instructions / system prompt / skills / plugins.
                assert open_call["system_prompt"] == "Top-level system prompt."
                assert "Follow strict repository rules." in open_call["append_system_prompt"]
                assert any(
                    "Follow strict repository rules." in entry
                    for entry in open_call["instructions"]
                )
                assert open_call["skills"][0]["name"] == "review"
                assert open_call["plugins"] == [{"path": str(bundle_dir), "type": "local"}]

                # 4. Initial model and reasoning_effort.
                assert open_call["model"] == f"{canonical}-override-model"
                assert open_call["reasoning_effort"] == "high"

                # 5. Permission mode.
                if expected_permission is not None:
                    assert open_call["permission_mode"] == expected_permission

                # 6. external_session_id for resume.
                assert open_call["external_session_id"] == f"ext-{canonical}-resume-1"

                # 8. Usage baseline & cost control mode.
                assert open_call["cost_control_mode"] == "on"
                assert open_call["native_usage_baseline"]["input_tokens"] == 120
                assert open_call["native_usage_baseline"]["output_tokens"] == 45
                assert open_call["native_usage_baseline"]["cache_read_tokens"] == 30
                assert open_call["native_usage_baseline"]["cost_usd"] == pytest.approx(0.42)

                # 3. Multimodal input_items arrive canonically in turn.start.
                turn_start = next(p for m, p in server.received_calls if m == "turn.start")
                assert turn_start["prompt"] == "Inspect this image"
                assert turn_start["input_items"] == [
                    {"type": "text", "text": "Inspect this image"},
                    {"type": "image", "mime_type": "image/png", "data": img_b64},
                ]
                assert turn_start["model"] == f"{canonical}-override-model"
                assert turn_start["reasoning_effort"] == "high"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_mid_session_model_and_effort_updates_and_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 4: mid-session changes propagate via turn.start, set_model, and set_effort."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    session_id = "sess-mid-update"
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    # First turn opens the session with model-a / low.
                    r1 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "model_override": "claude-model-a",
                            "reasoning": {"effort": "low"},
                            "content": [{"type": "text", "text": "turn 1"}],
                        },
                    )
                    assert r1.status_code == 200

                    # Second turn updates model & effort inline -> set_model/set_effort.
                    r2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "model_override": "claude-model-b",
                            "reasoning": {"effort": "high"},
                            "content": [{"type": "text", "text": "turn 2"}],
                        },
                    )
                    assert r2.status_code == 200

                    # Direct mid-session effort_change route.
                    r_effort = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "effort_change", "effort": "medium"},
                    )
                    assert r_effort.status_code == 204

                    # Direct mid-session model_change route (with effort).
                    r_model = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={
                            "type": "model_change",
                            "model": "claude-model-c",
                            "effort": "max",
                        },
                    )
                    assert r_model.status_code == 204

                set_models = [p for m, p in server.received_calls if m == "session.set_model"]
                set_efforts = [p for m, p in server.received_calls if m == "session.set_effort"]
                assert set_models == [
                    {"session_id": session_id, "model": "claude-model-b"},
                    {"session_id": session_id, "model": "claude-model-c"},
                ]
                assert set_efforts == [
                    {"session_id": session_id, "reasoning_effort": "high"},
                    {"session_id": session_id, "reasoning_effort": "medium"},
                    {"session_id": session_id, "reasoning_effort": "max"},
                ]
                starts = [p for m, p in server.received_calls if m == "turn.start"]
                assert starts[0]["model"] == "claude-model-a"
                assert starts[0]["reasoning_effort"] == "low"
                assert starts[1]["model"] == "claude-model-b"
                assert starts[1]["reasoning_effort"] == "high"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_second_message_during_active_v2_turn_steers_with_images(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 7 (+ item 3): second message during active turn calls turn.steer with input_items."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    turn_started = asyncio.Event()
    steer_received = asyncio.Event()
    active_writer: list[asyncio.StreamWriter] = []
    active_turn_id: list[str] = []

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        active_writer.append(writer)
        active_turn_id.append(params["turn_id"])
        turn_started.set()
        await steer_received.wait()
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": "edge-steer-1",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_steer(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        steer_received.set()
        return {"session_id": params["session_id"], "steered": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.steer"] = handle_turn_steer
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    session_id = "sess-steer-parity"
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:

                    async def _first_turn() -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "initial task"}],
                            },
                        ) as stream_resp:
                            assert stream_resp.status_code == 200
                            async for chunk in stream_resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    first_task = asyncio.create_task(_first_turn())
                    await turn_started.wait()

                    steer_resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [
                                {"type": "text", "text": "also check screenshot"},
                                {
                                    "type": "image",
                                    "source": {
                                        "type": "url",
                                        "url": "https://cdn.example/shot.png",
                                    },
                                },
                            ],
                        },
                    )
                    assert steer_resp.status_code == 202
                    assert steer_resp.json()["status"] == "steered"
                    raw_sse = await first_task

                starts = [p for m, p in server.received_calls if m == "turn.start"]
                steers = [p for m, p in server.received_calls if m == "turn.steer"]
                assert len(starts) == 1
                assert len(steers) == 1
                assert steers[0]["turn_id"] == active_turn_id[0]
                assert steers[0]["prompt"] == "also check screenshot"
                assert steers[0]["input_items"] == [
                    {"type": "text", "text": "also check screenshot"},
                    {"type": "image", "url": "https://cdn.example/shot.png"},
                ]
                assert '"type": "response.completed"' in raw_sse
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_tui_attach_websocket_dispatches_to_v2_runner_and_enforces_guards(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Item 9: WS attach uses v2_runner.open_tui_attach and keeps cursor/claude guards."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "all")
    isolated_claude_dir = tmp_path / "isolated-claude"
    isolated_claude_dir.mkdir()

    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(lambda _req: httpx.Response(200, json={})),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(
                    "sess-tui-oc",
                    "opencode",
                    str(tmp_path),
                    external_session_id="ext-oc-42",
                )
                await runner.open_session(
                    "sess-tui-cursor",
                    "cursor",
                    str(tmp_path),
                    external_session_id="ext-cur-42",
                )
                await runner.open_session(
                    "sess-tui-claude-no-dir",
                    "claude",
                    str(tmp_path),
                    external_session_id="ext-cl-42",
                )
                await runner.open_session(
                    "sess-tui-claude-ok",
                    "claude",
                    str(tmp_path),
                    env={"CLAUDE_CONFIG_DIR": str(isolated_claude_dir)},
                    external_session_id="ext-cl-ok",
                )
                app = create_runner_app(
                    process_manager=process_manager,  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner,
                )
                attach_handler = app.state.terminal_attach_handler

                ws_oc = _FakeAsgiWebSocket(
                    [
                        {"type": "websocket.receive", "bytes": b"ls\n"},
                        {
                            "type": "websocket.receive",
                            "text": json.dumps({"type": "resize", "cols": 120, "rows": 40}),
                        },
                        {"type": "websocket.disconnect", "code": 1000},
                    ]
                )
                await attach_handler(
                    ws_oc,
                    "sess-tui-oc",
                    "terminal_opencode_main",
                    read_only=False,
                    await_launch=False,
                )
                assert ws_oc.accepted is True
                assert ws_oc.closed_code is None

                ws_claude_ok = _FakeAsgiWebSocket(
                    [
                        {
                            "type": "websocket.receive",
                            "text": json.dumps({"type": "input", "data": "pwd\n"}),
                        },
                        {"type": "websocket.disconnect", "code": 1000},
                    ]
                )
                await attach_handler(
                    ws_claude_ok,
                    "sess-tui-claude-ok",
                    "terminal_claude_main",
                    read_only=False,
                    await_launch=False,
                )
                assert ws_claude_ok.accepted is True
                assert ws_claude_ok.closed_code is None

                ws_cursor = _FakeAsgiWebSocket([])
                await attach_handler(
                    ws_cursor,
                    "sess-tui-cursor",
                    "terminal_cursor_main",
                    read_only=False,
                    await_launch=False,
                )
                assert ws_cursor.closed_code is not None
                assert "Cursor ACP" in (ws_cursor.closed_reason or "")

                ws_claude_bad = _FakeAsgiWebSocket([])
                await attach_handler(
                    ws_claude_bad,
                    "sess-tui-claude-no-dir",
                    "terminal_claude_main",
                    read_only=False,
                    await_launch=False,
                )
                assert ws_claude_bad.closed_code is not None
                assert "CLAUDE_CONFIG_DIR" in (ws_claude_bad.closed_reason or "")

                pty_opens = [p for m, p in server.received_calls if m == "pty.open"]
                assert any(
                    p["session_id"] == "sess-tui-oc"
                    and p["command"] == "opencode"
                    and p["args"] == ["--session", "ext-oc-42"]
                    for p in pty_opens
                )
                assert any(
                    p["session_id"] == "sess-tui-claude-ok"
                    and p["command"] == "claude"
                    and p["args"] == ["--resume", "ext-cl-ok"]
                    and p["env"]["CLAUDE_CONFIG_DIR"] == str(isolated_claude_dir.resolve())
                    for p in pty_opens
                )
                assert any(m == "pty.resize" for m, _ in server.received_calls)
                assert any(m == "pty.write" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


def test_config_resolver_unit_helpers() -> None:
    """Direct unit checks for multimodal extraction, default permissions, usage, and MCP."""
    body = {
        "content": [
            {"type": "input_text", "text": "Look"},
            {"type": "image", "path": "/tmp/diagram.png", "mimeType": "image/png"},
            {"type": "input_image", "image_url": "https://img.example/a.jpg"},
        ]
    }
    prompt, items = extract_v2_prompt_and_input_items(body)
    assert prompt == "Look"
    assert _extract_v2_prompt(body) == "Look"
    assert items == (
        {"type": "text", "text": "Look"},
        {"type": "image", "path": "/tmp/diagram.png", "mime_type": "image/png"},
        {"type": "image", "url": "https://img.example/a.jpg"},
    )

    plain_prompt, plain_items = extract_v2_prompt_and_input_items(
        {"content": [{"type": "text", "text": "plain only"}]}
    )
    assert plain_prompt == "plain only"
    assert plain_items is None

    # Default Codex policy never loosens beyond v1 on-request / ask-for-approval.
    perm, sandbox, approval = resolve_v2_permission_settings("codex", {}, {}, None)
    assert perm == "ask-for-approval"
    assert sandbox is None
    assert approval == "on-request"

    # Codex bypass label matches v1.
    perm_b, sandbox_b, approval_b = resolve_v2_permission_settings(
        "codex",
        {},
        {},
        None,
        labels={"omnigent.codex_native.bypass_sandbox": "1"},
    )
    assert (perm_b, sandbox_b, approval_b) == ("bypass", "danger-full-access", "never")

    # Usage baseline handles UsageSnapshot dict and own_cost_usd fallback.
    snap = resolve_v2_usage_baseline(
        {"native_usage_baseline": {"input_tokens": 5, "output_tokens": 7, "usage_seq": 2}},
        model="m1",
    )
    assert snap is not None
    assert (snap.model, snap.input_tokens, snap.output_tokens, snap.usage_seq) == ("m1", 5, 7, 2)

    cost_snap = resolve_v2_usage_baseline({"own_cost_usd": 1.25}, model="m2")
    assert cost_snap is not None
    assert cost_snap.cost_usd == pytest.approx(1.25)

    # MCP config builders reuse v1 Omnigent relay entries.
    assert "omnigent" in (resolve_v2_mcp_config("claude", "s1") or {})["mcpServers"]
    assert "omnigent" in (resolve_v2_mcp_config("codex", "s1") or {})["mcp_servers"]
    assert "omnigent" in (resolve_v2_mcp_config("opencode", "s1") or {})


def test_role_required_snapshot_rejects_codex_bypass_and_unsafe_args() -> None:
    """Finding 1: role-policy validation runs fail-closed before bypass label or launch args."""
    for role_label_key in (PROJECT_IDENTITY_LABEL_KEY, ROLE_APPROVAL_REQUIRED_LABEL_KEY):
        with pytest.raises(OmnigentError, match="skips approval"):
            resolve_v2_permission_settings(
                "codex",
                {},
                {
                    "labels": {
                        role_label_key: "1",
                        CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY: "1",
                    }
                },
                None,
            )

    with pytest.raises(OmnigentError, match="skips approval"):
        resolve_v2_permission_settings(
            "codex",
            {},
            {"labels": {ROLE_APPROVAL_REQUIRED_LABEL_KEY: "1"}},
            None,
            labels={CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY: "1"},
        )

    with pytest.raises(OmnigentError, match="launch args"):
        resolve_v2_permission_settings(
            "codex",
            {},
            {
                "labels": {ROLE_APPROVAL_REQUIRED_LABEL_KEY: "1"},
                "terminal_launch_args": [
                    "--sandbox",
                    "danger-full-access",
                    "--ask-for-approval",
                    "never",
                ],
            },
            None,
        )


def test_codex_persisted_read_only_and_auto_review_presets_preserved() -> None:
    """Finding 2: preserve default_permissions=:read-only and approvals_reviewer=auto_review."""
    perm_ro, sandbox_ro, approval_ro = resolve_v2_permission_settings(
        "codex",
        {},
        {"terminal_launch_args": ["-c", 'default_permissions=":read-only"']},
        None,
    )
    assert (perm_ro, sandbox_ro, approval_ro) == ("read-only", "read-only", "on-request")

    perm_ro2, sandbox_ro2, approval_ro2 = resolve_v2_permission_settings(
        "codex",
        {},
        {
            "terminal_launch_args": [
                "-c",
                'default_permissions=":read-only"',
                "-c",
                'approval_policy="on-request"',
            ]
        },
        None,
    )
    assert (perm_ro2, sandbox_ro2, approval_ro2) == ("read-only", "read-only", "on-request")

    perm_ar, sandbox_ar, approval_ar = resolve_v2_permission_settings(
        "codex",
        {},
        {
            "terminal_launch_args": [
                "--sandbox",
                "workspace-write",
                "--ask-for-approval",
                "on-request",
                "-c",
                'approvals_reviewer="auto_review"',
            ]
        },
        None,
    )
    assert (perm_ar, sandbox_ar, approval_ar) == (
        "approve-for-me",
        "workspace-write",
        "on-request",
    )

    perm_ar_bare, sandbox_ar_bare, approval_ar_bare = resolve_v2_permission_settings(
        "codex",
        {},
        {"terminal_launch_args": ["-c", 'approvals_reviewer="auto_review"']},
        None,
    )
    assert (perm_ar_bare, sandbox_ar_bare, approval_ar_bare) == (
        "approve-for-me",
        None,
        "on-request",
    )


async def test_snapshot_fetch_failure_fails_closed_while_404_allows_empty(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Finding 3: broker 5xx/network errors fail closed; 404 yields an empty snapshot."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    monkeypatch.setattr(
        "omnigent.runner.native.orchestration._LAUNCH_CONFIG_FETCH_ATTEMPTS",
        1,
    )
    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(lambda _req: httpx.Response(500, text="boom")),
    ) as broker_500:
        with pytest.raises(OmnigentError, match="returned 500"):
            await resolve_v2_configs(
                session_id="sess-snap-500",
                turn_id="turn-1",
                harness_name="codex-native",
                cwd=str(tmp_path),
                body={"content": [{"type": "text", "text": "hi"}]},
                server_client=broker_500,
            )

    def _raise_connect(_req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("broker unreachable")

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(_raise_connect),
    ) as broker_down:
        with pytest.raises(OmnigentError, match="Could not fetch"):
            await resolve_v2_configs(
                session_id="sess-snap-down",
                turn_id="turn-1",
                harness_name="codex-native",
                cwd=str(tmp_path),
                body={"content": [{"type": "text", "text": "hi"}]},
                server_client=broker_down,
            )

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(404, json={"detail": "missing"})
        ),
    ) as broker_404:
        launch_cfg, turn_cfg = await resolve_v2_configs(
            session_id="sess-snap-404",
            turn_id="turn-1",
            harness_name="codex-native",
            cwd=str(tmp_path),
            body={"content": [{"type": "text", "text": "hi"}]},
            server_client=broker_404,
        )
        assert launch_cfg.external_session_id is None
        assert turn_cfg.prompt == "hi"

    # Request-boundary check: HTTP 500 snapshot error aborts turn before session.open.
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(lambda _req: httpx.Response(500, text="boom")),
            ) as broker_500,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker_500,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        "/v1/sessions/sess-snap-route/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                assert resp.status_code >= 500
                assert not [m for m, _ in server.received_calls if m == "session.open"]
                assert not [m for m, _ in server.received_calls if m == "turn.start"]
                assert process_manager.get_client_calls == 0
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_role_policy_bypass_rejected_at_request_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding 1 (request boundary): role-required bypass snapshot returns 400 without launch."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    snapshot = {
        "id": "sess-role-bypass",
        "labels": {
            "omnigent.runner.adapter": "v2",
            ROLE_APPROVAL_REQUIRED_LABEL_KEY: "1",
            CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY: "1",
        },
    }
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(lambda _req: httpx.Response(200, json=snapshot)),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        "/v1/sessions/sess-role-bypass/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                assert resp.status_code == 400
                assert "skips approval" in resp.text
                assert not [m for m, _ in server.received_calls if m == "session.open"]
                assert not [m for m, _ in server.received_calls if m == "turn.start"]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_steer_race_during_session_open_and_rejected_steer_during_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding 4: no steer during session.open; rejected steer returns 409 instead of 500."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    open_entered = asyncio.Event()
    release_open = asyncio.Event()
    turn_started = asyncio.Event()
    release_turn = asyncio.Event()

    async def handle_session_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        open_entered.set()
        await release_open.wait()
        return {
            "session_id": params["session_id"],
            "reattached": False,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        turn_started.set()
        await release_turn.wait()
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": "edge-race-1",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["session.open"] = handle_session_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    session_id = "sess-steer-race"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:

                    async def _first_turn() -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "initial"}],
                            },
                        ) as stream_resp:
                            assert stream_resp.status_code == 200
                            async for chunk in stream_resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    first_task = asyncio.create_task(_first_turn())
                    await open_entered.wait()

                    # Message arriving during session.open must NOT call turn.steer.
                    during_open = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "too early"}],
                        },
                    )
                    assert during_open.status_code == 202
                    assert during_open.json()["status"] == "buffered"
                    assert not [m for m, _ in server.received_calls if m == "turn.steer"]
                    assert process_manager.get_client_calls == 0

                    release_open.set()
                    await turn_started.wait()

                    # Force the client RPC rejection for turn.steer (simulating teardown race).
                    async def _reject_steer(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
                        raise HarnessdTurnStateError(RPC_ERR_TURN_STATE, "turn already finished")

                    runner.steer_turn = _reject_steer  # type: ignore[method-assign]
                    rejected = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "late steer"}],
                        },
                    )
                    assert rejected.status_code == 409
                    assert rejected.json()["error"] == "turn_not_steerable"
                    assert rejected.json()["turn_id"]

                    release_turn.set()
                    raw_sse = await first_task
                    assert '"type": "response.completed"' in raw_sse
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_bug1_turn_not_active_steer_falls_back_to_normal_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug 1 general rule: a v2 steer refused with turn_not_active starts a normal turn."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    turn_started = asyncio.Event()
    release_turn = asyncio.Event()
    started_prompts: list[str] = []

    async def handle_session_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "reattached": False,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        tid = str(params["turn_id"])
        started_prompts.append(str(params.get("prompt") or ""))
        if len(started_prompts) == 1:
            turn_started.set()
            await release_turn.wait()
        await server.emit_session_event(
            sid,
            len(started_prompts),
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": f"e-{tid}",
            },
            writer=writer,
        )
        return {
            "session_id": sid,
            "turn_id": tid,
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["session.open"] = handle_session_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    session_id = "sess-steer-fallback-1"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    first_task = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "first"}],
                            },
                        )
                    )
                    await turn_started.wait()
                    release_turn.set()
                    first_resp = await first_task
                    assert first_resp.status_code == 200

                    async def _reject_not_active(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
                        raise HarnessdTurnStateError(RPC_ERR_TURN_STATE, "turn_not_active")

                    runner.steer_turn = _reject_not_active  # type: ignore[method-assign]
                    # Force stale active_turn_id (like Codex's internal compaction turn).
                    state = bridge.get_session(session_id)
                    assert state is not None
                    state.status = "running"
                    state.active_turn_id = "01a29d6b-0000-7000-8000-000000000001"

                    fallback_resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "after compact"}],
                        },
                    )
                    assert fallback_resp.status_code == 200, fallback_resp.text
                    assert '"type": "response.completed"' in fallback_resp.text
                    assert started_prompts == ["first", "after compact"]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_atomic_model_and_effort_updates_and_effort_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finding 5: validate before RPC, mutate state only on success, forward effort clear."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    session_id = "sess-atomic-settings"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r_open = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "model_override": "claude-model-1",
                            "reasoning": {"effort": "low"},
                            "content": [{"type": "text", "text": "turn 1"}],
                        },
                    )
                    assert r_open.status_code == 200

                    # 1. Valid model + invalid effort -> 400 and set_model NOT called.
                    r_bad = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={
                            "type": "model_change",
                            "model": "claude-model-should-not-apply",
                            "effort": 123,
                        },
                    )
                    assert r_bad.status_code == 400
                    assert not [p for m, p in server.received_calls if m == "session.set_model"]

                    # Establish remembered effort via successful effort_change.
                    r_set = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "effort_change", "effort": "medium"},
                    )
                    assert r_set.status_code == 204

                    # 2. Failed effort RPC -> 502 and remembered effort stays "medium".
                    orig_set_effort = runner.set_effort

                    async def _fail_effort(_sid: str, _eff: str | None) -> dict[str, Any]:
                        raise HarnessdRpcError(-32000, "daemon rejected effort")

                    runner.set_effort = _fail_effort  # type: ignore[method-assign]
                    r_fail = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "effort_change", "effort": "max"},
                    )
                    assert r_fail.status_code == 502
                    runner.set_effort = orig_set_effort  # type: ignore[method-assign]

                    r_after_fail = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "turn 2"}],
                        },
                    )
                    assert r_after_fail.status_code == 200
                    turn_starts = [p for m, p in server.received_calls if m == "turn.start"]
                    assert turn_starts[-1]["reasoning_effort"] == "medium"

                    # 3. Failed effort clear -> 502 and remembered effort stays "medium".
                    runner.set_effort = _fail_effort  # type: ignore[method-assign]
                    r_clear_fail = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "effort_change", "effort": None},
                    )
                    assert r_clear_fail.status_code == 502
                    runner.set_effort = orig_set_effort  # type: ignore[method-assign]

                    r_still_medium = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "turn 2b"}],
                        },
                    )
                    assert r_still_medium.status_code == 200
                    turn_starts = [p for m, p in server.received_calls if m == "turn.start"]
                    assert turn_starts[-1]["reasoning_effort"] == "medium"

                    # 4. Clearing effort forwards reset to daemon and clears remembered state.
                    r_clear = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "effort_change", "effort": None},
                    )
                    assert r_clear.status_code == 204
                    set_efforts = [
                        p for m, p in server.received_calls if m == "session.set_effort"
                    ]
                    assert set_efforts[-1] == {
                        "session_id": session_id,
                        "reasoning_effort": "",
                    }

                    r_after_clear = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "turn 3"}],
                        },
                    )
                    assert r_after_clear.status_code == 200
                    turn_starts = [p for m, p in server.received_calls if m == "turn.start"]
                    assert turn_starts[-1].get("reasoning_effort") is None
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_tui_attach_rejects_unrelated_or_stale_terminal_ids(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Finding 6: only the session's main harness TUI terminal falls back to v2 open_tui_attach."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "all")
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(lambda _req: httpx.Response(200, json={})),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(
                    "sess-tui-guard",
                    "opencode",
                    str(tmp_path),
                    external_session_id="ext-oc-guard",
                )
                app = create_runner_app(
                    process_manager=process_manager,  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner,
                )
                attach_handler = app.state.terminal_attach_handler

                for bad_id in (
                    "terminal_shell_main",
                    "terminal_claude_main",
                    "terminal_opencode_stale",
                    "arbitrary-missing-id",
                ):
                    ws_bad = _FakeAsgiWebSocket([])
                    await attach_handler(
                        ws_bad,
                        "sess-tui-guard",
                        bad_id,
                        read_only=False,
                        await_launch=False,
                    )
                    assert ws_bad.closed_code == WS_CLOSE_TERMINAL_NOT_FOUND

                assert not [p for m, p in server.received_calls if m == "pty.open"]

                ws_ok = _FakeAsgiWebSocket([{"type": "websocket.disconnect", "code": 1000}])
                await attach_handler(
                    ws_ok,
                    "sess-tui-guard",
                    "terminal_opencode_main",
                    read_only=False,
                    await_launch=False,
                )
                assert ws_ok.accepted is True
                assert ws_ok.closed_code is None
                assert len([p for m, p in server.received_calls if m == "pty.open"]) == 1
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_local_path_image_input_items_at_request_boundary(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Finding 6: local-path image blocks survive the app.py HTTP request boundary."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    img_path = tmp_path / "diagram.png"
    img_path.write_bytes(b"\x89PNG\r\n\x1a\n")

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    session_id = "sess-local-img"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [
                                {"type": "text", "text": "Analyze this local diagram"},
                                {
                                    "type": "localImage",
                                    "path": str(img_path),
                                    "mime_type": "image/png",
                                },
                            ],
                        },
                    )
                assert resp.status_code == 200
                turn_start = next(p for m, p in server.received_calls if m == "turn.start")
                assert turn_start["prompt"] == "Analyze this local diagram"
                assert turn_start["input_items"] == [
                    {"type": "text", "text": "Analyze this local diagram"},
                    {"type": "image", "path": str(img_path), "mime_type": "image/png"},
                ]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_effort_vocabulary_rejected_before_model_or_effort_rpc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject unsupported effort strings before any set_model/set_effort RPC; allow resets."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "all")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    codex_sid = "sess-effort-vocab-codex"
    claude_sid = "sess-effort-vocab-claude"
    opencode_sid = "sess-effort-vocab-opencode"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    # Open Codex session with known model and effort, and establish remembered
                    # effort via effort_change (matching the mid-session update flow).
                    r_open = await http_client.post(
                        f"/v1/sessions/{codex_sid}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "model_override": "gpt-5-initial",
                            "reasoning": {"effort": "high"},
                            "content": [{"type": "text", "text": "open codex"}],
                        },
                    )
                    assert r_open.status_code == 200
                    r_seed = await http_client.post(
                        f"/v1/sessions/{codex_sid}/events",
                        json={"type": "effort_change", "effort": "high"},
                    )
                    assert r_seed.status_code == 204
                    set_efforts_after_seed = [
                        p for m, p in server.received_calls if m == "session.set_effort"
                    ]
                    assert len(set_efforts_after_seed) == 1

                    # model_change with unsupported effort must 400 with zero RPCs.
                    r_bad_model = await http_client.post(
                        f"/v1/sessions/{codex_sid}/events",
                        json={
                            "type": "model_change",
                            "model": "gpt-5",
                            "effort": "not-an-effort",
                        },
                    )
                    assert r_bad_model.status_code == 400
                    assert r_bad_model.json()["error"] == "invalid_input"
                    assert [p for m, p in server.received_calls if m == "session.set_model"] == []
                    assert [
                        p for m, p in server.received_calls if m == "session.set_effort"
                    ] == set_efforts_after_seed

                    # effort_change with unsupported effort must 400 with zero RPCs.
                    r_bad_effort = await http_client.post(
                        f"/v1/sessions/{codex_sid}/events",
                        json={"type": "effort_change", "effort": "not-an-effort"},
                    )
                    assert r_bad_effort.status_code == 400
                    assert r_bad_effort.json()["error"] == "invalid_input"
                    assert [p for m, p in server.received_calls if m == "session.set_model"] == []
                    assert [
                        p for m, p in server.received_calls if m == "session.set_effort"
                    ] == set_efforts_after_seed

                    # Follow-up turn confirms remembered model ("gpt-5-initial") and effort
                    # ("high") are unchanged: re-sending model_override="gpt-5-initial" triggers
                    # zero set_model RPCs because _v2_session_applied_model was untouched.
                    r_check = await http_client.post(
                        f"/v1/sessions/{codex_sid}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "model_override": "gpt-5-initial",
                            "content": [{"type": "text", "text": "verify unchanged"}],
                        },
                    )
                    assert r_check.status_code == 200
                    assert [p for m, p in server.received_calls if m == "session.set_model"] == []
                    codex_starts = [
                        p
                        for m, p in server.received_calls
                        if m == "turn.start" and p["session_id"] == codex_sid
                    ]
                    assert codex_starts[-1]["model"] == "gpt-5-initial"
                    assert codex_starts[-1]["reasoning_effort"] == "high"

                    # None, "", and whitespace-only strings remain valid effort resets.
                    for idx, (set_val, reset_val) in enumerate(
                        [("max", None), ("ultra", ""), ("low", "   ")]
                    ):
                        r_set = await http_client.post(
                            f"/v1/sessions/{codex_sid}/events",
                            json={"type": "effort_change", "effort": set_val},
                        )
                        assert r_set.status_code == 204
                        r_reset = await http_client.post(
                            f"/v1/sessions/{codex_sid}/events",
                            json={"type": "effort_change", "effort": reset_val},
                        )
                        assert r_reset.status_code == 204
                        efforts_now = [
                            p for m, p in server.received_calls if m == "session.set_effort"
                        ]
                        assert efforts_now[-2] == {
                            "session_id": codex_sid,
                            "reasoning_effort": set_val,
                        }
                        assert efforts_now[-1] == {
                            "session_id": codex_sid,
                            "reasoning_effort": "",
                        }
                        r_after = await http_client.post(
                            f"/v1/sessions/{codex_sid}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": f"after reset {idx}"}],
                            },
                        )
                        assert r_after.status_code == 200
                        codex_starts = [
                            p
                            for m, p in server.received_calls
                            if m == "turn.start" and p["session_id"] == codex_sid
                        ]
                        assert codex_starts[-1].get("reasoning_effort") is None

                    # Claude rejects efforts outside the Anthropic ladder (e.g. "none") before RPC.
                    r_cl_open = await http_client.post(
                        f"/v1/sessions/{claude_sid}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "model_override": "claude-initial",
                            "content": [{"type": "text", "text": "open claude"}],
                        },
                    )
                    assert r_cl_open.status_code == 200
                    r_cl_bad = await http_client.post(
                        f"/v1/sessions/{claude_sid}/events",
                        json={"type": "model_change", "model": "claude-next", "effort": "none"},
                    )
                    assert r_cl_bad.status_code == 400
                    assert not [
                        p
                        for m, p in server.received_calls
                        if m in ("session.set_model", "session.set_effort")
                        and p["session_id"] == claude_sid
                    ]

                    # OpenCode has no effort ladder: non-empty effort fails closed; resets succeed.
                    r_oc_open = await http_client.post(
                        f"/v1/sessions/{opencode_sid}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "opencode-native",
                            "content": [{"type": "text", "text": "open opencode"}],
                        },
                    )
                    assert r_oc_open.status_code == 200
                    for bad_effort in ("not-an-effort", "high"):
                        r_oc_bad = await http_client.post(
                            f"/v1/sessions/{opencode_sid}/events",
                            json={"type": "effort_change", "effort": bad_effort},
                        )
                        assert r_oc_bad.status_code == 400
                    assert not [
                        p
                        for m, p in server.received_calls
                        if m == "session.set_effort" and p["session_id"] == opencode_sid
                    ]
                    r_oc_reset = await http_client.post(
                        f"/v1/sessions/{opencode_sid}/events",
                        json={"type": "effort_change", "effort": ""},
                    )
                    assert r_oc_reset.status_code == 204
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    ("harness_name", "canonical", "agent_name"),
    [
        ("claude-native", "claude", "claude-native-ui"),
        ("codex-native", "codex", "codex-native-ui"),
        ("opencode-native", "opencode", "opencode-native-ui"),
    ],
)
async def test_v2_request_ignores_agent_name_in_body_model(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    harness_name: str,
    canonical: str,
    agent_name: str,
) -> None:
    """body['model'] carries the agent name at the request boundary, never an LLM model."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, canonical)
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    session_id = f"sess-agent-name-model-{canonical}"
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r1 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": harness_name,
                            "model": agent_name,
                            "content": [{"type": "text", "text": "first"}],
                        },
                    )
                    assert r1.status_code == 200
                    assert process_manager.get_client_calls == 0

                    r2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": harness_name,
                            "model": agent_name,
                            "content": [{"type": "text", "text": "second"}],
                        },
                    )
                    assert r2.status_code == 200

                    r3 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": harness_name,
                            "model": agent_name,
                            "model_override": f"{canonical}-explicit-model",
                            "content": [{"type": "text", "text": "third"}],
                        },
                    )
                    assert r3.status_code == 200

                    r4 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": harness_name,
                            "model": agent_name,
                            "content": [{"type": "text", "text": "fourth"}],
                        },
                    )
                    assert r4.status_code == 200

                open_call = next(p for m, p in server.received_calls if m == "session.open")
                assert "model" not in open_call

                turn_starts = [p for m, p in server.received_calls if m == "turn.start"]
                assert len(turn_starts) == 4
                assert "model" not in turn_starts[0]
                assert "model" not in turn_starts[1]
                assert turn_starts[2]["model"] == f"{canonical}-explicit-model"
                assert "model" not in turn_starts[3]

                set_models = [p for m, p in server.received_calls if m == "session.set_model"]
                assert set_models == [
                    {"session_id": session_id, "model": f"{canonical}-explicit-model"}
                ]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    # Precedence: body.model_override > snapshot.model_override > spec model; never body.model.
    resolved_spec = _make_resolved_spec(
        tmp_path,
        harness=harness_name,
        model=f"{canonical}-spec-model",
    )
    body_agent_name: dict[str, object] = {"model": agent_name, "content": "hi"}
    assert resolve_v2_model(canonical, body_agent_name, {}, None) is None
    assert resolve_v2_model(canonical, body_agent_name, {}, resolved_spec) == (
        f"{canonical}-spec-model"
    )
    assert (
        resolve_v2_model(
            canonical,
            body_agent_name,
            {"model_override": f"{canonical}-snap-model"},
            resolved_spec,
        )
        == f"{canonical}-snap-model"
    )
    assert (
        resolve_v2_model(
            canonical,
            {**body_agent_name, "model_override": f"{canonical}-body-model"},
            {"model_override": f"{canonical}-snap-model"},
            resolved_spec,
        )
        == f"{canonical}-body-model"
    )
    launch_cfg, turn_cfg = await resolve_v2_configs(
        session_id=f"sess-spec-only-{canonical}",
        turn_id="t-spec",
        harness_name=harness_name,
        cwd=str(tmp_path),
        body=body_agent_name,
        spec_entry=resolved_spec,
    )
    assert launch_cfg.model == f"{canonical}-spec-model"
    assert turn_cfg.model is None


@pytest.mark.parametrize(
    ("harness_name", "steer_exc_factory", "expect_fallback_new_turn"),
    [
        (
            "claude-native",
            lambda: HarnessdSessionNotFoundError(RPC_ERR_SESSION_NOT_FOUND, "Session not found"),
            True,
        ),
        (
            "codex-native",
            lambda: HarnessdDisconnectedError("omg-harnessd closed UDS connection (EOF)"),
            True,
        ),
        (
            "claude-native",
            lambda: HarnessdTurnStateError(RPC_ERR_TURN_STATE, "session not reattached"),
            True,
        ),
        (
            "claude-native",
            lambda: HarnessdTurnStateError(RPC_ERR_TURN_STATE, "turn already finished"),
            False,
        ),
    ],
)
async def test_dead_v2_steer_falls_back_once_and_generation_change_recovers_stuck_session(
    monkeypatch: pytest.MonkeyPatch,
    harness_name: str,
    steer_exc_factory: Any,
    expect_fallback_new_turn: bool,
) -> None:
    """Dead session/turn on steer falls back to a new turn exactly once; stale gen skips steer.

    Covers:
    - Both entry points (``post_session_events`` and ``_stream_message_to_harness``)
      when ``turn.steer`` races with a dead daemon or missing/unreattached session.
    - Old active turn is cleared and settled once with ``DAEMON_RESTARTED_MESSAGE``.
    - Normal ``turn already finished`` ``HarnessdTurnStateError`` stays ``409``.
    - A session already stuck with ``active_turn_id`` from an older connection generation
      never steers into the dead turn and opens/runs cleanly as a new turn.
    """
    from omnigent.runner.transports.ws_tunnel.frames import (
        EventAckFrame,
        EventBatchFrame,
        decode_frame,
    )

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude,codex")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    started_turns: list[dict[str, Any]] = []
    steered_turns: list[dict[str, Any]] = []

    async def _handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        started_turns.append(dict(params))
        await server.emit_session_event(
            params["session_id"],
            len(started_turns),
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"edge-{params['turn_id']}",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    async def _handle_turn_steer(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        steered_turns.append(dict(params))
        return {"accepted": True}

    server.custom_handlers["turn.start"] = _handle_turn_start
    server.custom_handlers["turn.steer"] = _handle_turn_steer
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_events: list[dict[str, Any]] = []

    async def _send(raw: str) -> None:
        frame = decode_frame(raw)
        if isinstance(frame, EventBatchFrame):
            sent_events.extend(frame.events)
            dispatcher.acknowledge(
                EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
            )

    dispatcher.ready(_send)
    process_manager = _NoV1ProcessManager()
    session_id = f"sess-dead-steer-{harness_name}"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda req: httpx.Response(
                        200,
                        json=(
                            {"id": session_id, "labels": {}, "status": "idle"}
                            if req.method == "GET"
                            else {"adapter": "v2"}
                        ),
                    )
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                canonical = "claude" if "claude" in harness_name else "codex"
                await runner.open_session(session_id, canonical, "/tmp/work")
                state = bridge.get_session(session_id)
                assert state is not None
                state.active_turn_id = "turn-dead-1"
                state.status = "running"

                orig_steer = runner.steer_turn
                steer_calls = 0

                async def _failing_steer(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
                    nonlocal steer_calls
                    steer_calls += 1
                    raise steer_exc_factory()

                runner.steer_turn = _failing_steer  # type: ignore[method-assign]
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": harness_name,
                            "content": [{"type": "text", "text": "follow-up-once"}],
                        },
                    )
                    if not expect_fallback_new_turn:
                        assert resp.status_code == 409
                        assert resp.json()["error"] == "turn_not_steerable"
                        assert steer_calls == 1
                        assert started_turns == []
                        return

                    assert resp.status_code == 200
                    assert '"type": "response.completed"' in resp.text
                    assert steer_calls == 1
                    assert len(started_turns) == 1
                    assert started_turns[0]["prompt"] == "follow-up-once"
                    assert state.active_turn_id is None

                    failed_edges = [
                        ev
                        for ev in sent_events
                        if ev.get("type") == "external_session_status"
                        and ev.get("data", {}).get("status") == "failed"
                        and ev.get("data", {}).get("turn_id") == "turn-dead-1"
                    ]
                    assert len(failed_edges) == 1
                    assert failed_edges[0]["data"]["error"]["message"] == DAEMON_RESTARTED_MESSAGE

                    # Already-stuck session with stale active_turn_id from an older generation
                    # must skip turn.steer entirely and start a new turn immediately.
                    runner.steer_turn = orig_steer  # type: ignore[method-assign]
                    state.active_turn_id = "turn-stuck-old-gen"
                    state.status = "running"
                    runner._session_open_generations[session_id] = client.connection_generation - 1
                    resp2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": harness_name,
                            "content": [{"type": "text", "text": "recover-stuck-gen"}],
                        },
                    )
                    assert resp2.status_code == 200
                    assert '"type": "response.completed"' in resp2.text
                    assert steered_turns == []
                    assert len(started_turns) == 2
                    assert started_turns[1]["prompt"] == "recover-stuck-gen"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize("reopen_error_code", [RPC_ERR_TURN_STATE, -32000])
async def test_v2_turn_reopen_failure_persists_user_message_and_emits_error(
    monkeypatch: pytest.MonkeyPatch,
    reopen_error_code: int,
) -> None:
    """When turn.start is refused and reopen also fails, save the user message and emit error."""
    from omnigent.runner.transports.ws_tunnel.frames import (
        EventAckFrame,
        EventBatchFrame,
        decode_frame,
    )
    from tests.runner.harnessd._fake_daemon import _RpcErrorSignal

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    fail_reopen = False
    open_count = 0

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal open_count
        open_count += 1
        if fail_reopen:
            if reopen_error_code == RPC_ERR_TURN_STATE:
                raise _RpcErrorSignal(
                    RPC_ERR_TURN_STATE,
                    f"Session {params['session_id']} child process has exited",
                )
            raise _RpcErrorSignal(-32000, "spawn boom")
        return {
            "session_id": params["session_id"],
            "reattached": False,
            "external_session_id": "ext-reopen-fail",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        raise _RpcErrorSignal(
            RPC_ERR_TURN_STATE,
            f"Session {params['session_id']} child process has exited",
        )

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_events: list[dict[str, Any]] = []

    async def _send(raw: str) -> None:
        frame = decode_frame(raw)
        if isinstance(frame, EventBatchFrame):
            sent_events.extend(frame.events)
            dispatcher.acknowledge(
                EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
            )

    dispatcher.ready(_send)
    process_manager = _NoV1ProcessManager()
    session_id = f"sess-reopen-fail-{reopen_error_code}"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                await runner.open_session(session_id, "codex", "/tmp/work")
                fail_reopen = True
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "must never vanish"}],
                        },
                    )
                assert resp.status_code == 200
                assert '"type": "response.failed"' in resp.text
                expected_code = (
                    "daemon_lost"
                    if reopen_error_code == RPC_ERR_TURN_STATE
                    else "harness_v2_error"
                )
                assert f'"code": "{expected_code}"' in resp.text
                assert open_count == 2
                saved_user_msgs = [
                    ev
                    for ev in sent_events
                    if ev.get("type") == "external_conversation_item"
                    and ev.get("data", {}).get("item_data", {}).get("role") == "user"
                ]
                assert len(saved_user_msgs) == 1
                assert (
                    "must never vanish"
                    in str(saved_user_msgs[0]["data"]["item_data"]["content"])
                )
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_reopen_failure_with_broker_refusal_queues_retry_and_warns_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When broker refuses persistence on reopen failure, warn user and replay with same id."""
    from omnigent.runner.transports.ws_tunnel.frames import (
        EventAckFrame,
        EventBatchFrame,
        decode_frame,
    )
    from tests.runner.harnessd._fake_daemon import _RpcErrorSignal

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    fail_reopen = False
    refuse_persist = True
    sent_events: list[dict[str, Any]] = []

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        if fail_reopen:
            raise _RpcErrorSignal(-32000, "spawn boom")
        return {
            "session_id": params["session_id"],
            "reattached": False,
            "external_session_id": "ext-refuse-persist",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        raise _RpcErrorSignal(
            RPC_ERR_TURN_STATE,
            f"Session {params['session_id']} child process has exited",
        )

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def _send(raw: str) -> None:
        frame = decode_frame(raw)
        if isinstance(frame, EventBatchFrame):
            if refuse_persist and any(
                ev.get("type") == "external_conversation_item" for ev in frame.events
            ):
                dispatcher.acknowledge(
                    EventAckFrame(
                        frame.id, applied=0, error="session_moved", outcome="moved", status=409
                    )
                )
                return
            sent_events.extend(frame.events)
            dispatcher.acknowledge(
                EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
            )

    dispatcher.ready(_send)
    process_manager = _NoV1ProcessManager()
    session_id = "sess-persist-refused"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                await runner.open_session(session_id, "codex", "/tmp/work")
                fail_reopen = True
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "retry me later"}],
                        },
                    )
                assert resp.status_code == 200
                assert '"type": "response.failed"' in resp.text
                assert "could not be saved to history yet" in resp.text
                state = bridge.get_session(session_id)
                assert state is not None
                assert len(state.pending_user_message_payloads) == 1
                queued_source_id = next(iter(state.pending_user_message_payloads))

                # Once broker accepts writes again, flush replays the exact same source_id once.
                refuse_persist = False
                dispatcher.clear_session_halt(session_id)
                state.halted = False
                flushed = await bridge.flush_pending_user_messages(session_id)
                assert flushed == 1
                assert not state.pending_user_message_payloads
                saved_user_msgs = [
                    ev
                    for ev in sent_events
                    if ev.get("type") == "external_conversation_item"
                    and ev.get("data", {}).get("item_data", {}).get("role") == "user"
                ]
                assert len(saved_user_msgs) == 1
                assert saved_user_msgs[0]["data"]["source_id"] == queued_source_id
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_message_queues_behind_buffered_message_instead_of_steering_ahead(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """New messages must queue behind older buffered messages instead of steering past them."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    release_turn_1 = asyncio.Event()
    turn_1_started = asyncio.Event()
    idle_both_delivered = asyncio.Event()
    started_prompts: list[str] = []
    started_by_session: dict[str, list[str]] = {}
    steered_prompts: list[str] = []

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        started_prompts.append(params["prompt"])
        session_prompts = started_by_session.setdefault(sid, [])
        session_prompts.append(params["prompt"])
        seq = len(started_prompts)
        if sid == "sess-order-buffer" and len(session_prompts) == 1:
            turn_1_started.set()
            await release_turn_1.wait()
        await server.emit_session_event(
            sid,
            seq,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"edge-order-{seq}",
            },
            writer=writer,
        )
        if sid == "sess-order-idle" and len(session_prompts) >= 2:
            idle_both_delivered.set()
        return {
            "session_id": sid,
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_steer(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        steered_prompts.append(params["prompt"])
        return {"session_id": params["session_id"], "steered": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.steer"] = handle_turn_steer
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    session_id = "sess-order-buffer"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            codex_spec = ResolvedSpec(
                spec=AgentSpec(
                    name="codex-order",
                    spec_version=1,
                    executor=ExecutorSpec(
                        type="omnigent",
                        config={"harness": "codex-native"},
                    ),
                ),
                workdir=tmp_path,
            )

            async def _spec_resolver(_agent_id: str, _sid: str | None = None) -> ResolvedSpec:
                return codex_spec

            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                spec_resolver=_spec_resolver,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:

                    async def _first_turn() -> None:
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "agent_id": "codex-order",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "first"}],
                            },
                        ) as resp:
                            assert resp.status_code == 200
                            async for _ in resp.aiter_text():
                                pass

                    first_task = asyncio.create_task(_first_turn())
                    started_wait = asyncio.create_task(turn_1_started.wait())
                    done, _pending = await asyncio.wait(
                        {started_wait, first_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if started_wait not in done:
                        started_wait.cancel()
                        await first_task
                        raise AssertionError("first_task exited before turn_1_started")

                    # Older message M1 is already waiting in the per-session buffer.
                    app.state.session_message_buffers[session_id] = [
                        {
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "buffered-m1"}],
                        }
                    ]

                    # M2 arrives while turn 1 is active and steerable; must queue behind M1.
                    m2_resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "newer-m2"}],
                        },
                    )
                    assert m2_resp.status_code == 202
                    assert m2_resp.json()["status"] == "buffered"
                    assert steered_prompts == []
                    queued = app.state.session_message_buffers[session_id]
                    assert [m["content"][0]["text"] for m in queued] == [
                        "buffered-m1",
                        "newer-m2",
                    ]

                    release_turn_1.set()
                    await first_task

                    # Also cover the window after turn end before _drain_next_turn runs:
                    # queued-b arrives while queued-a is buffered and session has no active turn.
                    idle_sid = "sess-order-idle"
                    await runner.open_session(idle_sid, "codex", "/tmp/work")
                    init_resp = await http_client.post(
                        "/v1/sessions",
                        json={
                            "session_id": idle_sid,
                            "agent_id": "codex-order",
                            "workdir": "/tmp/work",
                        },
                    )
                    assert init_resp.status_code in (200, 201)
                    app.state.session_message_buffers[idle_sid] = [
                        {
                            "type": "message",
                            "agent_id": "codex-order",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "queued-a"}],
                        }
                    ]
                    m3_resp = await http_client.post(
                        f"/v1/sessions/{idle_sid}/events",
                        json={
                            "type": "message",
                            "agent_id": "codex-order",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "queued-b"}],
                        },
                    )
                    assert m3_resp.status_code == 202
                    assert m3_resp.json()["status"] == "buffered"
                    await asyncio.wait_for(idle_both_delivered.wait(), timeout=5.0)
                    assert started_by_session[idle_sid] == ["queued-a", "queued-b"]
                    assert not app.state.session_message_buffers.get(idle_sid)
                    assert steered_prompts == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_message_delivered_after_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A message sent right after STOP (interrupt) is delivered once and completes cleanly."""
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    turn_1_started = asyncio.Event()
    turn_1_cancelled = asyncio.Event()
    started_prompts: list[str] = []

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        started_prompts.append(params["prompt"])
        seq = len(started_prompts)
        if seq == 1:
            turn_1_started.set()
            await turn_1_cancelled.wait()
            await server.emit_session_event(
                params["session_id"],
                seq,
                {
                    "type": "turn.cancelled",
                    "turn_id": params["turn_id"],
                    "reason": "interrupt",
                    "turn_edge_id": f"edge-stop-{seq}",
                },
                writer=writer,
            )
        else:
            await server.emit_session_event(
                params["session_id"],
                seq,
                {
                    "type": "turn.done",
                    "turn_id": params["turn_id"],
                    "status": "completed",
                    "turn_edge_id": f"edge-stop-{seq}",
                },
                writer=writer,
            )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_interrupt(
        _method: str,
        _params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        turn_1_cancelled.set()
        return {"accepted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    process_manager = _NoV1ProcessManager()
    session_id = "sess-after-stop"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda _req: httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:

                    async def _first_turn() -> None:
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "before-stop"}],
                            },
                        ) as resp:
                            assert resp.status_code == 200
                            async for _ in resp.aiter_text():
                                pass

                    first_task = asyncio.create_task(_first_turn())
                    await turn_1_started.wait()
                    stop_resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "interrupt"},
                    )
                    assert stop_resp.status_code in (200, 202, 204)
                    await first_task

                    after_resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "after-stop"}],
                        },
                    )
                    assert after_resp.status_code == 200
                    assert '"type": "response.completed"' in after_resp.text
                    assert started_prompts == ["before-stop", "after-stop"]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
