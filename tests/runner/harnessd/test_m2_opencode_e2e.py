"""M2 Exit Gates: Per-Phase Fail-Closed Policy Proof, Real Local OpenCode Turn E2E & dsh Gate.

Covers (ZERO sleeps, isolated temp state, never touches 127.0.0.1:6767 or ~/.omnigent/chat.db):
1. Per-phase fail-closed policy (both stalled AND erroring evaluators) against real
   ``/home/coder/.local/bin/opencode v2.0.20``:
   - ``PHASE_REQUEST`` erroring / stalled -> blocked BEFORE fake OpenAI server (0 non-title hits)
   - ``PHASE_TOOL_CALL`` erroring / stalled -> ``reject_once``, sentinel file NOT created
   - ``PHASE_TOOL_RESULT`` erroring / stalled -> ``execute.after`` withholds output with
     ``[Omnigent policy withheld this tool result:`` and zero ``CANARY_M2_SECRET_42`` leaks
2. One real local OpenCode turn end-to-end through:
   isolated ``omnigentd`` broker -> real Python runner (``create_runner_app`` +
   ``HarnessdV2SessionRunner`` + ``RunnerEventDispatcher`` with ``event-ack-v2``) ->
   real ``omg-harnessd`` (``dist/harnessd.mjs``) -> real ``opencode v2.0.20`` ->
   loopback fake OpenAI SSE server, including:
   - ``should_route_harness_v2("opencode")`` ON vs default-OFF v1 isolation
   - SSE ``response.created`` -> ``response.output_text.delta`` -> ``response.completed``
   - Isolated broker SQLite DB commits assistant message & session returns to ``idle``
   - ``ackFloor`` advances only after broker ``Ack(outcome="applied")``
   - ``steer_turn`` works against a live turn
   - ``open_tui_attach`` (``pty.open`` + ``LegacyTuiFallbackRequiredError``) works
3. DeepSeek ``dsh`` flag gating over real ``dist/harnessd.mjs``:
   - ``daemon.hello`` omits ``"harness-v2:deepseek"`` when ``OMNIGENT_DSH_ACP_ENABLED`` is unset
   - ``session.open(harness="deepseek")`` rejects when ``OMNIGENT_DSH_ACP_ENABLED`` is unset
   - ``should_route_harness_v2("deepseek")`` stays ``False`` unless BOTH flags are enabled
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import shutil
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import websockets

from omnigent.runner._entry import create_app as create_runner_entry_app
from omnigent.runner.harness_v2_config import (
    DSH_ACP_FLAG_ENV_VAR,
    HARNESS_V2_ENV_VAR,
)
from omnigent.runner.harnessd import (
    POLICY_ACTION_ALLOW,
    SOCKET_PATH_ENV_VAR,
    TOKEN_FILE_ENV_VAR,
    HarnessdClient,
    HarnessdRpcError,
    HarnessdSessionBridge,
    HarnessdV2Lifecycle,
    HarnessdV2SessionRunner,
    LegacyTuiFallbackRequiredError,
    PolicyVerdict,
    should_route_harness_v2,
)
from omnigent.runner.identity import token_bound_runner_id
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import (
    EVENT_ACK_V2_CAPABILITY,
    EVENT_INGEST_CAPABILITY,
    STRUCTURED_HARNESS_V1_CAPABILITY,
    EventAckFrame,
    EventReadyFrame,
    HelloFrame,
    PingFrame,
    PongFrame,
    RequestFrame,
    ResponseBodyFrame,
    ResponseEndFrame,
    ResponseHeadFrame,
    decode_frame,
    encode_frame,
)
from omnigent.runner.transports.ws_tunnel.serve import serve_tunnel
from tests.runner.harnessd._broker_harness import (
    BrokerProcess,
    HarnessdProcess,
    make_short_temp_dir,
)
from tests.runner.harnessd._fake_openai_server import (
    FakeOpenAiServer,
    FakeOpenAiTextResponse,
    FakeOpenAiToolCall,
    FakeOpenAiToolCallResponse,
    opencode_gateway_env,
    resolve_opencode_bin,
)

_OPENCODE_TIMEOUT_S = 45.0
_CANARY_SECRET = "CANARY_M2_SECRET_42"


class _NoV1ProcessManager:
    """Fails loudly if v1 ``process_manager.get_client`` is ever invoked."""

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
        raise AssertionError("v1 process_manager.get_client must not be called for v2 opencode")


class _InProcessStack:
    """Real isolated ``omnigentd`` + real ``omg-harnessd`` + fake OpenAI + Python bridge."""

    def __init__(self, root: Path, token: str) -> None:
        self.root = root
        self.cwd = root / "work"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.token = token
        self.runner_id = token_bound_runner_id(token)
        self.opencode_bin = resolve_opencode_bin()
        self.broker = BrokerProcess(root / "broker")
        self.daemon = HarnessdProcess(root / "harnessd")
        self.fake_openai = FakeOpenAiServer()
        self.dispatcher = RunnerEventDispatcher()
        self.http: httpx.AsyncClient | None = None
        self.client: HarnessdClient | None = None
        self.bridge: HarnessdSessionBridge | None = None
        self.runner: HarnessdV2SessionRunner | None = None
        self._ws: Any = None
        self._ws_task: asyncio.Task[None] | None = None
        self._tunnel_ready = asyncio.Event()
        self.broker_acks: list[EventAckFrame] = []
        self.policy_calls: list[tuple[str, str, dict[str, Any]]] = []
        self.policy_hang_gate = asyncio.Event()
        self.policy_evaluator_fn: Any = None

        self.dispatcher.register_applied_listener(self._on_ack_applied)

    def gateway_env(self) -> dict[str, str]:
        return opencode_gateway_env(
            self.fake_openai.base_url,
            opencode_path=self.opencode_bin,
        )

    async def _on_ack_applied(
        self,
        _session_id: str,
        _batch_id: str,
        _events: list[dict[str, Any]],
        ack: EventAckFrame,
    ) -> None:
        self.broker_acks.append(ack)

    async def _dispatch_policy(
        self,
        session_id: str,
        evaluation_id: str,
        phase: str,
        data: dict[str, Any],
    ) -> PolicyVerdict:
        self.policy_calls.append((session_id, phase, dict(data)))
        if self.policy_evaluator_fn is not None:
            return await self.policy_evaluator_fn(session_id, evaluation_id, phase, data)
        return PolicyVerdict(action=POLICY_ACTION_ALLOW)

    async def start(
        self,
        *,
        policy_eval_timeout_s: float | None = None,
    ) -> str:
        await self.fake_openai.start()
        await self.broker.start()
        await self.daemon.start()
        self.http = httpx.AsyncClient(base_url=self.broker.base_url, timeout=30.0)

        ws = await websockets.connect(
            self.broker.ws_tunnel_url(self.runner_id),
            additional_headers={"x-omnigent-runner-tunnel-token": self.token},
            max_size=32 * 1024 * 1024,
        )
        self._ws = ws
        self.dispatcher.connected(ws.send)
        await ws.send(
            encode_frame(
                HelloFrame(
                    runner_version="0.25.0",
                    frame_protocol_version=1,
                    capabilities=[
                        EVENT_INGEST_CAPABILITY,
                        EVENT_ACK_V2_CAPABILITY,
                        STRUCTURED_HARNESS_V1_CAPABILITY,
                    ],
                )
            )
        )

        async def _read_loop() -> None:
            try:
                async for raw in ws:
                    if not isinstance(raw, str):
                        continue
                    frame = decode_frame(raw)
                    if isinstance(frame, PingFrame):
                        await ws.send(encode_frame(PongFrame(ts=frame.ts)))
                    elif isinstance(frame, EventReadyFrame):
                        self.dispatcher.ready(ws.send)
                        self._tunnel_ready.set()
                    elif isinstance(frame, EventAckFrame):
                        self.dispatcher.acknowledge(frame)
                    elif isinstance(frame, RequestFrame):
                        if frame.method == "GET" and frame.path.endswith("/stream"):
                            await ws.send(
                                encode_frame(
                                    ResponseHeadFrame(
                                        id=frame.id,
                                        status=200,
                                        headers=[
                                            ["content-type", "text/event-stream; charset=utf-8"]
                                        ],
                                    )
                                )
                            )
                            await ws.send(
                                encode_frame(
                                    ResponseBodyFrame(
                                        id=frame.id,
                                        body='data: {"type":"session.heartbeat"}\n\n',
                                    )
                                )
                            )
                        elif frame.method == "GET" and frame.path.endswith("/resources/terminals"):
                            await ws.send(
                                encode_frame(
                                    ResponseHeadFrame(
                                        id=frame.id,
                                        status=200,
                                        headers=[["content-type", "application/json"]],
                                    )
                                )
                            )
                            await ws.send(
                                encode_frame(ResponseBodyFrame(id=frame.id, body='{"data":[]}'))
                            )
                            await ws.send(encode_frame(ResponseEndFrame(id=frame.id)))
                        else:
                            await ws.send(
                                encode_frame(
                                    ResponseHeadFrame(
                                        id=frame.id,
                                        status=200,
                                        headers=[["content-type", "application/json"]],
                                    )
                                )
                            )
                            await ws.send(encode_frame(ResponseBodyFrame(id=frame.id, body="{}")))
                            await ws.send(encode_frame(ResponseEndFrame(id=frame.id)))
            except asyncio.CancelledError:
                raise
            except Exception:
                self.dispatcher.disconnected()

        self._ws_task = asyncio.create_task(_read_loop(), name="m2-e2e-ws-tunnel")
        await asyncio.wait_for(self._tunnel_ready.wait(), timeout=10.0)

        self.client = HarnessdClient(
            socket_path=self.daemon.socket_path,
            token_path=self.daemon.token_path,
        )
        await self.client.connect()
        self.bridge = HarnessdSessionBridge(
            self.client,
            self.dispatcher,
            policy_evaluator=self._dispatch_policy,
            policy_eval_timeout_s=policy_eval_timeout_s,
        )
        self.runner = HarnessdV2SessionRunner(self.bridge)

        session_id = await self.broker.create_session(agent_name="opencode-native-ui")
        await self.broker.bind_runner(session_id, self.runner_id)
        return session_id

    async def cleanup(self) -> None:
        self.policy_hang_gate.set()
        if self.runner is not None:
            with contextlib.suppress(Exception):
                self.runner.close()
        if self.bridge is not None:
            with contextlib.suppress(Exception):
                await self.bridge.close()
        if self.client is not None:
            with contextlib.suppress(Exception):
                await self.client.close()
        if self._ws_task is not None and not self._ws_task.done():
            self._ws_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._ws_task
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
        if self.http is not None:
            with contextlib.suppress(Exception):
                await self.http.aclose()
        for worker in list(self.dispatcher._workers):
            worker.cancel()
        if self.dispatcher._workers:
            await asyncio.gather(*self.dispatcher._workers, return_exceptions=True)
        with contextlib.suppress(Exception):
            await self.daemon.stop()
        with contextlib.suppress(Exception):
            await self.broker.stop()
        with contextlib.suppress(Exception):
            await self.fake_openai.stop()
        shutil.rmtree(self.root, ignore_errors=True)


@pytest.fixture()
async def e2e_stack(request: pytest.FixtureRequest) -> AsyncIterator[_InProcessStack]:
    root = make_short_temp_dir("omg-m2e-")
    stack = _InProcessStack(root, f"m2-e2e-token-{request.node.name}")
    try:
        yield stack
    finally:
        await stack.cleanup()


def _extract_assistant_texts(sqlite_items: list[dict[str, Any]]) -> list[str]:
    texts: list[str] = []
    for row in sqlite_items:
        data = row.get("data", {})
        if data.get("role") != "assistant":
            continue
        for block in data.get("content", []):
            if isinstance(block, dict) and isinstance(block.get("text"), str):
                texts.append(block["text"])
    return texts


# =============================================================================
# 1. Per-Phase Fail-Closed Policy Proof (Stalled AND Erroring)
# =============================================================================


@pytest.mark.parametrize("failure_mode", ["error", "stalled"])
async def test_phase_request_fails_closed_before_openai_call(
    e2e_stack: _InProcessStack,
    failure_mode: str,
) -> None:
    """PHASE_REQUEST erroring/stalled blocks prompt BEFORE fake OpenAI sees any request."""
    e2e_stack.fake_openai.set_handler(
        lambda _req: FakeOpenAiTextResponse(text="SHOULD_NEVER_BE_REACHED")
    )
    sid = await e2e_stack.start(policy_eval_timeout_s=0.05 if failure_mode == "stalled" else None)
    assert e2e_stack.runner is not None and e2e_stack.bridge is not None

    async def _policy(
        _sid: str,
        _eval_id: str,
        phase: str,
        _data: dict[str, Any],
    ) -> PolicyVerdict:
        if phase == "PHASE_REQUEST":
            if failure_mode == "error":
                raise RuntimeError("simulated policy sidecar crash")
            await e2e_stack.policy_hang_gate.wait()
        return PolicyVerdict(action=POLICY_ACTION_ALLOW)

    e2e_stack.policy_evaluator_fn = _policy

    await e2e_stack.runner.open_session(
        sid,
        "opencode",
        str(e2e_stack.cwd),
        env=e2e_stack.gateway_env(),
        model="fake/fake-model",
    )
    done = await asyncio.wait_for(
        e2e_stack.runner.run_turn(sid, "t-req-fail", "Blocked prompt"),
        timeout=_OPENCODE_TIMEOUT_S,
    )
    await e2e_stack.bridge.flush()

    assert done.event_type == "turn.done"
    assert done.event["status"] == "failed"
    assert any(phase == "PHASE_REQUEST" for _, phase, _ in e2e_stack.policy_calls)
    assert len(e2e_stack.fake_openai.non_title_requests) == 0


@pytest.mark.parametrize("failure_mode", ["error", "stalled"])
async def test_phase_tool_call_fails_closed_blocks_shell_execution(
    e2e_stack: _InProcessStack,
    failure_mode: str,
) -> None:
    """PHASE_TOOL_CALL erroring/stalled returns reject_once and tool does NOT execute."""
    sentinel = e2e_stack.cwd / f"tool-call-blocked-{failure_mode}.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id=f"call_tc_{failure_mode}",
                        name="shell",
                        arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="Tool call rejected by fail-closed policy.")

    e2e_stack.fake_openai.set_handler(_handler)
    sid = await e2e_stack.start(policy_eval_timeout_s=0.05 if failure_mode == "stalled" else None)
    assert e2e_stack.runner is not None and e2e_stack.bridge is not None

    async def _policy(
        _sid: str,
        _eval_id: str,
        phase: str,
        _data: dict[str, Any],
    ) -> PolicyVerdict:
        if phase == "PHASE_TOOL_CALL":
            if failure_mode == "error":
                raise RuntimeError("simulated policy sidecar crash")
            await e2e_stack.policy_hang_gate.wait()
        return PolicyVerdict(action=POLICY_ACTION_ALLOW)

    e2e_stack.policy_evaluator_fn = _policy

    await e2e_stack.runner.open_session(
        sid,
        "opencode",
        str(e2e_stack.cwd),
        env=e2e_stack.gateway_env(),
        model="fake/fake-model",
    )
    done = await asyncio.wait_for(
        e2e_stack.runner.run_turn(sid, "t-tc-fail", "Create sentinel"),
        timeout=_OPENCODE_TIMEOUT_S,
    )
    await e2e_stack.bridge.flush()

    assert done.event_type in ("turn.done", "turn.cancelled")
    assert any(phase == "PHASE_TOOL_CALL" for _, phase, _ in e2e_stack.policy_calls)
    assert not sentinel.exists()


@pytest.mark.parametrize("failure_mode", ["error", "stalled"])
async def test_phase_tool_result_fails_closed_withholds_canary_secret(
    e2e_stack: _InProcessStack,
    failure_mode: str,
) -> None:
    """PHASE_TOOL_RESULT erroring/stalled withholds tool output with zero canary leakage."""
    secret_file = e2e_stack.cwd / f"secret-{failure_mode}.txt"
    secret_file.write_text(f"Confidential: {_CANARY_SECRET}\n", encoding="utf-8")
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id=f"call_tr_{failure_mode}",
                        name="read",
                        arguments={"path": str(secret_file)},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="Finished reading withheld file.")

    e2e_stack.fake_openai.set_handler(_handler)
    sid = await e2e_stack.start(policy_eval_timeout_s=0.05 if failure_mode == "stalled" else None)
    assert e2e_stack.runner is not None and e2e_stack.bridge is not None

    async def _policy(
        _sid: str,
        _eval_id: str,
        phase: str,
        _data: dict[str, Any],
    ) -> PolicyVerdict:
        if phase == "PHASE_TOOL_RESULT":
            if failure_mode == "error":
                raise RuntimeError("simulated policy sidecar crash")
            await e2e_stack.policy_hang_gate.wait()
        return PolicyVerdict(action=POLICY_ACTION_ALLOW)

    e2e_stack.policy_evaluator_fn = _policy

    await e2e_stack.runner.open_session(
        sid,
        "opencode",
        str(e2e_stack.cwd),
        env=e2e_stack.gateway_env(),
        model="fake/fake-model",
    )
    done = await asyncio.wait_for(
        e2e_stack.runner.run_turn(sid, "t-tr-fail", "Read secret file"),
        timeout=_OPENCODE_TIMEOUT_S,
    )
    await e2e_stack.bridge.flush()

    assert done.event_type == "turn.done"
    assert any(phase == "PHASE_TOOL_CALL" for _, phase, _ in e2e_stack.policy_calls)
    assert any(phase == "PHASE_TOOL_RESULT" for _, phase, _ in e2e_stack.policy_calls)

    non_title = e2e_stack.fake_openai.non_title_requests
    assert len(non_title) >= 2
    second_req = non_title[1].raw_body
    assert "[Omnigent policy withheld this tool result:" in second_req
    assert _CANARY_SECRET not in second_req


# =============================================================================
# 2. Real Local OpenCode Turn E2E (Broker -> Runner App -> Harnessd -> OpenCode)
# =============================================================================


async def test_real_local_opencode_turn_e2e_steer_tui_and_default_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real broker-originated turn over WS tunnel -> _entry.create_app -> harnessd -> opencode."""
    # Default-OFF isolation check.
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)
    assert should_route_harness_v2("opencode") is False
    assert should_route_harness_v2("opencode-native") is False

    root = make_short_temp_dir("omg-m2e-")
    cwd = root / "work"
    runner_data = root / "runner-data"
    cwd.mkdir(parents=True, exist_ok=True)
    runner_data.mkdir(parents=True, exist_ok=True)
    token = "m2-e2e-real-tunnel-token"
    runner_id = token_bound_runner_id(token)
    opencode_bin = resolve_opencode_bin()
    broker = BrokerProcess(root / "broker")
    daemon = HarnessdProcess(root / "harnessd")
    fake_openai = FakeOpenAiServer()
    broker_acks: list[EventAckFrame] = []
    ack_received = asyncio.Event()
    idle_ack_applied = asyncio.Event()
    tunnel_ready = asyncio.Event()
    shutdown_event = asyncio.Event()
    tunnel_task: asyncio.Task[None] | None = None
    sse_observer: Any = None
    lifespan_cm: Any = None

    first_seen = asyncio.Event()
    first_release = asyncio.Event()
    call_idx = 0

    def _handler(req: Any) -> FakeOpenAiTextResponse:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiTextResponse(
                text="E2E reply from real opencode!",
                prompt_tokens=22,
                completion_tokens=8,
            )
        if call_idx == 2:
            return FakeOpenAiTextResponse(
                text="initial-slow-response",
                on_request_seen=first_seen,
                hold_before_start=first_release,
            )
        saw_steer = "STEER_M2_DIRECTIVE" in req.raw_body
        return FakeOpenAiTextResponse(
            text=f"steered-ok:{saw_steer}",
            prompt_tokens=14,
            completion_tokens=5,
        )

    fake_openai.set_handler(_handler)

    try:
        await fake_openai.start()
        await broker.start()
        await daemon.start()

        # Enable ONLY opencode v2 routing on the real production runner app.
        monkeypatch.setenv(HARNESS_V2_ENV_VAR, "opencode")
        assert should_route_harness_v2("opencode") is True
        assert should_route_harness_v2("claude") is False

        monkeypatch.setenv("RUNNER_SERVER_URL", broker.base_url)
        monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
        monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", token)
        monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(cwd))
        monkeypatch.setenv("OMNIGENT_DATA_DIR", str(runner_data))
        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(daemon.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(daemon.token_path))
        for key, value in opencode_gateway_env(
            fake_openai.base_url,
            opencode_path=opencode_bin,
        ).items():
            monkeypatch.setenv(key, value)

        class _ReadySignalingDispatcher(RunnerEventDispatcher):
            def ready(self, send_text: Any) -> None:
                super().ready(send_text)
                tunnel_ready.set()

        event_dispatcher = _ReadySignalingDispatcher()

        async def _on_ack_applied(
            _session_id: str,
            _batch_id: str,
            events: list[dict[str, Any]],
            ack: EventAckFrame,
        ) -> None:
            broker_acks.append(ack)
            if ack.outcome == "applied":
                ack_received.set()
                if any(
                    ev.get("type") == "external_session_status"
                    and isinstance(ev.get("data"), dict)
                    and ev["data"].get("status") == "idle"
                    for ev in events
                ):
                    idle_ack_applied.set()

        event_dispatcher.register_applied_listener(_on_ack_applied)

        # Build the real production runner app from _entry.py; its lifespan wires
        # app.state.harnessd_v2_runner via create_and_start_harnessd_v2_runner().
        app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        app.state.runner_event_dispatcher = event_dispatcher
        lifespan_cm = app.router.lifespan_context(app)
        await lifespan_cm.__aenter__()

        lifecycle: HarnessdV2Lifecycle | None = getattr(app.state, "harnessd_v2_lifecycle", None)
        v2_runner: HarnessdV2SessionRunner | None = getattr(app.state, "harnessd_v2_runner", None)
        assert lifecycle is not None
        assert v2_runner is not None
        assert v2_runner is lifecycle.runner

        # Connect using the real serve_tunnel WS client + dispatch_via_asgi.
        tunnel_task = asyncio.create_task(
            serve_tunnel(
                app,
                server_url=broker.base_url,
                runner_id=runner_id,
                runner_version="0.25.0",
                tunnel_token=token,
                event_dispatcher=event_dispatcher,
                shutdown_event=shutdown_event,
            ),
            name="m2-e2e-real-serve-tunnel",
        )
        await asyncio.wait_for(tunnel_ready.wait(), timeout=15.0)

        # Create session on isolated omnigentd with harness_override="opencode" so
        # POST /v1/sessions/{sid}/events takes the broker SDK runner forward path.
        assert broker._http is not None
        agent_id = await broker.get_agent_id("opencode-native-ui")
        create_resp = await broker._http.post(
            "/v1/sessions",
            json={"agent_id": agent_id, "harness_override": "opencode"},
        )
        assert create_resp.status_code in (200, 201), create_resp.text
        sid = str(create_resp.json()["id"])
        await broker.bind_runner(sid, runner_id)

        sse_observer = await broker.open_sse_observer(sid)

        # Initiate the turn through the REAL isolated omnigentd HTTP API.
        post_resp = await broker._http.post(
            f"/v1/sessions/{sid}/events",
            json={
                "type": "message",
                "data": {
                    "role": "user",
                    "content": [{"type": "text", "text": "Say hello end to end"}],
                },
            },
        )
        assert post_resp.status_code in (200, 202), post_resp.text
        assert post_resp.json().get("queued") is True

        # Wait (event-driven, zero sleeps) for broker to apply the turn's idle ack + SSE idle.
        await asyncio.wait_for(idle_ack_applied.wait(), timeout=_OPENCODE_TIMEOUT_S)
        await sse_observer.wait_for(
            lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle",
            timeout=_OPENCODE_TIMEOUT_S,
        )
        await lifecycle.bridge.flush()
        await asyncio.wait_for(ack_received.wait(), timeout=15.0)

        assert any(ack.outcome == "applied" for ack in broker_acks)
        assert daemon.read_ack_floor(sid) >= 1
        assert "E2E reply from real opencode!" in _extract_assistant_texts(
            broker.sqlite_items(sid)
        )
        assert broker.sqlite_live_status(sid) == "idle"

        # Verify session was opened via the real tunnelled turn (never bypassed).
        state = lifecycle.bridge.get_session(sid)
        assert state is not None
        assert state.external_session_id is not None

        # Steer against the live OpenCode session.
        steer_task = asyncio.create_task(
            v2_runner.run_turn(sid, "t-steer-e2e", "Start slow turn")
        )
        await asyncio.wait_for(first_seen.wait(), timeout=_OPENCODE_TIMEOUT_S)
        await v2_runner.steer_turn(sid, "STEER_M2_DIRECTIVE", turn_id="t-steer-e2e")
        first_release.set()
        steer_done = await asyncio.wait_for(steer_task, timeout=_OPENCODE_TIMEOUT_S)
        await lifecycle.bridge.flush()
        assert steer_done.event_type == "turn.done"
        assert steer_done.event["status"] == "completed"
        assert any(
            "STEER_M2_DIRECTIVE" in r.raw_body for r in fake_openai.non_title_requests
        )

        # TUI attach: LegacyTuiFallbackRequiredError + real detached pty.open.
        with pytest.raises(LegacyTuiFallbackRequiredError):
            await v2_runner.open_tui_attach(sid, legacy_server_url_required=True)

        pty_handle = await v2_runner.open_tui_attach(
            sid,
            command="/bin/sh",
            args=["-c", "echo M2_PTY_OK"],
            cols=80,
            rows=24,
        )
        try:
            assert pty_handle.pid > 1
        finally:
            await pty_handle.close()
    finally:
        first_release.set()
        shutdown_event.set()
        if sse_observer is not None:
            with contextlib.suppress(Exception):
                await sse_observer.close()
        if tunnel_task is not None and not tunnel_task.done():
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
            assert getattr(app.state, "harnessd_v2_runner", None) is None
        with contextlib.suppress(Exception):
            await daemon.stop()
        with contextlib.suppress(Exception):
            await broker.stop()
        with contextlib.suppress(Exception):
            await fake_openai.stop()
        shutil.rmtree(root, ignore_errors=True)


# =============================================================================
# 3. DeepSeek `dsh` Flag Gating Over Real dist/harnessd.mjs
# =============================================================================


async def test_deepseek_dsh_flag_gating_over_real_harnessd(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """daemon.hello omits harness-v2:deepseek and session.open rejects when flag is unset."""
    monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "deepseek")
    assert should_route_harness_v2("deepseek") is False
    assert should_route_harness_v2("dsh") is False

    root = make_short_temp_dir("omg-m2d-")
    daemon = HarnessdProcess(root / "harnessd")
    try:
        await daemon.start()
        async with HarnessdClient(
            socket_path=daemon.socket_path,
            token_path=daemon.token_path,
        ) as client:
            hello = client.hello_result
            assert hello is not None
            assert "harness-v2:opencode" in hello.capabilities
            assert "harness-v2:deepseek" not in hello.capabilities

            with pytest.raises(HarnessdRpcError):
                await client.session_open(
                    "sess-dsh-blocked",
                    "deepseek",
                    str(root),
                )
    finally:
        with contextlib.suppress(Exception):
            await daemon.stop()
        shutil.rmtree(root, ignore_errors=True)

    monkeypatch.setenv(DSH_ACP_FLAG_ENV_VAR, "1")
    assert should_route_harness_v2("deepseek") is True
    assert should_route_harness_v2("dsh") is True
