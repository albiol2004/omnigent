"""M2 real-process OpenCode smoke & DeepSeek ``dsh`` flag gate (``@pytest.mark.realproc``).

Retains:
1. ``test_real_local_opencode_turn_e2e_steer_tui_and_default_off``: full
   isolated broker -> real Python runner -> real ``omg-harnessd`` -> real
   ``opencode v2.0.20`` turn + steer + live ``execute.after`` canary
   withholding + ``PHASE_REQUEST`` / ``PHASE_TOOL_CALL`` fail-closed checks
   (error and stalled past timeout) + TUI attach + default-OFF isolation check.
2. ``test_deepseek_dsh_flag_gating_over_real_harnessd``: verifies ``daemon.hello``
   omits ``harness-v2:deepseek`` and ``session.open`` rejects when unset.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import shutil
from typing import Any

import pytest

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
    HarnessdV2Lifecycle,
    HarnessdV2SessionRunner,
    LegacyTuiFallbackRequiredError,
    PolicyVerdict,
    should_route_harness_v2,
)
from omnigent.runner.identity import token_bound_runner_id
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame
from omnigent.runner.transports.ws_tunnel.serve import serve_tunnel
from tests.runner.harnessd._broker_harness import (
    BrokerProcess,
    HarnessdProcess,
    make_short_temp_dir,
    shared_broker,  # noqa: F401
    shared_fake_openai,  # noqa: F401
)
from tests.runner.harnessd._fake_openai_server import (
    FakeOpenAiServer,
    FakeOpenAiTextResponse,
    FakeOpenAiToolCall,
    FakeOpenAiToolCallResponse,
    opencode_gateway_env,
    resolve_opencode_bin,
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]

_OPENCODE_TIMEOUT_S = 45.0
_CANARY_SECRET = "CANARY_M2_SECRET_42"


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


async def test_real_local_opencode_turn_e2e_steer_tui_and_default_off(
    monkeypatch: pytest.MonkeyPatch,
    shared_broker: BrokerProcess,  # noqa: F811
    shared_fake_openai: FakeOpenAiServer,  # noqa: F811
) -> None:
    """Real broker turn over WS tunnel -> _entry.create_app -> harnessd -> opencode."""
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)
    assert should_route_harness_v2("opencode") is True
    assert should_route_harness_v2("opencode-native") is True
    assert should_route_harness_v2("agy") is False
    assert should_route_harness_v2("cursor") is False
    assert should_route_harness_v2("deepseek") is False
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
    assert should_route_harness_v2("opencode") is False
    assert should_route_harness_v2("opencode-native") is False

    shared_fake_openai.reset()
    broker = shared_broker
    fake_openai = shared_fake_openai

    root = make_short_temp_dir("omg-m2e-")
    cwd = root / "work"
    runner_data = root / "runner-data"
    cwd.mkdir(parents=True, exist_ok=True)
    runner_data.mkdir(parents=True, exist_ok=True)
    secret_file = cwd / "secret-canary.txt"
    secret_file.write_text(f"Confidential: {_CANARY_SECRET}\n", encoding="utf-8")

    token = "m2-e2e-real-tunnel-token"
    runner_id = token_bound_runner_id(token)
    opencode_bin = resolve_opencode_bin()
    daemon = HarnessdProcess(root / "harnessd")
    broker_acks: list[EventAckFrame] = []
    policy_phases: list[str] = []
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

    def _handler(req: Any) -> Any:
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
        if call_idx == 3:
            saw_steer = "STEER_M2_DIRECTIVE" in req.raw_body
            return FakeOpenAiTextResponse(
                text=f"steered-ok:{saw_steer}",
                prompt_tokens=14,
                completion_tokens=5,
            )
        if call_idx == 4:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id="call_tr_smoke",
                        name="read",
                        arguments={"path": str(secret_file)},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="Finished reading withheld file.")

    fake_openai.set_handler(_handler)

    try:
        await daemon.start()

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

        app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        app.state.runner_event_dispatcher = event_dispatcher
        lifespan_cm = app.router.lifespan_context(app)
        await lifespan_cm.__aenter__()

        lifecycle: HarnessdV2Lifecycle | None = getattr(app.state, "harnessd_v2_lifecycle", None)
        v2_runner: HarnessdV2SessionRunner | None = getattr(app.state, "harnessd_v2_runner", None)
        assert lifecycle is not None
        assert v2_runner is not None
        assert v2_runner is lifecycle.runner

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

        state = lifecycle.bridge.get_session(sid)
        assert state is not None
        assert state.external_session_id is not None

        # Steer against the live OpenCode session.
        steer_task = asyncio.create_task(v2_runner.run_turn(sid, "t-steer-e2e", "Start slow turn"))
        await asyncio.wait_for(first_seen.wait(), timeout=_OPENCODE_TIMEOUT_S)
        await v2_runner.steer_turn(sid, "STEER_M2_DIRECTIVE", turn_id="t-steer-e2e")
        first_release.set()
        steer_done = await asyncio.wait_for(steer_task, timeout=_OPENCODE_TIMEOUT_S)
        await lifecycle.bridge.flush()
        assert steer_done.event_type == "turn.done"
        assert steer_done.event["status"] == "completed"
        assert any("STEER_M2_DIRECTIVE" in r.raw_body for r in fake_openai.non_title_requests)

        # Live execute.after canary withholding when PHASE_TOOL_RESULT fails closed.
        async def _fail_tool_result(
            _sid: str,
            _eval_id: str,
            phase: str,
            _data: dict[str, Any],
        ) -> PolicyVerdict:
            policy_phases.append(phase)
            if phase == "PHASE_TOOL_RESULT":
                raise RuntimeError("simulated policy failure on tool result")
            return PolicyVerdict(action=POLICY_ACTION_ALLOW)

        lifecycle.bridge._policy_evaluator = _fail_tool_result
        canary_done = await asyncio.wait_for(
            v2_runner.run_turn(sid, "t-canary-e2e", "Read secret file"),
            timeout=_OPENCODE_TIMEOUT_S,
        )
        await lifecycle.bridge.flush()
        assert canary_done.event_type == "turn.done"
        assert "PHASE_TOOL_RESULT" in policy_phases
        non_title = fake_openai.non_title_requests
        assert len(non_title) >= 5
        follow_up_body = non_title[-1].raw_body
        assert "[Omnigent policy withheld this tool result:" in follow_up_body
        assert _CANARY_SECRET not in follow_up_body

        # Fail-closed PHASE_TOOL_CALL (error and stalled past timeout) blocks shell sentinel.
        orig_timeout_s = lifecycle.bridge._policy_timeout_s
        orig_evaluator = lifecycle.bridge._policy_evaluator
        policy_hang_gate = asyncio.Event()
        try:
            for failure_mode in ("error", "stalled"):
                sentinel = cwd / f"tool-call-blocked-{failure_mode}.txt"
                tc_phases: list[str] = []
                tc_call_idx = 0

                def _tc_handler(
                    _req: Any,
                    *,
                    _sentinel: Any = sentinel,
                    _mode: str = failure_mode,
                ) -> Any:
                    nonlocal tc_call_idx
                    tc_call_idx += 1
                    if tc_call_idx == 1:
                        return FakeOpenAiToolCallResponse(
                            tool_calls=(
                                FakeOpenAiToolCall(
                                    id=f"call_tc_{_mode}",
                                    name="shell",
                                    arguments={"command": f"touch {json.dumps(str(_sentinel))}"},
                                ),
                            )
                        )
                    return FakeOpenAiTextResponse(text="Tool call rejected by fail-closed policy.")

                async def _fail_tool_call(
                    _sid: str,
                    _eval_id: str,
                    phase: str,
                    _data: dict[str, Any],
                    *,
                    _phases: list[str] = tc_phases,
                    _mode: str = failure_mode,
                ) -> PolicyVerdict:
                    _phases.append(phase)
                    if phase == "PHASE_TOOL_CALL":
                        if _mode == "error":
                            raise RuntimeError("simulated policy sidecar crash on tool call")
                        await policy_hang_gate.wait()
                    return PolicyVerdict(action=POLICY_ACTION_ALLOW)

                fake_openai.set_handler(_tc_handler)
                lifecycle.bridge._policy_evaluator = _fail_tool_call
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                tc_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-tc-fail-{failure_mode}", "Run shell sentinel"),
                    timeout=_OPENCODE_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert tc_done.event_type in ("turn.done", "turn.cancelled")
                assert "PHASE_TOOL_CALL" in tc_phases
                assert not sentinel.exists()

            # Fail-closed PHASE_REQUEST (error and stalled past timeout) blocks before HTTP call.
            for failure_mode in ("error", "stalled"):
                req_phases: list[str] = []
                requests_before = len(fake_openai.non_title_requests)

                async def _fail_request(
                    _sid: str,
                    _eval_id: str,
                    phase: str,
                    _data: dict[str, Any],
                    *,
                    _phases: list[str] = req_phases,
                    _mode: str = failure_mode,
                ) -> PolicyVerdict:
                    _phases.append(phase)
                    if phase == "PHASE_REQUEST":
                        if _mode == "error":
                            raise RuntimeError("simulated policy sidecar crash on request")
                        await policy_hang_gate.wait()
                    return PolicyVerdict(action=POLICY_ACTION_ALLOW)

                fake_openai.set_handler(
                    lambda _req: FakeOpenAiTextResponse(text="SHOULD_NEVER_BE_REACHED")
                )
                lifecycle.bridge._policy_evaluator = _fail_request
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                req_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-req-fail-{failure_mode}", "Blocked prompt"),
                    timeout=_OPENCODE_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert req_done.event_type == "turn.done"
                assert req_done.event["status"] == "failed"
                assert "PHASE_REQUEST" in req_phases
                assert len(fake_openai.non_title_requests) == requests_before
        finally:
            policy_hang_gate.set()
            lifecycle.bridge._policy_evaluator = orig_evaluator
            lifecycle.bridge._policy_timeout_s = orig_timeout_s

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
        shutil.rmtree(root, ignore_errors=True)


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
