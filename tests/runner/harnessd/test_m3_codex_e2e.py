"""M3 real-process Codex turn E2E, per-phase fail-closed policy & default-OFF gate.

Marked ``@pytest.mark.realproc``. Uses module-scoped isolated ``omnigentd``
broker and ``FakeResponsesServer`` with a private temp ``CODEX_HOME`` — never
touches live broker ``127.0.0.1:6767``, ``~/.omnigent/chat.db``, or ``~/.codex``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
from pathlib import Path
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
    shared_fake_responses,  # noqa: F401
)
from tests.runner.harnessd._fake_responses_server import (
    FakeResponsesFunctionCallStep,
    FakeResponsesServer,
    FakeResponsesTextStep,
    codex_gateway_env,
    extract_function_call_outputs,
    resolve_codex_bin,
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]

_CODEX_TIMEOUT_S = 45.0
_CANARY_SECRET = "CANARY_M3_CODEX_SECRET_99"


def _snapshot_dir_mtime(path: Path) -> tuple[bool, float | None]:
    if not path.exists():
        return (False, None)
    try:
        return (True, path.stat().st_mtime)
    except OSError:
        return (False, None)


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


async def test_real_local_codex_turn_e2e_policy_steer_tui_and_default_off(
    monkeypatch: pytest.MonkeyPatch,
    shared_broker: BrokerProcess,  # noqa: F811
    shared_fake_responses: FakeResponsesServer,  # noqa: F811
) -> None:
    """Real isolated broker -> _entry.create_app -> harnessd -> codex E2E + policy + TUI."""
    real_codex_dir = Path.home() / ".codex"
    real_codex_before = _snapshot_dir_mtime(real_codex_dir)

    # 1. Default-ON check for codex; explicit off disables routing and skips v2 attachment.
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)
    assert should_route_harness_v2("codex") is True
    assert should_route_harness_v2("codex-native") is True
    assert should_route_harness_v2("agy") is False
    assert should_route_harness_v2("cursor") is False
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
    assert should_route_harness_v2("codex") is False
    assert should_route_harness_v2("codex-native") is False

    shared_fake_responses.reset()
    broker = shared_broker
    fake_responses = shared_fake_responses

    root = make_short_temp_dir("omg-m3e-")
    cwd = root / "work"
    runner_data = root / "runner-data"
    codex_home = root / "codex-home"
    cwd.mkdir(parents=True, exist_ok=True)
    runner_data.mkdir(parents=True, exist_ok=True)
    codex_home.mkdir(parents=True, exist_ok=True)
    os.chmod(codex_home, 0o700)

    token = "m3-e2e-real-codex-token"
    runner_id = token_bound_runner_id(token)
    codex_bin = resolve_codex_bin()
    daemon = HarnessdProcess(root / "harnessd")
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

    def _handler(req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeResponsesTextStep(
                text="E2E reply from real codex!",
                input_tokens=48,
                output_tokens=14,
            )
        if call_idx == 2:
            return FakeResponsesTextStep(
                text="initial-slow-codex-response",
                on_request_seen=first_seen,
                hold_before_start=first_release,
            )
        if call_idx == 3:
            saw_steer = "STEER_M3_CODEX_DIRECTIVE" in req.raw_body
            return FakeResponsesTextStep(
                text=f"codex-steered-ok:{saw_steer}",
                input_tokens=20,
                output_tokens=6,
            )
        return FakeResponsesTextStep(text="fallback-ok")

    fake_responses.set_handler(_handler)

    try:
        # Confirm default-OFF _entry app does not attach harnessd v2 lifecycle.
        monkeypatch.setenv("RUNNER_SERVER_URL", broker.base_url)
        monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
        monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", token)
        monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(cwd))
        monkeypatch.setenv("OMNIGENT_DATA_DIR", str(runner_data))
        off_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        async with off_app.router.lifespan_context(off_app):
            assert getattr(off_app.state, "harnessd_v2_runner", None) is None

        # 2. Start real omg-harnessd and turn on OMNIGENT_HARNESS_V2=codex.
        await daemon.start()
        monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
        assert should_route_harness_v2("codex") is True
        assert should_route_harness_v2("claude") is False

        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(daemon.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(daemon.token_path))
        gw_env = codex_gateway_env(
            fake_responses.base_url,
            codex_path=codex_bin,
            account_home=codex_home,
            model=fake_responses.model_id,
        )
        for key, value in gw_env.items():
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
        assert lifecycle.client.hello_result is not None
        assert "harness-v2:codex" in lifecycle.client.hello_result.capabilities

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
            name="m3-e2e-real-serve-tunnel",
        )
        await asyncio.wait_for(tunnel_ready.wait(), timeout=15.0)

        assert broker._http is not None
        agent_id = await broker.get_agent_id("codex-native-ui")
        create_resp = await broker._http.post(
            "/v1/sessions",
            json={"agent_id": agent_id, "harness_override": "codex"},
        )
        assert create_resp.status_code in (200, 201), create_resp.text
        sid = str(create_resp.json()["id"])
        await broker.bind_runner(sid, runner_id)

        # Pre-open with explicit codex gateway env (app.py:8154 only forwards OMNIGENT_OPENCODE_*).
        opened = await v2_runner.open_session(
            sid,
            "codex",
            str(cwd),
            env=gw_env,
            model=fake_responses.model_id,
        )
        ext_id = opened.external_session_id
        assert ext_id is not None and len(ext_id) > 0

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

        await asyncio.wait_for(idle_ack_applied.wait(), timeout=_CODEX_TIMEOUT_S)
        await sse_observer.wait_for(
            lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle",
            timeout=_CODEX_TIMEOUT_S,
        )
        await lifecycle.bridge.flush()
        await asyncio.wait_for(ack_received.wait(), timeout=15.0)

        assert any(ack.outcome == "applied" for ack in broker_acks)
        assert daemon.read_ack_floor(sid) >= 1
        assert broker.sqlite_live_status(sid) == "idle"
        assert len(fake_responses.requests) >= 1
        usage = broker.sqlite_session_usage(sid)
        assert usage.get("input_tokens", 0) > 0
        assert usage.get("output_tokens", 0) > 0
        assert any(
            "E2E reply from real codex!" in txt
            for txt in _extract_assistant_texts(broker.sqlite_items(sid))
        )

        # 3. Steer + cancel against the live Codex session.
        steer_task = asyncio.create_task(
            v2_runner.run_turn(sid, "t-steer-e2e", "Start slow codex turn")
        )
        await asyncio.wait_for(first_seen.wait(), timeout=_CODEX_TIMEOUT_S)
        await v2_runner.steer_turn(sid, "STEER_M3_CODEX_DIRECTIVE", turn_id="t-steer-e2e")
        first_release.set()
        steer_done = await asyncio.wait_for(steer_task, timeout=_CODEX_TIMEOUT_S)
        await lifecycle.bridge.flush()
        assert steer_done.event_type == "turn.done"
        assert steer_done.event["status"] == "completed"

        cancel_seen = asyncio.Event()
        cancel_release = asyncio.Event()
        fake_responses.set_handler(
            lambda _req: FakeResponsesTextStep(
                text="never-completes",
                on_request_seen=cancel_seen,
                hold_before_start=cancel_release,
            )
        )
        cancel_task = asyncio.create_task(
            v2_runner.run_turn(sid, "t-cancel-e2e", "Cancel this turn")
        )
        await asyncio.wait_for(cancel_seen.wait(), timeout=_CODEX_TIMEOUT_S)
        await v2_runner.cancel_turn(sid, turn_id="t-cancel-e2e", reason="e2e_cancel")
        cancel_release.set()
        cancel_done = await asyncio.wait_for(cancel_task, timeout=_CODEX_TIMEOUT_S)
        assert cancel_done.event_type == "turn.cancelled"
        assert cancel_done.event.get("turn_edge_id") == "turn:t-cancel-e2e:cancelled"

        # 4. Fail-closed policy per phase (error and stalled past timeout).
        orig_timeout_s = lifecycle.bridge._policy_timeout_s
        orig_evaluator = lifecycle.bridge._policy_evaluator
        policy_hang_gate = asyncio.Event()
        try:
            for failure_mode in ("error", "stalled"):
                req_phases: list[str] = []
                requests_before = len(fake_responses.requests)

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
                            raise RuntimeError("simulated policy failure on request")
                        await policy_hang_gate.wait()
                    return PolicyVerdict(action=POLICY_ACTION_ALLOW)

                fake_responses.set_handler(
                    lambda _req: FakeResponsesTextStep(text="SHOULD_NEVER_BE_REACHED")
                )
                lifecycle.bridge._policy_evaluator = _fail_request
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                req_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-req-fail-{failure_mode}", "Blocked prompt"),
                    timeout=_CODEX_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert req_done.event_type == "turn.done"
                assert req_done.event["status"] == "failed"
                assert "PHASE_REQUEST" in req_phases
                assert len(fake_responses.requests) == requests_before

            for failure_mode in ("error", "stalled"):
                sentinel = cwd / f"codex-tool-call-blocked-{failure_mode}.txt"
                tc_phases: list[str] = []
                tc_call_idx = 0

                def _tc_handler(
                    _req: Any,
                    *,
                    _sentinel: Path = sentinel,
                    _mode: str = failure_mode,
                ) -> Any:
                    nonlocal tc_call_idx
                    tc_call_idx += 1
                    if tc_call_idx == 1:
                        return FakeResponsesFunctionCallStep(
                            call_id=f"call_tc_{_mode}",
                            name="exec_command",
                            arguments={"cmd": f"touch {json.dumps(str(_sentinel))}"},
                        )
                    return FakeResponsesTextStep(text="Tool call rejected by fail-closed policy.")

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
                            raise RuntimeError("simulated policy failure on tool call")
                        await policy_hang_gate.wait()
                    return PolicyVerdict(action=POLICY_ACTION_ALLOW)

                fake_responses.set_handler(_tc_handler)
                lifecycle.bridge._policy_evaluator = _fail_tool_call
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                tc_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-tc-fail-{failure_mode}", "Run shell sentinel"),
                    timeout=_CODEX_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert tc_done.event_type in ("turn.done", "turn.cancelled")
                assert "PHASE_TOOL_CALL" in tc_phases
                assert not sentinel.exists()

            for failure_mode in ("error", "stalled"):
                tr_phases: list[str] = []
                tr_call_idx = 0
                fake_responses.reset_requests()

                def _tr_handler(_req: Any, *, _mode: str = failure_mode) -> Any:
                    nonlocal tr_call_idx
                    tr_call_idx += 1
                    if tr_call_idx == 1:
                        return FakeResponsesFunctionCallStep(
                            call_id=f"call_tr_{_mode}",
                            name="exec_command",
                            arguments={"cmd": f"echo {_CANARY_SECRET}"},
                        )
                    return FakeResponsesTextStep(text="Canary withheld ok.")

                async def _fail_tool_result(
                    _sid: str,
                    _eval_id: str,
                    phase: str,
                    _data: dict[str, Any],
                    *,
                    _phases: list[str] = tr_phases,
                    _mode: str = failure_mode,
                ) -> PolicyVerdict:
                    _phases.append(phase)
                    if phase == "PHASE_TOOL_RESULT":
                        if _mode == "error":
                            raise RuntimeError("simulated policy failure on tool result")
                        await policy_hang_gate.wait()
                    return PolicyVerdict(action=POLICY_ACTION_ALLOW)

                fake_responses.set_handler(_tr_handler)
                lifecycle.bridge._policy_evaluator = _fail_tool_result
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                tr_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-tr-fail-{failure_mode}", "Echo canary"),
                    timeout=_CODEX_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert tr_done.event_type == "turn.done"
                assert "PHASE_TOOL_RESULT" in tr_phases
                post_outputs = extract_function_call_outputs(fake_responses.requests)
                assert any(
                    (
                        "withheld" in out.lower()
                        or "policy evaluation failed" in out.lower()
                        or "PHASE_TOOL_RESULT" in out
                    )
                    for out in post_outputs
                ), f"Expected policy block output for {failure_mode}, got {post_outputs!r}"
                assert not any(_CANARY_SECRET in out for out in post_outputs)
        finally:
            policy_hang_gate.set()
            lifecycle.bridge._policy_evaluator = orig_evaluator
            lifecycle.bridge._policy_timeout_s = orig_timeout_s

        # 5. TUI attach (`codex resume <external_session_id>` with isolated CODEX_HOME).
        with pytest.raises(LegacyTuiFallbackRequiredError):
            await v2_runner.open_tui_attach(sid, legacy_server_url_required=True)

        pty_handle = await v2_runner.open_tui_attach(
            sid,
            command="/bin/sh",
            args=["-c", f'echo "M3_PTY_OK:{codex_home}:$1"', "--", ext_id],
            cols=80,
            rows=24,
        )
        try:
            assert pty_handle.pid > 1
        finally:
            await pty_handle.close()

        # Verify default `codex resume` args/env wiring succeeds via isolated CODEX_HOME.
        resume_pty = await v2_runner.open_tui_attach(
            sid,
            command=str(codex_bin),
            args=["resume", ext_id],
            cols=80,
            rows=24,
        )
        try:
            assert resume_pty.pid > 1
        finally:
            await resume_pty.close()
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

    assert _snapshot_dir_mtime(real_codex_dir) == real_codex_before
