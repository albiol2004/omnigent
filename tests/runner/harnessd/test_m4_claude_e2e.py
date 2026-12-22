"""M4 real-process Claude turn E2E, per-phase fail-closed policy & default-OFF gate.

Marked ``@pytest.mark.realproc``. Uses module-scoped isolated ``omnigentd``
broker and ``FakeAnthropicServer`` with a private temp ``CLAUDE_CONFIG_DIR`` —
never touches live broker ``127.0.0.1:6767``, ``~/.omnigent/chat.db``, or
``~/.claude``.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
from pathlib import Path
from typing import Any

import pytest

from omnigent.runner._entry import create_app as create_runner_entry_app
from omnigent.runner.harness_v2_config import (
    CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR,
    HARNESS_V2_ENV_VAR,
)
from omnigent.runner.harnessd import (
    POLICY_ACTION_ALLOW,
    SOCKET_PATH_ENV_VAR,
    TOKEN_FILE_ENV_VAR,
    ApprovalVerdict,
    ClaudeAccountSwitchDisabledError,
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
    shared_fake_anthropic,  # noqa: F401
)
from tests.runner.harnessd._fake_anthropic_server import (
    FakeAnthropicServer,
    FakeAnthropicTextStep,
    FakeAnthropicToolUseStep,
    claude_gateway_env,
    extract_tool_results,
    resolve_claude_bin,
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]

_CLAUDE_TIMEOUT_S = 45.0
_CANARY_SECRET = "CANARY_M4_CLAUDE_SECRET_88"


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


class _AutoAcceptApprovalProxy:
    """Auto-accepts ``canUseTool`` approvals during PostToolUse canary withholding check."""

    async def request_approval(
        self,
        _session_id: str,
        _elicitation_id: str,
        _request_digest: str,
        _params: dict[str, Any],
        *,
        turn_id: str | None = None,
    ) -> ApprovalVerdict:
        del turn_id
        return ApprovalVerdict(action="accept", verdict_seq=1)

    async def cancel_approval(
        self,
        _session_id: str,
        _elicitation_id: str,
        *,
        reason: str = "daemon_lost",
    ) -> None:
        del reason


async def test_real_local_claude_turn_e2e_policy_tui_and_default_off(
    monkeypatch: pytest.MonkeyPatch,
    shared_broker: BrokerProcess,  # noqa: F811
    shared_fake_anthropic: FakeAnthropicServer,  # noqa: F811
) -> None:
    """Real isolated broker -> _entry.create_app -> harnessd -> claude E2E + policy + TUI."""
    real_claude_dir = Path.home() / ".claude"
    real_claude_before = _snapshot_dir_mtime(real_claude_dir)

    # 1. Default-ON check for claude; account switch stays OFF; explicit off disables routing.
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    monkeypatch.delenv(CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR, raising=False)
    assert should_route_harness_v2("claude") is True
    assert should_route_harness_v2("claude-native") is True
    assert should_route_harness_v2("claude-sdk") is True
    assert should_route_harness_v2("agy") is False
    assert should_route_harness_v2("cursor") is False
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
    assert should_route_harness_v2("claude") is False
    assert should_route_harness_v2("claude-native") is False
    assert should_route_harness_v2("claude-sdk") is False

    shared_fake_anthropic.reset()
    broker = shared_broker
    fake_anthropic = shared_fake_anthropic

    root = make_short_temp_dir("omg-m4e-")
    cwd = root / "work"
    runner_data = root / "runner-data"
    claude_config_dir = root / "claude-config"
    switch_target_dir = root / "claude-config-switch"
    cwd.mkdir(parents=True, exist_ok=True)
    runner_data.mkdir(parents=True, exist_ok=True)
    claude_config_dir.mkdir(parents=True, exist_ok=True)
    switch_target_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(claude_config_dir, 0o700)
    os.chmod(switch_target_dir, 0o700)

    canary_file = cwd / "claude-canary.txt"
    canary_file.write_text(_CANARY_SECRET, encoding="utf-8")

    token = "m4-e2e-real-claude-token"
    runner_id = token_bound_runner_id(token)
    claude_bin = resolve_claude_bin()
    daemon = HarnessdProcess(root / "harnessd")
    broker_acks: list[EventAckFrame] = []
    applied_events: list[dict[str, Any]] = []
    streamed_deltas: list[str] = []
    ack_received = asyncio.Event()
    idle_ack_applied = asyncio.Event()
    usage_ack_count = 0
    usage_ack_condition = asyncio.Condition()
    tunnel_ready = asyncio.Event()
    shutdown_event = asyncio.Event()
    tunnel_task: asyncio.Task[None] | None = None
    sse_observer: Any = None
    lifespan_cm: Any = None

    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeAnthropicTextStep(
                text="E2E reply from real claude!",
                input_tokens=48,
                output_tokens=14,
            )
        if call_idx == 2:
            return FakeAnthropicTextStep(
                text="Second E2E reply for monotonic usage!",
                input_tokens=64,
                output_tokens=22,
            )
        return FakeAnthropicTextStep(text="fallback-ok")

    fake_anthropic.set_handler(_handler)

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

        # 2. Start real omg-harnessd and turn on OMNIGENT_HARNESS_V2=claude.
        await daemon.start()
        monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
        assert should_route_harness_v2("claude") is True
        assert should_route_harness_v2("claude-native") is True
        assert should_route_harness_v2("codex") is False

        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(daemon.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(daemon.token_path))
        gw_env = claude_gateway_env(
            fake_anthropic.base_url,
            claude_config_dir=claude_config_dir,
            model=fake_anthropic.model_id,
            claude_bin=claude_bin,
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
            nonlocal usage_ack_count
            broker_acks.append(ack)
            if ack.outcome == "applied":
                ack_received.set()
                applied_events.extend(events)
                new_usage_events = 0
                for ev in events:
                    if ev.get("type") == "external_output_text_delta":
                        data = ev.get("data", {})
                        if data.get("channel") == "text" and isinstance(data.get("delta"), str):
                            streamed_deltas.append(data["delta"])
                    elif ev.get("type") == "external_session_usage":
                        new_usage_events += 1
                if new_usage_events:
                    async with usage_ack_condition:
                        usage_ack_count += new_usage_events
                        usage_ack_condition.notify_all()
                if any(
                    ev.get("type") == "external_session_status"
                    and isinstance(ev.get("data"), dict)
                    and ev["data"].get("status") == "idle"
                    for ev in events
                ):
                    idle_ack_applied.set()

        async def _wait_for_usage_acks(min_count: int) -> None:
            async with usage_ack_condition:
                while usage_ack_count < min_count:
                    await usage_ack_condition.wait()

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
        assert "harness-v2:claude" in lifecycle.client.hello_result.capabilities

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
            name="m4-e2e-real-serve-tunnel",
        )
        await asyncio.wait_for(tunnel_ready.wait(), timeout=15.0)

        assert broker._http is not None
        agent_id = await broker.get_agent_id("claude-native-ui")
        create_resp = await broker._http.post(
            "/v1/sessions",
            json={"agent_id": agent_id, "harness_override": "claude-native"},
        )
        assert create_resp.status_code in (200, 201), create_resp.text
        sid = str(create_resp.json()["id"])
        await broker.bind_runner(sid, runner_id)

        opened = await v2_runner.open_session(
            sid,
            "claude-native",
            str(cwd),
            env=gw_env,
            model=fake_anthropic.model_id,
        )
        ext_id = opened.external_session_id
        assert ext_id is not None and len(ext_id) > 0

        # Default-OFF account switch gate fails closed before contacting omg-harnessd.
        with pytest.raises(ClaudeAccountSwitchDisabledError):
            await v2_runner.switch_claude_account(
                sid,
                target_claude_config_dir=str(switch_target_dir),
                initiated_by="user",
            )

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

        await asyncio.wait_for(idle_ack_applied.wait(), timeout=_CLAUDE_TIMEOUT_S)
        await sse_observer.wait_for(
            lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle",
            timeout=_CLAUDE_TIMEOUT_S,
        )
        await lifecycle.bridge.flush()
        await asyncio.wait_for(ack_received.wait(), timeout=15.0)

        assert any(ack.outcome == "applied" for ack in broker_acks)
        assert daemon.read_ack_floor(sid) >= 1
        assert broker.sqlite_live_status(sid) == "idle"
        assert len(fake_anthropic.primary_requests) >= 1, (
            f"Expected >=1 primary request; "
            f"all_reqs={len(fake_anthropic.requests)} "
            f"applied={applied_events!r} "
            f"journal={daemon.read_journal_records(sid)!r} "
            f"items={broker.sqlite_items(sid)!r}"
        )
        assert "E2E reply from real claude!" in "".join(streamed_deltas)
        await asyncio.wait_for(_wait_for_usage_acks(1), timeout=_CLAUDE_TIMEOUT_S)
        usage_t1 = broker.sqlite_session_usage(sid)
        assert usage_t1.get("input_tokens", 0) > 0
        assert usage_t1.get("output_tokens", 0) > 0
        assert any(
            "E2E reply from real claude!" in txt
            for txt in _extract_assistant_texts(broker.sqlite_items(sid))
        )

        # Second non-zero turn verifies cumulative usage counters stay monotonic.
        usage_acks_before_t2 = usage_ack_count
        t2_done = await asyncio.wait_for(
            v2_runner.run_turn(sid, "t2-usage-e2e", "Second turn for usage monotonicity"),
            timeout=_CLAUDE_TIMEOUT_S,
        )
        assert t2_done.event_type == "turn.done"
        await lifecycle.bridge.flush()
        await asyncio.wait_for(
            _wait_for_usage_acks(usage_acks_before_t2 + 1),
            timeout=_CLAUDE_TIMEOUT_S,
        )
        usage_t2 = broker.sqlite_session_usage(sid)
        assert usage_t2.get("input_tokens", 0) >= usage_t1.get("input_tokens", 0)
        assert usage_t2.get("output_tokens", 0) >= usage_t1.get("output_tokens", 0)
        assert usage_t2.get("total_cost_usd", 0.0) >= usage_t1.get("total_cost_usd", 0.0)
        assert usage_t2.get("input_tokens", 0) > usage_t1.get("input_tokens", 0)
        assert usage_t2.get("output_tokens", 0) > usage_t1.get("output_tokens", 0)

        # 3. Cancel active turn against live Claude session -> canonical turn:<id>:cancelled.
        cancel_seen = asyncio.Event()
        cancel_release = asyncio.Event()
        fake_anthropic.set_handler(
            lambda _req: FakeAnthropicTextStep(
                text="never-completes",
                on_request_seen=cancel_seen,
                hold_before_start=cancel_release,
            )
        )
        cancel_task = asyncio.create_task(
            v2_runner.run_turn(sid, "t-cancel-e2e", "Cancel this turn")
        )
        await asyncio.wait_for(cancel_seen.wait(), timeout=_CLAUDE_TIMEOUT_S)
        await v2_runner.cancel_turn(sid, turn_id="t-cancel-e2e", reason="e2e_cancel")
        cancel_release.set()
        cancel_done = await asyncio.wait_for(cancel_task, timeout=_CLAUDE_TIMEOUT_S)
        assert cancel_done.event_type == "turn.cancelled"
        assert cancel_done.event.get("turn_edge_id") == "turn:t-cancel-e2e:cancelled"

        # 4. Fail-closed policy per phase (error and stalled past timeout).
        orig_timeout_s = lifecycle.bridge._policy_timeout_s
        orig_evaluator = lifecycle.bridge._policy_evaluator
        orig_approval_proxy = lifecycle.bridge._approval_proxy
        policy_hang_gate = asyncio.Event()
        try:
            for failure_mode in ("error", "stalled"):
                req_phases: list[str] = []
                requests_before = len(fake_anthropic.requests)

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

                fake_anthropic.set_handler(
                    lambda _req: FakeAnthropicTextStep(text="SHOULD_NEVER_BE_REACHED")
                )
                lifecycle.bridge._policy_evaluator = _fail_request
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                req_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-req-fail-{failure_mode}", "Blocked prompt"),
                    timeout=_CLAUDE_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert req_done.event_type == "turn.done"
                assert req_done.event["status"] == "failed"
                assert "PHASE_REQUEST" in req_phases
                assert len(fake_anthropic.requests) == requests_before

            for failure_mode in ("error", "stalled"):
                sentinel = cwd / f"claude-tool-call-blocked-{failure_mode}.txt"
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
                        return FakeAnthropicToolUseStep(
                            tool_use_id=f"toolu_tc_{_mode}",
                            name="Bash",
                            tool_input={"command": f"touch {_sentinel}"},
                        )
                    return FakeAnthropicTextStep(text="Tool call rejected by fail-closed policy.")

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

                fake_anthropic.set_handler(_tc_handler)
                lifecycle.bridge._policy_evaluator = _fail_tool_call
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                tc_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-tc-fail-{failure_mode}", "Run shell sentinel"),
                    timeout=_CLAUDE_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert tc_done.event_type in ("turn.done", "turn.cancelled")
                assert "PHASE_TOOL_CALL" in tc_phases
                assert not sentinel.exists()

            lifecycle.bridge._approval_proxy = _AutoAcceptApprovalProxy()
            for failure_mode in ("error", "stalled"):
                tr_phases: list[str] = []
                tr_call_idx = 0
                fake_anthropic.reset_requests()

                def _tr_handler(_req: Any, *, _mode: str = failure_mode) -> Any:
                    nonlocal tr_call_idx
                    tr_call_idx += 1
                    if tr_call_idx == 1:
                        return FakeAnthropicToolUseStep(
                            tool_use_id=f"toolu_tr_{_mode}",
                            name="Read",
                            tool_input={"file_path": str(canary_file)},
                        )
                    return FakeAnthropicTextStep(text="Canary withheld ok.")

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

                fake_anthropic.set_handler(_tr_handler)
                lifecycle.bridge._policy_evaluator = _fail_tool_result
                lifecycle.bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

                tr_done = await asyncio.wait_for(
                    v2_runner.run_turn(sid, f"t-tr-fail-{failure_mode}", "Read canary file"),
                    timeout=_CLAUDE_TIMEOUT_S,
                )
                await lifecycle.bridge.flush()
                assert tr_done.event_type == "turn.done"
                assert "PHASE_TOOL_RESULT" in tr_phases
                post_outputs = extract_tool_results(fake_anthropic.primary_requests)
                assert any(
                    (
                        "withheld" in out.lower()
                        or "policy evaluation failed" in out.lower()
                        or "PHASE_TOOL_RESULT" in out
                    )
                    for out in post_outputs
                ), f"Expected policy block output for {failure_mode}, got {post_outputs!r}"
                assert not any(_CANARY_SECRET in out for out in post_outputs)
                assert all(_CANARY_SECRET not in req.raw_body for req in fake_anthropic.requests)
        finally:
            policy_hang_gate.set()
            lifecycle.bridge._approval_proxy = orig_approval_proxy
            lifecycle.bridge._policy_evaluator = orig_evaluator
            lifecycle.bridge._policy_timeout_s = orig_timeout_s

        # 5. Detached PTY TUI attach (`claude --resume <external_session_id>` with isolated dir).
        with pytest.raises(LegacyTuiFallbackRequiredError):
            await v2_runner.open_tui_attach(sid, legacy_server_url_required=True)

        pty_handle = await v2_runner.open_tui_attach(
            sid,
            command="/bin/sh",
            args=["-c", f'echo "M4_PTY_OK:{claude_config_dir}:$1"', "--", ext_id],
            cols=80,
            rows=24,
        )
        try:
            assert pty_handle.pid > 1
        finally:
            await pty_handle.close()

        resume_pty = await v2_runner.open_tui_attach(
            sid,
            command=str(claude_bin),
            args=["--resume", ext_id],
            cols=80,
            rows=24,
        )
        try:
            assert resume_pty.pid > 1
        finally:
            await resume_pty.close()
    finally:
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

    assert _snapshot_dir_mtime(real_claude_dir) == real_claude_before
