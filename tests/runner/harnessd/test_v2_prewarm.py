"""Tests for v2 session prewarming, settings invalidation, bounds, and expiry."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from omnigent.runner.app import (
    _compose_launch_body_instructions,
    _is_daemon_unavailable_or_unsupported_harness_error,
)
from omnigent.runner.harnessd import (
    HarnessdClient,
    HarnessdError,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
    SessionLaunchConfig,
)
from omnigent.runner.harnessd.config_resolver import resolve_v2_configs_with_snapshot
from omnigent.runner.harnessd.v2_router import should_prewarm_v2_session
from omnigent.runner.session_instructions import (
    forget_session_instructions,
    remember_session_instructions,
)
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.spec.types import AgentSpec, ExecutorSpec
from tests.runner.harnessd._fake_daemon import FakeClock, FakeHarnessdServer, _RpcErrorSignal

_CAPS: tuple[str, ...] = (
    "structured-harness-v1",
    "event-ack-v2",
    "harness-v2:claude",
    "harness-v2:codex",
    "harness-v2:cursor",
    "harness-v2:agy",
)


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def _noop_poster(_sid: str, _payload: dict[str, Any]) -> None:
    return None


@pytest.mark.asyncio
async def test_prewarm_reuses_unchanged_config_and_invalidates_on_setting_change() -> None:
    server = FakeHarnessdServer(capabilities=_CAPS)
    await server.start()
    clock = FakeClock(initial=10.0)
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(
                bridge,
                clock=clock,
                sleep=clock.sleep,
                max_prewarmed_sessions=4,
                prewarm_idle_ttl_s=300.0,
            )
            try:
                base = SessionLaunchConfig(
                    session_id="sess-pw",
                    harness="cursor",
                    cwd="/work/repo",
                    model="model-a",
                    reasoning_effort="low",
                    permission_mode="default",
                )
                result = await runner.prewarm_session_config(base)
                assert result is not None
                opens = [p for m, p in server.received_calls if m == "session.open"]
                assert len(opens) == 1
                assert opens[0]["prewarm"] is True
                # Prewarm must not persist or advertise an external vendor session ID yet.
                pw_state = bridge.get_session("sess-pw")
                assert pw_state is not None
                assert pw_state.external_session_id is None

                # Unchanged settings reuse the prewarmed session without reopening.
                assert runner.needs_session_open("sess-pw", base) is False

                # Any change to model, effort, permission, or workspace invalidates prewarm.
                changed_variants = [
                    SessionLaunchConfig(
                        session_id="sess-pw",
                        harness="cursor",
                        cwd="/work/repo",
                        model="model-b",
                        reasoning_effort="low",
                        permission_mode="default",
                    ),
                    SessionLaunchConfig(
                        session_id="sess-pw",
                        harness="cursor",
                        cwd="/work/repo",
                        model="model-a",
                        reasoning_effort="high",
                        permission_mode="default",
                    ),
                    SessionLaunchConfig(
                        session_id="sess-pw",
                        harness="cursor",
                        cwd="/work/repo",
                        model="model-a",
                        reasoning_effort="low",
                        permission_mode="plan",
                    ),
                    SessionLaunchConfig(
                        session_id="sess-pw",
                        harness="cursor",
                        cwd="/work/other",
                        model="model-a",
                        reasoning_effort="low",
                        permission_mode="default",
                    ),
                ]
                for variant in changed_variants:
                    assert runner.needs_session_open("sess-pw", variant) is True

                # Real open applies the new model and promotes out of prewarmed state.
                await runner.open_session_config(changed_variants[0])
                opens = [p for m, p in server.received_calls if m == "session.open"]
                assert len(opens) == 2
                assert opens[1]["model"] == "model-b"
                assert "prewarm" not in opens[1]
                assert "external_session_id" not in opens[1]
                assert runner.needs_session_open("sess-pw", changed_variants[0]) is False
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.asyncio
async def test_prewarm_bound_and_expiry_with_injected_clock() -> None:
    server = FakeHarnessdServer(capabilities=_CAPS)
    await server.start()
    clock = FakeClock(initial=100.0)
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(
                bridge,
                clock=clock,
                sleep=clock.sleep,
                max_prewarmed_sessions=2,
                prewarm_idle_ttl_s=300.0,
            )
            try:
                cfg1 = SessionLaunchConfig(session_id="s1", harness="agy", cwd="/w")
                cfg2 = SessionLaunchConfig(session_id="s2", harness="agy", cwd="/w")
                cfg3 = SessionLaunchConfig(session_id="s3", harness="agy", cwd="/w")

                await runner.prewarm_session_config(cfg1)
                await clock.advance(10.0)
                await runner.prewarm_session_config(cfg2)
                await clock.advance(10.0)
                # Opening s3 exceeds bound (2): oldest prewarmed (s1) is closed.
                await runner.prewarm_session_config(cfg3)
                closes = [p for m, p in server.received_calls if m == "session.close"]
                assert closes == [{"session_id": "s1", "reason": "prewarm_bound_evicted"}]

                # Promote s2 via non-prewarm open so it is exempt from TTL expiry.
                await runner.open_session_config(cfg2)

                # Advance past s3's TTL; s3 expires while promoted s2 stays open.
                await clock.advance(300.0)
                assert runner.needs_session_open("s3", cfg3) is True
                assert runner.needs_session_open("s2", cfg2) is False
                expired = await runner.evict_expired_prewarmed()
                assert expired == ["s3"]
                closes = [p for m, p in server.received_calls if m == "session.close"]
                assert closes == [
                    {"session_id": "s1", "reason": "prewarm_bound_evicted"},
                    {"session_id": "s3", "reason": "prewarm_expired"},
                ]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    "code,message", [(-32603, "Prewarm skipped"), (-32602, "unknown prewarm")]
)
@pytest.mark.asyncio
async def test_prewarm_skips_cleanly_when_daemon_rejects(code: int, message: str) -> None:
    def reject_prewarm(params: dict[str, Any]) -> dict[str, Any]:
        if params.get("prewarm") is True:
            raise _RpcErrorSignal(code, message, {"code": "prewarm_skipped"})
        return {
            "session_id": params["session_id"],
            "external_session_id": f"ext-{params['session_id']}",
            "reattached": False,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
            "child_pid": 4242,
        }

    server = FakeHarnessdServer(capabilities=_CAPS)
    server.custom_handlers["session.open"] = reject_prewarm
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            try:
                cfg = SessionLaunchConfig(session_id="s-mem", harness="codex", cwd="/w")
                assert await runner.prewarm_session_config(cfg) is None
                assert runner.needs_session_open("s-mem", cfg) is True
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.asyncio
async def test_run_turn_claims_prewarmed_session_before_turn_start() -> None:
    server = FakeHarnessdServer(capabilities=_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            try:
                cfg = SessionLaunchConfig(session_id="s-claim", harness="codex", cwd="/w")
                assert await runner.prewarm_session_config(cfg) is not None
                assert runner.needs_session_open("s-claim", cfg) is False

                turn_task = asyncio.create_task(runner.run_turn("s-claim", "t1", "hi"))
                await asyncio.sleep(0.05)
                await server.emit_session_event(
                    "s-claim", 1, {"type": "turn.done", "turn_id": "t1", "status": "completed"}
                )
                await asyncio.wait_for(turn_task, timeout=2.0)

                methods = [
                    (m, p.get("prewarm"))
                    for m, p in server.received_calls
                    if m != "daemon.hello"
                ]
                assert methods == [
                    ("session.open", True),
                    ("session.open", None),
                    ("turn.start", None),
                ]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    "overrides,expected",
    [
        ({}, True),
        ({"has_history": True}, False),
        ({"status": "running"}, False),
        ({"execution_seen": True}, False),
        ({"forward_in_flight": True}, False),
        ({"recovery_turn": "history_resume"}, False),
        ({"recovery_turn": "recovery_prompt"}, False),
        ({"has_spec": False}, False),
        ({"sub_agent_name": "research"}, False),
        ({"parent_session_id": "parent-1"}, False),
        ({"execution_source": "automation"}, False),
        ({"labels": {"omnigent.scheduled_task_origin": "task-1"}}, False),
        ({"labels": {"omnigent.scheduled_task_run": "run-1"}}, False),
        ({"labels": {"omnigent.scheduled_task_initial_run": "1"}}, False),
        ({"labels": {"omnigent.scheduled_task_launch": "task-1"}}, False),
        ({"labels": {"omnigent.pending_scheduled_run.abc": "1"}}, False),
        ({"labels": {"omnigent.fork.carry_history": "1"}}, False),
        ({"labels": {"omnigent.runner.adapter": "v1"}}, False),
        ({"session_adapter_pin": "v1"}, False),
        ({"external_session_id": "ext-123"}, False),
        ({"harness_name": "cursor"}, False),
        ({"harness_name": " cursor "}, False),
        ({"harness_name": "cursor-native"}, True),
    ],
)
def test_should_prewarm_v2_session_rules(
    monkeypatch: pytest.MonkeyPatch, overrides: dict[str, Any], expected: bool
) -> None:
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex,cursor,agy")
    kwargs: dict[str, Any] = {
        "harness_name": "codex-native",
        "status": "idle",
        "has_history": False,
        "execution_seen": False,
        "forward_in_flight": False,
        "recovery_turn": "none",
        "has_spec": True,
    }
    kwargs.update(overrides)
    assert should_prewarm_v2_session(**kwargs) is expected


@pytest.mark.parametrize(
    "harness_name,canonical",
    [
        ("codex-native", "codex"),
        ("claude-native", "claude"),
        ("cursor-native", "cursor"),
        ("antigravity-native", "agy"),
    ],
)
@pytest.mark.asyncio
async def test_prewarm_instructions_match_turn1_and_invalidate_on_change(
    harness_name: str, canonical: str
) -> None:
    session_id = f"sess-instr-{canonical}"
    spec = AgentSpec(
        spec_version="1",
        name=f"test-{canonical}",
        description="test agent",
        instructions="Agent base instructions.",
        executor=ExecutorSpec(type="native", config={"harness": harness_name}),
    )
    server = FakeHarnessdServer(capabilities=_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    remember_session_instructions(session_id, "Project instructions v1.")
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            try:
                pw_instr = _compose_launch_body_instructions(harness_name, spec)
                pw_body: dict[str, Any] = {"instructions": pw_instr} if pw_instr else {}
                pw_cfg, _, _ = await resolve_v2_configs_with_snapshot(
                    session_id=session_id,
                    turn_id="prewarm",
                    harness_name=harness_name,
                    cwd="/work/repo",
                    body=pw_body,
                    spec_entry=spec,
                    spawn_env=None,
                    server_client=None,
                )
                assert await runner.prewarm_session_config(pw_cfg) is not None

                # Turn 1 with identical inputs produces zero changed keys and reuses.
                t1_instr = _compose_launch_body_instructions(harness_name, spec)
                t1_body: dict[str, Any] = {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "hi"}],
                    **({"instructions": t1_instr} if t1_instr else {}),
                }
                t1_cfg, _, _ = await resolve_v2_configs_with_snapshot(
                    session_id=session_id,
                    turn_id="turn-1",
                    harness_name=harness_name,
                    cwd="/work/repo",
                    body=t1_body,
                    spec_entry=spec,
                    spawn_env=None,
                    server_client=None,
                )
                assert runner.needs_session_open(session_id, t1_cfg) is False

                # Changed project/session instructions invalidate strictly.
                remember_session_instructions(session_id, "Project instructions v2.")
                t1_changed_cfg, _, _ = await resolve_v2_configs_with_snapshot(
                    session_id=session_id,
                    turn_id="turn-1",
                    harness_name=harness_name,
                    cwd="/work/repo",
                    body=t1_body,
                    spec_entry=spec,
                    spawn_env=None,
                    server_client=None,
                )
                assert runner.needs_session_open(session_id, t1_changed_cfg) is True
            finally:
                runner.close()
                await bridge.close()
    finally:
        forget_session_instructions(session_id)
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.asyncio
async def test_hanging_prewarm_never_blocks_turn_and_caller_cancel_propagates() -> None:
    server = FakeHarnessdServer(capabilities=_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            try:
                hang = asyncio.Event()

                async def never_finishes() -> None:
                    await hang.wait()

                pw_task = asyncio.create_task(never_finishes())
                runner.register_prewarm_task("s-hang", pw_task)
                await asyncio.sleep(0)

                # Cancelling prewarm returns immediately and cancels the task before open.
                runner.cancel_prewarm("s-hang")
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(pw_task, timeout=1.0)

                # Caller cancellation during run_turn propagates (never swallowed).
                turn_task = asyncio.create_task(runner.run_turn("s-hang", "t-cancel", "hi"))
                await asyncio.sleep(0.05)
                turn_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await turn_task
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.asyncio
async def test_prewarm_timeout_leaves_no_bridge_state_and_keeps_fallback_eligible() -> None:
    def fail_open(params: dict[str, Any]) -> dict[str, Any]:
        raise _RpcErrorSignal(-32000, "timed out")

    server = FakeHarnessdServer(capabilities=_CAPS)
    server.custom_handlers["session.open"] = fail_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            try:
                cfg = SessionLaunchConfig(session_id="s-timeout", harness="codex", cwd="/w")
                orig_open = client.session_open

                async def timeout_open(*args: Any, **kwargs: Any) -> Any:
                    if kwargs.get("prewarm"):
                        raise TimeoutError("prewarm timed out")
                    return await orig_open(*args, **kwargs)

                client.session_open = timeout_open  # type: ignore[method-assign]
                assert await runner.prewarm_session_config(cfg) is None
                # Failed prewarm must leave no bridge state, launch config, or prewarm entry.
                assert bridge.get_session("s-timeout") is None
                assert runner.needs_session_open("s-timeout", cfg) is True
                assert "s-timeout" not in runner._session_launch_configs
                assert "s-timeout" not in runner._prewarmed_sessions
                # Ordinary first message still sees fallback-eligible state when daemon is down.
                await server.stop()
                assert bridge.get_session("s-timeout") is None
                with pytest.raises((HarnessdError, TimeoutError, OSError)) as exc_info:
                    await runner.open_session_config(cfg)
                assert _is_daemon_unavailable_or_unsupported_harness_error(exc_info.value) is True
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.asyncio
async def test_prewarm_succeeded_then_daemon_stopped_matches_unprepared_fallback() -> None:
    server = FakeHarnessdServer(capabilities=_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_noop_poster,
                clock=clock,
                sleep=clock.sleep,
            )
            runner = HarnessdV2SessionRunner(
                bridge, clock=clock, sleep=clock.sleep, reconnect_wait_timeout_s=10.0
            )
            try:
                cfg = SessionLaunchConfig(session_id="s-drop", harness="codex", cwd="/w")
                assert await runner.prewarm_session_config(cfg) is not None
                assert runner.has_real_session("s-drop") is False

                await server.stop()
                await asyncio.sleep(0.05)

                # A prepared chat with no real turn behaves like no session yet.
                assert runner.has_real_session("s-drop") is False
                assert runner.needs_session_open("s-drop", cfg) is True
                with pytest.raises((HarnessdError, TimeoutError, OSError)) as exc_info:
                    await asyncio.wait_for(runner.open_session_config(cfg), timeout=2.0)
                assert _is_daemon_unavailable_or_unsupported_harness_error(exc_info.value) is True
                assert runner.has_real_session("s-drop") is False
                assert bridge.get_session("s-drop") is None
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
