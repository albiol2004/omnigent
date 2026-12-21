"""Tests for ``HarnessdSessionBridge`` (ackFloor, approvals, policy, cancel, recovery)."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from omnigent.runner.harnessd.bridge import (
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    AckFloorTracker,
    ApprovalVerdict,
    HarnessdSessionBridge,
    PolicyVerdict,
    RecoveryAdmissionResult,
)
from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.protocol import SessionEventEnvelope, UsageSnapshot
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import (
    EventAckFrame,
    EventBatchFrame,
    decode_frame,
)
from tests.runner.harnessd._fake_daemon import FakeClock, FakeHarnessdServer, yield_loop


class _RecordingApprovalProxy:
    """Injectable fake approval hook proxy for tests."""

    def __init__(
        self,
        verdict: ApprovalVerdict | None = None,
        *,
        gate: asyncio.Event | None = None,
    ) -> None:
        self.verdict = verdict or ApprovalVerdict(action="accept", content={"approved": True})
        self.gate = gate
        self.request_seen = asyncio.Event()
        self.requests: list[tuple[str, str, str, dict[str, Any]]] = []
        self.cancellations: list[tuple[str, str, str]] = []

    async def request_approval(
        self,
        session_id: str,
        elicitation_id: str,
        request_digest: str,
        params: dict[str, Any],
        *,
        turn_id: str | None = None,
    ) -> ApprovalVerdict:
        self.requests.append((session_id, elicitation_id, request_digest, dict(params)))
        self.request_seen.set()
        if self.gate is not None:
            await self.gate.wait()
        return self.verdict

    async def cancel_approval(
        self,
        session_id: str,
        elicitation_id: str,
        *,
        reason: str = "daemon_lost",
    ) -> None:
        self.cancellations.append((session_id, elicitation_id, reason))


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_stream_events_translate_and_advance_ack_floor_on_broker_applied() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_batches: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_batches.append(frame)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-1", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-1",
                    1,
                    {
                        "type": "turn.status",
                        "turn_id": "t-1",
                        "status": "running",
                        "turn_edge_id": "edge-start-1",
                    },
                )
                await server.emit_session_event(
                    "sess-1",
                    2,
                    {"type": "turn.delta", "turn_id": "t-1", "delta": "hel"},
                )
                await server.emit_session_event(
                    "sess-1",
                    3,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "source_id": "src-item-1",
                        "item": {
                            "item_type": "message",
                            "item_data": {"role": "assistant", "content": []},
                        },
                    },
                )
                await server.emit_session_event(
                    "sess-1",
                    4,
                    {
                        "type": "usage.report",
                        "usage_seq": 1,
                        "model": "fake-model",
                        "input_tokens": 120,
                        "output_tokens": 45,
                        "cache_read_tokens": 10,
                        "cache_write_tokens": 5,
                        "cost_usd": 0.02,
                        "cumulative": True,
                        "turn_edge_id": "edge-end-1",
                    },
                )
                await server.emit_session_event(
                    "sess-1",
                    5,
                    {
                        "type": "turn.done",
                        "turn_id": "t-1",
                        "status": "completed",
                        "turn_edge_id": "edge-end-1",
                    },
                )
                await client.ping()
                await bridge.flush()

                assert server.ack_floors["sess-1"] == 5
                events: list[dict[str, Any]] = [
                    dict(ev) for batch in sent_batches for ev in batch.events
                ]
                assert [ev["type"] for ev in events] == [
                    "external_session_status",
                    "external_output_text_delta",
                    "external_conversation_item",
                    "external_session_usage",
                    "external_session_status",
                ]
                assert events[0]["data"]["status"] == "running"
                assert events[0]["data"]["turn_edge_id"] == "edge-start-1"
                assert events[1]["data"]["delta"] == "hel"
                assert events[2]["data"]["source_id"] == "src-item-1"
                assert events[3]["data"]["usage_seq"] == 1
                assert events[3]["data"]["model"] == "fake-model"
                assert events[3]["data"]["input_tokens"] == 120
                assert events[3]["data"]["output_tokens"] == 45
                assert events[3]["data"]["cost_usd"] == 0.02
                assert events[3]["data"]["turn_edge_id"] == "edge-end-1"
                assert events[4]["data"]["status"] == "idle"
                assert events[4]["data"]["turn_edge_id"] == "edge-end-1"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    ("ack_kwargs", "expect_halt"),
    [
        pytest.param(
            {"applied": 0, "error": "session_moved", "status": 409, "outcome": "moved"},
            True,
            id="moved-409",
        ),
        pytest.param(
            {"applied": 0, "error": "not_found", "status": 404, "outcome": "not_found"},
            True,
            id="not-found-404",
        ),
        pytest.param(
            {"applied": 0, "error": "invalid_input", "status": 422, "outcome": "rejected"},
            False,
            id="rejected-422",
        ),
        pytest.param(
            {"applied": 1, "error": None, "status": None, "outcome": None},
            False,
            id="legacy-outcome-none",
        ),
    ],
)
async def test_ack_floor_never_advances_on_non_applied_or_legacy_acks(
    ack_kwargs: dict[str, Any],
    expect_halt: bool,
) -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_batches: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_batches.append(frame)
        dispatcher.acknowledge(EventAckFrame(id=frame.id, **ack_kwargs))

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-guard", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-guard",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "source_id": "src-1",
                        "item": {"item_type": "message"},
                    },
                )
                await client.ping()
                await bridge.flush()

                # Emit a second event to verify halted sessions stop forwarding cleanly.
                await server.emit_session_event(
                    "sess-guard",
                    2,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "source_id": "src-2",
                        "item": {"item_type": "message"},
                    },
                )
                await client.ping()
                await bridge.flush()

                ack_calls = [p for m, p in server.received_calls if m == "session.ack"]
                assert ack_calls == []
                assert server.ack_floors.get("sess-guard", 0) == 0
                state = bridge.get_session("sess-guard")
                assert state is not None
                if expect_halt:
                    assert state.halted is True
                    assert len(sent_batches) == 1
                else:
                    assert state.halted is False
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_ack_floor_holds_through_retry_ack_and_advances_only_after_applied() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(
        sleep=clock.sleep,
        clock=clock,
        rng=lambda _lo, _hi: 1.0,
    )
    attempts = 0
    first_attempt_done = asyncio.Event()

    async def send(text: str) -> None:
        nonlocal attempts
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        attempts += 1
        if attempts == 1:
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="busy",
                    retryable=True,
                    status=503,
                    outcome="retry",
                )
            )
            first_attempt_done.set()
        else:
            dispatcher.acknowledge(
                EventAckFrame(frame.id, applied=len(frame.events), status=202, outcome="applied")
            )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-retry", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-retry",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "source_id": "src-retry-1",
                        "item": {"item_type": "message"},
                    },
                )
                await first_attempt_done.wait()
                await yield_loop(3)
                assert server.ack_floors.get("sess-retry", 0) == 0

                # Advance deterministic backoff timer (1.0s) so retry fires and succeeds.
                await clock.advance(1.0)
                await bridge.flush()
                assert attempts == 2
                assert server.ack_floors.get("sess-retry", 0) == 1
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_partial_prefix_applied_ack_never_skips_uncommitted_seq() -> None:
    # Verify contiguous tracker refuses to skip an earlier uncommitted seq.
    tracker = AckFloorTracker()
    tracker.register(1)
    tracker.register(2)
    tracker.register(3)
    assert tracker.mark_committed(2) == 0
    assert tracker.mark_committed(1) == 2
    assert tracker.mark_committed(3) == 3

    # Verify end-to-end partial prefix Ack(applied=2, outcome="applied") on a 3-event batch.
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        assert len(frame.events) == 3
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=2,
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-prefix", "fake", "/tmp/work")
                envelopes = [
                    SessionEventEnvelope(
                        session_id="sess-prefix",
                        seq=idx,
                        ts_ms=1_700_000_000_000 + idx,
                        event={
                            "type": "turn.item",
                            "turn_id": "t-1",
                            "source_id": f"src-prefix-{idx}",
                            "item": {"item_type": "message"},
                        },
                    )
                    for idx in (1, 2, 3)
                ]
                ack = await bridge.forward_event_batch("sess-prefix", envelopes)
                assert ack is not None
                assert ack.applied == 2
                assert server.ack_floors.get("sess-prefix", 0) == 2
                state = bridge.get_session("sess-prefix")
                assert state is not None
                assert state.ack_tracker.floor == 2
                assert state.ack_tracker.has_uncommitted() is True
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_reattach_replays_open_approvals_and_drains_buffered_usage() -> None:
    server = FakeHarnessdServer()
    elicit_id = "elicit_fake_0123456789abcdef0123456789abcdef"
    digest = "sha256:deadbeef"

    async def handle_attach(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        # Immediately stream buffered usage.report with seq > ackFloor on reattach.
        await server.emit_session_event(
            params["session_id"],
            6,
            {
                "type": "usage.report",
                "usage_seq": 4,
                "model": "fake-model",
                "input_tokens": 500,
                "output_tokens": 200,
                "cost_usd": 0.12,
                "cumulative": True,
                "turn_edge_id": "edge-reattach-1",
                "reconciled": True,
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": 5,
            "latest_seq": 6,
            "exited": False,
            "child_start_time": 1_700_000_000,
            "open_approvals": [
                {
                    "elicitation_id": elicit_id,
                    "request_digest": digest,
                    "params": {"tool": "shell", "command": "ls"},
                    "turn_id": "t-9",
                }
            ],
            "open_policies": [],
            "reconciled_usage": {
                "model": "fake-model",
                "input_tokens": 450,
                "output_tokens": 180,
                "cost_usd": 0.10,
                "usage_seq": 3,
            },
        }

    server.custom_handlers["session.attach"] = handle_attach
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_usage: list[dict[str, Any]] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_usage.extend(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    approval_proxy = _RecordingApprovalProxy(
        verdict=ApprovalVerdict(action="accept", content={"cached": True}, verdict_seq=2)
    )
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                approval_proxy=approval_proxy,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                baseline = UsageSnapshot(
                    model="fake-model",
                    input_tokens=480,
                    output_tokens=150,
                    cost_usd=0.11,
                    usage_seq=2,
                )
                attach_res = await bridge.attach_session(
                    "sess-reattach",
                    ack_floor=5,
                    native_usage_baseline=baseline,
                )
                assert attach_res.reattached is True
                await client.ping()
                await bridge.flush()

                # Approval replayed with exact (elicitation_id, request_digest) and verdict sent.
                assert approval_proxy.requests == [
                    ("sess-reattach", elicit_id, digest, {"tool": "shell", "command": "ls"})
                ]
                verdict_calls = [p for m, p in server.received_calls if m == "approval.verdict"]
                assert verdict_calls == [
                    {
                        "session_id": "sess-reattach",
                        "elicitation_id": elicit_id,
                        "request_digest": digest,
                        "action": "accept",
                        "content": {"cached": True},
                        "verdict_seq": 2,
                    }
                ]

                # Buffered usage.report > ackFloor drained and committed -> ack_floor == 6.
                assert len(sent_usage) == 1
                assert sent_usage[0]["type"] == "external_session_usage"
                assert sent_usage[0]["data"]["usage_seq"] == 4
                assert server.ack_floors["sess-reattach"] == 6

                # Monotonic usage merged without regressing below baseline or replayed report.
                state = bridge.get_session("sess-reattach")
                assert state is not None and state.last_usage is not None
                assert state.last_usage.input_tokens == 500
                assert state.last_usage.output_tokens == 200
                assert state.last_usage.cost_usd == 0.12
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_approval_verdict_applied_suppresses_duplicate_verdict_send() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    gate = asyncio.Event()
    approval_proxy = _RecordingApprovalProxy(gate=gate)
    elicit_id = "elicit_fake_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                approval_proxy=approval_proxy,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-dup", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-dup",
                    1,
                    {
                        "type": "approval.request",
                        "elicitation_id": elicit_id,
                        "request_digest": "digest-dup",
                        "params": {"tool": "bash"},
                    },
                )
                await approval_proxy.request_seen.wait()
                assert len(approval_proxy.requests) == 1

                # Daemon reports verdict already applied before local proxy completes.
                await server.emit_session_event(
                    "sess-dup",
                    2,
                    {
                        "type": "approval.verdict_applied",
                        "elicitation_id": elicit_id,
                        "request_digest": "digest-dup",
                        "action": "accept",
                        "verdict_seq": 1,
                    },
                )
                await client.ping()
                await client.flush_events()
                gate.set()
                await bridge.flush()

                verdict_calls = [p for m, p in server.received_calls if m == "approval.verdict"]
                assert verdict_calls == []
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    ("phase", "expected_action"),
    [
        ("PHASE_TOOL_CALL", POLICY_ACTION_DENY),
        ("PHASE_REQUEST", POLICY_ACTION_DENY),
        ("PHASE_LLM_REQUEST", POLICY_ACTION_ALLOW),
        ("PHASE_LLM_RESPONSE", POLICY_ACTION_ALLOW),
        ("PHASE_TOOL_RESULT", POLICY_ACTION_ALLOW),
    ],
)
async def test_policy_proxy_failure_respects_fail_closed_and_advisory_phases(
    phase: str,
    expected_action: str,
) -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def failing_evaluator(
        _sid: str,
        _eval_id: str,
        _phase: str,
        _data: dict[str, Any],
    ) -> PolicyVerdict:
        raise RuntimeError("broker policy sidecar unreachable")

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                policy_evaluator=failing_evaluator,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-pol", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-pol",
                    1,
                    {
                        "type": "policy.evaluate",
                        "evaluation_id": f"eval-{phase}",
                        "phase": phase,
                        "data": {"tool": "bash"},
                    },
                )
                await client.ping()
                await bridge.flush()

                verdict_calls = [p for m, p in server.received_calls if m == "policy.verdict"]
                assert len(verdict_calls) == 1
                assert verdict_calls[0]["evaluation_id"] == f"eval-{phase}"
                assert verdict_calls[0]["phase"] == phase
                assert verdict_calls[0]["action"] == expected_action
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_policy_proxy_timeout_uses_injected_clock_and_fails_closed_for_tool_call() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    evaluator_started = asyncio.Event()
    never = asyncio.Event()

    async def hanging_evaluator(
        _sid: str,
        _eval_id: str,
        _phase: str,
        _data: dict[str, Any],
    ) -> PolicyVerdict:
        evaluator_started.set()
        await never.wait()
        return PolicyVerdict(action=POLICY_ACTION_ALLOW)

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                policy_evaluator=hanging_evaluator,
                clock=clock,
                sleep=clock.sleep,
                policy_timeout_s=10.0,
            )
            try:
                await bridge.open_session("sess-pol-to", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-pol-to",
                    1,
                    {
                        "type": "policy.evaluate",
                        "evaluation_id": "eval-timeout",
                        "phase": "PHASE_TOOL_CALL",
                        "data": {"tool": "write_file"},
                    },
                )
                await evaluator_started.wait()
                await yield_loop(2)
                assert [p for m, p in server.received_calls if m == "policy.verdict"] == []

                await clock.advance(10.0)
                await bridge.flush()

                verdict_calls = [p for m, p in server.received_calls if m == "policy.verdict"]
                assert len(verdict_calls) == 1
                assert verdict_calls[0]["action"] == POLICY_ACTION_DENY
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_cancel_turn_escalates_interrupt_to_hard_cancel_with_fake_clock() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_statuses: list[dict[str, Any]] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_statuses.extend(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-cancel", "fake", "/tmp/work")

                # Case 1: Daemon unwinds within 3s after turn.interrupt -> no turn.cancel sent.
                await bridge.start_turn("sess-cancel", "turn-fast", "work")
                fast_task = asyncio.create_task(
                    bridge.cancel_turn("sess-cancel", "turn-fast", reason="user")
                )
                await clock.wait_until_sleeping()
                assert [m for m, _ in server.received_calls if m == "turn.interrupt"] == [
                    "turn.interrupt"
                ]
                assert [m for m, _ in server.received_calls if m == "turn.cancel"] == []
                await clock.advance(1.5)
                await server.emit_session_event(
                    "sess-cancel",
                    1,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "turn-fast",
                        "turn_edge_id": "edge-fast-cancel",
                        "reason": "user",
                    },
                )
                await client.ping()
                await client.flush_events()
                fast_result = await fast_task
                assert fast_result.stage == "interrupted"
                assert fast_result.emitted_synthetic_status is False
                assert [m for m, _ in server.received_calls if m == "turn.cancel"] == []

                # Case 2: Interrupt times out at 3s -> hard turn.cancel -> unwinds at 4s.
                await bridge.start_turn("sess-cancel", "turn-mid", "slow")
                mid_task = asyncio.create_task(
                    bridge.cancel_turn("sess-cancel", "turn-mid", reason="user_cancel")
                )
                await clock.wait_until_sleeping()
                await clock.advance(3.0)
                await clock.wait_until_sleeping()
                assert [p for m, p in server.received_calls if m == "turn.cancel"] == [
                    {"session_id": "sess-cancel", "turn_id": "turn-mid", "reason": "user_cancel"}
                ]
                await clock.advance(1.0)
                await server.emit_session_event(
                    "sess-cancel",
                    2,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "turn-mid",
                        "turn_edge_id": "edge-mid-cancel",
                        "reason": "user_cancel",
                    },
                )
                await client.ping()
                await client.flush_events()
                mid_result = await mid_task
                assert mid_result.stage == "cancelled"
                assert mid_result.emitted_synthetic_status is False

                # Case 3: Daemon ignores interrupt + hard cancel -> 3s cancel + 5s synthetic.
                sent_statuses.clear()
                await bridge.start_turn("sess-cancel", "turn-wedged", "hang")
                wedged_task = asyncio.create_task(
                    bridge.cancel_turn("sess-cancel", "turn-wedged", reason="timeout")
                )
                await clock.wait_until_sleeping()
                await clock.advance(2.9)
                assert [p["turn_id"] for m, p in server.received_calls if m == "turn.cancel"] == [
                    "turn-mid"
                ]

                # Crossing 3.0s escalates to hard turn.cancel.
                await clock.advance(0.1)
                await clock.wait_until_sleeping()
                cancel_calls = [p for m, p in server.received_calls if m == "turn.cancel"]
                assert cancel_calls[-1] == {
                    "session_id": "sess-cancel",
                    "turn_id": "turn-wedged",
                    "reason": "timeout",
                }
                assert not wedged_task.done()

                # Crossing 5.0s hard deadline emits synthetic terminal cancel status.
                await clock.advance(2.0)
                wedged_result = await wedged_task
                assert wedged_result.stage == "deadline_exceeded"
                assert wedged_result.emitted_synthetic_status is True
                assert len(sent_statuses) == 1
                assert sent_statuses[0]["type"] == "external_session_status"
                assert sent_statuses[0]["data"]["status"] == "idle"
                assert sent_statuses[0]["data"]["cancelled"] is True
                assert sent_statuses[0]["data"]["turn_id"] == "turn-wedged"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_daemon_loss_cancels_approvals_and_stops_at_max_process_loss() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_events: list[dict[str, Any]] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_events.extend(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    approval_gate = asyncio.Event()
    approval_proxy = _RecordingApprovalProxy(gate=approval_gate)
    admission_calls: list[tuple[str, str | None, int]] = []
    cold_resumes: list[tuple[str, str | None]] = []

    async def admit_recovery(
        session_id: str,
        external_session_id: str | None,
        loss_count: int,
    ) -> RecoveryAdmissionResult:
        admission_calls.append((session_id, external_session_id, loss_count))
        return RecoveryAdmissionResult(admitted=True, recovery_id=f"rec-{loss_count}")

    async def cold_resume(session_id: str, external_session_id: str | None) -> None:
        cold_resumes.append((session_id, external_session_id))

    elicit_id = "elicit_fake_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                approval_proxy=approval_proxy,
                admit_recovery=admit_recovery,
                cold_resume_handler=cold_resume,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session(
                    "sess-loss",
                    "fake",
                    "/tmp/work",
                    external_session_id="ext-native-123",
                )

                # Loss 1: active turn + open approval -> cancels card, emits failed, resumes.
                await bridge.start_turn("sess-loss", "t-1", "step 1")
                await server.emit_session_event(
                    "sess-loss",
                    1,
                    {
                        "type": "approval.request",
                        "elicitation_id": elicit_id,
                        "request_digest": "digest-loss-1",
                        "params": {"tool": "bash"},
                    },
                )
                await approval_proxy.request_seen.wait()

                outcomes_1 = await bridge.handle_daemon_lost("daemon_sigkill_1")
                assert len(outcomes_1) == 1
                assert outcomes_1[0].cancelled_elicitation_ids == (elicit_id,)
                assert outcomes_1[0].emitted_failed_turn_id == "t-1"
                assert outcomes_1[0].process_loss_count == 1
                assert outcomes_1[0].limit_exceeded is False
                assert outcomes_1[0].recovery_admitted is True
                assert outcomes_1[0].cold_resume_external_session_id == "ext-native-123"
                assert approval_proxy.cancellations == [
                    ("sess-loss", elicit_id, "daemon_sigkill_1")
                ]

                # Loss 2: still below MAX_PROCESS_LOSS (3) -> admitted and cold-resumed.
                await bridge.start_turn("sess-loss", "t-2", "step 2")
                outcomes_2 = await bridge.handle_daemon_lost("daemon_sigkill_2")
                assert outcomes_2[0].process_loss_count == 2
                assert outcomes_2[0].limit_exceeded is False
                assert outcomes_2[0].recovery_admitted is True

                # Loss 3: hits MAX_PROCESS_LOSS = 3 -> stops auto-continuation (no admission).
                await bridge.start_turn("sess-loss", "t-3", "step 3")
                outcomes_3 = await bridge.handle_daemon_lost("daemon_sigkill_3")
                assert outcomes_3[0].process_loss_count == 3
                assert outcomes_3[0].limit_exceeded is True
                assert outcomes_3[0].recovery_admitted is False
                assert outcomes_3[0].cold_resume_external_session_id is None

                assert admission_calls == [
                    ("sess-loss", "ext-native-123", 1),
                    ("sess-loss", "ext-native-123", 2),
                ]
                assert cold_resumes == [
                    ("sess-loss", "ext-native-123"),
                    ("sess-loss", "ext-native-123"),
                ]
                failed_statuses = [
                    ev for ev in sent_events if ev["type"] == "external_session_status"
                ]
                assert [ev["data"]["status"] for ev in failed_statuses] == [
                    "failed",
                    "failed",
                    "failed",
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_startup_reconcile_settles_orphaned_sessions_and_cancels_approvals() -> None:
    server = FakeHarnessdServer()

    async def handle_reconcile(
        _method: str,
        _params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "live_sessions": ["sess-live"],
            "orphaned_sessions": [
                {
                    "session_id": "sess-orphan",
                    "reason": "child_exited_while_detached",
                    "process_loss_count": 2,
                    "cancelled_elicitation_ids": ["elicit_fake_cccccccccccccccccccccccccccccccc"],
                }
            ],
        }

    server.custom_handlers["daemon.reconcile"] = handle_reconcile
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_events: list[dict[str, Any]] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_events.extend(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    approval_proxy = _RecordingApprovalProxy()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                approval_proxy=approval_proxy,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                reconcile_res = await bridge.reconcile_on_startup(
                    known_sessions=[
                        {"session_id": "sess-live", "status": "running"},
                        {"session_id": "sess-orphan", "status": "running"},
                    ]
                )
                assert reconcile_res.live_sessions == ("sess-live",)
                assert len(reconcile_res.orphaned_sessions) == 1
                assert approval_proxy.cancellations == [
                    (
                        "sess-orphan",
                        "elicit_fake_cccccccccccccccccccccccccccccccc",
                        "child_exited_while_detached",
                    )
                ]
                assert len(sent_events) == 1
                assert sent_events[0]["type"] == "external_session_status"
                assert sent_events[0]["data"]["status"] == "failed"
                assert sent_events[0]["data"]["turn_edge_id"] == "reconcile-orphan:sess-orphan"
                state = bridge.get_session("sess-orphan")
                assert state is not None
                assert state.process_loss_count == 2
                assert state.status == "failed"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
