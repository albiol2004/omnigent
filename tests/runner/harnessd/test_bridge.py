"""Tests for ``HarnessdSessionBridge`` (ackFloor, approvals, policy, cancel, recovery)."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from omnigent.runner.harnessd.bridge import (
    HARNESSD_FAIL_CLOSED_PHASES,
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    AckFloorTracker,
    ApprovalVerdict,
    HarnessdSessionBridge,
    PolicyVerdict,
    RecoveryAdmissionResult,
    default_policy_verdict_for_phase,
    translate_session_event,
    translate_session_events,
)
from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.errors import HarnessdRpcError
from omnigent.runner.harnessd.protocol import SessionEventEnvelope, UsageSnapshot
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import (
    EventAckFrame,
    EventBatchFrame,
    decode_frame,
)
from tests.runner.harnessd._fake_daemon import (
    FakeClock,
    FakeHarnessdServer,
    _RpcErrorSignal,
    yield_loop,
)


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
                assert events[3]["data"]["turn_edge_id"] == "edge-end-1:fake-model:seq1"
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
        ("PHASE_REQUEST", POLICY_ACTION_DENY),
        ("PHASE_TOOL_CALL", POLICY_ACTION_DENY),
        ("PHASE_TOOL_RESULT", POLICY_ACTION_DENY),
        ("PHASE_UNKNOWN_FUTURE", POLICY_ACTION_DENY),
        ("PHASE_LLM_REQUEST", POLICY_ACTION_ALLOW),
        ("PHASE_LLM_RESPONSE", POLICY_ACTION_ALLOW),
    ],
)
async def test_policy_proxy_failure_respects_fail_closed_and_advisory_phases(
    phase: str,
    expected_action: str,
) -> None:
    assert (
        frozenset({"PHASE_REQUEST", "PHASE_TOOL_CALL", "PHASE_TOOL_RESULT"})
        == HARNESSD_FAIL_CLOSED_PHASES
    )
    assert default_policy_verdict_for_phase(phase).action == expected_action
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


@pytest.mark.parametrize(
    ("phase", "expected_action"),
    [
        ("PHASE_REQUEST", POLICY_ACTION_DENY),
        ("PHASE_TOOL_CALL", POLICY_ACTION_DENY),
        ("PHASE_TOOL_RESULT", POLICY_ACTION_DENY),
        ("PHASE_LLM_REQUEST", POLICY_ACTION_ALLOW),
        ("PHASE_LLM_RESPONSE", POLICY_ACTION_ALLOW),
    ],
)
async def test_policy_proxy_timeout_uses_injected_clock_and_fails_closed_for_m2_phases(
    phase: str,
    expected_action: str,
) -> None:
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
                policy_eval_timeout_s=10.0,
            )
            try:
                await bridge.open_session("sess-pol-to", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-pol-to",
                    1,
                    {
                        "type": "policy.evaluate",
                        "evaluation_id": f"eval-timeout-{phase}",
                        "phase": phase,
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
                assert verdict_calls[0]["action"] == expected_action
                assert verdict_calls[0]["phase"] == phase
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_start_turn_does_not_resurrect_turn_when_done_arrives_before_rpc_reply() -> None:
    server = FakeHarnessdServer()

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        # Emit turn.done BEFORE returning the turn.start RPC response.
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": "edge-early-done",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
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
                await bridge.open_session("sess-early-done", "fake", "/tmp/work")
                await bridge.start_turn("sess-early-done", "turn-fast", "ping")
                await client.ping()
                await bridge.flush()

                state = bridge.get_session("sess-early-done")
                assert state is not None
                assert state.active_turn_id is None
                assert state.status == "idle"
                assert state.pending_start_turn_ids == set()
                assert state.settled_before_start_turn_ids == set()
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_reopen_non_reattached_clears_stale_external_session_id() -> None:
    from omnigent.runner.harnessd.v2_router import HarnessdV2SessionRunner

    server = FakeHarnessdServer()
    open_calls = 0

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal open_calls
        open_calls += 1
        ext_id = "ext-old" if open_calls == 1 else None
        return {
            "session_id": params["session_id"],
            "external_session_id": ext_id,
            "reattached": False,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
            "child_pid": 4242 + open_calls,
        }

    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(
                    "sess-reopen-ext",
                    "opencode",
                    "/tmp/old-cwd",
                    env={"OPENCODE_DB": "/tmp/old.db"},
                    external_session_id="ext-old",
                )
                state = bridge.get_session("sess-reopen-ext")
                assert state is not None
                assert state.external_session_id == "ext-old"

                await runner.open_session(
                    "sess-reopen-ext",
                    "opencode",
                    "/tmp/new-cwd",
                    env={},
                )
                assert state.external_session_id is None
                assert state.cwd == "/tmp/new-cwd"
                with pytest.raises(ValueError, match="external_session_id"):
                    await runner.open_tui_attach("sess-reopen-ext")
            finally:
                runner.close()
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
                await client.ping()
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
                await client.ping()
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
                await client.ping()
                assert [p["turn_id"] for m, p in server.received_calls if m == "turn.cancel"] == [
                    "turn-mid"
                ]

                # Crossing 3.0s escalates to hard turn.cancel.
                await clock.advance(0.1)
                await clock.wait_until_sleeping()
                await client.ping()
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


def test_ack_floor_tracker_never_skips_missing_sequence() -> None:
    tracker = AckFloorTracker()
    assert tracker.register(1) is True
    assert tracker.register(3) is True

    # Committing seq 3 then seq 1 must stop at 1 because seq 2 is missing.
    assert tracker.mark_committed(3) == 0
    assert tracker.mark_committed(1) == 1
    assert tracker.floor == 1
    assert tracker.has_uncommitted() is True

    # Registering and committing the missing seq 2 advances contiguously to 3.
    assert tracker.register(2) is True
    assert tracker.mark_committed(2) == 3
    assert tracker.floor == 3
    assert tracker.has_uncommitted() is False


async def test_local_control_events_never_call_session_ack_until_broker_applied() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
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
                await bridge.open_session("sess-local", "fake", "/tmp/work")
                await server.emit_session_event(
                    "sess-local",
                    1,
                    {"type": "mcp.status", "servers": [{"name": "fs", "status": "ready"}]},
                )
                await client.ping()
                await bridge.flush()

                # Local-only mcp.status must NEVER call session.ack without a broker commit.
                ack_calls = [p for m, p in server.received_calls if m == "session.ack"]
                assert ack_calls == []
                assert server.ack_floors.get("sess-local", 0) == 0

                # A subsequent broker-committed event advances daemon ackFloor through seq 2.
                await server.emit_session_event(
                    "sess-local",
                    2,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "source_id": "src-after-mcp",
                        "item": {"item_type": "message"},
                    },
                )
                await client.ping()
                await bridge.flush()

                ack_calls = [p for m, p in server.received_calls if m == "session.ack"]
                assert ack_calls == [{"session_id": "sess-local", "ack_floor": 2}]
                assert server.ack_floors["sess-local"] == 2
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_reattach_replayed_approval_request_does_not_stall_ack_floor() -> None:
    server = FakeHarnessdServer()
    elicit_id = "elicit_fake_dddddddddddddddddddddddddddddddd"
    digest = "sha256:replay-approval"

    async def handle_attach(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 1,
            "exited": False,
            "child_start_time": 1_700_000_000,
            "open_approvals": [
                {
                    "elicitation_id": elicit_id,
                    "request_digest": digest,
                    "params": {"tool": "shell", "command": "pwd"},
                    "turn_id": "t-replay",
                }
            ],
            "open_policies": [],
            "reconciled_usage": None,
        }

    server.custom_handlers["session.attach"] = handle_attach
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    gate = asyncio.Event()
    approval_proxy = _RecordingApprovalProxy(
        verdict=ApprovalVerdict(action="accept", content={"ok": True}, verdict_seq=1),
        gate=gate,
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
                await bridge.attach_session("sess-app-replay", ack_floor=0)
                await approval_proxy.request_seen.wait()

                # Daemon replays approval.request at seq 1 while elicitation is already open.
                await server.emit_session_event(
                    "sess-app-replay",
                    1,
                    {
                        "type": "approval.request",
                        "elicitation_id": elicit_id,
                        "request_digest": digest,
                        "params": {"tool": "shell", "command": "pwd"},
                        "turn_id": "t-replay",
                    },
                )
                await client.ping()
                await client.flush_events()

                # Proxy delivers the verdict; daemon emits approval.verdict_applied at seq 2.
                gate.set()
                await bridge.flush()
                await server.emit_session_event(
                    "sess-app-replay",
                    2,
                    {
                        "type": "approval.verdict_applied",
                        "elicitation_id": elicit_id,
                        "request_digest": digest,
                        "action": "accept",
                        "verdict_seq": 1,
                    },
                )
                await client.ping()
                await bridge.flush()

                state = bridge.get_session("sess-app-replay")
                assert state is not None
                assert state.ack_tracker.floor == 2
                assert state.ack_tracker.has_uncommitted() is False
                # No session.ack yet until a broker-committed event arrives.
                assert [p for m, p in server.received_calls if m == "session.ack"] == []

                # Broker-committed turn.done at seq 3 advances daemon ackFloor to 3.
                await server.emit_session_event(
                    "sess-app-replay",
                    3,
                    {
                        "type": "turn.done",
                        "turn_id": "t-replay",
                        "status": "completed",
                        "turn_edge_id": "edge-replay-done",
                    },
                )
                await client.ping()
                await bridge.flush()

                verdict_calls = [p for m, p in server.received_calls if m == "approval.verdict"]
                assert len(verdict_calls) == 1
                assert len(approval_proxy.requests) == 1
                ack_calls = [p for m, p in server.received_calls if m == "session.ack"]
                assert ack_calls == [{"session_id": "sess-app-replay", "ack_floor": 3}]
                assert server.ack_floors["sess-app-replay"] == 3
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_reattach_replayed_approval_and_policy_verdict_applied_settle_pending_seqs() -> None:
    server = FakeHarnessdServer()
    elicit_id = "elicit_fake_eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
    digest = "sha256:replay-verdict-first"
    eval_id = "eval-replay-1"

    async def handle_attach(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 2,
            "exited": False,
            "child_start_time": 1_700_000_000,
            "open_approvals": [
                {
                    "elicitation_id": elicit_id,
                    "request_digest": digest,
                    "params": {"tool": "shell"},
                    "turn_id": "t-both",
                }
            ],
            "open_policies": [
                {
                    "evaluation_id": eval_id,
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "shell"},
                }
            ],
            "reconciled_usage": None,
        }

    server.custom_handlers["session.attach"] = handle_attach
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    approval_gate = asyncio.Event()
    approval_proxy = _RecordingApprovalProxy(gate=approval_gate)
    policy_started = asyncio.Event()
    policy_gate = asyncio.Event()
    policy_calls = 0

    async def gated_policy_evaluator(
        _sid: str,
        _eval_id: str,
        _phase: str,
        _data: dict[str, Any],
    ) -> PolicyVerdict:
        nonlocal policy_calls
        policy_calls += 1
        policy_started.set()
        await policy_gate.wait()
        return PolicyVerdict(action=POLICY_ACTION_ALLOW)

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                approval_proxy=approval_proxy,
                policy_evaluator=gated_policy_evaluator,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.attach_session("sess-both-replay", ack_floor=0)
                await approval_proxy.request_seen.wait()
                await policy_started.wait()

                # Replay approval.request (seq 1) and policy.evaluate (seq 2) while in-flight.
                await server.emit_session_event(
                    "sess-both-replay",
                    1,
                    {
                        "type": "approval.request",
                        "elicitation_id": elicit_id,
                        "request_digest": digest,
                        "params": {"tool": "shell"},
                        "turn_id": "t-both",
                    },
                )
                await server.emit_session_event(
                    "sess-both-replay",
                    2,
                    {
                        "type": "policy.evaluate",
                        "evaluation_id": eval_id,
                        "phase": "PHASE_TOOL_CALL",
                        "data": {"tool": "shell"},
                    },
                )
                # Daemon settles both via verdict_applied (seqs 3 & 4) before proxies finish.
                await server.emit_session_event(
                    "sess-both-replay",
                    3,
                    {
                        "type": "approval.verdict_applied",
                        "elicitation_id": elicit_id,
                        "request_digest": digest,
                        "action": "accept",
                        "verdict_seq": 1,
                    },
                )
                await server.emit_session_event(
                    "sess-both-replay",
                    4,
                    {
                        "type": "policy.verdict_applied",
                        "evaluation_id": eval_id,
                        "phase": "PHASE_TOOL_CALL",
                        "action": POLICY_ACTION_ALLOW,
                    },
                )
                # Broker-committed turn.done at seq 5 must advance ackFloor to 5.
                await server.emit_session_event(
                    "sess-both-replay",
                    5,
                    {
                        "type": "turn.done",
                        "turn_id": "t-both",
                        "status": "completed",
                        "turn_edge_id": "edge-both-done",
                    },
                )
                await client.ping()
                approval_gate.set()
                policy_gate.set()
                await bridge.flush()

                assert len(approval_proxy.requests) == 1
                assert policy_calls == 1
                assert [p for m, p in server.received_calls if m == "approval.verdict"] == []
                assert [p for m, p in server.received_calls if m == "policy.verdict"] == []
                assert server.ack_floors["sess-both-replay"] == 5
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_cancel_turn_escalates_when_turn_interrupt_rpc_hangs() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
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
            interrupt_started = asyncio.Event()
            interrupt_cancelled = asyncio.Event()
            never = asyncio.Event()

            async def hanging_turn_interrupt(
                session_id: str,
                *,
                turn_id: str | None = None,
            ) -> dict[str, Any]:
                del session_id, turn_id
                interrupt_started.set()
                try:
                    await never.wait()
                except asyncio.CancelledError:
                    interrupt_cancelled.set()
                    raise
                return {"interrupted": True}

            client.turn_interrupt = hanging_turn_interrupt  # type: ignore[method-assign]
            try:
                await bridge.open_session("sess-hang-int", "fake", "/tmp/work")
                await bridge.start_turn("sess-hang-int", "t-hang-int", "work")

                cancel_task = asyncio.create_task(
                    bridge.cancel_turn("sess-hang-int", "t-hang-int", reason="user_cancel")
                )
                await interrupt_started.wait()
                await clock.wait_until_sleeping()

                await clock.advance(2.9)
                assert not interrupt_cancelled.is_set()
                assert [m for m, _ in server.received_calls if m == "turn.cancel"] == []
                assert not cancel_task.done()

                # Crossing 3.0s cancels the hanging turn_interrupt and escalates to turn_cancel.
                await clock.advance(0.1)
                await clock.wait_until_sleeping()
                await client.ping()
                assert interrupt_cancelled.is_set()
                assert [p for m, p in server.received_calls if m == "turn.cancel"] == [
                    {
                        "session_id": "sess-hang-int",
                        "turn_id": "t-hang-int",
                        "reason": "user_cancel",
                    }
                ]

                await clock.advance(1.0)
                await server.emit_session_event(
                    "sess-hang-int",
                    1,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "t-hang-int",
                        "turn_edge_id": "edge-hang-int",
                        "reason": "user_cancel",
                    },
                )
                await client.ping()
                await client.flush_events()
                result = await cancel_task
                assert result.stage == "cancelled"
                assert result.emitted_synthetic_status is False
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_cancel_turn_emits_synthetic_status_when_both_cancel_rpcs_hang() -> None:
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
            interrupt_started = asyncio.Event()
            interrupt_cancelled = asyncio.Event()
            cancel_started = asyncio.Event()
            cancel_cancelled = asyncio.Event()
            never = asyncio.Event()

            async def hanging_turn_interrupt(
                session_id: str,
                *,
                turn_id: str | None = None,
            ) -> dict[str, Any]:
                del session_id, turn_id
                interrupt_started.set()
                try:
                    await never.wait()
                except asyncio.CancelledError:
                    interrupt_cancelled.set()
                    raise
                return {"interrupted": True}

            async def hanging_turn_cancel(
                session_id: str,
                *,
                turn_id: str | None = None,
                reason: str | None = None,
            ) -> dict[str, Any]:
                del session_id, turn_id, reason
                cancel_started.set()
                try:
                    await never.wait()
                except asyncio.CancelledError:
                    cancel_cancelled.set()
                    raise
                return {"cancelled": True}

            client.turn_interrupt = hanging_turn_interrupt  # type: ignore[method-assign]
            client.turn_cancel = hanging_turn_cancel  # type: ignore[method-assign]
            try:
                await bridge.open_session("sess-hang-both", "fake", "/tmp/work")
                await bridge.start_turn("sess-hang-both", "t-hang-both", "work")

                cancel_task = asyncio.create_task(
                    bridge.cancel_turn("sess-hang-both", "t-hang-both", reason="hard_timeout")
                )
                await interrupt_started.wait()
                await clock.wait_until_sleeping()

                # At 3.0s, hanging turn_interrupt is cancelled and turn_cancel starts.
                await clock.advance(3.0)
                await cancel_started.wait()
                await clock.wait_until_sleeping()
                assert interrupt_cancelled.is_set()
                assert not cancel_cancelled.is_set()
                assert not cancel_task.done()
                assert sent_statuses == []

                # At 5.0s, hanging turn_cancel is cancelled and synthetic cancel status is emitted.
                await clock.advance(2.0)
                result = await cancel_task
                assert cancel_cancelled.is_set()
                assert result.stage == "deadline_exceeded"
                assert result.emitted_synthetic_status is True
                assert len(sent_statuses) == 1
                assert sent_statuses[0]["type"] == "external_session_status"
                assert sent_statuses[0]["data"]["status"] == "idle"
                assert sent_statuses[0]["data"]["cancelled"] is True
                assert sent_statuses[0]["data"]["turn_id"] == "t-hang-both"

                # Single 6.0s clock jump while both RPCs hang also settles cleanly.
                sent_statuses.clear()
                interrupt_started.clear()
                interrupt_cancelled.clear()
                cancel_started.clear()
                cancel_cancelled.clear()
                await bridge.start_turn("sess-hang-both", "t-hang-jump", "work")
                jump_task = asyncio.create_task(
                    bridge.cancel_turn("sess-hang-both", "t-hang-jump", reason="jump_timeout")
                )
                await interrupt_started.wait()
                await clock.wait_until_sleeping()
                await clock.advance(6.0)
                jump_result = await jump_task
                assert interrupt_cancelled.is_set()
                assert cancel_started.is_set()
                assert cancel_cancelled.is_set()
                assert jump_result.stage == "deadline_exceeded"
                assert jump_result.emitted_synthetic_status is True
                assert len(sent_statuses) == 1
                assert sent_statuses[0]["data"]["turn_id"] == "t-hang-jump"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_failed_attach_session_does_not_corrupt_ack_floor() -> None:
    server = FakeHarnessdServer()
    server.ack_floors["s"] = 10
    attach_floors: list[int] = []

    async def handle_attach(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        requested_floor = int(params["ack_floor"])
        attach_floors.append(requested_floor)
        if requested_floor > 10:
            raise _RpcErrorSignal(-32602, "invalid ack_floor")
        return {
            "session_id": params["session_id"],
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": requested_floor,
            "latest_seq": 10,
            "exited": False,
            "child_start_time": 123456,
            "open_approvals": [],
            "open_policies": [],
            "reconciled_usage": None,
        }

    server.custom_handlers["session.attach"] = handle_attach
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("s", "fake", "/tmp/work")
                state = bridge.get_session("s")
                assert state is not None
                assert state.ack_tracker.floor == 10
                assert state.ack_tracker.acked_floor == 10

                with pytest.raises(HarnessdRpcError) as exc_info:
                    await bridge.attach_session("s", ack_floor=100)
                assert exc_info.value.code == -32602
                assert state.ack_tracker.floor == 10
                assert state.ack_tracker.acked_floor == 10

                retry_result = await bridge.attach_session("s")
                assert retry_result.ack_floor == 10
                assert state.ack_tracker.floor == 10
                assert state.ack_tracker.acked_floor == 10
                assert attach_floors == [100, 10]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_ack_floor_advances_across_internal_journal_record_seq_gap() -> None:
    """Internal daemon records (e.g. ``policy.verdict``) take a journal seq without streaming."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(
            EventAckFrame(
                id=frame.id,
                applied=len(frame.events),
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

            async def _deny(*_args: Any) -> PolicyVerdict:
                return PolicyVerdict(action=POLICY_ACTION_DENY, reason="denied")

            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                policy_evaluator=_deny,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-gap", "fake", "/tmp/work")
                # seq 1: policy.evaluate (streamed)
                await server.emit_session_event(
                    "sess-gap",
                    1,
                    {
                        "type": "policy.evaluate",
                        "evaluation_id": "eval-1",
                        "phase": "PHASE_TOOL_CALL",
                        "data": {"tool": "bash"},
                    },
                )
                # seq 2 is internal-only `policy.verdict` (never sent on UDS).
                # seq 3: policy.verdict_applied (streamed)
                await server.emit_session_event(
                    "sess-gap",
                    3,
                    {
                        "type": "policy.verdict_applied",
                        "evaluation_id": "eval-1",
                        "phase": "PHASE_TOOL_CALL",
                        "action": POLICY_ACTION_DENY,
                    },
                )
                # seq 4: turn.done (streamed and broker-committed)
                await server.emit_session_event(
                    "sess-gap",
                    4,
                    {
                        "type": "turn.done",
                        "turn_id": "t1",
                        "status": "failed",
                        "turn_edge_id": "edge-gap-1",
                    },
                )
                await client.ping()
                await bridge.flush()
                assert server.ack_floors.get("sess-gap") == 4
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


def test_ack_floor_tracker_mark_internal_gap_respects_blocked_until() -> None:
    tracker = AckFloorTracker()
    tracker.register(3)
    assert tracker.mark_committed(3) == 0
    assert tracker.is_committed(3) is True
    assert tracker.is_committed(1) is False
    assert tracker.is_committed(2) is False

    # While blocked_until=2 exceeds floor=0, gap bridging MUST refuse to skip seqs 1..2.
    assert tracker.mark_internal_gap(1, 3, blocked_until=2) == 0
    assert tracker.floor == 0

    # Once seqs 1 and 2 genuinely commit, the contiguous floor advances through 3.
    tracker.register(1)
    tracker.register(2)
    assert tracker.mark_committed(1) == 1
    assert tracker.mark_committed(2) == 3
    assert tracker.floor == 3
    assert tracker.has_uncommitted() is False


async def test_reopen_with_uncommitted_tail_triggers_attach_replay_and_blocks_live_gap_skip() -> (
    None
):
    """Reopen with reattached=True & latest_seq > ack_floor replays tail and blocks gap skips."""
    server = FakeHarnessdServer()
    attach_started = asyncio.Event()
    attach_gate = asyncio.Event()

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "external_session_id": f"ext-{params['session_id']}",
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 2,
            "process_loss_count": 0,
            "child_pid": 4242,
        }

    async def handle_attach(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        attach_started.set()
        await attach_gate.wait()
        # Replay the uncommitted tail (seqs 1, 2) plus duplicate seq 3 (as real harnessd does).
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": "src-turn1",
                "item": {"item_type": "message"},
            },
            writer=writer,
        )
        await server.emit_session_event(
            params["session_id"],
            2,
            {
                "type": "turn.done",
                "turn_id": "t-1",
                "status": "completed",
                "turn_edge_id": "edge-turn1-done",
            },
            writer=writer,
        )
        await server.emit_session_event(
            params["session_id"],
            3,
            {
                "type": "turn.item",
                "turn_id": "t-2",
                "source_id": "src-turn2",
                "item": {"item_type": "message"},
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": int(params.get("ack_floor", 0)),
            "latest_seq": 3,
            "exited": False,
            "child_start_time": 1_700_000_000,
            "open_approvals": [],
            "open_policies": [],
            "reconciled_usage": None,
        }

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["session.attach"] = handle_attach
    await server.start()

    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_events: list[dict[str, Any]] = []
    seq3_committed = asyncio.Event()

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_events.extend(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )
        if any(ev.get("data", {}).get("source_id") == "src-turn2" for ev in frame.events):
            seq3_committed.set()

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                open_task = asyncio.create_task(
                    bridge.open_session("sess-reopen", "fake", "/tmp/work")
                )
                await attach_started.wait()

                # Live seq 3 arrives BEFORE session.attach completes its replay of (1, 2).
                await server.emit_session_event(
                    "sess-reopen",
                    3,
                    {
                        "type": "turn.item",
                        "turn_id": "t-2",
                        "source_id": "src-turn2",
                        "item": {"item_type": "message"},
                    },
                )
                await seq3_committed.wait()
                await yield_loop(3)

                # Unreplayed tail barrier MUST keep ack_floor pinned at 0 (no gap-skipping!).
                state = bridge.get_session("sess-reopen")
                assert state is not None
                assert state.unreplayed_tail_until == 2
                assert state.ack_tracker.floor == 0
                assert server.ack_floors.get("sess-reopen", 0) == 0
                assert [p for m, p in server.received_calls if m == "session.ack"] == []

                # Allow session.attach replay to complete.
                attach_gate.set()
                open_res = await open_task
                await bridge.flush()

                assert open_res.reattached is True
                assert state.unreplayed_tail_until == 0
                assert server.ack_floors["sess-reopen"] == 3

                source_ids = [
                    ev["data"]["source_id"]
                    for ev in sent_events
                    if ev["type"] == "external_conversation_item"
                ]
                assert source_ids == ["src-turn2", "src-turn1"]
                assert any(
                    ev["type"] == "external_session_status"
                    and ev["data"].get("turn_edge_id") == "edge-turn1-done"
                    for ev in sent_events
                )
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_failed_open_session_preserves_buffered_live_events_without_gap_skip() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_events: list[dict[str, Any]] = []
    pending_frames: list[EventBatchFrame] = []
    seq1_forwarded = asyncio.Event()
    auto_ack = False

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_events.extend(frame.events)
        if any(ev.get("data", {}).get("source_id") == "src-fail-1" for ev in frame.events):
            seq1_forwarded.set()
        if auto_ack:
            dispatcher.acknowledge(
                EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
            )
        else:
            pending_frames.append(frame)

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            open_started = asyncio.Event()
            fail_open = asyncio.Event()

            async def failing_session_open(*_args: Any, **_kwargs: Any) -> Any:
                open_started.set()
                await fail_open.wait()
                raise RuntimeError("simulated session.open failure")

            client.session_open = failing_session_open  # type: ignore[method-assign]
            try:
                open_task = asyncio.create_task(
                    bridge.open_session("sess-fail-open", "fake", "/tmp/work")
                )
                await open_started.wait()

                await server.emit_session_event(
                    "sess-fail-open",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-fail",
                        "source_id": "src-fail-1",
                        "item": {"item_type": "message"},
                    },
                )
                await client.ping()
                await client.flush_events()

                state = bridge.get_session("sess-fail-open")
                assert state is not None
                assert state.open_in_flight == 1
                assert len(state.buffered_open_events) == 1

                fail_open.set()
                with pytest.raises(RuntimeError, match=r"simulated session\.open failure"):
                    await open_task

                assert state.open_in_flight == 0
                assert state.buffered_open_events == []
                await seq1_forwarded.wait()
                assert state.ack_tracker.floor == 0
                assert state.ack_tracker.is_committed(1) is False

                await server.emit_session_event(
                    "sess-fail-open",
                    2,
                    {
                        "type": "turn.done",
                        "turn_id": "t-fail",
                        "status": "completed",
                        "turn_edge_id": "edge-fail-done",
                    },
                )
                await client.ping()
                await client.flush_events()

                # Seq 1 must NOT be skipped as an internal gap before broker ACK.
                assert state.latest_seq == 2
                assert state.ack_tracker.floor == 0
                assert state.ack_tracker.is_committed(1) is False
                assert state.ack_tracker.is_committed(2) is False
                assert server.ack_floors.get("sess-fail-open", 0) == 0

                auto_ack = True
                for frame in pending_frames:
                    dispatcher.acknowledge(
                        EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
                    )
                pending_frames.clear()
                await bridge.flush()

                assert [ev["type"] for ev in sent_events] == [
                    "external_conversation_item",
                    "external_session_status",
                ]
                assert sent_events[0]["data"]["source_id"] == "src-fail-1"
                assert sent_events[1]["data"]["turn_edge_id"] == "edge-fail-done"
                assert state.ack_tracker.floor == 2
                assert state.ack_tracker.has_uncommitted() is False
                assert server.ack_floors["sess-fail-open"] == 2
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_cancelled_open_session_releases_in_flight_and_drains_buffered_events() -> None:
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
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            open_started = asyncio.Event()
            never = asyncio.Event()

            async def hanging_session_open(*_args: Any, **_kwargs: Any) -> Any:
                open_started.set()
                await never.wait()

            client.session_open = hanging_session_open  # type: ignore[method-assign]
            try:
                open_task = asyncio.create_task(
                    bridge.open_session("sess-cancel-open", "fake", "/tmp/work")
                )
                await open_started.wait()

                await server.emit_session_event(
                    "sess-cancel-open",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-cancel",
                        "source_id": "src-cancel-1",
                        "item": {"item_type": "message"},
                    },
                )
                await client.ping()
                await client.flush_events()

                state = bridge.get_session("sess-cancel-open")
                assert state is not None
                assert state.open_in_flight == 1
                assert len(state.buffered_open_events) == 1
                assert state.latest_seq == 0

                open_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await open_task

                assert state.open_in_flight == 0
                assert len(state.buffered_open_events) == 1

                await server.emit_session_event(
                    "sess-cancel-open",
                    2,
                    {
                        "type": "turn.done",
                        "turn_id": "t-cancel",
                        "status": "completed",
                        "turn_edge_id": "edge-cancel-done",
                    },
                )
                await client.ping()
                await bridge.flush()

                assert state.open_in_flight == 0
                assert state.latest_seq == 2
                assert state.buffered_open_events == []
                assert [ev["type"] for ev in sent_events] == [
                    "external_conversation_item",
                    "external_session_status",
                ]
                assert sent_events[0]["data"]["source_id"] == "src-cancel-1"
                assert sent_events[1]["data"]["turn_edge_id"] == "edge-cancel-done"
                assert state.ack_tracker.floor == 2
                assert server.ack_floors["sess-cancel-open"] == 2

                # Also verify flush() alone drains buffered events after cancellation.
                open_started.clear()
                open_task_flush = asyncio.create_task(
                    bridge.open_session("sess-cancel-flush", "fake", "/tmp/work")
                )
                await open_started.wait()
                await server.emit_session_event(
                    "sess-cancel-flush",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-cancel-flush",
                        "source_id": "src-cancel-flush-1",
                        "item": {"item_type": "message"},
                    },
                )
                await client.ping()
                await client.flush_events()

                flush_state = bridge.get_session("sess-cancel-flush")
                assert flush_state is not None
                assert flush_state.open_in_flight == 1
                assert len(flush_state.buffered_open_events) == 1

                open_task_flush.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await open_task_flush

                assert flush_state.open_in_flight == 0
                assert len(flush_state.buffered_open_events) == 1

                await bridge.flush()
                assert flush_state.latest_seq == 1
                assert flush_state.buffered_open_events == []
                assert flush_state.ack_tracker.floor == 1
                assert server.ack_floors["sess-cancel-flush"] == 1
                assert sent_events[-1]["data"]["source_id"] == "src-cancel-flush-1"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    "item",
    [
        pytest.param({"type": "userMessage", "phase": "started", "content": []}, id="user-empty"),
        pytest.param(
            {"type": "userMessage", "phase": "started", "content": [{"type": "text", "text": ""}]},
            id="user-blank-text",
        ),
        pytest.param({"type": "agentMessage", "phase": "started", "text": ""}, id="agent-empty"),
        pytest.param({"type": "agentMessage", "phase": "started", "text": "   "}, id="agent-ws"),
    ],
)
async def test_empty_started_codex_messages_suppressed_and_commit_local_seq(
    item: dict[str, Any],
) -> None:
    envelope = SessionEventEnvelope(
        session_id="sess-started-empty",
        seq=1,
        ts_ms=1_700_000_000_001,
        event={
            "type": "turn.item",
            "turn_id": "t-1",
            "source_id": "codex:t-1:item-1:started",
            "item": item,
        },
    )
    assert translate_session_event(envelope) is None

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
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-started-empty", "codex", "/tmp/work")
                await server.emit_session_event("sess-started-empty", 1, dict(envelope.event))
                await client.ping()
                await bridge.flush()

                assert sent_events == []
                state = bridge.get_session("sess-started-empty")
                assert state is not None
                assert state.ack_tracker.is_committed(1) is True
                assert state.ack_tracker.floor == 1
                assert server.ack_floors.get("sess-started-empty", 0) == 0

                # A following broker-applied event advances the contiguous daemon ackFloor past 1.
                await server.emit_session_event(
                    "sess-started-empty",
                    2,
                    {
                        "type": "turn.done",
                        "turn_id": "t-1",
                        "status": "completed",
                        "turn_edge_id": "edge-empty-started-done",
                    },
                )
                await client.ping()
                await bridge.flush()
                assert server.ack_floors["sess-started-empty"] == 2
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_non_empty_started_user_message_emits_with_stable_source_id() -> None:
    started_env = SessionEventEnvelope(
        session_id="sess-started-nonempty",
        seq=1,
        ts_ms=1_700_000_000_001,
        event={
            "type": "turn.item",
            "turn_id": "t-1",
            "source_id": "codex:t-1:item-hello:started",
            "item": {
                "id": "item-hello",
                "type": "userMessage",
                "phase": "started",
                "text": "hello",
            },
        },
    )
    completed_env = SessionEventEnvelope(
        session_id="sess-started-nonempty",
        seq=2,
        ts_ms=1_700_000_000_002,
        event={
            "type": "turn.item",
            "turn_id": "t-1",
            "source_id": "codex:t-1:item-hello:completed",
            "item": {
                "id": "item-hello",
                "type": "userMessage",
                "phase": "completed",
                "content": [{"type": "text", "text": "hello"}],
            },
        },
    )

    started_out = translate_session_event(started_env)
    completed_out = translate_session_event(completed_env)
    assert started_out is not None
    assert completed_out is not None
    assert started_out["type"] == "external_conversation_item"
    assert completed_out["type"] == "external_conversation_item"
    assert started_out["data"]["item_type"] == "message"
    assert started_out["data"]["item_data"] == {
        "role": "user",
        "content": [{"type": "input_text", "text": "hello"}],
    }
    assert completed_out["data"]["item_data"] == started_out["data"]["item_data"]
    assert started_out["data"]["source_id"] == "t-1:item-hello"
    assert completed_out["data"]["source_id"] == started_out["data"]["source_id"]

    # Also verify fallback when item has no id/item_id and source_id carries a :phase suffix.
    started_suffix = translate_session_event(
        SessionEventEnvelope(
            session_id="sess-started-nonempty",
            seq=3,
            ts_ms=1_700_000_000_003,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": "codex:msg-99:started",
                "item": {
                    "type": "userMessage",
                    "phase": "started",
                    "content": [{"type": "text", "text": "hello"}],
                },
            },
        )
    )
    completed_suffix = translate_session_event(
        SessionEventEnvelope(
            session_id="sess-started-nonempty",
            seq=4,
            ts_ms=1_700_000_000_004,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": "codex:msg-99:completed",
                "item": {
                    "type": "userMessage",
                    "phase": "completed",
                    "content": [{"type": "text", "text": "hello"}],
                },
            },
        )
    )
    assert started_suffix is not None and completed_suffix is not None
    assert started_suffix["data"]["source_id"] == "codex:msg-99"
    assert completed_suffix["data"]["source_id"] == "codex:msg-99"


@pytest.mark.parametrize(
    ("raw_item", "harness", "expected_item_type", "expected_item_data"),
    [
        pytest.param(
            {"kind": "assistant_message", "text": "hello from claude"},
            "claude-native",
            "message",
            {
                "role": "assistant",
                "agent": "claude",
                "content": [{"type": "output_text", "text": "hello from claude"}],
            },
            id="claude-assistant-default-agent",
        ),
        pytest.param(
            {"kind": "assistant_message", "text": "hi", "agent": "claude-custom"},
            "claude",
            "message",
            {
                "role": "assistant",
                "agent": "claude-custom",
                "content": [{"type": "output_text", "text": "hi"}],
            },
            id="claude-assistant-explicit-agent",
        ),
        pytest.param(
            {"kind": "assistant_message", "text": "hi", "model": "claude-sonnet-4"},
            "claude",
            "message",
            {
                "role": "assistant",
                "agent": "claude-sonnet-4",
                "content": [{"type": "output_text", "text": "hi"}],
            },
            id="claude-assistant-model-agent",
        ),
        pytest.param(
            {"kind": "thinking", "thinking": "weighing options"},
            "claude",
            "reasoning",
            {
                "agent": "claude",
                "summary": [],
                "content": [{"type": "reasoning_text", "text": "weighing options"}],
            },
            id="claude-thinking-kind",
        ),
        pytest.param(
            {"type": "thinking", "text": "checking edge case", "model": "claude-opus-4"},
            "claude-native",
            "reasoning",
            {
                "agent": "claude-opus-4",
                "summary": [],
                "content": [{"type": "reasoning_text", "text": "checking edge case"}],
            },
            id="claude-thinking-type",
        ),
        pytest.param(
            {"type": "tool_use", "id": "tu-1", "name": "Read", "input": {"path": "a.py"}},
            "claude",
            "function_call",
            {
                "agent": "claude",
                "name": "Read",
                "arguments": '{"path":"a.py"}',
                "call_id": "tu-1",
            },
            id="claude-tool-use",
        ),
        pytest.param(
            {"type": "tool_result", "tool_use_id": "tu-1", "content": "ok"},
            "claude",
            "function_call_output",
            {"call_id": "tu-1", "output": "ok"},
            id="claude-tool-result-type",
        ),
        pytest.param(
            {"kind": "tool_result", "tool_use_id": "tu-2", "content": "done"},
            "claude",
            "function_call_output",
            {"call_id": "tu-2", "output": "done"},
            id="claude-tool-result-kind",
        ),
    ],
)
def test_translate_claude_turn_items_preserves_source_response_and_turn_ids(
    raw_item: dict[str, Any],
    harness: str,
    expected_item_type: str,
    expected_item_data: dict[str, Any],
) -> None:
    envelope = SessionEventEnvelope(
        session_id="sess-cl-norm",
        seq=1,
        ts_ms=1_700_000_000_001,
        event={
            "type": "turn.item",
            "turn_id": "turn-cl-9",
            "source_id": "claude:turn-cl-9:item-1",
            "item": {**raw_item, "response_id": "resp-explicit-9"},
        },
    )
    out = translate_session_event(envelope, harness=harness)
    assert out is not None
    assert out["type"] == "external_conversation_item"
    data = out["data"]
    assert data["item_type"] == expected_item_type
    if expected_item_type == "native_tool":
        assert data["item_data"] == {
            "item": {**raw_item, "response_id": "resp-explicit-9"},
        }
    else:
        assert data["item_data"] == expected_item_data
    assert data["source_id"] == "claude:turn-cl-9:item-1"
    assert data["response_id"] == "resp-explicit-9"
    assert data["turn_id"] == "turn-cl-9"


@pytest.mark.parametrize("harness", ["agy", "cursor"])
async def test_bridge_normalizes_agy_and_cursor_items_with_harness_attribution(
    harness: str,
) -> None:
    msg_no_model = translate_session_event(
        SessionEventEnvelope(
            session_id=f"sess-{harness}",
            seq=1,
            ts_ms=1_700_000_000_001,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": f"{harness}:t-1:msg-1",
                "item": {"kind": "assistant_message", "text": "hello"},
            },
        ),
        harness=harness,
    )
    assert msg_no_model == {
        "type": "external_conversation_item",
        "data": {
            "item_type": "message",
            "item_data": {
                "role": "assistant",
                "agent": harness,
                "content": [{"type": "output_text", "text": "hello"}],
            },
            "response_id": "resp_t-1",
            "source_id": f"{harness}:t-1:msg-1",
            "turn_id": "t-1",
        },
    }

    msg_with_model = translate_session_event(
        SessionEventEnvelope(
            session_id=f"sess-{harness}",
            seq=2,
            ts_ms=1_700_000_000_002,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": f"{harness}:t-1:msg-2",
                "harness": harness,
                "item": {
                    "kind": "assistant_message",
                    "model": f"{harness}-pro",
                    "text": "hi",
                },
            },
        )
    )
    assert msg_with_model is not None
    assert msg_with_model["data"]["item_data"]["agent"] == f"{harness}-pro"
    assert msg_with_model["data"]["source_id"] == f"{harness}:t-1:msg-2"

    tool_out = translate_session_event(
        SessionEventEnvelope(
            session_id=f"sess-{harness}",
            seq=3,
            ts_ms=1_700_000_000_003,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": f"{harness}:t-1:tool-1",
                "item": {
                    "kind": "tool_call",
                    "name": "read_file",
                    "input": {"path": "README.md"},
                },
            },
        ),
        harness=harness,
    )
    assert tool_out is not None
    assert tool_out["data"]["item_type"] == "function_call"
    assert tool_out["data"]["item_data"]["name"] == "read_file"
    assert tool_out["data"]["item_data"]["call_id"] == f"{harness}:t-1:tool-1"
    assert tool_out["data"]["source_id"] == f"{harness}:t-1:tool-1:call"

    usage_out = translate_session_event(
        SessionEventEnvelope(
            session_id=f"sess-{harness}",
            seq=4,
            ts_ms=1_700_000_000_004,
            event={
                "type": "usage.report",
                "usage_seq": 1,
                "model": f"{harness}-pro",
                "input_tokens": 100,
                "output_tokens": 25,
                "cost_usd": 0.01,
                "cumulative": True,
            },
        ),
        harness=harness,
    )
    assert usage_out is not None
    assert usage_out["type"] == "external_session_usage"
    assert usage_out["data"]["model"] == f"{harness}-pro"

    # End-to-end via bridge so state.harness propagates automatically on live events.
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
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session(f"sess-live-{harness}", harness, "/tmp/work")
                await server.emit_session_event(
                    f"sess-live-{harness}",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-live",
                        "source_id": f"{harness}:live:1",
                        "item": {"kind": "assistant_message", "text": "live reply"},
                    },
                )
                await client.ping()
                await bridge.flush()
                assert len(sent_events) == 1
                assert sent_events[0]["data"]["item_data"]["agent"] == harness
                assert sent_events[0]["data"]["source_id"] == f"{harness}:live:1"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    "raw_status",
    [
        "session_info",
        "mode_updated",
        "in_progress",
        "plan",
        "steering",
        "retrying",
        "provider_retrying",
        "compaction_in_progress",
        "cursor_update_todos",
        "models_discovered",
    ],
)
def test_turn_status_mid_turn_informational_stays_running(raw_status: str) -> None:
    out = translate_session_event(
        SessionEventEnvelope(
            session_id="sess-status",
            seq=1,
            ts_ms=1_700_000_000_001,
            event={
                "type": "turn.status",
                "turn_id": "t1",
                "status": raw_status,
            },
        )
    )
    assert out is not None
    assert out["type"] == "external_session_status"
    assert out["data"]["status"] == "running"
    assert out["data"]["turn_outcome"] == raw_status
    assert out["data"]["turn_id"] == "t1"


@pytest.mark.parametrize("turn_id", ["unassigned", "", None])
def test_turn_status_pre_turn_informational_normalizes_idle(turn_id: str | None) -> None:
    event: dict[str, Any] = {"type": "turn.status", "status": "models_discovered"}
    if turn_id is not None:
        event["turn_id"] = turn_id
    out = translate_session_event(
        SessionEventEnvelope(
            session_id="sess-status",
            seq=1,
            ts_ms=1_700_000_000_001,
            event=event,
        )
    )
    assert out is not None
    assert out["type"] == "external_session_status"
    assert out["data"]["status"] == "idle"
    assert out["data"]["turn_outcome"] == "models_discovered"


@pytest.mark.parametrize(
    ("raw_status", "expected_status", "expect_outcome"),
    [
        ("idle", "idle", False),
        ("running", "running", False),
        ("waiting", "waiting", False),
        ("failed", "failed", False),
        ("completed", "idle", True),
        ("cancelled", "idle", True),
        ("done", "idle", True),
        ("policy_denied", "failed", True),
        ("error", "failed", True),
    ],
)
def test_turn_status_explicit_and_terminal_outcomes(
    raw_status: str,
    expected_status: str,
    expect_outcome: bool,
) -> None:
    out = translate_session_event(
        SessionEventEnvelope(
            session_id="sess-status",
            seq=1,
            ts_ms=1_700_000_000_001,
            event={"type": "turn.status", "turn_id": "t1", "status": raw_status},
        )
    )
    assert out is not None
    assert out["type"] == "external_session_status"
    assert out["data"]["status"] == expected_status
    if expect_outcome:
        assert out["data"]["turn_outcome"] == raw_status
    else:
        assert "turn_outcome" not in out["data"]


def test_failed_turn_carries_the_reason_the_broker_shows() -> None:
    out = translate_session_event(
        SessionEventEnvelope(
            session_id="sess-status",
            seq=1,
            ts_ms=1_700_000_000_001,
            event={
                "type": "turn.done",
                "turn_id": "t1",
                "status": "failed",
                "error": {"code": "authentication_required", "message": "Sign in again"},
            },
        )
    )
    assert out is not None
    assert out["data"]["status"] == "failed"
    assert out["data"]["output"] == "Sign in again"
    assert out["data"]["reauth_required"] is True


async def test_bridge_state_keeps_running_on_mid_turn_informational_status() -> None:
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
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-info", "agy", "/tmp/work")
                await server.emit_session_event(
                    "sess-info",
                    1,
                    {"type": "turn.status", "turn_id": "t1", "status": "running"},
                )
                await server.emit_session_event(
                    "sess-info",
                    2,
                    {"type": "turn.status", "turn_id": "t1", "status": "session_info"},
                )
                await server.emit_session_event(
                    "sess-info",
                    3,
                    {"type": "turn.status", "turn_id": "t1", "status": "mode_updated"},
                )
                await server.emit_session_event(
                    "sess-info",
                    4,
                    {
                        "type": "turn.status",
                        "turn_id": "unassigned",
                        "status": "models_discovered",
                    },
                )
                await client.ping()
                await bridge.flush()

                state = bridge.get_session("sess-info")
                assert state is not None
                assert state.status == "running"
                assert state.active_turn_id == "t1"
                assert [ev["data"]["status"] for ev in sent_events] == [
                    "running",
                    "running",
                    "running",
                    "idle",
                ]
                assert sent_events[1]["data"]["turn_outcome"] == "session_info"
                assert sent_events[2]["data"]["turn_outcome"] == "mode_updated"
                assert sent_events[3]["data"]["turn_outcome"] == "models_discovered"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_session_model_reported_forwards_verbatim_external_model_change() -> None:
    """Bug caught: Python bridge dropped harness model reports and never posted
    ``external_model_change`` with verbatim ``model`` and ``switched``."""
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
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-model", "claude", "/tmp/work")
                # Control ack must NOT produce external_model_change.
                await server.emit_session_event(
                    "sess-model",
                    1,
                    {"type": "session.settings_applied", "model": "requested-alias"},
                )
                await server.emit_session_event(
                    "sess-model",
                    2,
                    {
                        "type": "session.model_reported",
                        "model": "claude-opus-4-6[1m]",
                        "switched": True,
                    },
                )
                await client.ping()
                await bridge.flush()

                assert sent_events == [
                    {
                        "type": "external_model_change",
                        "data": {"model": "claude-opus-4-6[1m]", "switched": True},
                    }
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_transcript_parity_tools_deltas_fresh_replay_and_context_usage() -> None:
    """Focused regression checks for V2 transcript parity bugs 1-5."""
    # Bug 1: Codex started skipped; completed emits paired function_call + function_call_output.
    for tool_item, expected_name in (
        (
            {
                "type": "commandExecution",
                "id": "exec-1",
                "command": "/bin/bash -lc 'echo ok'",
                "cwd": "/tmp/ws",
                "aggregatedOutput": "ok\n",
                "exitCode": 0,
                "phase": "completed",
            },
            "shell",
        ),
        (
            {
                "type": "fileChange",
                "id": "fc-1",
                "changes": [{"path": "/tmp/ws/a.txt", "kind": {"type": "add"}, "diff": "+hi"}],
                "status": "completed",
                "phase": "completed",
            },
            "apply_patch",
        ),
        (
            {
                "type": "mcpToolCall",
                "id": "mcp-1",
                "server": "omnigent",
                "tool": "sys_session_get_info",
                "arguments": {},
                "result": {"content": [{"type": "text", "text": '{"title":"demo"}'}]},
                "error": None,
                "status": "completed",
                "phase": "completed",
            },
            "omnigent__sys_session_get_info",
        ),
    ):
        started_ev = SessionEventEnvelope(
            session_id="s-tx",
            seq=1,
            ts_ms=1,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": f"codex:t-1:item:{tool_item['id']}:started",
                "item": {**tool_item, "phase": "started"},
            },
        )
        assert translate_session_events(started_ev, harness="codex") == []
        done_ev = SessionEventEnvelope(
            session_id="s-tx",
            seq=2,
            ts_ms=2,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": f"codex:t-1:item:{tool_item['id']}:completed",
                "item": tool_item,
            },
        )
        out = translate_session_events(done_ev, harness="codex")
        assert [ev["data"]["item_type"] for ev in out] == [
            "function_call",
            "function_call_output",
        ]
        assert out[0]["data"]["item_data"]["name"] == expected_name
        assert out[0]["data"]["item_data"]["call_id"] == tool_item["id"]
        assert out[1]["data"]["item_data"]["call_id"] == tool_item["id"]

    # Bug 2: tool_input deltas are never forwarded as text; text deltas carry message_id.
    assert (
        translate_session_events(
            SessionEventEnvelope(
                session_id="s-tx",
                seq=3,
                ts_ms=3,
                event={
                    "type": "turn.delta",
                    "turn_id": "t-1",
                    "item_id": "toolu_1",
                    "delta": '{"command":"ls"}',
                    "channel": "tool_input",
                },
            ),
            harness="claude",
        )
        == []
    )
    text_ev = translate_session_events(
        SessionEventEnvelope(
            session_id="s-tx",
            seq=4,
            ts_ms=4,
            event={
                "type": "turn.delta",
                "turn_id": "t-1",
                "item_id": "block_0",
                "delta": "hi",
                "channel": "text",
            },
        ),
        harness="claude",
    )
    assert text_ev == [
        {
            "type": "external_output_text_delta",
            "data": {
                "delta": "hi",
                "turn_id": "t-1",
                "message_id": "block_0",
                "item_id": "block_0",
                "channel": "text",
            },
        }
    ]

    # Bug 3: Claude user text item maps to user message with input_text.
    user_out = translate_session_events(
        SessionEventEnvelope(
            session_id="s-tx",
            seq=5,
            ts_ms=5,
            event={
                "type": "turn.item",
                "turn_id": "t-1",
                "source_id": "claude:t-1:user:u1:text:0",
                "item": {"type": "text", "role": "user", "text": "hello"},
            },
        ),
        harness="claude",
    )
    assert user_out[0]["data"]["item_type"] == "message"
    assert user_out[0]["data"]["item_data"] == {
        "role": "user",
        "content": [{"type": "input_text", "text": "hello"}],
    }

    # Bug 5: distinct turn_edge_id per model + context_tokens/context_window forwarded.
    u_haiku = translate_session_events(
        SessionEventEnvelope(
            session_id="s-tx",
            seq=6,
            ts_ms=6,
            event={
                "type": "usage.report",
                "usage_seq": 1,
                "model": "claude-haiku-test",
                "input_tokens": 10,
                "output_tokens": 2,
                "cost_usd": 0.001,
                "turn_edge_id": "turn:t-1:done",
            },
        )
    )[0]
    u_opus = translate_session_events(
        SessionEventEnvelope(
            session_id="s-tx",
            seq=7,
            ts_ms=7,
            event={
                "type": "usage.report",
                "usage_seq": 1,
                "model": "claude-opus-test",
                "input_tokens": 20,
                "output_tokens": 5,
                "context_tokens": 1500,
                "context_window": 200000,
                "cost_usd": 0.05,
                "turn_edge_id": "turn:t-1:done",
            },
        )
    )[0]
    assert u_haiku["data"]["turn_edge_id"] != u_opus["data"]["turn_edge_id"]
    assert u_opus["data"]["context_tokens"] == 1500
    assert u_opus["data"]["context_window"] == 200000

    # Bug 4: fresh open with reattached=False & latest_seq > ack_floor replays
    # session.model_reported via model_report_poster without duplicates.
    server = FakeHarnessdServer()

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "external_session_id": f"ext-{params['session_id']}",
            "reattached": False,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 4,
            "process_loss_count": 0,
            "child_pid": 4242,
        }

    async def handle_attach(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        await server.emit_session_event(
            params["session_id"],
            4,
            {
                "type": "session.model_reported",
                "model": "claude-opus-test",
                "switched": True,
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 4,
            "exited": False,
            "child_start_time": 0,
            "open_approvals": [],
            "open_policies": [],
            "reconciled_usage": None,
        }

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["session.attach"] = handle_attach
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    posted_models: list[tuple[str, dict[str, Any]]] = []

    async def _post_model(sid: str, payload: dict[str, Any]) -> None:
        posted_models.append((sid, payload))

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                model_report_poster=_post_model,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-fresh-replay", "claude", "/tmp/work")
                await client.ping()
                await bridge.flush()
                assert posted_models == [
                    (
                        "sess-fresh-replay",
                        {
                            "type": "external_model_change",
                            "data": {"model": "claude-opus-test", "switched": True},
                        },
                    )
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_subagent_lifecycle_routes_child_transcript_and_status() -> None:
    """Bug caught: V2 dropped sub-agent starts, child transcripts, and end statuses."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    http_posts: list[tuple[str, dict[str, Any]]] = []
    tunnel_events: list[tuple[str, dict[str, Any]]] = []

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        http_posts.append((sid, payload))
        if payload["type"].endswith("subagent_start"):
            return {"queued": False, "child_session_id": f"child-{sid}"}
        return {"queued": False}

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        for ev in frame.events:
            tunnel_events.append((frame.session_id, ev))
        dispatcher.acknowledge(
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("parent-claude", "claude", "/tmp/work")
                await server.emit_session_event(
                    "parent-claude",
                    1,
                    {
                        "type": "subagent.started",
                        "harness": "claude",
                        "subagent_id": "agent-1",
                        "agent_type": "Explore",
                        "description": "Search repo",
                        "tool_use_id": "toolu_spawn_1",
                    },
                )
                await server.emit_session_event(
                    "parent-claude",
                    2,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "source_id": "claude:t-1:assistant:m1:text:0",
                        "subagent_id": "agent-1",
                        "item": {"type": "text", "role": "assistant", "text": "Child answer"},
                    },
                )
                await server.emit_session_event(
                    "parent-claude",
                    3,
                    {
                        "type": "subagent.status",
                        "subagent_id": "agent-1",
                        "status": "idle",
                        "idle": True,
                    },
                )
                await client.ping()
                await bridge.flush()

                assert http_posts == [
                    (
                        "parent-claude",
                        {
                            "type": "external_subagent_start",
                            "data": {
                                "subagent_id": "agent-1",
                                "agent_type": "Explore",
                                "description": "Search repo",
                                "tool_use_id": "toolu_spawn_1",
                            },
                        },
                    ),
                    (
                        "child-parent-claude",
                        {"type": "subagent.status", "data": {"idle": True}},
                    ),
                ]
                assert len(tunnel_events) == 1
                assert tunnel_events[0][0] == "child-parent-claude"
                assert tunnel_events[0][1]["type"] == "external_conversation_item"
                assert (
                    tunnel_events[0][1]["data"]["item_data"]["content"][0]["text"]
                    == "Child answer"
                )
                # Ack floor must advance through seq 3 after child event committed.
                assert bridge.get_session("parent-claude").ack_tracker.acked_floor == 3

                await bridge.open_session("parent-codex", "codex", "/tmp/work")
                await server.emit_session_event(
                    "parent-codex",
                    1,
                    {
                        "type": "subagent.started",
                        "harness": "codex",
                        "subagent_id": "thread-sub-1",
                        "parent_thread_id": "thread-parent",
                        "agent_nickname": "Scout",
                        "agent_role": "default",
                    },
                )
                await server.emit_session_event(
                    "parent-codex",
                    2,
                    {
                        "type": "subagent.status",
                        "subagent_id": "thread-sub-1",
                        "status": "running",
                    },
                )
                await client.ping()
                await bridge.flush()

                assert http_posts[-1] == (
                    "parent-codex",
                    {
                        "type": "external_codex_subagent_start",
                        "data": {
                            "thread_id": "thread-sub-1",
                            "parent_thread_id": "thread-parent",
                            "agent_nickname": "Scout",
                            "agent_role": "default",
                        },
                    },
                )
                assert tunnel_events[-1] == (
                    "child-parent-codex",
                    {"type": "external_session_status", "data": {"status": "running"}},
                )

                # Real Antigravity sub-agents were dropped: no start payload for "agy".
                await bridge.open_session("parent-agy", "agy", "/tmp/work")
                await server.emit_session_event(
                    "parent-agy",
                    1,
                    {
                        "type": "subagent.started",
                        "harness": "agy",
                        "subagent_id": "cascade-1",
                        "tool_call_id": "call-1",
                        "agent_role": "Scout",
                        "agent_type": "explorer",
                    },
                )
                await client.ping()
                await bridge.flush()
                assert http_posts[-1] == (
                    "parent-agy",
                    {
                        "type": "external_antigravity_subagent_start",
                        "data": {
                            "cascade_id": "cascade-1",
                            "tool_call_id": "call-1",
                            "role": "Scout",
                            "agent_type": "explorer",
                        },
                    },
                )
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_turn_cancelled_emits_interrupted_signal_and_marker_item() -> None:
    """Bug caught: V2 turn.cancelled never posted external_session_interrupted or a marker item."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    http_posts: list[tuple[str, dict[str, Any]]] = []
    tunnel_events: list[dict[str, Any]] = []

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        http_posts.append((sid, payload))
        return {"queued": False}

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        tunnel_events.extend(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-int", "claude", "/tmp/work")
                await bridge.start_turn("sess-int", "t-int-1", "long task")
                await server.emit_session_event(
                    "sess-int",
                    1,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "t-int-1",
                        "turn_edge_id": "turn:t-int-1:cancelled",
                        "reason": "interrupted",
                    },
                )
                await client.ping()
                await bridge.flush()

                assert http_posts == [
                    (
                        "sess-int",
                        {
                            "type": "external_session_interrupted",
                            "data": {"response_id": "resp_t-int-1"},
                        },
                    )
                ]
                assert [ev["type"] for ev in tunnel_events] == [
                    "external_conversation_item",
                    "external_session_status",
                ]
                assert (
                    tunnel_events[0]["data"]["item_data"]["content"][0]["text"]
                    == "[Request interrupted by user]"
                )
                assert tunnel_events[1]["data"]["status"] == "idle"
                assert tunnel_events[1]["data"]["cancelled"] is True
                # Session must be usable right after interrupt.
                assert bridge.get_session("sess-int").active_turn_id is None
                assert bridge.get_session("sess-int").status == "idle"
                await bridge.start_turn("sess-int", "t-int-2", "follow up")
                assert bridge.get_session("sess-int").active_turn_id == "t-int-2"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_session_todos_posts_external_session_todos_before_ack() -> None:
    """Bug caught: V2 dropped session.todos instead of posting external_session_todos."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    http_posts: list[tuple[str, dict[str, Any]]] = []
    should_fail = True

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        if should_fail:
            raise RuntimeError("transient broker error")
        http_posts.append((sid, payload))
        return {"queued": False}

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-todos", "codex", "/tmp/work")
                todos = [{"content": "Step 1", "status": "in_progress", "activeForm": "Step 1"}]
                await server.emit_session_event(
                    "sess-todos", 1, {"type": "session.todos", "todos": todos}
                )
                await client.ping()
                await bridge.flush()
                # Must NOT mark seq 1 committed while POST failed.
                assert bridge.get_session("sess-todos").ack_tracker.is_committed(1) is False

                should_fail = False
                await server.emit_session_event(
                    "sess-todos", 1, {"type": "session.todos", "todos": todos}
                )
                await client.ping()
                await bridge.flush()
                assert http_posts == [
                    ("sess-todos", {"type": "external_session_todos", "data": {"todos": todos}})
                ]
                assert bridge.get_session("sess-todos").ack_tracker.is_committed(1) is True
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_compaction_status_posts_status_and_durable_compaction_item() -> None:
    """Bug caught: V2 dropped compaction status and durable compaction items."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    http_posts: list[tuple[str, dict[str, Any]]] = []

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        http_posts.append((sid, payload))
        return {"queued": True}

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-cmp", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-cmp", 1, {"type": "compaction.status", "status": "in_progress"}
                )
                await server.emit_session_event(
                    "sess-cmp",
                    2,
                    {
                        "type": "compaction.status",
                        "status": "completed",
                        "summary": "Trimmed summary",
                        "token_count": 2048,
                        "model": "claude-opus-test",
                    },
                )
                await client.ping()
                await bridge.flush()

                assert http_posts == [
                    (
                        "sess-cmp",
                        {"type": "external_compaction_status", "data": {"status": "in_progress"}},
                    ),
                    (
                        "sess-cmp",
                        {"type": "external_compaction_status", "data": {"status": "completed"}},
                    ),
                    (
                        "sess-cmp",
                        {
                            "type": "compaction",
                            "data": {
                                "summary": "Trimmed summary",
                                "last_item_id": "compact",
                                "token_count": 2048,
                                "model": "claude-opus-test",
                            },
                        },
                    ),
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_title_settings_and_background_work_post_to_broker() -> None:
    """Bug caught: V2 dropped title, mode, effort, and background-work signals."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    http_posts: list[tuple[str, dict[str, Any]]] = []

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        http_posts.append((sid, payload))
        return {"queued": False}

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-meta", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-meta", 1, {"type": "session.title", "title": "My Session"}
                )
                await server.emit_session_event(
                    "sess-meta",
                    2,
                    {
                        "type": "session.settings_applied",
                        "permission_mode": "auto",
                        "initial_observation": True,
                        "reasoning_effort": "high",
                    },
                )
                await server.emit_session_event(
                    "sess-meta",
                    3,
                    {
                        "type": "session.background_work",
                        "running": True,
                        "background_task_count": 1,
                        "background_tasks": [{"id": "bg1", "status": "running"}],
                    },
                )
                await client.ping()
                await bridge.flush()

                assert http_posts == [
                    (
                        "sess-meta",
                        {"type": "external_session_title", "data": {"title": "My Session"}},
                    ),
                    (
                        "sess-meta",
                        {
                            "type": "external_permission_mode_change",
                            "data": {"permission_mode": "auto", "initial_observation": True},
                        },
                    ),
                    (
                        "sess-meta",
                        {
                            "type": "external_reasoning_effort_change",
                            "data": {"reasoning_effort": "high"},
                        },
                    ),
                    (
                        "sess-meta",
                        {
                            "type": "external_background_work",
                            "data": {
                                "running": True,
                                "background_task_count": 1,
                                "background_tasks": [{"id": "bg1", "status": "running"}],
                            },
                        },
                    ),
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_model_options_commands_and_slash_command_items() -> None:
    """Bug caught: V2 dropped model_options, slash command list, and slash_command items."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    tunnel_events: list[dict[str, Any]] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        tunnel_events.extend(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-cat", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-cat",
                    1,
                    {
                        "type": "session.model_options",
                        "models": [{"id": "claude-opus-test", "displayName": "Opus"}],
                    },
                )
                await server.emit_session_event(
                    "sess-cat",
                    2,
                    {
                        "type": "session.commands",
                        "commands": [{"name": "compact", "description": "Compact"}],
                    },
                )
                await server.emit_session_event(
                    "sess-cat",
                    3,
                    {
                        "type": "turn.item",
                        "turn_id": "t-s",
                        "source_id": "claude:t-s:slash_command:u1",
                        "item": {
                            "type": "slash_command",
                            "agent": "claude",
                            "kind": "command",
                            "name": "help",
                            "arguments": "topic",
                            "output": "ok",
                        },
                    },
                )
                await client.ping()
                await bridge.flush()

                state = bridge.get_session("sess-cat")
                assert state.model_options == [{"id": "claude-opus-test", "displayName": "Opus"}]
                assert state.slash_commands == [{"name": "compact", "description": "Compact"}]
                assert tunnel_events == [
                    {
                        "type": "external_conversation_item",
                        "data": {
                            "item_type": "slash_command",
                            "item_data": {
                                "agent": "claude",
                                "kind": "command",
                                "name": "help",
                                "arguments": "topic",
                                "output": "ok",
                            },
                            "source_id": "claude:t-s:slash_command:u1",
                            "response_id": "resp_t-s",
                            "turn_id": "t-s",
                        },
                    }
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_external_model_change_fallback_ordering_and_retry() -> None:
    """Bug caught: external_model_change POST failures were dropped with no retry,
    and older brokers (0.4.1) reject external_model_change on event.batch."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    posted_models: list[tuple[str, dict[str, Any]]] = []
    fail_first_post = True

    async def _post_model(sid: str, payload: dict[str, Any]) -> None:
        nonlocal fail_first_post
        if fail_first_post:
            fail_first_post = False
            raise RuntimeError("broker HTTP 503")
        posted_models.append((sid, payload))

    tunnel_calls = 0

    async def send(text: str) -> None:
        nonlocal tunnel_calls
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        tunnel_calls += 1
        for idx, ev in enumerate(frame.events):
            if ev.get("type") == "external_model_change":
                # Simulate released broker 0.4.1 rejecting on tunnel allowlist.
                dispatcher.acknowledge(
                    EventAckFrame(
                        id=frame.id,
                        applied=idx,
                        outcome="rejected",
                        status=422,
                        error="event type is not allowed on runner tunnel",
                    )
                )
                return
        dispatcher.acknowledge(
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                model_report_poster=_post_model,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-mc", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-mc",
                    1,
                    {
                        "type": "session.model_reported",
                        "model": "claude-opus-5",
                        "switched": True,
                    },
                )
                await client.ping()
                await bridge.flush()

                state = bridge.get_session("sess-mc")
                # Tunnel rejected once (falling back to HTTP), first HTTP POST failed -> retained,
                # then bridge.flush() retried it in order and committed seq 1!
                assert tunnel_calls == 1
                assert len(posted_models) == 1
                assert posted_models[0] == (
                    "sess-mc",
                    {
                        "type": "external_model_change",
                        "data": {"model": "claude-opus-5", "switched": True},
                    },
                )
                assert state.ack_tracker.is_committed(1) is True
                assert not state.pending_model_reports

                # Subsequent model report skips tunnel probe and goes directly over HTTP.
                await server.emit_session_event(
                    "sess-mc",
                    2,
                    {
                        "type": "session.model_reported",
                        "model": "claude-sonnet-5",
                        "switched": True,
                    },
                )
                await client.ping()
                await bridge.flush()
                assert tunnel_calls == 1
                assert len(posted_models) == 2
                assert posted_models[1][1]["data"]["model"] == "claude-sonnet-5"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_external_session_id_reported_once_retried_and_child_ignored() -> None:
    """Bug: V2 never reports external_session_id to the broker on open or first turn."""
    server = FakeHarnessdServer()
    open_ids: dict[str, str | None] = {
        "sess-parent": "00000000-0000-4000-8000-00000000c1a0",
        "sess-late": None,
    }

    async def _handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        return {
            "session_id": sid,
            "external_session_id": open_ids.get(sid),
            "reattached": False,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
            "child_pid": 1,
        }

    server.custom_handlers["session.open"] = _handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    calls: list[tuple[str, str]] = []
    fail_first_parent = True

    async def _post_external_id(session_id: str, external_session_id: str) -> bool:
        nonlocal fail_first_parent
        calls.append((session_id, external_session_id))
        if (
            session_id == "sess-parent"
            and external_session_id.endswith("c1a0")
            and fail_first_parent
        ):
            fail_first_parent = False
            raise RuntimeError("transient broker error")
        # Simulate broker 400 conflict rejecting overwrite of a different id.
        if session_id == "sess-parent" and external_session_id.endswith("c222"):
            return False
        return True

    async def _noop_send(text: str) -> None:
        frame = decode_frame(text)
        if isinstance(frame, EventBatchFrame):
            dispatcher.acknowledge(
                EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
            )

    dispatcher.ready(_noop_send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                external_session_id_poster=_post_external_id,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                # 1. open_session returns without waiting on transient PATCH failure,
                #    then retry persists the id once.
                await bridge.open_session("sess-parent", "claude", "/tmp/work")
                await clock.wait_until_sleeping()
                await bridge.flush()
                assert calls == [("sess-parent", "00000000-0000-4000-8000-00000000c1a0")]

                await clock.advance(1.0)
                await bridge.flush()
                assert calls == [
                    ("sess-parent", "00000000-0000-4000-8000-00000000c1a0"),
                    ("sess-parent", "00000000-0000-4000-8000-00000000c1a0"),
                ]
                parent_state = bridge.get_session("sess-parent")
                assert parent_state is not None
                assert (
                    parent_state.reported_external_session_id
                    == "00000000-0000-4000-8000-00000000c1a0"
                )

                # 2. Re-emitting the same id or reopening does not write again.
                await server.emit_session_event(
                    "sess-parent",
                    1,
                    {
                        "type": "session.external_session_id",
                        "external_session_id": "00000000-0000-4000-8000-00000000c1a0",
                    },
                )
                await bridge.open_session("sess-parent", "claude", "/tmp/work")
                await client.ping()
                await bridge.flush()
                assert len(calls) == 2

                # 3. Sub-agent events must never overwrite parent's external_session_id.
                await server.emit_session_event(
                    "sess-parent",
                    2,
                    {
                        "type": "session.external_session_id",
                        "subagent_id": "sub-1",
                        "external_session_id": "00000000-0000-4000-8000-00000000f999",
                    },
                )
                await server.emit_session_event(
                    "sess-parent",
                    3,
                    {
                        "type": "subagent.started",
                        "harness": "codex",
                        "subagent_id": "sub-1",
                        "external_session_id": "00000000-0000-4000-8000-00000000f888",
                    },
                )
                await client.ping()
                await bridge.flush()
                assert parent_state.external_session_id == "00000000-0000-4000-8000-00000000c1a0"
                assert len(calls) == 2

                # 4. A different id rejected by the broker (400 conflict -> False) is latched off.
                await server.emit_session_event(
                    "sess-parent",
                    4,
                    {
                        "type": "session.external_session_id",
                        "external_session_id": "00000000-0000-4000-8000-00000000c222",
                    },
                )
                await client.ping()
                await bridge.flush()
                await clock.advance(60.0)
                await bridge.flush()
                assert calls[-1] == ("sess-parent", "00000000-0000-4000-8000-00000000c222")
                assert len(calls) == 3
                assert (
                    parent_state.reported_external_session_id
                    == "00000000-0000-4000-8000-00000000c1a0"
                )

                # 5. Session whose id arrives on the first turn reports it when observed.
                await bridge.open_session("sess-late", "codex", "/tmp/work")
                await bridge.flush()
                assert len(calls) == 3
                await server.emit_session_event(
                    "sess-late",
                    1,
                    {
                        "type": "turn.status",
                        "turn_id": "turn-1",
                        "status": "running",
                        "external_session_id": "00000000-0000-4000-8000-00000000c0d3",
                    },
                )
                await client.ping()
                await bridge.flush()
                assert calls[-1] == ("sess-late", "00000000-0000-4000-8000-00000000c0d3")
                assert len(calls) == 4
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


class _FakeHttpError(Exception):
    def __init__(self, status_code: int) -> None:
        self.response = type("_Resp", (), {"status_code": status_code})()
        super().__init__(f"HTTP {status_code}")


async def test_finding2_concurrent_model_report_flush_sends_each_once() -> None:
    """Finding 2: concurrent model-report flushes duplicated POSTs and raised IndexError."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    posted: list[str] = []
    first_started = asyncio.Event()
    release_first = asyncio.Event()

    async def _post_model(_sid: str, payload: dict[str, Any]) -> None:
        model = str(payload["data"]["model"])
        posted.append(model)
        if model == "model-A":
            first_started.set()
            await release_first.wait()

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                model_report_poster=_post_model,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-f2", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-f2",
                    1,
                    {"type": "session.model_reported", "model": "model-A", "switched": True},
                )
                await client.ping()
                await asyncio.wait_for(first_started.wait(), timeout=5.0)
                await server.emit_session_event(
                    "sess-f2",
                    2,
                    {"type": "session.model_reported", "model": "model-B", "switched": True},
                )
                await client.ping()
                flushes = [
                    asyncio.create_task(bridge.flush()),
                    asyncio.create_task(bridge.flush()),
                ]
                release_first.set()
                await asyncio.gather(*flushes)

                state = bridge.get_session("sess-f2")
                assert state is not None
                assert posted == ["model-A", "model-B"]
                assert state.ack_tracker.is_committed(1) is True
                assert state.ack_tracker.is_committed(2) is True
                assert not state.pending_model_reports
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_finding3_http_retries_permanent_4xx_exhaustion_and_bound(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Finding 1/3: ordered HTTP queue retries transient errors forever with capped backoff,
    drops permanent 4xx immediately and other 5xx after bounded attempts, keeps replay
    idempotent, isolates sessions, and bounds bookkeeping while the broker is away."""
    import logging

    from omnigent.runner.harnessd.bridge import ChildSessionsListing

    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    attempts: dict[str, int] = {}
    delivered: list[tuple[str, str]] = []
    fail_503_remaining = 4
    fail_500_always = True
    fail_child_start_500 = True
    fail_compaction_once = True

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        nonlocal fail_compaction_once, fail_503_remaining
        kind = str(payload["type"])
        key = f"{sid}:{kind}"
        attempts[key] = attempts.get(key, 0) + 1
        if kind == "external_compaction_status" and fail_compaction_once:
            fail_compaction_once = False
            raise _FakeHttpError(503)
        if kind == "external_session_todos":
            raise _FakeHttpError(422)
        if kind == "external_session_title" and payload["data"]["title"] == "retry-503":
            if fail_503_remaining > 0:
                fail_503_remaining -= 1
                raise _FakeHttpError(503)
        if kind == "external_session_title" and payload["data"]["title"] == "always-500":
            if fail_500_always:
                raise _FakeHttpError(500)
        if kind == "external_subagent_start" and fail_child_start_500:
            raise _FakeHttpError(500)
        delivered.append(
            (sid, f"{kind}:{payload['data'].get('title', payload['data'].get('status', ''))}")
        )
        return {"queued": False}

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
                http_retry_base_s=1.0,
                http_retry_max_s=4.0,
                http_max_retries=2,
                max_pending_http_events=4,
            )
            try:
                await bridge.open_session("sess-f3", "claude", "/tmp/work")
                await bridge.open_session("sess-other", "claude", "/tmp/work")
                state = bridge.get_session("sess-f3")
                other = bridge.get_session("sess-other")
                assert state is not None
                assert other is not None
                assert not hasattr(state, "parked_http_events")

                # (a) Transient 503 retries autonomously on injected clock with no new event.
                await server.emit_session_event(
                    "sess-f3", 1, {"type": "compaction.status", "status": "in_progress"}
                )
                await client.ping()
                await clock.wait_until_sleeping()
                assert state.ack_tracker.is_committed(1) is False
                assert state.ack_tracker.floor == 0
                await clock.advance(1.0)
                await bridge.flush()
                assert state.ack_tracker.is_committed(1) is True
                assert state.ack_tracker.floor == 1

                # (b) Permanent 422 drops immediately with one warning and advances floor.
                caplog.clear()
                with caplog.at_level(logging.WARNING):
                    await server.emit_session_event(
                        "sess-f3",
                        2,
                        {
                            "type": "session.todos",
                            "todos": [{"content": "x", "status": "pending"}],
                        },
                    )
                    await client.ping()
                    await bridge.flush()
                drop_warnings = [r for r in caplog.records if "session.todos" in r.getMessage()]
                assert len(drop_warnings) == 1
                assert state.ack_tracker.is_committed(2) is True
                assert state.ack_tracker.floor == 2

                # (c) 503 stays at head past http_max_retries=2 with capped backoff (max 4s),
                # preserves order (seq 4 waits behind seq 3), replay is a no-op, and another
                # session is never delayed.
                await server.emit_session_event(
                    "sess-f3", 3, {"type": "session.title", "title": "retry-503"}
                )
                await server.emit_session_event(
                    "sess-f3", 4, {"type": "session.title", "title": "after-503"}
                )
                await client.ping()
                await clock.wait_until_sleeping()
                # Replay of queued seq 3 is a no-op and does not enqueue a duplicate.
                assert (
                    bridge._enqueue_http_event(
                        state,
                        3,
                        "session.title",
                        lambda: _post_event(
                            "sess-f3",
                            {"type": "session.title", "data": {"title": "retry-503"}},
                        ),
                    )
                    is False
                )
                assert len(state.http_queue) == 2
                # Other session delivers immediately while sess-f3 is backed off.
                await server.emit_session_event(
                    "sess-other", 1, {"type": "session.title", "title": "independent"}
                )
                await client.ping()
                await bridge._flush_http_queue(other)
                assert ("sess-other", "external_session_title:independent") in delivered
                assert state.ack_tracker.is_committed(3) is False
                assert state.ack_tracker.is_committed(4) is False

                # Advance through 4 failed attempts (backoff: 1, 2, 4, 4 -> capped at 4s).
                for expected_delay in (1.0, 2.0, 4.0, 4.0):
                    await clock.wait_until_sleeping()
                    await clock.advance(expected_delay)
                await bridge.flush()
                assert state.ack_tracker.is_committed(3) is True
                assert state.ack_tracker.is_committed(4) is True
                assert state.ack_tracker.floor == 4
                f3_titles = [
                    entry for sid, entry in delivered if sid == "sess-f3" and "title:" in entry
                ]
                assert f3_titles == [
                    "external_session_title:retry-503",
                    "external_session_title:after-503",
                ]

                # (d) Other 5xx (500) drops after bounded attempts with one warning, runs
                # on_permanent_drop, drops waiting child output, and advances ack floor.
                caplog.clear()
                with caplog.at_level(logging.WARNING):
                    await server.emit_session_event(
                        "sess-f3",
                        5,
                        {
                            "type": "subagent.started",
                            "harness": "claude",
                            "subagent_id": "sub-drop-500",
                            "agent_type": "Explore",
                            "description": "fail 500",
                        },
                    )
                    await server.emit_session_event(
                        "sess-f3",
                        6,
                        {
                            "type": "turn.item",
                            "turn_id": "t-1",
                            "subagent_id": "sub-drop-500",
                            "source_id": "claude:sub-drop-500:1",
                            "item": {"type": "text", "role": "assistant", "text": "waiting"},
                        },
                    )
                    await client.ping()
                    await clock.wait_until_sleeping()
                    await clock.advance(1.0)
                    await bridge.flush()
                exhaust_warnings = [
                    r
                    for r in caplog.records
                    if "Exhausted 2 retries" in r.getMessage()
                    and "subagent.started" in r.getMessage()
                ]
                assert len(exhaust_warnings) == 1
                assert state.ack_tracker.is_committed(5) is True
                assert state.ack_tracker.is_committed(6) is True
                assert "sub-drop-500" not in state.pending_child_events
                assert state.ack_tracker.floor == 6

                # (e) Bookkeeping stays bounded while broker is away (both queue overflow and
                # 1000 out-of-order commits behind a blocked head).
                for seq in range(7, 20):
                    state.ack_tracker.register(seq)
                    bridge._enqueue_http_event(
                        state,
                        seq,
                        "session.title",
                        lambda: _post_event(
                            "sess-f3",
                            {"type": "session.title", "data": {"title": "always-500"}},
                        ),
                    )
                assert len(state.http_queue) <= 4
                assert len(state.http_queued_seqs) <= 4
                assert state.http_queue_overflowed is True
                assert state.ack_tracker.is_committed(19) is False
                # Out-of-order commits past seq 7 coalesce into O(1) range storage.
                for committed_seq in range(20, 1020):
                    state.ack_tracker.register(committed_seq)
                    state.ack_tracker.mark_committed(committed_seq)
                assert len(state.ack_tracker._committed_ranges) == 1
                # Many gaps at once: no delivered event may be forgotten.
                gappy = AckFloorTracker()
                for committed_seq in (*range(2, 6001, 2), *range(1, 6001, 2)):
                    gappy.register(committed_seq)
                    gappy.mark_committed(committed_seq)
                assert gappy.floor == 6000
                # A reopen closes journal gaps; events refused by the full queue are not gaps.
                state.ack_tracker.mark_internal_gap(7, 1020)
                assert state.ack_tracker.floor == 6
                assert state.ack_tracker.is_committed(19) is False
                # Sanity check default retry cap is 30s and error classification matrix.
                import httpx

                from omnigent.runner.harnessd.bridge import (
                    _HTTP_RETRY_MAX_S,
                    _is_indefinite_retry_http_error,
                    _is_permanent_http_error,
                )

                assert _HTTP_RETRY_MAX_S == 30.0
                for status in (408, 429, 502, 503, 504):
                    assert _is_indefinite_retry_http_error(_FakeHttpError(status)) is True
                    assert _is_permanent_http_error(_FakeHttpError(status)) is False
                for exc in (
                    ConnectionError("reset"),
                    TimeoutError("timed out"),
                    httpx.ConnectTimeout("connect timeout"),
                    httpx.ConnectError("connect error"),
                ):
                    assert _is_indefinite_retry_http_error(exc) is True
                assert _is_indefinite_retry_http_error(_FakeHttpError(500)) is False
                assert _is_permanent_http_error(_FakeHttpError(500)) is False
                assert _is_permanent_http_error(_FakeHttpError(422)) is True
                assert ChildSessionsListing([], complete=True).complete is True
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_finding2_incomplete_child_listing_retries_without_discarding() -> None:
    """Finding 2: incomplete child listing must never discard pending child output."""
    from omnigent.runner.harnessd.bridge import ChildSessionsListing

    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    forwarded: list[tuple[str, dict[str, Any]]] = []
    list_calls = 0

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        for ev in frame.events:
            forwarded.append((frame.session_id, ev))
        dispatcher.acknowledge(
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    async def _list_children(_sid: str) -> ChildSessionsListing:
        nonlocal list_calls
        list_calls += 1
        if list_calls == 1:
            # Cut short / hit safety cap without oldest child present.
            return ChildSessionsListing(
                children=[
                    {
                        "id": "child-newer",
                        "labels": {"omnigent.claude_native.subagent_id": "sub-newer"},
                    }
                ],
                complete=False,
            )
        return ChildSessionsListing(
            children=[
                {
                    "id": "child-oldest",
                    "labels": {"omnigent.claude_native.subagent_id": "sub-oldest"},
                }
            ],
            complete=True,
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                child_sessions_lister=_list_children,
                clock=clock,
                sleep=clock.sleep,
                http_retry_base_s=1.0,
                http_retry_max_s=4.0,
                http_max_retries=1,
            )
            try:
                await bridge.open_session("sess-f2-child", "claude", "/tmp/work")
                state = bridge.get_session("sess-f2-child")
                assert state is not None
                await server.emit_session_event(
                    "sess-f2-child",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "subagent_id": "sub-oldest",
                        "source_id": "claude:oldest:1",
                        "item": {"type": "text", "role": "assistant", "text": "oldest output"},
                    },
                )
                await client.ping()
                await clock.wait_until_sleeping()
                # First listing was incomplete: output MUST stay held, uncommitted, and single
                # resolve remains inflight even if another child event arrives.
                assert list_calls == 1
                assert state.ack_tracker.is_committed(1) is False
                assert "sub-oldest" in state.pending_child_events
                assert state.http_resolve_inflight is True
                await server.emit_session_event(
                    "sess-f2-child",
                    2,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "subagent_id": "sub-oldest",
                        "source_id": "claude:oldest:2",
                        "item": {"type": "text", "role": "assistant", "text": "second output"},
                    },
                )
                await client.ping()
                assert len(state.http_queue) == 1

                await clock.advance(1.0)
                await bridge.flush()
                await bridge.flush()
                assert list_calls == 2
                assert state.ack_tracker.is_committed(1) is True
                assert state.ack_tracker.is_committed(2) is True
                assert state.http_resolve_inflight is False
                child_texts = [
                    ev["data"]["item_data"]["content"][0]["text"]
                    for sid, ev in forwarded
                    if sid == "child-oldest"
                ]
                assert child_texts == ["oldest output", "second output"]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_finding3_agy_child_turn_status_ignored_on_parent() -> None:
    """Finding 3: child turn.status must not flip parent running or overwrite turn_id."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    sent_events: list[tuple[str, dict[str, Any]]] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        for ev in frame.events:
            sent_events.append((frame.session_id, ev))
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
                await bridge.open_session("parent-agy", "agy", "/tmp/work")
                state = bridge.get_session("parent-agy")
                assert state is not None
                child_uuid = "11111111-2222-3333-4444-555555555555"

                # (a) Direct translation ignores legacy untagged child turn.status.
                legacy_child_done = SessionEventEnvelope(
                    session_id="parent-agy",
                    seq=1,
                    ts_ms=1_700_000_000_000,
                    event={
                        "type": "turn.status",
                        "turn_id": child_uuid,
                        "status": "child_completed",
                        "detail": {
                            "child_session_id": child_uuid,
                            "root_session_id": "parent-agy",
                        },
                    },
                )
                assert translate_session_events(legacy_child_done) == []

                # (b) Late child completion after parent finished leaves parent idle.
                await server.emit_session_event("parent-agy", 1, legacy_child_done.event)
                await client.ping()
                await bridge.flush()
                assert state.status == "idle"
                assert state.active_turn_id is None
                assert state.ack_tracker.is_committed(1) is True
                assert sent_events == []

                # (c) While parent turn is active, child turn.status cannot hijack turn_id.
                await server.emit_session_event(
                    "parent-agy",
                    2,
                    {"type": "turn.status", "turn_id": "t-parent", "status": "running"},
                )
                await server.emit_session_event(
                    "parent-agy",
                    3,
                    {
                        "type": "turn.status",
                        "turn_id": child_uuid,
                        "status": "child_working",
                    },
                )
                await server.emit_session_event(
                    "parent-agy",
                    4,
                    {
                        "type": "turn.status",
                        "turn_id": "t-parent",
                        "subagent_id": child_uuid,
                        "status": "idle",
                    },
                )
                await client.ping()
                await bridge.flush()
                assert state.status == "running"
                assert state.active_turn_id == "t-parent"
                assert state.ack_tracker.is_committed(2) is True
                assert state.ack_tracker.is_committed(3) is True
                assert len(sent_events) == 1
                assert sent_events[0][1]["data"]["turn_id"] == "t-parent"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_finding4_subagent_events_held_and_rebuilt_after_restart() -> None:
    """Finding 4: child events after restart or failed subagent.started were dropped."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    forwarded: list[tuple[str, dict[str, Any]]] = []
    list_calls = 0
    fail_start_once = True

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        for ev in frame.events:
            forwarded.append((frame.session_id, ev))
        dispatcher.acknowledge(
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        nonlocal fail_start_once
        if payload["type"] == "external_subagent_start" and fail_start_once:
            fail_start_once = False
            raise _FakeHttpError(503)
        if payload["type"] == "external_subagent_start":
            return {"queued": False, "child_session_id": "child-retry-1"}
        return {"queued": False}

    async def _list_children(_sid: str) -> list[dict[str, Any]]:
        nonlocal list_calls
        list_calls += 1
        return [
            {
                "id": "child-restarted-claude",
                "labels": {"omnigent.claude_native.subagent_id": "sub-after-restart"},
            }
        ]

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                child_sessions_lister=_list_children,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-f4", "claude", "/tmp/work")
                state = bridge.get_session("sess-f4")
                assert state is not None

                # (a) Restarted runner sees child event without in-memory mapping.
                await server.emit_session_event(
                    "sess-f4",
                    1,
                    {
                        "type": "turn.item",
                        "turn_id": "t-1",
                        "subagent_id": "sub-after-restart",
                        "source_id": "claude:sub:1",
                        "item": {"type": "text", "role": "assistant", "text": "hello child"},
                    },
                )
                await client.ping()
                await bridge.flush()
                assert list_calls == 1
                assert ("child-restarted-claude", forwarded[0][1]) in forwarded
                assert state.subagent_child_ids["sub-after-restart"] == "child-restarted-claude"

                # (b) Failing subagent.started holds subsequent child event until retry succeeds.
                await server.emit_session_event(
                    "sess-f4",
                    2,
                    {
                        "type": "subagent.started",
                        "harness": "claude",
                        "subagent_id": "sub-retry",
                        "agent_type": "Explore",
                        "description": "delayed",
                    },
                )
                await server.emit_session_event(
                    "sess-f4",
                    3,
                    {
                        "type": "turn.item",
                        "turn_id": "t-2",
                        "subagent_id": "sub-retry",
                        "source_id": "claude:sub:2",
                        "item": {"type": "text", "role": "assistant", "text": "delayed child"},
                    },
                )
                await client.ping()
                await clock.wait_until_sleeping()
                assert state.ack_tracker.is_committed(2) is False
                assert state.ack_tracker.is_committed(3) is False
                await clock.advance(1.0)
                await bridge.flush()
                assert state.ack_tracker.is_committed(2) is True
                assert state.subagent_child_ids["sub-retry"] == "child-retry-1"
                assert any(sid == "child-retry-1" for sid, _ in forwarded)

                # (c) A status for an agent the broker never heard of must not hold up the
                # session: real Claude compaction ended a helper agent and delayed the rest.
                await server.emit_session_event(
                    "sess-f4",
                    4,
                    {"type": "subagent.status", "subagent_id": "sub-unknown", "status": "idle"},
                )
                await client.ping()
                await bridge.flush()
                assert state.ack_tracker.is_committed(4) is True
                assert not state.http_queue
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_finding5_legacy_broker_suppresses_switched_false_model_reports() -> None:
    """Finding 5: legacy 0.4.1 broker must only receive switched=True HTTP model reports."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    posted_models: list[dict[str, Any]] = []

    async def _post_model(_sid: str, payload: dict[str, Any]) -> None:
        posted_models.append(payload)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        for idx, ev in enumerate(frame.events):
            if ev.get("type") == "external_model_change":
                dispatcher.acknowledge(
                    EventAckFrame(
                        id=frame.id,
                        applied=idx,
                        outcome="rejected",
                        status=422,
                        error="event type is not allowed on runner tunnel",
                    )
                )
                return
        dispatcher.acknowledge(
            EventAckFrame(id=frame.id, applied=len(frame.events), outcome="applied")
        )

    dispatcher.ready(send)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                model_report_poster=_post_model,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-f5", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-f5",
                    1,
                    {
                        "type": "session.model_reported",
                        "model": "claude-opus-alias",
                        "switched": False,
                    },
                )
                await server.emit_session_event(
                    "sess-f5",
                    2,
                    {
                        "type": "session.model_reported",
                        "model": "claude-sonnet-5",
                        "switched": True,
                    },
                )
                await client.ping()
                await bridge.flush()
                state = bridge.get_session("sess-f5")
                assert state is not None
                assert posted_models == [
                    {
                        "type": "external_model_change",
                        "data": {"model": "claude-sonnet-5", "switched": True},
                    }
                ]
                assert state.ack_tracker.is_committed(1) is True
                assert state.ack_tracker.is_committed(2) is True
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_finding6_rejected_external_session_id_not_used_for_resume() -> None:
    """Finding 6: permanently rejected external_session_id must never be selected for resume."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def _patch_ext_id(_sid: str, ext_id: str) -> bool:
        return ext_id != "bad-ext-id"

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                external_session_id_poster=_patch_ext_id,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session(
                    "sess-f6",
                    "claude",
                    "/tmp/work",
                    external_session_id="orig-ext-id",
                )
                await bridge.flush()
                await server.emit_session_event(
                    "sess-f6",
                    1,
                    {"type": "session.external_session_id", "external_session_id": "bad-ext-id"},
                )
                await client.ping()
                await bridge.flush()

                state = bridge.get_session("sess-f6")
                assert state is not None
                assert "bad-ext-id" in state.rejected_external_session_ids
                assert state.observed_external_session_id == "bad-ext-id"
                assert state.external_session_id == "orig-ext-id"
                assert state.resume_external_session_id("orig-ext-id") == "orig-ext-id"
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_turn_done_and_cancelled_cancel_matching_open_policies() -> None:
    """Turn-scoped turn.done / turn.cancelled cancel matching _open_policies only."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    started: dict[str, asyncio.Event] = {
        "eval_t1": asyncio.Event(),
        "eval_t2": asyncio.Event(),
    }
    cancelled_events: dict[str, asyncio.Event] = {
        "eval_t1": asyncio.Event(),
        "eval_t2": asyncio.Event(),
    }
    cancelled: list[str] = []

    async def _policy_eval(
        _sid: str,
        eval_id: str,
        _phase: str,
        _data: dict[str, Any],
    ) -> dict[str, Any]:
        started[eval_id].set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(eval_id)
            cancelled_events[eval_id].set()
            raise
        return {"action": "POLICY_ACTION_DENY"}

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                policy_evaluator=_policy_eval,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-op", "agy", "/tmp/work")
                await bridge.flush()
                await server.emit_session_event(
                    "sess-op",
                    1,
                    {
                        "type": "policy.evaluate",
                        "turn_id": "t1",
                        "evaluation_id": "eval_t1",
                        "phase": "PHASE_TOOL_CALL",
                        "data": {"tool_name": "execute"},
                    },
                )
                await server.emit_session_event(
                    "sess-op",
                    2,
                    {
                        "type": "policy.evaluate",
                        "turn_id": "t2",
                        "evaluation_id": "eval_t2",
                        "phase": "PHASE_TOOL_CALL",
                        "data": {"tool_name": "execute"},
                    },
                )
                await asyncio.wait_for(started["eval_t1"].wait(), timeout=2.0)
                await asyncio.wait_for(started["eval_t2"].wait(), timeout=2.0)

                await server.emit_session_event(
                    "sess-op",
                    3,
                    {
                        "type": "turn.done",
                        "turn_id": "t1",
                        "status": "completed",
                        "turn_edge_id": "turn:t1:done",
                    },
                )
                await asyncio.wait_for(cancelled_events["eval_t1"].wait(), timeout=2.0)
                await client.ping()

                assert cancelled == ["eval_t1"]
                assert ("sess-op", "eval_t1") not in bridge._open_policies
                assert ("sess-op", "eval_t2") in bridge._open_policies

                await server.emit_session_event(
                    "sess-op",
                    4,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "t2",
                        "turn_edge_id": "turn:t2:cancelled",
                    },
                )
                await asyncio.wait_for(cancelled_events["eval_t2"].wait(), timeout=2.0)
                await client.ping()

                assert cancelled == ["eval_t1", "eval_t2"]
                assert ("sess-op", "eval_t2") not in bridge._open_policies
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_subagent_event_http_501_is_retried() -> None:
    """A 501 on a sub-agent event must be retried instead of permanently dropped."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    attempts = 0
    delivered: list[dict[str, Any]] = []

    async def _post_event(_sid: str, payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal attempts
        if payload["type"] == "external_subagent_start":
            attempts += 1
            if attempts == 1:
                raise _FakeHttpError(501)
            delivered.append(payload)
            return {"child_session_id": "child-501"}
        delivered.append(payload)
        return {"queued": False}

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
                http_retry_base_s=1.0,
                http_retry_max_s=4.0,
                http_max_retries=2,
            )
            try:
                await bridge.open_session("sess-501-sub", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-501-sub",
                    1,
                    {
                        "type": "subagent.started",
                        "harness": "claude",
                        "subagent_id": "sub-501",
                        "agent_type": "Explore",
                        "description": "retry 501",
                    },
                )
                await client.ping()
                await clock.wait_until_sleeping()
                await clock.advance(1.0)
                await bridge.flush()

                assert attempts == 2
                assert [ev["type"] for ev in delivered] == ["external_subagent_start"]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_permission_mode_http_501_not_repeated_and_other_settings_sent() -> None:
    """A 501 on external_permission_mode_change skips only that setting without retrying."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    posted: list[tuple[str, dict[str, Any]]] = []
    perm_attempts = 0

    async def _post_event(sid: str, payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal perm_attempts
        if payload["type"] == "external_permission_mode_change":
            perm_attempts += 1
            raise _FakeHttpError(501)
        posted.append((sid, payload))
        return {"queued": False}

    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=_post_event,
                clock=clock,
                sleep=clock.sleep,
                http_retry_base_s=1.0,
                http_retry_max_s=4.0,
                http_max_retries=2,
            )
            try:
                await bridge.open_session("sess-501-perm", "claude", "/tmp/work")
                await server.emit_session_event(
                    "sess-501-perm",
                    1,
                    {
                        "type": "session.settings_applied",
                        "permission_mode": "auto",
                        "initial_observation": True,
                        "approval_mode": "ask-for-approval",
                        "reasoning_effort": "high",
                    },
                )
                await client.ping()
                await bridge.flush()

                assert perm_attempts == 1
                assert posted == [
                    (
                        "sess-501-perm",
                        {
                            "type": "external_codex_approval_mode_change",
                            "data": {"approval_mode": "ask-for-approval"},
                        },
                    ),
                    (
                        "sess-501-perm",
                        {
                            "type": "external_reasoning_effort_change",
                            "data": {"reasoning_effort": "high"},
                        },
                    ),
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_failure_event_uses_input_stable_id_never_idempotency_key() -> None:
    """Failure events report validated input_stable_id and never substitute idempotency_key."""
    from omnigent.runner.harnessd.config_resolver import resolve_v2_configs_with_snapshot

    idem_a = "a" * 32
    stable_b = "b" * 32
    idem_c = "c" * 32
    idem_d = "d" * 32

    _, cfg_with_stable, _ = await resolve_v2_configs_with_snapshot(
        session_id="sess-input-id",
        turn_id="turn-with-stable",
        harness_name="claude-native",
        cwd="/tmp/work",
        body={"input": "hi", "idempotency_key": idem_a, "input_stable_id": stable_b},
    )
    assert cfg_with_stable.idempotency_key == idem_a
    assert cfg_with_stable.input_stable_id == stable_b
    assert "input_stable_id" not in cfg_with_stable.to_wire_params()

    _, cfg_without_stable, _ = await resolve_v2_configs_with_snapshot(
        session_id="sess-input-id",
        turn_id="turn-without-stable",
        harness_name="claude-native",
        cwd="/tmp/work",
        body={"input": "hi", "idempotency_key": idem_c},
    )
    assert cfg_without_stable.idempotency_key == idem_c
    assert cfg_without_stable.input_stable_id is None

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
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-input-id", "claude", "/tmp/work")
                state = bridge.get_session("sess-input-id")
                assert state is not None

                await bridge.start_turn_config(cfg_with_stable)
                assert state.turn_input_ids == {"turn-with-stable": stable_b}
                await server.emit_session_event(
                    "sess-input-id",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "turn-with-stable",
                        "status": "failed",
                        "error": {"code": "boom", "message": "failed"},
                    },
                )
                await client.ping()
                await bridge.flush()

                await bridge.start_turn_config(cfg_without_stable)
                assert state.turn_input_ids == {}
                await server.emit_session_event(
                    "sess-input-id",
                    2,
                    {
                        "type": "turn.done",
                        "turn_id": "turn-without-stable",
                        "status": "failed",
                        "error": {"code": "boom", "message": "failed"},
                    },
                )
                await client.ping()
                await bridge.flush()

                await bridge.start_turn(
                    "sess-input-id",
                    "turn-direct-idem",
                    "hi",
                    idempotency_key=idem_d,
                )
                assert state.turn_input_ids == {}

                failed_statuses = [
                    ev["data"]
                    for ev in sent_events
                    if ev["type"] == "external_session_status" and ev["data"]["status"] == "failed"
                ]
                assert len(failed_statuses) == 2
                assert failed_statuses[0]["error"]["input_id"] == stable_b
                assert "input_id" not in failed_statuses[1]["error"]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_turn_input_ids_cleared_on_reject_synthetic_cancel_and_close() -> None:
    """turn_input_ids entries are removed on rejected starts, synthetic cancels, and close()."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    reject_starts = True

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        if reject_starts:
            raise _RpcErrorSignal(-32010, "rejected turn start")
        return {"turn_id": params["turn_id"], "status": "running"}

    server.custom_handlers["turn.start"] = handle_turn_start
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            await bridge.open_session("sess-leak", "fake", "/tmp/work")
            state = bridge.get_session("sess-leak")
            assert state is not None

            for idx in range(5):
                with pytest.raises(HarnessdRpcError):
                    await bridge.start_turn(
                        "sess-leak",
                        f"turn-rej-{idx}",
                        "hi",
                        input_stable_id=f"{idx:032x}",
                    )
            assert state.turn_input_ids == {}

            reject_starts = False
            await bridge.start_turn(
                "sess-leak",
                "turn-wedged",
                "hi",
                input_stable_id="e" * 32,
            )
            assert state.turn_input_ids == {"turn-wedged": "e" * 32}
            cancel_task = asyncio.create_task(
                bridge.cancel_turn("sess-leak", "turn-wedged", reason="timeout")
            )
            await clock.wait_until_sleeping()
            await clock.advance(3.0)
            await clock.wait_until_sleeping()
            await clock.advance(2.1)
            result = await cancel_task
            assert result.emitted_synthetic_status is True
            assert state.turn_input_ids == {}

            await bridge.start_turn(
                "sess-leak",
                "turn-open-at-close",
                "hi",
                input_stable_id="f" * 32,
            )
            assert state.turn_input_ids == {"turn-open-at-close": "f" * 32}
            await bridge.close()
            assert state.turn_input_ids == {}
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_failed_turn_done_keeps_input_id_until_confirmed() -> None:
    """Failed turn.done retains turn_input_ids across a failed POST until replay is applied."""
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    stable_id = "1" * 32
    posted_batches: list[list[dict[str, Any]]] = []
    fail_first_submit = True
    original_submit = dispatcher.submit

    async def flaky_submit(session_id: str, events: list[dict[str, Any]]) -> EventAckFrame:
        nonlocal fail_first_submit
        if fail_first_submit:
            fail_first_submit = False
            posted_batches.append([dict(event) for event in events])
            raise ConnectionError("post failed")
        return await original_submit(session_id, events)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        posted_batches.append([dict(event) for event in frame.events])
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.submit = flaky_submit  # type: ignore[method-assign]
    dispatcher.ready(send)
    done_event = {
        "type": "turn.done",
        "turn_id": "turn-replay",
        "status": "failed",
        "error": {"code": "boom", "message": "failed"},
    }
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-replay", "claude", "/tmp/work")
                state = bridge.get_session("sess-replay")
                assert state is not None

                await bridge.start_turn(
                    "sess-replay",
                    "turn-replay",
                    "hi",
                    input_stable_id=stable_id,
                )
                assert state.turn_input_ids == {"turn-replay": stable_id}

                await server.emit_session_event("sess-replay", 1, done_event)
                await client.ping()
                await bridge.flush()

                assert len(posted_batches) == 1
                assert posted_batches[0][0]["data"]["error"]["input_id"] == stable_id
                assert state.turn_input_ids == {"turn-replay": stable_id}

                ack = await bridge.forward_event_batch(
                    "sess-replay",
                    [
                        SessionEventEnvelope(
                            session_id="sess-replay",
                            seq=1,
                            ts_ms=1_700_000_000_001,
                            event=done_event,
                        )
                    ],
                )
                assert ack is not None and ack.outcome == "applied"
                assert len(posted_batches) == 2
                assert posted_batches[1][0]["data"]["error"]["input_id"] == stable_id
                assert state.turn_input_ids == {}
                assert state.pending_turn_input_id_pops == {}
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_unconfirmed_turn_input_id_is_dropped_with_a_discarded_journal() -> None:
    """A terminal event that can never replay must not keep its input id, but a live turn does."""

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "external_session_id": None,
            "reattached": False,
            "fresh_owed": False,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
            "child_pid": 4242,
        }

    server = FakeHarnessdServer()
    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    async def submit(_session_id: str, events: list[dict[str, Any]]) -> EventAckFrame:
        raise ConnectionError("post failed")

    dispatcher.submit = submit  # type: ignore[method-assign]
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-lost", "claude", "/tmp/work")
                state = bridge.get_session("sess-lost")
                assert state is not None
                state.ack_tracker.seed_floor(1)
                await bridge.start_turn("sess-lost", "turn-old", "hi", input_stable_id="1" * 32)
                await server.emit_session_event(
                    "sess-lost",
                    2,
                    {
                        "type": "turn.done",
                        "turn_id": "turn-old",
                        "status": "failed",
                        "error": {"code": "boom", "message": "failed"},
                    },
                )
                await client.ping()
                await bridge.flush()
                assert state.pending_turn_input_id_pops == {2: "turn-old"}
                state.active_turn_id = None
                state.status = "idle"
                state.turn_input_ids["turn-live"] = "2" * 32

                await bridge.open_session("sess-lost", "claude", "/tmp/work")
                assert state.pending_turn_input_id_pops == {}
                assert state.turn_input_ids == {"turn-live": "2" * 32}
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
