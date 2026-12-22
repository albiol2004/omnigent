"""Fast in-process M5 crash/recovery matrix for Antigravity (``agy``) and Cursor (``cursor``).

Zero sleeps (uses ``FakeClock`` for policy-evaluation timeouts). Reuses the durable
fake daemon, simulated ``omg-store`` broker, approval proxy, and bridge helpers
from :mod:`tests.runner.harnessd.test_crash_invariants`.

Covers:
- Alias routing & canonicalization (``antigravity-native`` -> ``agy``,
  ``cursor-agent`` -> ``cursor``).
- K1 (Python crash/reconnect), K2 (daemon crash/restart + OrphanReaper),
  K3 (both killed post-fsync / pre-broker-Ack), K4 (both killed post-commit /
  pre-``ackFloor``).
- C1 stream (ACP assistant text & tool calls), C2 usage+budget (including
  Antigravity ``turnUsage`` and Cursor ``cursor-usage.jsonl`` style snapshots),
  C3 approval/question (``kind="permission"`` and ``kind="question"``),
  C4 fail-closed policy (all 3 phases, error + timeout), and C5 cancel/done
  (canonical ``turn:{turn_id}:cancelled`` and ``turn:{turn_id}:done``).
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from omnigent.runner.harness_v2_config import (
    HARNESS_V2_ENV_VAR,
    normalize_v2_harness_id,
)
from omnigent.runner.harnessd import (
    HARNESSD_FAIL_CLOSED_PHASES,
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    ApprovalVerdict,
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
    PolicyVerdict,
    should_route_harness_v2,
)
from omnigent.runner.harnessd.errors import RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED
from omnigent.runner.harnessd.protocol import MAX_PROCESS_LOSS, UsageSnapshot
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from tests.runner.harnessd._fake_daemon import FakeClock
from tests.runner.harnessd.test_crash_invariants import (
    _async_val,
    _BrokerApprovalProxy,
    _close_bridge,
    _DurableFakeDaemon,
    _DurableSessionState,
    _FakeBroker,
    _open_bridge,
    _shutdown_dispatcher,
    _usage_event,
)

_M5_HARNESSES = ("agy", "cursor")
_FAIL_CLOSED_PHASES = ("PHASE_REQUEST", "PHASE_TOOL_CALL", "PHASE_TOOL_RESULT")
_APPROVAL_KINDS = ("permission", "question")


def _model_for(harness: str) -> str:
    return "gemini-3-pro:high" if harness == "agy" else "claude-opus-4-8"


def _vendor_usage_source_label(harness: str) -> str:
    return "turnUsage" if harness == "agy" else "cursor-usage.jsonl"


def _acp_text_item(
    source_id: str,
    text: str,
    *,
    turn_id: str = "t1",
    model: str | None = None,
) -> dict[str, Any]:
    item: dict[str, Any] = {"kind": "assistant_message", "text": text}
    if model is not None:
        item["model"] = model
    return {
        "type": "turn.item",
        "turn_id": turn_id,
        "source_id": source_id,
        "item": item,
    }


def _acp_tool_item(
    source_id: str,
    tool_call_id: str,
    name: str,
    *,
    turn_id: str = "t1",
    status: str = "completed",
) -> dict[str, Any]:
    return {
        "type": "turn.item",
        "turn_id": turn_id,
        "source_id": source_id,
        "item": {
            "kind": "tool_call",
            "toolCallId": tool_call_id,
            "name": name,
            "status": status,
            "rawInput": {"command": "echo ok"},
            "rawOutput": {"stdout": "ok\n", "exitCode": 0},
        },
    }


def _done_event(turn_id: str, *, status: str = "completed") -> dict[str, Any]:
    return {
        "type": "turn.done",
        "turn_id": turn_id,
        "status": status,
        "turn_edge_id": f"turn:{turn_id}:done",
    }


def _cancelled_event(turn_id: str, *, reason: str = "cancelled") -> dict[str, Any]:
    return {
        "type": "turn.cancelled",
        "turn_id": turn_id,
        "turn_edge_id": f"turn:{turn_id}:cancelled",
        "reason": reason,
    }


class _M5DurableFakeDaemon(_DurableFakeDaemon):
    """Durable fake daemon with canonical M5 cancel edges and isolated config-dir guards."""

    def __init__(
        self,
        *,
        shared_sessions: dict[str, _DurableSessionState] | None = None,
        runtime_dir: Any = None,
    ) -> None:
        super().__init__(shared_sessions=shared_sessions, runtime_dir=runtime_dir)
        self.custom_handlers["session.open"] = self._handle_m5_open
        self.custom_handlers["turn.cancel"] = self._handle_m5_turn_cancel
        self.custom_handlers["policy.verdict"] = self._handle_m5_policy_verdict

    async def restart(self) -> _M5DurableFakeDaemon:
        runtime_dir = self.runtime_dir
        await self.stop()
        fresh = _M5DurableFakeDaemon(shared_sessions=self.sessions, runtime_dir=runtime_dir)
        await fresh.start()
        return fresh

    async def _handle_m5_open(
        self,
        method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        env = params.get("env")
        if isinstance(env, dict):
            for key, real_subdir in (
                ("AGY_GEMINI_DIR", ".gemini"),
                ("AGY_APP_DATA_DIR", ".gemini"),
                ("CURSOR_CONFIG_DIR", ".cursor"),
            ):
                if isinstance(env.get(key), str):
                    candidate = Path(env[key]).expanduser().resolve(strict=False)
                    real_dir = (Path.home() / real_subdir).expanduser().resolve(strict=False)
                    assert not candidate.is_relative_to(real_dir)
        return await super()._handle_open(method, params, writer)

    async def _handle_m5_turn_cancel(
        self,
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        tid = str(params.get("turn_id", ""))
        state = self.ensure_session(sid)
        if tid not in state.cancelled_turns:
            turn_edge_id = (
                f"turn:{tid}:cancelled"
                if state.harness in ("codex", "agy", "cursor")
                else f"cancel:{sid}:{tid}"
            )
            await self.append_and_emit(
                sid,
                {
                    "type": "turn.cancelled",
                    "turn_id": tid,
                    "turn_edge_id": turn_edge_id,
                    "reason": params.get("reason", "cancelled"),
                },
                writer=writer,
            )
        return {"session_id": sid, "cancelled": True}

    async def _handle_m5_policy_verdict(
        self,
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        eval_id = str(params["evaluation_id"])
        phase = str(params["phase"])
        action = str(params["action"])
        state = self.ensure_session(sid)
        if eval_id not in state.applied_verdicts:
            state.open_policies.pop(eval_id, None)
            state.applied_verdicts.add(eval_id)
            record: dict[str, Any] = {
                "type": "policy.verdict",
                "evaluation_id": eval_id,
                "phase": phase,
                "action": action,
            }
            applied: dict[str, Any] = {
                "type": "policy.verdict_applied",
                "evaluation_id": eval_id,
                "phase": phase,
                "action": action,
                "fail_closed": (
                    action == POLICY_ACTION_DENY and phase in HARNESSD_FAIL_CLOSED_PHASES
                ),
            }
            if isinstance(params.get("reason"), str):
                record["reason"] = params["reason"]
                applied["reason"] = params["reason"]
            self.append_record(sid, record, streamed=False)
            await self.append_and_emit(sid, applied, writer=writer)
        return {"session_id": sid, "evaluation_id": eval_id, "accepted": True}


# =============================================================================
# Alias routing & canonicalization
# =============================================================================


@pytest.mark.parametrize(
    ("alias", "expected_canonical", "other_harness"),
    [
        ("antigravity-native", "agy", "cursor"),
        ("antigravity", "agy", "cursor"),
        ("agy-native", "agy", "cursor"),
        ("native-agy", "agy", "cursor"),
        ("native-antigravity", "agy", "cursor"),
        ("cursor-agent", "cursor", "agy"),
        ("cursor-native", "cursor", "agy"),
        ("native-cursor", "cursor", "agy"),
    ],
)
async def test_m5_alias_routing_and_canonical_session_open(
    alias: str,
    expected_canonical: str,
    other_harness: str,
) -> None:
    assert normalize_v2_harness_id(alias) == expected_canonical
    assert should_route_harness_v2(alias, env={}) is False

    env = {HARNESS_V2_ENV_VAR: alias}
    assert should_route_harness_v2(alias, env=env) is True
    assert should_route_harness_v2(expected_canonical, env=env) is True
    assert should_route_harness_v2(other_harness, env=env) is False

    daemon = _M5DurableFakeDaemon()
    await daemon.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=daemon.socket_path,
            token_path=daemon.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(f"s-{alias}", alias, "/tmp/m5-work")
                open_call = next(p for m, p in daemon.received_calls if m == "session.open")
                assert open_call["harness"] == expected_canonical
                state = bridge.get_session(f"s-{alias}")
                assert state is not None and state.harness == expected_canonical
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await daemon.stop()


# =============================================================================
# K1: Python runner crash/reconnect (daemon + journal survive)
# =============================================================================


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k1_c1_stream_replays_text_and_tool_items_above_ack_floor(
    harness: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit("s", _acp_text_item("src-txt-1", "turn1-text"))
        await daemon.append_and_emit("s", _acp_tool_item("src-tool-1", "tc-1", "run_command"))
        await daemon.append_and_emit("s", _done_event("t1"))
        await c1.ping()
        await b1.flush()
        floor_t1 = daemon.ensure_session("s").ack_floor
        assert floor_t1 == 3

        broker.hold_sends = True
        await daemon.append_and_emit("s", _acp_text_item("src-txt-2", "turn2-text", turn_id="t2"))
        await daemon.append_and_emit(
            "s", _acp_tool_item("src-tool-2", "tc-2", "read_file", turn_id="t2")
        )
        await daemon.append_and_emit("s", _done_event("t2"))
        await c1.ping()
        await c1.flush_events()
        assert len(broker.items_for("s")) == 3
        assert daemon.ensure_session("s").ack_floor == floor_t1
        await _close_bridge(c1, b1, d1)

        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=floor_t1)
            await c2.ping()
            await b2.flush()
            items = broker.items_for("s")
            assert [it["source_id"] for it in items] == [
                "src-txt-1",
                "src-tool-1:call",
                "src-tool-1:output",
                "src-txt-2",
                "src-tool-2:call",
                "src-tool-2:output",
            ]
            assert items[0]["item_type"] == "message"
            assert items[0]["item_data"]["agent"] == harness
            assert items[1]["item_type"] == "function_call"
            assert items[2]["item_type"] == "function_call_output"
            assert items[4]["item_type"] == "function_call"
            assert items[5]["item_type"] == "function_call_output"
            assert daemon.ensure_session("s").ack_floor == 6
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k1_c2_usage_budget_monotonic_and_enforced(harness: str) -> None:
    model = _model_for(harness)
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s", _usage_event(1, 100, 50, 0.55, model=model, turn_edge_id="turn:t1:usage")
        )
        await c1.ping()
        await b1.flush()
        assert broker.daily_cost_usd == pytest.approx(0.55)

        broker.hold_sends = True
        await daemon.append_and_emit(
            "s", _usage_event(2, 260, 120, 1.30, model=model, turn_edge_id="turn:t2:usage")
        )
        await c1.ping()
        await c1.flush_events()
        assert broker.daily_cost_usd == pytest.approx(0.55)
        await _close_bridge(c1, b1, d1)

        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(
            daemon,
            broker,
            policy_evaluator=lambda sid, _eid, phase, _d: _async_val(
                broker.evaluate_budget_policy(sid, phase)
            ),
        )
        try:
            await b2.attach_session(
                "s",
                ack_floor=1,
                native_usage_baseline=UsageSnapshot(
                    model=model,
                    input_tokens=100,
                    output_tokens=50,
                    cost_usd=0.55,
                    usage_seq=1,
                ),
            )
            await c2.ping()
            await b2.flush()
            assert broker.usage_by_session["s"].model == model
            assert broker.usage_by_session["s"].cost_usd == pytest.approx(1.30)
            assert broker.daily_cost_usd == pytest.approx(1.30)

            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": f"eval_k1_budget_{harness}",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "run_command"},
                },
            )
            await c2.ping()
            await b2.flush()
            verdicts = [p for m, p in daemon.received_calls if m == "policy.verdict"]
            assert verdicts[-1]["action"] == POLICY_ACTION_DENY
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("kind", _APPROVAL_KINDS)
async def test_m5_k1_c3_approval_recovers_cached_verdict_single_card(
    harness: str,
    kind: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = f"elicit_k1_{harness}_{kind}"
    digest = f"sha256:k1:{harness}:{kind}"
    try:
        gate = asyncio.Event()
        proxy1 = _BrokerApprovalProxy(broker, gate=gate)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy1)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": digest,
                "params": {"kind": kind, "tool": "run_command" if kind == "permission" else "ask"},
            },
        )
        await proxy1.card_created.wait()
        await _close_bridge(c1, b1, d1)
        gate.set()

        broker.approval_verdicts[("s", elicit_id)] = ApprovalVerdict(
            action="accept", verdict_seq=1
        )
        proxy2 = _BrokerApprovalProxy(broker)
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy2)
        try:
            await b2.attach_session("s", ack_floor=0)
            await daemon.append_and_emit("s", _acp_text_item("src-after", "approved"))
            await c2.ping()
            await b2.flush()
            cards = broker.cards_for("s", elicit_id)
            assert len(cards) == 1
            assert cards[0]["request_digest"] == digest
            assert cards[0]["params"]["kind"] == kind
            applied = [
                r
                for r in daemon.ensure_session("s").journal
                if r.kind == "approval.verdict_applied"
            ]
            assert len(applied) == 1
            assert applied[0].event["action"] == "accept"
            assert [it["source_id"] for it in broker.items_for("s")] == ["src-after"]
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("phase", _FAIL_CLOSED_PHASES)
async def test_m5_k1_c4_fail_closed_policy_on_python_loss(harness: str, phase: str) -> None:
    assert phase in HARNESSD_FAIL_CLOSED_PHASES
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        never = asyncio.Event()

        async def _hang(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            await never.wait()
            return PolicyVerdict(action=POLICY_ACTION_ALLOW)

        c1, b1, d1, _ = await _open_bridge(daemon, broker, policy_evaluator=_hang)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": f"eval_k1_{harness}_{phase}",
                "phase": phase,
                "data": {"tool": "run_command"},
            },
        )
        await c1.ping()
        await _close_bridge(c1, b1, d1)
        never.set()

        daemon.fail_closed_on_python_loss("s")

        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            verdicts = [
                r.event
                for r in daemon.ensure_session("s").journal
                if r.kind == "policy.verdict_applied"
            ]
            assert len(verdicts) == 1
            assert verdicts[0]["phase"] == phase
            assert verdicts[0]["action"] == POLICY_ACTION_DENY
            assert verdicts[0]["fail_closed"] is True
            assert broker.live_status["s"] == "failed"
            assert broker.items_for("s") == []
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("terminal_kind", ("cancelled", "done"))
async def test_m5_k1_c5_terminal_status_replays_once(harness: str, terminal_kind: str) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {"type": "turn.status", "turn_id": "t1", "status": "running", "turn_edge_id": "run1"},
        )
        await c1.ping()
        await b1.flush()
        assert broker.live_status["s"] == "running"

        broker.hold_sends = True
        terminal_event = (
            _cancelled_event("t1", reason="user")
            if terminal_kind == "cancelled"
            else _done_event("t1")
        )
        expected_edge = f"turn:t1:{terminal_kind}"
        await daemon.append_and_emit("s", terminal_event)
        await c1.ping()
        await c1.flush_events()
        assert broker.live_status["s"] == "running"
        await _close_bridge(c1, b1, d1)

        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=1)
            await c2.ping()
            await b2.flush()
            assert broker.live_status["s"] == "idle"
            terminals = [ev for sid, ev in broker.terminal_events if sid == "s"]
            assert len(terminals) == 1
            assert terminals[0]["turn_edge_id"] == expected_edge
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


# =============================================================================
# K2: Daemon crash + restart + OrphanReaper + MAX_PROCESS_LOSS = 3
# =============================================================================


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k2_c1_stream_survives_restart_and_enforces_process_loss_limit(
    harness: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit("s", _acp_text_item("src-txt-1", "before-kill"))
        await daemon.append_and_emit("s", _acp_tool_item("src-tool-1", "tc-1", "run_command"))
        await c1.ping()
        await b1.flush()
        await _close_bridge(c1, b1, d1)

        for loss_idx in range(1, MAX_PROCESS_LOSS + 1):
            daemon = await daemon.restart()
            c, b, d, _ = await _open_bridge(daemon, broker)
            rec = await b.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert rec.orphaned_sessions[0].process_loss_count == loss_idx
            await _close_bridge(c, b, d)

        c_last, b_last, d_last, _ = await _open_bridge(daemon, broker)
        try:
            await b_last.open_session("s", harness, "/tmp/m5-work")
            with pytest.raises(Exception) as exc_info:
                await c_last.turn_start("s", "t-over-limit", "blocked")
            assert getattr(exc_info.value, "code", None) == RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED
            assert [it["source_id"] for it in broker.items_for("s")] == [
                "src-txt-1",
                "src-tool-1:call",
                "src-tool-1:output",
            ]
        finally:
            await _close_bridge(c_last, b_last, d_last)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k2_c2_reconciles_vendor_usage_snapshot_and_enforces_budget(
    harness: str,
) -> None:
    model = _model_for(harness)
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit("s", _usage_event(1, 100, 40, 0.35, model=model))
        await c1.ping()
        await b1.flush()
        # Simulate Antigravity turnUsage / Cursor cursor-usage.jsonl ahead of journal.
        daemon.ensure_session("s").vendor_usage = UsageSnapshot(
            model=model,
            input_tokens=320,
            output_tokens=160,
            cost_usd=1.45,
            usage_seq=2,
        )
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(
            daemon,
            broker,
            policy_evaluator=lambda sid, _e, phase, _d: _async_val(
                broker.evaluate_budget_policy(sid, phase)
            ),
        )
        try:
            await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            await b2.open_session(
                "s",
                harness,
                "/tmp/m5-work",
                native_usage_baseline=UsageSnapshot(
                    model=model,
                    input_tokens=100,
                    output_tokens=40,
                    cost_usd=0.35,
                    usage_seq=1,
                ),
            )
            reconciled = daemon.ensure_session("s").reconciled_usage
            assert reconciled is not None
            assert reconciled.cost_usd == pytest.approx(1.45)
            await daemon.append_and_emit(
                "s",
                _usage_event(
                    2,
                    320,
                    160,
                    1.45,
                    model=model,
                    turn_edge_id=f"reconciled:{_vendor_usage_source_label(harness)}",
                ),
            )
            await c2.ping()
            await b2.flush()
            assert broker.daily_cost_usd == pytest.approx(1.45)
            assert (
                broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == POLICY_ACTION_DENY
            )
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("kind", _APPROVAL_KINDS)
async def test_m5_k2_c3_orphaned_approval_cancelled_on_reconcile(
    harness: str,
    kind: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = f"elicit_k2_{harness}_{kind}"
    try:
        gate = asyncio.Event()
        proxy = _BrokerApprovalProxy(broker, gate=gate)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": f"sha256:k2:{harness}:{kind}",
                "params": {"kind": kind, "tool": "delete_file"},
            },
        )
        await proxy.card_created.wait()
        await _close_bridge(c1, b1, d1)
        gate.set()

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            rec = await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert elicit_id in rec.orphaned_sessions[0].cancelled_elicitation_ids
            assert broker.approval_cards[("s", elicit_id)]["status"] == "cancelled"
            assert broker.live_status["s"] == "failed"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("phase", _FAIL_CLOSED_PHASES)
async def test_m5_k2_c4_policy_fails_closed_on_daemon_reconcile(
    harness: str,
    phase: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    hang_gate = asyncio.Event()
    try:

        async def _hang(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            await hang_gate.wait()
            return PolicyVerdict(action=POLICY_ACTION_ALLOW)

        c1, b1, d1, _ = await _open_bridge(daemon, broker, policy_evaluator=_hang)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": f"eval_k2_{harness}_{phase}",
                "phase": phase,
                "data": {"tool": "shell"},
            },
        )
        await c1.ping()
        await _close_bridge(c1, b1, d1)
        hang_gate.set()

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            verdicts = [
                r.event
                for r in daemon.ensure_session("s").journal
                if r.kind == "policy.verdict_applied"
            ]
            assert len(verdicts) == 1
            assert verdicts[0]["phase"] == phase
            assert verdicts[0]["action"] == POLICY_ACTION_DENY
            assert verdicts[0]["fail_closed"] is True
            assert broker.live_status["s"] == "failed"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        hang_gate.set()
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k2_c5_orphan_failed_then_cold_resume_done_idle(harness: str) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {"type": "turn.status", "turn_id": "t1", "status": "running", "turn_edge_id": "r1"},
        )
        await c1.ping()
        await b1.flush()
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert broker.live_status["s"] == "failed"
            await b2.open_session("s", harness, "/tmp/m5-work")
            await daemon.append_and_emit("s", _done_event("t2"))
            await c2.ping()
            await b2.flush()
            assert broker.live_status["s"] == "idle"
            assert any(
                ev.get("turn_edge_id") == "turn:t2:done"
                for sid, ev in broker.terminal_events
                if sid == "s"
            )
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


# =============================================================================
# K3: Both killed post-fsync / pre-broker-Ack
# =============================================================================


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k3_c1_stream_replays_text_and_tool_items_from_journal(
    harness: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        broker.hold_sends = True
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit("s", _acp_text_item("src-txt-1", "durable-text"))
        await daemon.append_and_emit("s", _acp_tool_item("src-tool-1", "tc-1", "write_file"))
        await daemon.append_and_emit("s", _done_event("t1"))
        await c1.ping()
        await c1.flush_events()
        assert broker.items_for("s") == []
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert [it["source_id"] for it in broker.items_for("s")] == [
                "src-txt-1",
                "src-tool-1:call",
                "src-tool-1:output",
            ]
            assert daemon.ensure_session("s").ack_floor == 3
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k3_c2_baseline_dominant_three_way_usage_merge(harness: str) -> None:
    model = _model_for(harness)
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        broker.hold_sends = True
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        daemon.ensure_session("s").vendor_usage = UsageSnapshot(
            model=model,
            input_tokens=110,
            output_tokens=45,
            cost_usd=0.45,
            usage_seq=1,
        )
        await daemon.append_and_emit(
            "s", _usage_event(1, 160, 65, 0.65, model=model, turn_edge_id="k3-u1")
        )
        await c1.ping()
        await c1.flush_events()
        assert broker.daily_cost_usd == pytest.approx(0.0)
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            attach = await b2.attach_session(
                "s",
                ack_floor=0,
                native_usage_baseline=UsageSnapshot(
                    model=model,
                    input_tokens=400,
                    output_tokens=180,
                    cost_usd=1.60,
                    usage_seq=2,
                ),
            )
            assert attach.reconciled_usage is not None
            assert attach.reconciled_usage.cost_usd == pytest.approx(1.60)
            await c2.ping()
            await b2.flush()
            state = b2.get_session("s")
            assert state is not None and state.last_usage is not None
            assert state.last_usage.cost_usd == pytest.approx(1.60)
            assert state.last_usage.input_tokens == 400
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("kind", _APPROVAL_KINDS)
async def test_m5_k3_c3_approval_verdict_post_fsync_replays_cleanly(
    harness: str,
    kind: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = f"elicit_k3_{harness}_{kind}"
    try:
        broker.hold_sends = True
        proxy = _BrokerApprovalProxy(broker)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": f"sha256:k3:{harness}:{kind}",
                "params": {"kind": kind, "tool": "migrate"},
            },
        )
        await c1.ping()
        await b1.flush()
        await daemon.append_and_emit("s", _acp_text_item("src-migrated", "ok"))
        await c1.ping()
        await c1.flush_events()
        assert broker.items_for("s") == []
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            attach = await b2.attach_session("s", ack_floor=0)
            assert attach.open_approvals == ()
            await c2.ping()
            await b2.flush()
            assert len(broker.cards_for("s", elicit_id)) == 1
            assert [it["source_id"] for it in broker.items_for("s")] == ["src-migrated"]
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("phase", _FAIL_CLOSED_PHASES)
@pytest.mark.parametrize("failure_mode", ("error", "timeout"))
async def test_m5_k3_c4_fail_closed_policy_error_and_timeout_all_phases(
    harness: str,
    phase: str,
    failure_mode: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    hang_gate = asyncio.Event()
    try:
        broker.hold_sends = True

        async def _fail_eval(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            if failure_mode == "error":
                raise RuntimeError("policy sidecar unavailable")
            await hang_gate.wait()
            return PolicyVerdict(action=POLICY_ACTION_ALLOW)

        clock = FakeClock()
        d1 = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
        d1.ready(broker.make_sender(d1))
        c1 = HarnessdClient(socket_path=daemon.socket_path, token_path=daemon.token_path)
        await c1.connect()
        b1 = HarnessdSessionBridge(
            c1,
            d1,
            policy_evaluator=_fail_eval,
            policy_timeout_s=5.0 if failure_mode == "timeout" else None,
            clock=clock,
            sleep=clock.sleep,
        )
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": f"eval_k3_{harness}_{phase}_{failure_mode}",
                "phase": phase,
                "data": {"tool": "danger"},
            },
        )
        if failure_mode == "timeout":
            await clock.wait_until_sleeping()
            await clock.advance(6.0)
        await daemon.append_and_emit("s", _done_event("t1", status="failed"))
        await c1.ping()
        await c1.flush_events()
        assert broker.live_status.get("s") != "failed"
        await _close_bridge(c1, b1, d1)
        hang_gate.set()

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            verdicts = [
                r.event
                for r in daemon.ensure_session("s").journal
                if r.kind == "policy.verdict_applied"
            ]
            assert len(verdicts) == 1
            assert verdicts[0]["phase"] == phase
            assert verdicts[0]["action"] == POLICY_ACTION_DENY
            assert broker.live_status["s"] == "failed"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        hang_gate.set()
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("terminal_kind", ("cancelled", "done"))
async def test_m5_k3_c5_terminal_post_fsync_replays_once(
    harness: str,
    terminal_kind: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        broker.hold_sends = True
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        ev = (
            _cancelled_event("t1", reason="k3_cancel")
            if terminal_kind == "cancelled"
            else _done_event("t1")
        )
        await daemon.append_and_emit("s", ev)
        await c1.ping()
        await c1.flush_events()
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert broker.live_status["s"] == "idle"
            terminals = [e for sid, e in broker.terminal_events if sid == "s"]
            assert len(terminals) == 1
            assert terminals[0]["turn_edge_id"] == f"turn:t1:{terminal_kind}"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


# =============================================================================
# K4: Both killed post-omg-store-commit / pre-ackFloor
# =============================================================================


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k4_c1_stream_dedups_replayed_text_and_tool_items(harness: str) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit("s", _acp_text_item("c1-k4-txt", "deduped"))
        await daemon.append_and_emit("s", _acp_tool_item("c1-k4-tool", "tc-1", "run_command"))
        await c1.ping()
        await b1.flush()
        # Simulate broker commit succeeded while session.ack was lost before reaching daemon.
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert [it["source_id"] for it in broker.items_for("s")] == [
                "c1-k4-txt",
                "c1-k4-tool:call",
                "c1-k4-tool:output",
            ]
            assert daemon.ensure_session("s").ack_floor == 2
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
async def test_m5_k4_c2_usage_dedups_daily_cost_and_enforces_budget(harness: str) -> None:
    model = _model_for(harness)
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s", _usage_event(1, 240, 90, 1.25, model=model, turn_edge_id="turn:t1:usage")
        )
        await c1.ping()
        await b1.flush()
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert broker.daily_cost_usd == pytest.approx(1.25)
            assert broker.usage_event_count["s"] == 1
            assert (
                broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == POLICY_ACTION_DENY
            )
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("kind", _APPROVAL_KINDS)
async def test_m5_k4_c3_approval_dedups_cards_and_items(harness: str, kind: str) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = f"elicit_k4_{harness}_{kind}"
    digest = f"sha256:k4:{harness}:{kind}"
    try:
        proxy = _BrokerApprovalProxy(broker)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": digest,
                "params": {"kind": kind, "tool": "canary"},
            },
        )
        await daemon.append_and_emit("s", _acp_text_item("c3-k4-item", "deployed-once"))
        await c1.ping()
        await b1.flush()
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            cards = broker.cards_for("s", elicit_id)
            assert len(cards) == 1
            assert cards[0]["request_digest"] == digest
            assert len(broker.items_for("s")) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("phase", _FAIL_CLOSED_PHASES)
async def test_m5_k4_c4_policy_replay_keeps_single_failed_status(
    harness: str,
    phase: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    eval_id = f"eval_k4_{harness}_{phase}"
    try:

        async def _boom(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            raise RuntimeError("broker policy error")

        c1, b1, d1, _ = await _open_bridge(daemon, broker, policy_evaluator=_boom)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": eval_id,
                "phase": phase,
                "data": {"tool": "forbidden"},
            },
        )
        await c1.ping()
        await b1.flush()

        # Derive the terminal event directly from the verdict delivered to the daemon
        # so a fail-open fallback (POLICY_ACTION_ALLOW) cannot pass this test.
        verdict_calls = [
            p
            for m, p in daemon.received_calls
            if m == "policy.verdict" and p.get("evaluation_id") == eval_id
        ]
        assert len(verdict_calls) == 1
        terminal_status = (
            "failed" if verdict_calls[0].get("action") == POLICY_ACTION_DENY else "completed"
        )
        await daemon.append_and_emit("s", _done_event("t1", status=terminal_status))
        await c1.ping()
        await b1.flush()
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            verdicts = [
                r.event
                for r in daemon.ensure_session("s").journal
                if r.kind == "policy.verdict_applied" and r.event.get("evaluation_id") == eval_id
            ]
            assert len(verdicts) == 1
            assert verdicts[0]["phase"] == phase
            assert verdicts[0]["action"] == POLICY_ACTION_DENY
            assert verdicts[0]["fail_closed"] is True
            assert broker.live_status["s"] == "failed"
            assert len([e for sid, e in broker.terminal_events if sid == "s"]) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("harness", _M5_HARNESSES)
@pytest.mark.parametrize("terminal_kind", ("cancelled", "done"))
async def test_m5_k4_c5_canonical_terminal_deduplicated_across_post_commit_crash(
    harness: str,
    terminal_kind: str,
) -> None:
    daemon = _M5DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", harness, "/tmp/m5-work")
        await daemon.append_and_emit(
            "s",
            {"type": "turn.status", "turn_id": "t1", "status": "running", "turn_edge_id": "r1"},
        )
        await c1.ping()
        await b1.flush()
        if terminal_kind == "cancelled":
            await c1.turn_cancel("s", turn_id="t1", reason="k4_cancel")
            # Duplicate cancel must NOT emit a second turn.cancelled record.
            await c1.turn_cancel("s", turn_id="t1", reason="k4_cancel_dup")
        else:
            await daemon.append_and_emit("s", _done_event("t1"))
            await daemon.append_and_emit("s", _done_event("t1"))
        await c1.ping()
        await b1.flush()
        # Simulate lost ackFloor on daemon after broker commit.
        daemon.ensure_session("s").ack_floor = 1
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=1)
            await c2.ping()
            await b2.flush()
            if terminal_kind == "cancelled":
                cancel_records = [
                    r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
                ]
                assert len(cancel_records) == 1
                assert cancel_records[0].event["turn_edge_id"] == "turn:t1:cancelled"
            assert broker.live_status["s"] == "idle"
            terminals = [e for sid, e in broker.terminal_events if sid == "s"]
            assert len(terminals) == 1
            assert terminals[0]["turn_edge_id"] == f"turn:t1:{terminal_kind}"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


def test_m5_harnessd_env_builders_use_explicit_allowlist(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import stat

    from tests.runner.harnessd._broker_harness import HarnessdProcess
    from tests.runner.harnessd.test_m5_agy_cursor_e2e import (
        _build_host_auth_harnessd_env,
        _build_isolated_harnessd_env,
    )

    # Clear optional allowlist keys so we verify host-auth preserves only HOME and PATH
    # from the synthetic host environment below.
    for key in (
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "TZ",
        "USER",
        "LOGNAME",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "NODE_EXTRA_CA_CERTS",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "OMG_HARNESSD_ENTRY",
        "OMG_BROKER_BIN",
    ):
        monkeypatch.delenv(key, raising=False)

    monkeypatch.setenv("HOME", "/host/home")
    monkeypatch.setenv("PATH", "/host/bin")
    monkeypatch.setenv("XDG_CACHE_HOME", "/host/cache")
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/host/run")
    monkeypatch.setenv("XDG_CONFIG_HOME", "/host/cfg")
    monkeypatch.setenv("XDG_DATA_HOME", "/host/data")
    monkeypatch.setenv("XDG_STATE_HOME", "/host/state")
    monkeypatch.setenv("TMPDIR", "/host/tmp")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", "/host/harnessd-state")
    monkeypatch.setenv("OMNIGENT_DATA_DIR", "/host/omnigent-data")
    monkeypatch.setenv("EXAMPLE_SENTINEL", "inherited")

    redirected_keys = (
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "XDG_RUNTIME_DIR",
        "TMPDIR",
        "OMG_HARNESSD_STATE_DIR",
        "OMNIGENT_DATA_DIR",
    )

    iso_root = tmp_path / "iso"
    iso_daemon = HarnessdProcess(iso_root, harnessd_entry=iso_root / "harnessd.mjs")
    iso_env = _build_isolated_harnessd_env(
        iso_root, iso_daemon, extra_env={"OMNIGENT_AGY_PATH": "/mock/agy"}
    )
    assert "EXAMPLE_SENTINEL" not in iso_env
    assert iso_env["PATH"] == "/host/bin"
    assert Path(iso_env["HOME"]).is_relative_to(iso_root)
    assert iso_env["HOME"] != "/host/home"
    assert iso_env["OMNIGENT_AGY_PATH"] == "/mock/agy"
    for key in redirected_keys:
        path = Path(iso_env[key])
        assert path.is_relative_to(iso_root), f"{key}={iso_env[key]!r} not under {iso_root}"
        assert path.is_dir(), f"{key}={iso_env[key]!r} was not created"
        assert not iso_env[key].startswith("/host/")
    assert stat.S_IMODE(Path(iso_env["XDG_RUNTIME_DIR"]).stat().st_mode) == 0o700

    host_root = tmp_path / "host"
    host_daemon = HarnessdProcess(host_root, harnessd_entry=host_root / "harnessd.mjs")
    host_env = _build_host_auth_harnessd_env(
        host_root, host_daemon, extra_env={"OMNIGENT_CURSOR_PATH": "/mock/cursor"}
    )
    assert "EXAMPLE_SENTINEL" not in host_env
    assert host_env["HOME"] == "/host/home"
    assert host_env["PATH"] == "/host/bin"
    assert host_env["OMNIGENT_CURSOR_PATH"] == "/mock/cursor"
    for key in redirected_keys:
        path = Path(host_env[key])
        assert path.is_relative_to(host_root), f"{key}={host_env[key]!r} not under {host_root}"
        assert path.is_dir(), f"{key}={host_env[key]!r} was not created"
        assert not host_env[key].startswith("/host/")
    assert stat.S_IMODE(Path(host_env["XDG_RUNTIME_DIR"]).stat().st_mode) == 0o700
    assert set(host_env) - set(redirected_keys) - {
        "OMNIGENT_CURSOR_PATH",
        "PYTHONDONTWRITEBYTECODE",
    } == {"HOME", "PATH"}
