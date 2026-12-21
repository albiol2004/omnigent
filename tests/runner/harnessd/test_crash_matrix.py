"""M1 Exit Gate: Automated 4x5 Crash Matrix (20 CI Tests, ZERO Sleeps).

Proves end-to-end durability, deduplication, and fail-closed safety across all
real M1 components:
1. Real ``omg-harnessd`` (Node bundle) spawning real ``fake-harness-child.mjs``.
2. Real Python runner worker subprocesses (``HarnessdClient`` + ``HarnessdSessionBridge``
   + ``RunnerEventDispatcher`` with ``event-ack-v2``) over a real WebSocket tunnel.
3. Real ``omnigentd`` broker + ``omg-store`` SQLite database on an ephemeral loopback
   port with isolated temp state (never touches ``127.0.0.1:6767`` or ``~/.omnigent/chat.db``).

Matrix:
- Kill modes: K1 (Python SIGKILL), K2 (daemon SIGKILL + OrphanReaper + MAX_PROCESS_LOSS=3),
  K3 (both SIGKILL post-fsync / pre-broker-Ack), K4 (both SIGKILL post-commit / pre-ackFloor).
- Concerns: C1 (stream), C2 (usage + budget), C3 (approval), C4 (fail-closed policy),
  C5 (cancel / done).
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import shutil
import signal
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from omnigent.runner.harnessd.errors import RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED
from omnigent.runner.harnessd.protocol import MAX_PROCESS_LOSS
from tests.runner.harnessd._broker_harness import (
    BrokerProcess,
    BrokerSseObserver,
    CrashWorkerProcess,
    HarnessdProcess,
    WorkerCommandError,
    is_pid_alive,
    make_short_temp_dir,
    pid_proc_state,
)


def _msg_item(source_id: str, text: str, *, response_id: str = "resp-1") -> dict[str, Any]:
    """Build a ``fake-harness-child.mjs`` ``item`` step matching ``omg-broker`` schema."""
    return {
        "op": "item",
        "source_id": source_id,
        "item": {
            "item_type": "message",
            "response_id": response_id,
            "item_data": {
                "role": "assistant",
                "agent": "fake-model",
                "content": [{"type": "output_text", "text": text}],
            },
        },
    }


def _fake_script(steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"type": "fake_script", "steps": steps}]


def _elicitation_id(tag: str) -> str:
    digest = hashlib.sha256(tag.encode("utf-8")).hexdigest()[:32]
    return f"elicit_fake_{digest}"


def _extract_texts(sqlite_items: list[dict[str, Any]]) -> list[str]:
    texts: list[str] = []
    for row in sqlite_items:
        content = row.get("data", {}).get("content", [])
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and isinstance(block.get("text"), str):
                    texts.append(block["text"])
    return texts


class _CrashStack:
    """Manages real ``omnigentd``, ``omg-harnessd``, worker(s), SSE observer, and child PIDs."""

    def __init__(self, root: Path, token: str) -> None:
        self.root = root
        self.cwd = root / "work"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.token = token
        self.broker = BrokerProcess(root / "broker")
        self.daemon = HarnessdProcess(root / "harnessd")
        self.workers: list[CrashWorkerProcess] = []
        self.observers: list[BrokerSseObserver] = []
        self.tracked_child_pids: set[int] = set()

    async def start(self) -> tuple[CrashWorkerProcess, str]:
        await self.broker.start()
        await self.daemon.start()
        worker = await self.spawn_worker(connect_daemon=True)
        session_id = await self.broker.create_session()
        await self.broker.bind_runner(session_id, worker.runner_id)
        return worker, session_id

    async def spawn_worker(self, *, connect_daemon: bool = True) -> CrashWorkerProcess:
        worker = CrashWorkerProcess(
            broker_base_url=self.broker.base_url,
            broker_ws_url=self.broker.ws_tunnel_url(
                CrashWorkerProcess(
                    broker_base_url=self.broker.base_url,
                    broker_ws_url="",
                    runner_token=self.token,
                    cwd=self.cwd,
                ).runner_id
            ),
            runner_token=self.token,
            cwd=self.cwd,
        )
        await worker.start()
        self.workers.append(worker)
        await worker.send_cmd("connect_tunnel")
        if connect_daemon:
            await worker.send_cmd(
                "connect_daemon",
                socket_path=str(self.daemon.socket_path),
                token_path=str(self.daemon.token_path),
            )
        return worker

    async def open_sse(self, session_id: str) -> BrokerSseObserver:
        observer = await self.broker.open_sse_observer(session_id)
        self.observers.append(observer)
        return observer

    def track_child(self, child_pid: int | None) -> int:
        assert isinstance(child_pid, int) and child_pid > 1
        self.tracked_child_pids.add(child_pid)
        return child_pid

    async def k2_kill_daemon_and_verify_reap(self, child_pid: int) -> None:
        """Stop child so it survives stdin EOF, SIGKILL daemon, restart daemon, verify reap."""
        self.track_child(child_pid)
        # Freeze child with SIGSTOP so it cannot exit on stdin EOF when daemon dies;
        # this deterministically proves restarted omg-harnessd's OrphanReaper sends SIGKILL.
        os.kill(child_pid, signal.SIGSTOP)
        await self.daemon.sigkill_and_wait()
        assert is_pid_alive(child_pid), "Stopped child must survive daemon SIGKILL until reaped"
        stale_records = self.daemon.provider_process_files()
        assert len(stale_records) >= 1, "Expected dead daemon ownership records before restart"

        await self.daemon.start()
        assert not is_pid_alive(child_pid), (
            f"OrphanReaper failed to reap surviving fake-harness-child pid={child_pid} "
            f"(state={pid_proc_state(child_pid)!r})"
        )
        # Only the new daemon's own owner record should remain; dead daemon records are gone.
        remaining_owners = {
            json.loads(p.read_text(encoding="utf-8"))["owner"]["pid"]
            for p in self.daemon.provider_process_files()
        }
        assert remaining_owners == {self.daemon.pid}

    async def cleanup(self) -> None:
        for observer in self.observers:
            with contextlib.suppress(Exception):
                await observer.close()
        for worker in self.workers:
            with contextlib.suppress(Exception):
                await worker.stop()
        with contextlib.suppress(Exception):
            await self.daemon.stop()
        with contextlib.suppress(Exception):
            await self.broker.stop()
        for pid in list(self.tracked_child_pids):
            if is_pid_alive(pid):
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
        shutil.rmtree(self.root, ignore_errors=True)


@pytest.fixture()
async def crash_stack(request: pytest.FixtureRequest) -> AsyncIterator[_CrashStack]:
    """Per-test isolated real broker + daemon + worker stack with strict teardown."""
    root = make_short_temp_dir("omg-m1-")
    token = f"m1-crash-token-{request.node.name}"
    stack = _CrashStack(root, token)
    try:
        yield stack
    finally:
        await stack.cleanup()


# =============================================================================
# K1: Python runner SIGKILL
# =============================================================================


async def test_k1_python_sigkill_c1_stream(crash_stack: _CrashStack) -> None:
    """K1 x C1: Python SIGKILL mid-stream replays strictly seq > ackFloor with zero loss/dups."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    # Turn 1 commits cleanly and advances ackFloor.
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="turn-1",
        input_items=_fake_script(
            [
                {"op": "delta", "delta": "hello "},
                _msg_item("c1-k1-item-1", "committed-item-1", response_id="resp-1"),
            ]
        ),
    )
    t1_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=3,
    )
    floor_after_t1 = t1_settled["acked_floor"]
    assert floor_after_t1 >= 3
    assert crash_stack.daemon.read_ack_floor(sid) == floor_after_t1
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["committed-item-1"]

    # Turn 2: hold broker sends so journal fsyncs item-2 + turn.done, then SIGKILL Python.
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
        prompt="turn-2",
        input_items=_fake_script(
            [
                {"op": "delta", "delta": "world "},
                _msg_item("c1-k1-item-2", "committed-item-2", response_id="resp-2"),
            ]
        ),
    )
    await w1.wait_milestone("after_event:turn.done")
    assert len(crash_stack.broker.sqlite_items(sid)) == 1
    assert crash_stack.daemon.read_ack_floor(sid) == floor_after_t1

    # Real SIGKILL of Python runner worker while omg-harnessd + child stay alive.
    await w1.sigkill_and_wait()

    # Fresh Python worker attaches at floor_after_t1 and drains strictly seq > floor_after_t1.
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=floor_after_t1)
    assert attached["reattached"] is True
    assert attached["exited"] is False
    latest_seq = attached["latest_seq"]
    assert latest_seq > floor_after_t1

    t2_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=latest_seq,
    )
    replayed_seqs = [ev["seq"] for ev in t2_settled["seen_events"]]
    assert replayed_seqs and all(seq > floor_after_t1 for seq in replayed_seqs)

    items = crash_stack.broker.sqlite_items(sid)
    assert _extract_texts(items) == ["committed-item-1", "committed-item-2"]
    assert crash_stack.daemon.read_ack_floor(sid) == latest_seq


async def test_k1_python_sigkill_c2_usage_budget(crash_stack: _CrashStack) -> None:
    """K1 x C2: Python SIGKILL mid-usage replays monotonic cost & enforces session_cost_budget."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(opened["child_pid"])

    # Turn 1 commits $0.60 usage.
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="usage-1",
        input_items=_fake_script(
            [
                {
                    "op": "usage",
                    "model": "fake-model",
                    "input_tokens": 100,
                    "output_tokens": 50,
                    "cost_usd": 0.60,
                    "turn_edge_id": "k1-c2-u1",
                }
            ]
        ),
    )
    t1_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=2,
    )
    floor_after_t1 = t1_settled["acked_floor"]
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(0.60)

    # Turn 2 pushes cumulative cost to $1.25 (> $1.00 budget); kill Python before broker commit.
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
        prompt="usage-2",
        input_items=_fake_script(
            [
                {
                    "op": "usage",
                    "model": "fake-model",
                    "input_tokens": 150,
                    "output_tokens": 70,
                    "cost_usd": 0.65,
                    "turn_edge_id": "k1-c2-u2",
                }
            ]
        ),
    )
    await w1.wait_milestone("after_event:turn.done")
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(0.60)

    await w1.sigkill_and_wait()

    # Fresh Python worker attaches with session_cost_budget ($1.00 cap on fake-model).
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="cost_budget",
        max_cost_usd=1.00,
        expensive_models=["fake-model"],
    )
    attached = await w2.send_cmd(
        "attach_session",
        session_id=sid,
        ack_floor=floor_after_t1,
        native_usage_baseline={
            "model": "fake-model",
            "input_tokens": 100,
            "output_tokens": 50,
            "cost_usd": 0.60,
            "usage_seq": 1,
        },
    )
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )
    usage = crash_stack.broker.sqlite_session_usage(sid)
    assert usage["total_cost_usd"] == pytest.approx(1.25)
    assert usage["input_tokens"] == 250
    assert usage["output_tokens"] == 120
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(1.25)

    # Turn 3 tries a gated tool call — cost_budget MUST deny because $1.25 >= $1.00.
    await w2.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t3",
        prompt="over-budget-tool",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k1_c2_budget",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "expensive_tool", "model": "fake-model"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("k1-c2-should-not-run", "MUST_NOT_EXECUTE", response_id="resp-3"),
            ]
        ),
    )
    t3_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=attached["latest_seq"] + 3,
    )
    assert any(
        v["evaluation_id"] == "eval_k1_c2_budget" and v["action"] == "POLICY_ACTION_DENY"
        for v in t3_settled["policy_verdicts"]
    )
    assert "MUST_NOT_EXECUTE" not in _extract_texts(crash_stack.broker.sqlite_items(sid))


async def test_k1_python_sigkill_c3_approval(crash_stack: _CrashStack) -> None:
    """K1 x C3: Python SIGKILL while approval parked recovers cached verdict with 1 card."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    elicit_id = _elicitation_id("k1-c3-approval")
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="approval-turn",
        input_items=_fake_script(
            [
                {
                    "op": "approval",
                    "elicitation_id": elicit_id,
                    "params": {"tool": "deploy_prod", "env": "staging"},
                    "emit_verdict_item": False,
                },
                _msg_item("c3-k1-post-approval", "approved-execution-done", response_id="resp-1"),
            ]
        ),
    )

    # Wait until real omnigentd has published the approval card on SSE.
    await sse.wait_for(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        ),
        count=1,
    )

    # Real SIGKILL of Python runner while approval is parked on broker!
    await w1.sigkill_and_wait()

    # Human resolves the card on real omnigentd while Python is dead (cached in broker early map).
    await crash_stack.broker.resolve_elicitation(sid, elicit_id, action="accept")

    # Fresh Python worker attaches -> re-posts exact (elicitation_id, request_digest) ->
    # hits omnigentd cached early verdict with ZERO duplicate card and delivers once to child.
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    assert any(a["elicitation_id"] == elicit_id for a in attached["open_approvals"])

    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["approval.verdict_applied", "turn.item", "turn.done"],
        min_ack_floor=4,
    )

    cards = sse.matching(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        )
    )
    assert len(cards) == 1, f"Expected exactly 1 approval card, got {len(cards)}"

    journal = crash_stack.daemon.read_journal_records(sid)
    applied_records = [r for r in journal if r["kind"] == "approval.verdict_applied"]
    assert len(applied_records) == 1
    assert applied_records[0]["event"]["action"] == "accept"
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["approved-execution-done"]


async def test_k1_python_sigkill_c4_fail_closed_policy(crash_stack: _CrashStack) -> None:
    """K1 x C4: Python SIGKILL during PHASE_TOOL_CALL fails CLOSED and blocks gated tool."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd("configure_policy", mode="hang")
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="policy-turn",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k1_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "rm_rf"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("c4-k1-gated-tool", "GATED_TOOL_EXECUTED", response_id="resp-1"),
            ]
        ),
    )
    await w1.wait_milestone("policy_evaluator_parked")

    # SIGKILL Python while policy.evaluate is in-flight -> omg-harnessd fails CLOSED immediately.
    await w1.sigkill_and_wait()

    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=3,
    )

    verdict_events = [
        ev["event"] for ev in settled["seen_events"] if ev["type"] == "policy.verdict_applied"
    ]
    assert len(verdict_events) == 1
    assert verdict_events[0]["action"] == "POLICY_ACTION_DENY"
    assert verdict_events[0].get("fail_closed") is True
    assert crash_stack.broker.sqlite_items(sid) == []
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"


async def test_k1_python_sigkill_c5_cancel_done(crash_stack: _CrashStack) -> None:
    """K1 x C5: Python SIGKILL after turn.cancelled fsync replays terminal status once."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="cancel-turn",
        input_items=_fake_script(
            [
                {"op": "status", "status": "running", "turn_edge_id": "k1-c5-running"},
                {"op": "wait_cancel"},
            ]
        ),
    )
    running_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.status"],
        min_ack_floor=1,
    )
    running_floor = running_settled["acked_floor"]
    assert crash_stack.broker.sqlite_live_status(sid) == "running"

    # Hold broker sends so turn.cancelled fsyncs in omg-harnessd, then SIGKILL Python before ack.
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd(
        "arm_breakpoint", kind="after_event", event_type="turn.cancelled", pause=True
    )
    await w1.send_cmd("cancel_turn", session_id=sid, turn_id="t1", reason="user_cancel")
    await w1.wait_milestone("after_event:turn.cancelled")
    assert crash_stack.broker.sqlite_live_status(sid) == "running"

    await w1.sigkill_and_wait()

    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=running_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
    )

    assert crash_stack.broker.sqlite_live_status(sid) == "idle"
    idle_events = sse.matching(
        lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle"
    )
    assert len(idle_events) == 1
    assert any(
        val == f"cancel:{sid}:t1" for _, val in crash_stack.broker.sqlite_turn_edge_labels(sid)
    )


# =============================================================================
# K2: omg-harnessd daemon SIGKILL (+ OrphanReaper + MAX_PROCESS_LOSS = 3)
# =============================================================================


async def test_k2_daemon_sigkill_c1_stream(crash_stack: _CrashStack) -> None:
    """K2 x C1: Daemon SIGKILL reaps child via OrphanReaper and enforces MAX_PROCESS_LOSS=3."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    child_pid = crash_stack.track_child(opened["child_pid"])

    # Turn 1 commits cleanly to chat.db.
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="turn-1",
        input_items=_fake_script(
            [
                {"op": "delta", "delta": "part-1 "},
                _msg_item("c1-k2-item-1", "persisted-before-daemon-kill", response_id="resp-1"),
            ]
        ),
    )
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=3,
    )
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["persisted-before-daemon-kill"]

    # Drive 3 real daemon SIGKILL crashes mid-stream to verify OrphanReaper + MAX_PROCESS_LOSS=3.
    for loss_idx in range(1, MAX_PROCESS_LOSS + 1):
        await w1.send_cmd(
            "start_turn",
            session_id=sid,
            turn_id=f"loss-turn-{loss_idx}",
            prompt="mid-stream",
            input_items=_fake_script(
                [
                    {"op": "status", "status": "running"},
                    {"op": "delta", "delta": f"streaming-before-kill-{loss_idx}"},
                    {"op": "wait_cancel"},
                ]
            ),
        )
        await w1.send_cmd(
            "wait_settled",
            session_id=sid,
            expect_event_types=["turn.status"],
            min_event_count=loss_idx,
        )

        # SIGSTOP child + SIGKILL omg-harnessd + restart + prove OrphanReaper reaped child.
        await crash_stack.k2_kill_daemon_and_verify_reap(child_pid)

        # Reconnect Python worker to restarted omg-harnessd and run startup reconciliation.
        await w1.send_cmd(
            "connect_daemon",
            socket_path=str(crash_stack.daemon.socket_path),
            token_path=str(crash_stack.daemon.token_path),
        )
        reconciled = await w1.send_cmd(
            "reconcile",
            known_sessions=[{"session_id": sid, "status": "running"}],
        )
        orphans = [o for o in reconciled["orphaned_sessions"] if o["session_id"] == sid]
        assert len(orphans) == 1
        assert orphans[0]["process_loss_count"] == loss_idx

        # Cold-resume session on restarted daemon.
        reopened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
        child_pid = crash_stack.track_child(reopened["child_pid"])
        assert reopened["process_loss_count"] == loss_idx

    # At processLossCount == MAX_PROCESS_LOSS (3), auto-continuing a new turn MUST be refused.
    with pytest.raises(WorkerCommandError) as exc_info:
        await w1.send_cmd(
            "start_turn",
            session_id=sid,
            turn_id="turn-after-cap",
            prompt="should-be-refused",
        )
    assert exc_info.value.error_code == RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED

    # Committed item from Turn 1 remains intact with zero duplicates.
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["persisted-before-daemon-kill"]


async def test_k2_daemon_sigkill_c2_usage_budget(crash_stack: _CrashStack) -> None:
    """K2 x C2: Daemon SIGKILL reconciles vendor usage (max) and enforces session_cost_budget."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    child_pid = crash_stack.track_child(opened["child_pid"])

    # Turn 1 commits $0.40 usage to chat.db.
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="usage-1",
        input_items=_fake_script(
            [
                {
                    "op": "usage",
                    "model": "fake-model",
                    "input_tokens": 100,
                    "output_tokens": 40,
                    "cost_usd": 0.40,
                    "turn_edge_id": "k2-c2-u1",
                }
            ]
        ),
    )
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=2,
    )
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(0.40)

    # Turn 2 writes higher vendor usage ($1.50) to vendor-usage.json without emitting usage.report,
    # then emits a status event so we know vendor-usage.json is fsync'd before killing daemon.
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.status")
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
        prompt="unreported-vendor-usage",
        input_items=_fake_script(
            [
                {
                    "op": "write_vendor_usage",
                    "model": "fake-model",
                    "input_tokens": 300,
                    "output_tokens": 150,
                    "cost_usd": 1.50,
                    "cumulative": True,
                },
                {"op": "status", "status": "running", "turn_edge_id": "k2-c2-t2-running"},
                {"op": "wait_cancel"},
            ]
        ),
    )
    await w1.wait_milestone("after_event:turn.status")
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(0.40)

    # Kill daemon while child is live -> restart -> OrphanReaper reaps surviving child.
    await crash_stack.k2_kill_daemon_and_verify_reap(child_pid)

    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(crash_stack.daemon.socket_path),
        token_path=str(crash_stack.daemon.token_path),
    )
    await w1.send_cmd(
        "configure_policy",
        mode="cost_budget",
        max_cost_usd=1.00,
        expensive_models=["fake-model"],
    )
    reconciled = await w1.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1

    # Cold-resume: open_session reconciles max(vendor=1.50, journal=0.40, baseline=0.40) = 1.50.
    reopened = await w1.send_cmd(
        "open_session",
        session_id=sid,
        cwd=str(crash_stack.cwd),
        model="fake-model",
        native_usage_baseline={
            "model": "fake-model",
            "input_tokens": 100,
            "output_tokens": 40,
            "cost_usd": 0.40,
            "usage_seq": 1,
        },
    )
    crash_stack.track_child(reopened["child_pid"])
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report"],
        min_ack_floor=reopened["latest_seq"],
    )

    usage = crash_stack.broker.sqlite_session_usage(sid)
    assert usage["total_cost_usd"] == pytest.approx(1.50)
    assert usage["input_tokens"] == 300
    assert usage["output_tokens"] == 150
    # Only the $1.10 delta was added to user_daily_cost (zero double counting!).
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(1.50)

    # Next gated tool call is DENIED by session_cost_budget because $1.50 >= $1.00.
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t3",
        prompt="budget-breach-check",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k2_c2_budget",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "expensive_tool", "model": "fake-model"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("k2-c2-blocked", "MUST_NOT_EXECUTE", response_id="resp-3"),
            ]
        ),
    )
    t3_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=reopened["latest_seq"] + 3,
    )
    assert any(
        v["evaluation_id"] == "eval_k2_c2_budget" and v["action"] == "POLICY_ACTION_DENY"
        for v in t3_settled["policy_verdicts"]
    )
    assert "MUST_NOT_EXECUTE" not in _extract_texts(crash_stack.broker.sqlite_items(sid))


async def test_k2_daemon_sigkill_c3_approval(crash_stack: _CrashStack) -> None:
    """K2 x C3: Daemon SIGKILL reaps child & settles orphaned approval card cleanly."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    child_pid = crash_stack.track_child(opened["child_pid"])

    elicit_id = _elicitation_id("k2-c3-orphan-approval")
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="approval-orphan",
        input_items=_fake_script(
            [
                {
                    "op": "approval",
                    "elicitation_id": elicit_id,
                    "params": {"tool": "delete_table"},
                    "emit_verdict_item": False,
                },
                _msg_item("c3-k2-should-not-run", "MUST_NOT_RUN", response_id="resp-1"),
            ]
        ),
    )
    await sse.wait_for(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        ),
        count=1,
    )
    before_kill = await crash_stack.broker.get_elicitation(sid, elicit_id)
    assert before_kill["status"] == "pending"

    # Kill daemon while approval is open -> restart -> OrphanReaper reaps surviving child.
    await crash_stack.k2_kill_daemon_and_verify_reap(child_pid)

    # Reconnect and reconcile: daemon cancels orphaned approval & bridge cancels broker card.
    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(crash_stack.daemon.socket_path),
        token_path=str(crash_stack.daemon.token_path),
    )
    reconciled = await w1.send_cmd(
        "reconcile",
        known_sessions=[
            {
                "session_id": sid,
                "status": "running",
                "pending_elicitation_ids": [elicit_id],
            }
        ],
    )
    orphans = [o for o in reconciled["orphaned_sessions"] if o["session_id"] == sid]
    assert len(orphans) == 1
    assert orphans[0]["process_loss_count"] == 1
    assert elicit_id in orphans[0]["cancelled_elicitation_ids"]

    # Broker card is resolved (no lingering pending approval) and gated tool never ran.
    after_reconcile = await crash_stack.broker.get_elicitation(sid, elicit_id)
    assert after_reconcile["status"] == "resolved"
    assert crash_stack.broker.sqlite_items(sid) == []
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"


async def test_k2_daemon_sigkill_c4_fail_closed_policy(crash_stack: _CrashStack) -> None:
    """K2 x C4: Daemon SIGKILL mid-policy reaps child & reconciles PHASE_TOOL_CALL fail-closed."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    child_pid = crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd("configure_policy", mode="hang")
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="policy-k2",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k2_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "drop_db"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("c4-k2-gated-tool", "GATED_TOOL_EXECUTED", response_id="resp-1"),
            ]
        ),
    )
    await w1.wait_milestone("policy_evaluator_parked")

    await crash_stack.k2_kill_daemon_and_verify_reap(child_pid)

    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(crash_stack.daemon.socket_path),
        token_path=str(crash_stack.daemon.token_path),
    )
    reconciled = await w1.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1

    journal = crash_stack.daemon.read_journal_records(sid)
    verdicts = [r["event"] for r in journal if r["kind"] == "policy.verdict_applied"]
    assert len(verdicts) == 1
    assert verdicts[0]["evaluation_id"] == "eval_k2_c4"
    assert verdicts[0]["action"] == "POLICY_ACTION_DENY"
    assert verdicts[0].get("fail_closed") is True
    assert crash_stack.broker.sqlite_items(sid) == []
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"


async def test_k2_daemon_sigkill_c5_cancel_done(crash_stack: _CrashStack) -> None:
    """K2 x C5: Daemon SIGKILL mid-turn settles orphan failed, then cold-resume completes idle."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    child_pid = crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="active-turn",
        input_items=_fake_script(
            [
                {"op": "status", "status": "running", "turn_edge_id": "k2-c5-running"},
                {"op": "wait_cancel"},
            ]
        ),
    )
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.status"],
        min_ack_floor=1,
    )
    assert crash_stack.broker.sqlite_live_status(sid) == "running"

    await crash_stack.k2_kill_daemon_and_verify_reap(child_pid)

    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(crash_stack.daemon.socket_path),
        token_path=str(crash_stack.daemon.token_path),
    )
    reconciled = await w1.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"

    # Cold-resume & complete a fresh turn -> status cleanly transitions running -> idle.
    reopened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(reopened["child_pid"])
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
        prompt="recovery-turn",
        input_items=_fake_script(
            [
                {"op": "status", "status": "running", "turn_edge_id": "k2-c5-t2-run"},
                {"op": "done", "turn_edge_id": "k2-c5-t2-done"},
            ]
        ),
    )
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.done"],
        min_ack_floor=reopened["latest_seq"] + 2,
    )
    assert crash_stack.broker.sqlite_live_status(sid) == "idle"


# =============================================================================
# K3: Both Python + omg-harnessd SIGKILL post-fsync / pre-broker-Ack
# =============================================================================


async def test_k3_both_sigkill_post_fsync_pre_ack_c1_stream(crash_stack: _CrashStack) -> None:
    """K3 x C1: Both killed post-fsync / pre-broker-Ack replays journal with zero loss."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k3-stream",
        input_items=_fake_script(
            [
                {"op": "delta", "delta": "chunk-a "},
                _msg_item("c1-k3-item-1", "durable-item-1", response_id="resp-1"),
                _msg_item("c1-k3-item-2", "durable-item-2", response_id="resp-1"),
            ]
        ),
    )
    await w1.wait_milestone("after_event:turn.done")

    # Verify journal.ndjson has both items + turn.done fsync'd, while chat.db still has 0 items.
    journal = crash_stack.daemon.read_journal_records(sid)
    assert sum(1 for r in journal if r["kind"] == "turn.item") == 2
    assert crash_stack.broker.sqlite_items(sid) == []
    assert crash_stack.daemon.read_ack_floor(sid) == 0

    # Real SIGKILL of BOTH Python worker AND omg-harnessd!
    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    # Restart BOTH omg-harnessd and fresh Python worker, replay from ackFloor=0.
    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )

    items = crash_stack.broker.sqlite_items(sid)
    assert _extract_texts(items) == ["durable-item-1", "durable-item-2"]
    assert crash_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


async def test_k3_both_sigkill_post_fsync_pre_ack_c2_usage_budget(
    crash_stack: _CrashStack,
) -> None:
    """K3 x C2: Baseline-dominant 3-way max(vendor=0.40, journal=0.60, baseline=1.50) & budget."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k3-usage-baseline-dominant",
        input_items=_fake_script(
            [
                {
                    "op": "write_vendor_usage",
                    "model": "fake-model",
                    "input_tokens": 100,
                    "output_tokens": 40,
                    "cost_usd": 0.40,
                    "cumulative": True,
                },
                {
                    "op": "usage",
                    "model": "fake-model",
                    "input_tokens": 150,
                    "output_tokens": 60,
                    "cost_usd": 0.60,
                    "cumulative": True,
                    "write_vendor_file": False,
                    "turn_edge_id": "k3-c2-u1",
                },
            ]
        ),
    )
    await w1.wait_milestone("after_event:turn.done")

    vendor_path = crash_stack.daemon.session_dir(sid) / "vendor-usage.json"
    vendor_payload = json.loads(vendor_path.read_text(encoding="utf-8"))
    assert vendor_payload["fake-model"]["cost_usd"] == pytest.approx(0.40)
    journal_usage_records = [
        r for r in crash_stack.daemon.read_journal_records(sid) if r["kind"] == "usage.report"
    ]
    assert len(journal_usage_records) == 1
    assert journal_usage_records[0]["event"]["cost_usd"] == pytest.approx(0.60)
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(0.0)

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="cost_budget",
        max_cost_usd=1.00,
        expensive_models=["fake-model"],
    )
    # Three-way reconciliation where native_usage_baseline ($1.50) dominates BOTH
    # vendor ($0.40) and journal ($0.60); $1.50 >= $1.00 budget while $0.40/$0.60 would not.
    attached = await w2.send_cmd(
        "attach_session",
        session_id=sid,
        ack_floor=0,
        native_usage_baseline={
            "model": "fake-model",
            "input_tokens": 350,
            "output_tokens": 140,
            "cost_usd": 1.50,
            "usage_seq": 2,
        },
    )
    assert attached["reconciled_usage"] is not None
    assert attached["reconciled_usage"]["cost_usd"] == pytest.approx(1.50)
    assert attached["reconciled_usage"]["input_tokens"] == 350
    assert attached["reconciled_usage"]["output_tokens"] == 140
    meta_usage = crash_stack.daemon.read_meta(sid)["usage_by_model"]["fake-model"]
    assert meta_usage["cost_usd"] == pytest.approx(1.50)

    settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )
    # Journal's $0.60 report replayed to chat.db without regressing bridge/daemon $1.50 baseline.
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(0.60)
    assert settled["last_usage"] is not None
    assert settled["last_usage"]["cost_usd"] == pytest.approx(1.50)
    assert settled["last_usage"]["input_tokens"] == 350
    assert settled["last_usage"]["output_tokens"] == 140

    # Cold-resume fresh child and verify budget breach is DENIED at $1.50 >= $1.00
    # (both vendor $0.40 and journal $0.60 are below $1.00, proving baseline dominated!).
    reopened = await w2.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(reopened["child_pid"])
    await w2.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
        prompt="budget-deny-baseline",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k3_c2_budget",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "expensive_tool", "model": "fake-model"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("k3-c2-blocked", "MUST_NOT_EXECUTE", response_id="resp-2"),
            ]
        ),
    )
    t2_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=reopened["latest_seq"] + 3,
    )
    matching_verdicts = [
        v for v in t2_settled["policy_verdicts"] if v["evaluation_id"] == "eval_k3_c2_budget"
    ]
    assert len(matching_verdicts) == 1
    assert matching_verdicts[0]["action"] == "POLICY_ACTION_DENY"
    assert matching_verdicts[0]["total_cost_usd"] == pytest.approx(1.50)
    assert "MUST_NOT_EXECUTE" not in _extract_texts(crash_stack.broker.sqlite_items(sid))


async def test_k3_both_sigkill_post_fsync_pre_ack_c3_approval(crash_stack: _CrashStack) -> None:
    """K3 x C3: Both killed post-verdict-fsync / pre-broker-Ack recovers with 1 card & 1 item."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    elicit_id = _elicitation_id("k3-c3-approval")
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k3-approval",
        input_items=_fake_script(
            [
                {
                    "op": "approval",
                    "elicitation_id": elicit_id,
                    "params": {"tool": "run_migration"},
                    "emit_verdict_item": False,
                },
                _msg_item("c3-k3-post-approval", "migration-succeeded", response_id="resp-1"),
            ]
        ),
    )

    await sse.wait_for(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        ),
        count=1,
    )
    await crash_stack.broker.resolve_elicitation(sid, elicit_id, action="accept")
    await w1.wait_milestone("after_event:turn.done")

    # Journal has approval.verdict + approval.verdict_applied + turn.item + turn.done fsync'd,
    # while chat.db still has 0 items because broker sends were held.
    journal_kinds = [r["kind"] for r in crash_stack.daemon.read_journal_records(sid)]
    assert "approval.verdict" in journal_kinds
    assert "approval.verdict_applied" in journal_kinds
    assert "turn.item" in journal_kinds
    assert crash_stack.broker.sqlite_items(sid) == []

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    assert attached["open_approvals"] == []

    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["approval.verdict_applied", "turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )

    cards = sse.matching(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        )
    )
    assert len(cards) == 1
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["migration-succeeded"]


async def test_k3_both_sigkill_post_fsync_pre_ack_c4_fail_closed_policy(
    crash_stack: _CrashStack,
) -> None:
    """K3 x C4: Both killed post-deny-fsync / pre-broker-Ack replays fail-closed status."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    # Policy evaluator raises -> bridge falls back fail-closed (DENY) for PHASE_TOOL_CALL.
    await w1.send_cmd("configure_policy", mode="raise")
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k3-policy",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k3_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "dangerous_exec"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("c4-k3-gated-tool", "GATED_TOOL_EXECUTED", response_id="resp-1"),
            ]
        ),
    )
    await w1.wait_milestone("after_event:turn.done")

    journal = crash_stack.daemon.read_journal_records(sid)
    verdicts = [r["event"] for r in journal if r["kind"] == "policy.verdict_applied"]
    assert len(verdicts) == 1 and verdicts[0]["action"] == "POLICY_ACTION_DENY"
    assert crash_stack.broker.sqlite_live_status(sid) != "failed"

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )

    assert crash_stack.broker.sqlite_items(sid) == []
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"


async def test_k3_both_sigkill_post_fsync_pre_ack_c5_cancel_done(
    crash_stack: _CrashStack,
) -> None:
    """K3 x C5: Both killed post-cancel-fsync / pre-broker-Ack replays terminal status cleanly."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k3-cancel",
        input_items=_fake_script(
            [
                {"op": "status", "status": "running", "turn_edge_id": "k3-c5-running"},
                {"op": "wait_cancel"},
            ]
        ),
    )
    running_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.status"],
        min_ack_floor=1,
    )
    running_floor = running_settled["acked_floor"]
    assert crash_stack.broker.sqlite_live_status(sid) == "running"

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd(
        "arm_breakpoint", kind="after_event", event_type="turn.cancelled", pause=True
    )
    await w1.send_cmd("cancel_turn", session_id=sid, turn_id="t1", reason="k3_user_cancel")
    await w1.wait_milestone("after_event:turn.cancelled")
    assert crash_stack.broker.sqlite_live_status(sid) == "running"

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=running_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
    )

    assert crash_stack.broker.sqlite_live_status(sid) == "idle"
    idle_events = sse.matching(
        lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle"
    )
    assert len(idle_events) == 1
    assert any(
        val == f"cancel:{sid}:t1" for _, val in crash_stack.broker.sqlite_turn_edge_labels(sid)
    )


# =============================================================================
# K4: Both Python + omg-harnessd SIGKILL post-omg-store-commit / pre-ackFloor
# =============================================================================


async def test_k4_both_sigkill_post_commit_pre_ack_floor_c1_stream(
    crash_stack: _CrashStack,
) -> None:
    """K4 x C1: Replay after broker commit produces ZERO duplicate items in chat.db."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    # Freeze right BEFORE session.ack advances past seq 2 (after turn.item commits to SQLite!).
    # Also wait for turn.done arrival so journal.ndjson has durably fsync'd turn.item + turn.done.
    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=2)
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=False)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k4-stream",
        input_items=_fake_script(
            [
                {"op": "delta", "delta": "streamed "},
                _msg_item("c1-k4-item-1", "deduped-stream-item", response_id="resp-1"),
            ]
        ),
    )
    milestone = await w1.wait_milestone("post_commit_pre_ack_floor")
    await w1.wait_milestone("after_event:turn.done")
    target_floor = milestone["target_ack_floor"]
    assert target_floor >= 2
    # Broker SQLite ALREADY committed the item, while ack_floor.json has NOT advanced past 1!
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["deduped-stream-item"]
    assert crash_stack.daemon.read_ack_floor(sid) < target_floor

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    # Restart BOTH -> replay from stale ack_floor -> broker deduplicates by source_id.
    stale_floor = crash_stack.daemon.read_ack_floor(sid)
    assert stale_floor < 2
    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )

    items = crash_stack.broker.sqlite_items(sid)
    assert len(items) == 1
    assert _extract_texts(items) == ["deduped-stream-item"]
    assert crash_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


async def test_k4_both_sigkill_post_commit_pre_ack_floor_c2_usage_budget(
    crash_stack: _CrashStack,
) -> None:
    """K4 x C2: Replay after usage commit produces ZERO duplicate daily-cost increments."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=1)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k4-usage",
        input_items=_fake_script(
            [
                {
                    "op": "usage",
                    "model": "fake-model",
                    "input_tokens": 200,
                    "output_tokens": 80,
                    "cost_usd": 1.20,
                    "turn_edge_id": "k4-c2-u1",
                }
            ]
        ),
    )
    await w1.wait_milestone("post_commit_pre_ack_floor")
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(1.20)
    assert crash_stack.daemon.read_ack_floor(sid) == 0

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="cost_budget",
        max_cost_usd=1.00,
        expensive_models=["fake-model"],
    )
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )

    # ZERO duplicate daily-cost increment and strictly monotonic token totals!
    assert crash_stack.broker.sqlite_daily_cost() == pytest.approx(1.20)
    usage = crash_stack.broker.sqlite_session_usage(sid)
    assert usage["total_cost_usd"] == pytest.approx(1.20)
    assert usage["input_tokens"] == 200
    assert usage["output_tokens"] == 80
    usage_sse = sse.matching(lambda ev: ev.get("type") == "session.usage")
    assert len(usage_sse) == 1

    # Cold-resume fresh child and confirm budget breach is enforced cleanly ($1.20 >= $1.00).
    reopened = await w2.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(reopened["child_pid"])
    await w2.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
        prompt="k4-budget-check",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k4_c2_budget",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "expensive_tool", "model": "fake-model"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("k4-c2-blocked", "MUST_NOT_EXECUTE", response_id="resp-2"),
            ]
        ),
    )
    t2_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=reopened["latest_seq"] + 3,
    )
    assert any(
        v["evaluation_id"] == "eval_k4_c2_budget" and v["action"] == "POLICY_ACTION_DENY"
        for v in t2_settled["policy_verdicts"]
    )
    assert "MUST_NOT_EXECUTE" not in _extract_texts(crash_stack.broker.sqlite_items(sid))


async def test_k4_both_sigkill_post_commit_pre_ack_floor_c3_approval(
    crash_stack: _CrashStack,
) -> None:
    """K4 x C3: Replay after approval commit produces ZERO duplicate cards, verdicts, or items."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    elicit_id = _elicitation_id("k4-c3-approval")
    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=4)
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=False)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k4-approval",
        input_items=_fake_script(
            [
                {
                    "op": "approval",
                    "elicitation_id": elicit_id,
                    "params": {"tool": "deploy_canary"},
                    "emit_verdict_item": False,
                },
                _msg_item("c3-k4-post-approval", "canary-deployed-once", response_id="resp-1"),
            ]
        ),
    )

    await sse.wait_for(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        ),
        count=1,
    )
    await crash_stack.broker.resolve_elicitation(sid, elicit_id, action="accept")
    await w1.wait_milestone("post_commit_pre_ack_floor")
    await w1.wait_milestone("after_event:turn.done")

    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["canary-deployed-once"]
    assert crash_stack.daemon.read_ack_floor(sid) == 0

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["approval.verdict_applied", "turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )

    cards = sse.matching(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        )
    )
    assert len(cards) == 1
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["canary-deployed-once"]
    applied_records = [
        r
        for r in crash_stack.daemon.read_journal_records(sid)
        if r["kind"] == "approval.verdict_applied"
    ]
    assert len(applied_records) == 1


async def test_k4_both_sigkill_post_commit_pre_ack_floor_c4_fail_closed_policy(
    crash_stack: _CrashStack,
) -> None:
    """K4 x C4: Replay after fail-closed policy commit keeps tool blocked with 1 status."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd("configure_policy", mode="raise")
    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=4)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k4-policy",
        input_items=_fake_script(
            [
                {
                    "op": "policy",
                    "evaluation_id": "eval_k4_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "forbidden_tool"},
                    "emit_verdict_item": False,
                    "fail_on_deny": True,
                },
                _msg_item("c4-k4-gated-tool", "GATED_TOOL_EXECUTED", response_id="resp-1"),
            ]
        ),
    )
    await w1.wait_milestone("post_commit_pre_ack_floor")
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"
    assert crash_stack.daemon.read_ack_floor(sid) == 0

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=attached["latest_seq"],
    )

    assert crash_stack.broker.sqlite_items(sid) == []
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"
    failed_events = sse.matching(
        lambda ev: ev.get("type") == "session.status" and ev.get("status") == "failed"
    )
    assert len(failed_events) == 1


async def test_k4_both_sigkill_post_commit_pre_ack_floor_c5_cancel_done(
    crash_stack: _CrashStack,
) -> None:
    """K4 x C5: Replay after cancel commit produces ZERO duplicate terminal transitions."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k4-cancel",
        input_items=_fake_script(
            [
                {"op": "status", "status": "running", "turn_edge_id": "k4-c5-running"},
                {"op": "wait_cancel"},
            ]
        ),
    )
    running_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.status"],
        min_ack_floor=1,
    )
    running_floor = running_settled["acked_floor"]
    assert crash_stack.broker.sqlite_live_status(sid) == "running"

    # Freeze right BEFORE session.ack advances past running_floor (after broker committed idle!).
    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=running_floor + 1)
    await w1.send_cmd("cancel_turn", session_id=sid, turn_id="t1", reason="k4_user_cancel")
    await w1.wait_milestone("post_commit_pre_ack_floor")

    assert crash_stack.broker.sqlite_live_status(sid) == "idle"
    assert crash_stack.daemon.read_ack_floor(sid) == running_floor
    assert (
        len(
            sse.matching(
                lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle"
            )
        )
        == 1
    )

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=running_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
    )

    assert crash_stack.broker.sqlite_live_status(sid) == "idle"
    idle_events = sse.matching(
        lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle"
    )
    assert len(idle_events) == 1, f"Expected 1 terminal status event, got {len(idle_events)}"
    cancel_edges = [
        val
        for _, val in crash_stack.broker.sqlite_turn_edge_labels(sid)
        if val == f"cancel:{sid}:t1"
    ]
    assert len(cancel_edges) == 1
    assert crash_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


# =============================================================================
# Reopen regression: session.open with uncommitted journal tail
# =============================================================================


async def test_reopen_with_uncommitted_tail_replays_without_event_loss(
    crash_stack: _CrashStack,
) -> None:
    """Reopening a kept session via session.open replays uncommitted tail before Turn 2."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    # Step 1: Hold broker sends and complete Turn 1 so journal has [(1, turn.item), (2, turn.done)]
    # while ack_floor stays 0 and SQLite has 0 items.
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="turn-1-uncommitted",
        input_items=_fake_script(
            [
                _msg_item(
                    "reopen-t1-item",
                    "turn-1-uncommitted-before-reopen",
                    response_id="resp-1",
                )
            ]
        ),
    )
    await w1.wait_milestone("after_event:turn.done")
    assert crash_stack.daemon.read_ack_floor(sid) == 0
    assert crash_stack.broker.sqlite_items(sid) == []
    journal_before = [(r["seq"], r["kind"]) for r in crash_stack.daemon.read_journal_records(sid)]
    assert journal_before == [(1, "turn.item"), (2, "turn.done")]

    # Step 2: SIGKILL Python worker 1 while Turn 1's 2 journal records are uncommitted.
    await w1.sigkill_and_wait()

    # Step 3: Fresh worker calls session.open directly on the existing kept session.
    # Bridge MUST automatically replay (ack_floor=0, latest_seq=2] via session.attach!
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    reopened = await w2.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    assert reopened["reattached"] is True
    assert reopened["ack_floor"] == 0
    assert reopened["latest_seq"] == 2

    # Step 4: Start Turn 2 (emits seq 3 turn.item + seq 4 turn.done).
    await w2.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
        prompt="turn-2-after-reopen",
        input_items=_fake_script(
            [
                _msg_item(
                    "reopen-t2-item",
                    "turn-2-after-reopen",
                    response_id="resp-2",
                )
            ]
        ),
    )
    settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=4,
    )

    # Step 5: BOTH Turn 1 AND Turn 2 items are committed in SQLite, and ack_floor == latest_seq!
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == [
        "turn-1-uncommitted-before-reopen",
        "turn-2-after-reopen",
    ]
    assert settled["latest_seq"] == 4
    assert crash_stack.daemon.read_ack_floor(sid) == settled["latest_seq"]
