"""Real-OS-crash gate suite (``@pytest.mark.realproc``, ZERO sleeps).

Exercises high-signal real ``SIGKILL`` tests per kill mode (K1..K4) against a
module-scoped isolated ``omnigentd`` broker and per-test ``omg-harnessd`` (Node) +
``fake-harness-child.mjs`` + Python worker subprocesses, including K4 post-commit
stale-floor replay for C1 stream items, C2 usage/daily-cost dedup, and C5 cancel.

All other 4x5 protocol, deduplication, and fail-closed policy cells live in the
fast default in-process suite ``test_crash_invariants.py``.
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
import pytest_asyncio

from tests.runner.harnessd._broker_harness import (
    BrokerProcess,
    BrokerSseObserver,
    CrashWorkerProcess,
    HarnessdProcess,
    is_pid_alive,
    make_short_temp_dir,
    pid_proc_state,
    runner_id_for_token,
    shared_broker,  # noqa: F401
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]


def _msg_item(source_id: str, text: str, *, response_id: str = "resp-1") -> dict[str, Any]:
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
    """Per-test ``omg-harnessd`` + worker(s) sharing a module-scoped ``omnigentd`` broker."""

    def __init__(self, broker: BrokerProcess, root: Path, token: str) -> None:
        self.broker = broker
        self.root = root
        self.cwd = root / "work"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.token = token
        self.daemon = HarnessdProcess(root / "harnessd")
        self.workers: list[CrashWorkerProcess] = []
        self.observers: list[BrokerSseObserver] = []
        self.tracked_child_pids: set[int] = set()

    async def start(self) -> tuple[CrashWorkerProcess, str]:
        await self.daemon.start()
        worker = await self.spawn_worker(connect_daemon=True)
        session_id = await self.broker.create_session()
        await self.broker.bind_runner(session_id, worker.runner_id)
        return worker, session_id

    async def spawn_worker(self, *, connect_daemon: bool = True) -> CrashWorkerProcess:
        worker = CrashWorkerProcess(
            broker_base_url=self.broker.base_url,
            broker_ws_url=self.broker.ws_tunnel_url(runner_id_for_token(self.token)),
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
        """Freeze child with SIGSTOP, SIGKILL daemon, restart daemon, prove OrphanReaper reaped."""
        self.track_child(child_pid)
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
        for pid in list(self.tracked_child_pids):
            if is_pid_alive(pid):
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
        shutil.rmtree(self.root, ignore_errors=True)


@pytest_asyncio.fixture(loop_scope="module")
async def crash_stack(
    request: pytest.FixtureRequest,
    shared_broker: BrokerProcess,  # noqa: F811
) -> AsyncIterator[_CrashStack]:
    root = make_short_temp_dir("omg-m1-")
    stack = _CrashStack(shared_broker, root, f"m1-crash-token-{request.node.name}")
    try:
        yield stack
    finally:
        await stack.cleanup()


async def test_k1_python_sigkill_c1_stream(crash_stack: _CrashStack) -> None:
    """K1 x C1: Python SIGKILL mid-stream replays strictly seq > ackFloor with zero loss/dups."""
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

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

    await w1.sigkill_and_wait()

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

    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == [
        "committed-item-1",
        "committed-item-2",
    ]
    assert crash_stack.daemon.read_ack_floor(sid) == latest_seq


async def test_k2_daemon_sigkill_c2_usage_budget(crash_stack: _CrashStack) -> None:
    """K2 x C2: Daemon SIGKILL reconciles vendor usage (max) and enforces session_cost_budget."""
    daily_before = crash_stack.broker.sqlite_daily_cost()
    w1, sid = await crash_stack.start()
    opened = await w1.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    child_pid = crash_stack.track_child(opened["child_pid"])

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
    assert crash_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(0.40)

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
    assert crash_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(0.40)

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
    assert crash_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(1.50)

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


async def test_k3_both_sigkill_post_fsync_pre_ack_c3_approval_and_c4_policy(
    crash_stack: _CrashStack,
) -> None:
    """K3 x C3+C4: Post-fsync / pre-Ack replay keeps 1 approval card and fails policy closed."""
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd("open_session", session_id=sid, cwd=str(crash_stack.cwd))
    crash_stack.track_child(opened["child_pid"])

    elicit_id = _elicitation_id("k3-c3-approval")
    await w1.send_cmd("configure_policy", mode="raise")
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t1",
        prompt="k3-approval-and-policy",
        input_items=_fake_script(
            [
                {
                    "op": "approval",
                    "elicitation_id": elicit_id,
                    "params": {"tool": "run_migration"},
                    "emit_verdict_item": False,
                },
                _msg_item("c3-k3-post-approval", "migration-succeeded", response_id="resp-1"),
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

    await sse.wait_for(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        ),
        count=1,
    )
    await crash_stack.broker.resolve_elicitation(sid, elicit_id, action="accept")
    await w1.wait_milestone("after_event:turn.done")

    journal = crash_stack.daemon.read_journal_records(sid)
    journal_kinds = [r["kind"] for r in journal]
    assert "approval.verdict" in journal_kinds
    assert "approval.verdict_applied" in journal_kinds
    assert "turn.item" in journal_kinds
    verdicts = [r["event"] for r in journal if r["kind"] == "policy.verdict_applied"]
    assert len(verdicts) == 1 and verdicts[0]["action"] == "POLICY_ACTION_DENY"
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
        expect_event_types=["approval.verdict_applied", "policy.verdict_applied", "turn.done"],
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
    assert crash_stack.broker.sqlite_live_status(sid) == "failed"


async def test_k4_both_sigkill_post_commit_pre_ack_floor_c1_stream_and_c2_usage(
    crash_stack: _CrashStack,
) -> None:
    """K4 x C1+C2: Stale-floor replay dedups SQLite items, daily cost, and SSE counts."""
    daily_before = crash_stack.broker.sqlite_daily_cost()
    w1, sid = await crash_stack.start()
    sse = await crash_stack.open_sse(sid)
    opened = await w1.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(opened["child_pid"])

    # Phase 1 (K4 x C1): freeze before session.ack past seq 2 after turn.item commits.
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
    c1_milestone = await w1.wait_milestone("post_commit_pre_ack_floor")
    await w1.wait_milestone("after_event:turn.done")
    assert _extract_texts(crash_stack.broker.sqlite_items(sid)) == ["deduped-stream-item"]
    stale_c1_floor = crash_stack.daemon.read_ack_floor(sid)
    assert stale_c1_floor < c1_milestone["target_ack_floor"]

    await w1.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w2 = await crash_stack.spawn_worker(connect_daemon=True)
    attached_c1 = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_c1_floor)
    c1_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=attached_c1["latest_seq"],
    )
    floor_after_c1 = c1_settled["acked_floor"]
    items = crash_stack.broker.sqlite_items(sid)
    assert len(items) == 1
    assert _extract_texts(items) == ["deduped-stream-item"]
    assert crash_stack.daemon.read_ack_floor(sid) == attached_c1["latest_seq"]
    assert (
        len(
            sse.matching(
                lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle"
            )
        )
        == 1
    )

    # Phase 2 (K4 x C2): freeze before session.ack past usage commit, replay, enforce budget.
    reopened_c2 = await w2.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(reopened_c2["child_pid"])
    await w2.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=floor_after_c1 + 1)
    await w2.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t2",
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
    await w2.wait_milestone("post_commit_pre_ack_floor")
    assert crash_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(1.20)
    assert crash_stack.daemon.read_ack_floor(sid) == floor_after_c1

    await w2.sigkill_and_wait()
    await crash_stack.daemon.sigkill_and_wait()

    await crash_stack.daemon.start()
    w3 = await crash_stack.spawn_worker(connect_daemon=True)
    await w3.send_cmd(
        "configure_policy",
        mode="cost_budget",
        max_cost_usd=1.00,
        expensive_models=["fake-model"],
    )
    attached_c2 = await w3.send_cmd("attach_session", session_id=sid, ack_floor=floor_after_c1)
    await w3.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t2",
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=attached_c2["latest_seq"],
    )

    assert len(crash_stack.broker.sqlite_items(sid)) == 1
    assert crash_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(1.20)
    usage = crash_stack.broker.sqlite_session_usage(sid)
    assert usage["total_cost_usd"] == pytest.approx(1.20)
    assert usage["input_tokens"] == 200
    assert usage["output_tokens"] == 80
    assert len(sse.matching(lambda ev: ev.get("type") == "session.usage")) == 1
    assert (
        len(
            sse.matching(
                lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle"
            )
        )
        == 2
    )
    assert crash_stack.daemon.read_ack_floor(sid) == attached_c2["latest_seq"]

    # Confirm budget breach is enforced cleanly on cold resume ($1.20 >= $1.00).
    reopened_budget = await w3.send_cmd(
        "open_session", session_id=sid, cwd=str(crash_stack.cwd), model="fake-model"
    )
    crash_stack.track_child(reopened_budget["child_pid"])
    await w3.send_cmd(
        "start_turn",
        session_id=sid,
        turn_id="t3",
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
                _msg_item("k4-c2-blocked", "MUST_NOT_EXECUTE", response_id="resp-3"),
            ]
        ),
    )
    t3_settled = await w3.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["policy.verdict_applied", "turn.done"],
        min_ack_floor=reopened_budget["latest_seq"] + 3,
    )
    assert any(
        v["evaluation_id"] == "eval_k4_c2_budget" and v["action"] == "POLICY_ACTION_DENY"
        for v in t3_settled["policy_verdicts"]
    )
    assert "MUST_NOT_EXECUTE" not in _extract_texts(crash_stack.broker.sqlite_items(sid))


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
        if val == "turn:t1:cancelled"
    ]
    assert len(cancel_edges) == 1
    cancel_records = [
        r
        for r in crash_stack.daemon.read_journal_records(sid)
        if r["kind"] == "turn.cancelled" and r["event"].get("turn_id") == "t1"
    ]
    assert len(cancel_records) == 1
    assert crash_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]
