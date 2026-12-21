"""Real-Codex OS-crash gate suite (``@pytest.mark.realproc``, ZERO sleeps).

Exercises K1-K4 x C1-C5 against real ``omnigentd``, real ``omg-harnessd``,
real ``codex app-server``, and loopback ``FakeResponsesServer`` with isolated
temp ``CODEX_HOME`` (never touching real ``~/.codex``):
1. ``test_codex_k1_python_sigkill_c1_stream``: Python ``SIGKILL`` mid-stream ->
   reattach, real ``codex`` child survives, zero lost deltas, ``ackFloor`` advances.
2. ``test_codex_k2_daemon_sigkill_c2_rollout_usage_budget``: ``omg-harnessd``
   ``SIGKILL`` -> cold reopen reconciles real Codex rollout JSONL usage via
   ``max(vendor, journal, baseline)``, zero duplicate daily cost, budget enforced.
3. ``test_codex_k3_both_sigkill_post_fsync_pre_ack_c3_approval_and_c4_policy``:
   Both killed post-``fsync``/pre-broker-``Ack`` -> replays approval without
   duplicate cards AND enforces ``PHASE_TOOL_CALL`` fail-closed.
4. ``test_codex_k4_both_sigkill_post_commit_pre_ack_floor_c1_c2_c5_dedup``:
   Both killed post-``omg-store``-commit/pre-``ackFloor`` -> replays stream,
   usage, and cancel with zero duplicate SQLite items, zero duplicate daily cost,
   and a single canonical ``turn:t1:cancelled`` record.
"""

from __future__ import annotations

import asyncio
import contextlib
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
    CrashWorkerProcess,
    HarnessdProcess,
    is_pid_alive,
    make_short_temp_dir,
    pid_proc_state,
    runner_id_for_token,
    shared_broker,  # noqa: F401
    shared_fake_responses,  # noqa: F401
)
from tests.runner.harnessd._fake_responses_server import (
    FakeResponsesFunctionCallStep,
    FakeResponsesHandler,
    FakeResponsesServer,
    FakeResponsesTextStep,
    codex_gateway_env,
    resolve_codex_bin,
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]

_CODEX_TIMEOUT_S = 45.0


def _rollout_files_under(codex_home: Path) -> list[Path]:
    sessions_dir = codex_home / "sessions"
    if not sessions_dir.exists():
        return []
    return sorted(sessions_dir.rglob("rollout-*.jsonl"))


def _extract_streamed_text(events: list[dict[str, Any]], turn_id: str | None = None) -> str:
    parts: list[str] = []
    for ev in events:
        if ev.get("type") != "turn.delta":
            continue
        payload = ev.get("event", {})
        if turn_id is not None and payload.get("turn_id") != turn_id:
            continue
        if payload.get("channel") == "text" and isinstance(payload.get("delta"), str):
            parts.append(payload["delta"])
    return "".join(parts)


class _CodexCrashStack:
    """Per-test ``omg-harnessd`` + worker(s) sharing module-scoped broker & fake Responses."""

    def __init__(
        self,
        broker: BrokerProcess,
        fake_responses: FakeResponsesServer,
        root: Path,
        token: str,
    ) -> None:
        self.broker = broker
        self.fake_responses = fake_responses
        self.root = root
        self.cwd = root / "work"
        self.codex_home = root / "codex-home"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.codex_home.mkdir(parents=True, exist_ok=True)
        os.chmod(self.codex_home, 0o700)
        real_codex = (Path.home() / ".codex").resolve(strict=False)
        assert not self.codex_home.resolve(strict=False).is_relative_to(real_codex)
        self.token = token
        self.codex_bin = resolve_codex_bin()
        self.daemon = HarnessdProcess(root / "harnessd")
        self.workers: list[CrashWorkerProcess] = []
        self.tracked_child_pids: set[int] = set()

    def gateway_env(
        self,
        *,
        sandbox_mode: str = "workspace-write",
        approval_policy: str = "on-request",
    ) -> dict[str, str]:
        return codex_gateway_env(
            self.fake_responses.base_url,
            codex_path=self.codex_bin,
            account_home=self.codex_home,
            model=self.fake_responses.model_id,
            approval_policy=approval_policy,
            sandbox_mode=sandbox_mode,
        )

    def set_handler(self, handler: FakeResponsesHandler) -> None:
        self.fake_responses.set_handler(handler)

    async def start(self) -> tuple[CrashWorkerProcess, str]:
        await self.daemon.start()
        worker = await self.spawn_worker(connect_daemon=True)
        session_id = await self.broker.create_session(agent_name="codex-native-ui")
        await self.broker.bind_runner(session_id, worker.runner_id)
        return worker, session_id

    async def open_codex(
        self,
        worker: CrashWorkerProcess,
        session_id: str,
        *,
        external_session_id: str | None = None,
        native_usage_baseline: dict[str, Any] | None = None,
        sandbox_mode: str = "workspace-write",
        approval_policy: str = "on-request",
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "session_id": session_id,
            "harness": "codex",
            "cwd": str(self.cwd),
            "model": self.fake_responses.model_id,
            "env": self.gateway_env(
                sandbox_mode=sandbox_mode,
                approval_policy=approval_policy,
            ),
        }
        if external_session_id is not None:
            params["external_session_id"] = external_session_id
        if native_usage_baseline is not None:
            params["native_usage_baseline"] = native_usage_baseline
        opened = await worker.send_cmd("open_session", timeout=_CODEX_TIMEOUT_S, **params)
        self.track_child(opened["child_pid"])
        return opened

    async def k2_kill_daemon_and_verify_reap(self, child_pid: int) -> None:
        """Freeze real ``codex`` PID with SIGSTOP, SIGKILL daemon, restart, assert reaped."""
        self.track_child(child_pid)
        os.kill(child_pid, signal.SIGSTOP)
        await self.daemon.sigkill_and_wait()
        assert is_pid_alive(child_pid), "Stopped codex child must survive daemon SIGKILL"
        stale_records = self.daemon.provider_process_files()
        assert len(stale_records) >= 1, "Expected dead daemon ownership records before restart"

        await self.daemon.start()
        assert not is_pid_alive(child_pid), (
            f"OrphanReaper failed to reap surviving codex pid={child_pid} "
            f"(state={pid_proc_state(child_pid)!r})"
        )
        remaining_owners = {
            json.loads(p.read_text(encoding="utf-8"))["owner"]["pid"]
            for p in self.daemon.provider_process_files()
        }
        assert remaining_owners == {self.daemon.pid}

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

    def track_child(self, child_pid: int | None) -> int:
        assert isinstance(child_pid, int) and child_pid > 1
        self.tracked_child_pids.add(child_pid)
        return child_pid

    async def cleanup(self) -> None:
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
async def codex_stack(
    request: pytest.FixtureRequest,
    shared_broker: BrokerProcess,  # noqa: F811
    shared_fake_responses: FakeResponsesServer,  # noqa: F811
) -> AsyncIterator[_CodexCrashStack]:
    shared_fake_responses.reset()
    root = make_short_temp_dir("omg-m3-")
    stack = _CodexCrashStack(
        shared_broker,
        shared_fake_responses,
        root,
        f"m3-codex-token-{request.node.name}",
    )
    try:
        yield stack
    finally:
        await stack.cleanup()


async def test_codex_k1_python_sigkill_c1_stream(codex_stack: _CodexCrashStack) -> None:
    """K1 x C1: Python SIGKILL mid-stream keeps real Codex alive and replays seq > ackFloor."""
    mid_seen = asyncio.Event()
    mid_release = asyncio.Event()
    turn_idx = 0

    def _handler(_req: Any) -> FakeResponsesTextStep:
        nonlocal turn_idx
        turn_idx += 1
        if turn_idx == 1:
            return FakeResponsesTextStep(
                text="codex-k1-c1-reply-1",
                input_tokens=30,
                output_tokens=10,
            )
        return FakeResponsesTextStep(
            text="codex-k1-c1-reply-2-full",
            input_tokens=50,
            output_tokens=18,
            on_mid_stream=mid_seen,
            hold_mid_stream=mid_release,
        )

    codex_stack.set_handler(_handler)
    w1, sid = await codex_stack.start()
    opened = await codex_stack.open_codex(w1, sid)
    codex_pid = opened["child_pid"]

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="first turn")
    t1_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.done"],
        min_ack_floor=1,
        timeout=_CODEX_TIMEOUT_S,
    )
    floor_after_t1 = t1_settled["acked_floor"]
    assert floor_after_t1 >= 1
    assert codex_stack.daemon.read_ack_floor(sid) == floor_after_t1
    assert "codex-k1-c1-reply-1" in _extract_streamed_text(t1_settled["seen_events"], "t1")

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="second turn")
    await asyncio.wait_for(mid_seen.wait(), timeout=_CODEX_TIMEOUT_S)
    assert is_pid_alive(codex_pid)

    await w1.sigkill_and_wait()
    assert is_pid_alive(codex_pid), "Real codex child must survive Python worker SIGKILL"

    w2 = await codex_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=floor_after_t1)
    assert attached["reattached"] is True
    assert attached["exited"] is False
    mid_release.set()

    t2_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t2",
        expect_event_types=["turn.done"],
        min_ack_floor=floor_after_t1 + 1,
        timeout=_CODEX_TIMEOUT_S,
    )
    assert all(ev["seq"] > floor_after_t1 for ev in t2_settled["seen_events"])
    assert "codex-k1-c1-reply-2-full" in _extract_streamed_text(t2_settled["seen_events"], "t2")
    assert codex_stack.daemon.read_ack_floor(sid) >= t2_settled["latest_seq"]


async def test_codex_k2_daemon_sigkill_c2_rollout_usage_budget(
    codex_stack: _CodexCrashStack,
) -> None:
    """K2 x C2: Daemon SIGKILL reconciles real Codex rollout JSONL usage & enforces budget."""
    daily_before = codex_stack.broker.sqlite_daily_cost()
    sentinel = codex_stack.cwd / "codex-k2-c2-should-not-exist.txt"
    req_2_seen = asyncio.Event()
    req_2_release = asyncio.Event()
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeResponsesTextStep(
                text="codex-k2-c2-usage-1",
                input_tokens=210,
                output_tokens=85,
            )
        if call_idx == 2:
            return FakeResponsesTextStep(
                text="codex-k2-c2-in-flight",
                on_request_seen=req_2_seen,
                hold_before_start=req_2_release,
            )
        if call_idx == 3:
            return FakeResponsesFunctionCallStep(
                call_id="call_codex_k2_c2",
                name="exec_command",
                arguments={"cmd": f"touch {json.dumps(str(sentinel))}"},
            )
        return FakeResponsesTextStep(text="codex-k2-c2-budget-blocked-done")

    codex_stack.set_handler(_handler)
    w1, sid = await codex_stack.start()
    opened = await codex_stack.open_codex(
        w1,
        sid,
        native_usage_baseline={
            "model": codex_stack.fake_responses.model_id,
            "input_tokens": 0,
            "output_tokens": 0,
            "cost_usd": 0.40,
            "usage_seq": 1,
        },
    )
    ext_id = opened["external_session_id"]
    child_pid = opened["child_pid"]

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="usage turn 1")
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=1,
        timeout=_CODEX_TIMEOUT_S,
    )
    assert len(_rollout_files_under(codex_stack.codex_home)) >= 1

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="mid-turn kill")
    await asyncio.wait_for(req_2_seen.wait(), timeout=_CODEX_TIMEOUT_S)
    await codex_stack.k2_kill_daemon_and_verify_reap(child_pid)
    req_2_release.set()

    # Fresh worker reconnects to restarted daemon with updated cost_budget policy.
    w2 = await codex_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "cost_budget"},
        max_cost_usd=1.00,
        expensive_models=[codex_stack.fake_responses.model_id, "gpt-fake-codex"],
    )
    reconciled = await w2.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1

    # Cold-resume reconciles real rollout JSONL tokens + higher baseline cost ($1.50 >= $1.00).
    reopened = await codex_stack.open_codex(
        w2,
        sid,
        external_session_id=ext_id,
        native_usage_baseline={
            "model": codex_stack.fake_responses.model_id,
            "input_tokens": 50,
            "output_tokens": 20,
            "cost_usd": 1.50,
            "usage_seq": 2,
        },
    )
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report"],
        min_ack_floor=reopened["latest_seq"],
        timeout=_CODEX_TIMEOUT_S,
    )
    usage = codex_stack.broker.sqlite_session_usage(sid)
    assert usage["input_tokens"] >= 210
    assert usage["output_tokens"] >= 85
    assert usage["total_cost_usd"] == pytest.approx(1.50)
    assert codex_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(1.50)

    await w2.send_cmd("start_turn", session_id=sid, turn_id="t3", prompt="run gated shell")
    t3_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t3",
        expect_event_types=["turn.done"],
        min_policy_verdict_count=1,
        timeout=_CODEX_TIMEOUT_S,
    )
    assert any(
        v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
        for v in t3_settled["policy_verdicts"]
    )
    assert not sentinel.exists()


async def test_codex_k3_both_sigkill_post_fsync_pre_ack_c3_approval_and_c4_policy(
    codex_stack: _CodexCrashStack,
) -> None:
    """K3 x C3+C4: Post-fsync / pre-Ack replay keeps 1 approval card and fails policy closed."""
    sentinel = codex_stack.cwd / "codex-k3-c4-should-not-exist.txt"
    outside_target = codex_stack.root / "codex-k3-outside.txt"
    phase_a_calls = 0
    phase_b_calls = 0

    def _phase_a_handler(_req: Any) -> Any:
        nonlocal phase_a_calls
        phase_a_calls += 1
        if phase_a_calls == 1:
            return FakeResponsesFunctionCallStep(
                call_id="call_codex_k3_app",
                name="exec_command",
                arguments={
                    "cmd": f"touch {json.dumps(str(outside_target))}",
                    "sandbox_permissions": "require_escalated",
                    "justification": "Test K3 approval replay outside sandbox",
                },
            )
        return FakeResponsesTextStep(text="codex-k3-phase-a-done")

    def _phase_b_handler(_req: Any) -> Any:
        nonlocal phase_b_calls
        phase_b_calls += 1
        if phase_b_calls == 1:
            return FakeResponsesFunctionCallStep(
                call_id="call_codex_k3_tc_fail",
                name="exec_command",
                arguments={"cmd": f"touch {json.dumps(str(sentinel))}"},
            )
        return FakeResponsesTextStep(text="codex-k3-phase-b-done")

    w1, sid = await codex_stack.start()
    sse = await codex_stack.broker.open_sse_observer(sid)
    try:
        # Phase A (K3 x C3): allow PHASE_TOOL_CALL with on-request + read-only so codex emits
        # item/commandExecution/requestApproval, journal post-fsync / pre-Ack, kill both, replay.
        codex_stack.set_handler(_phase_a_handler)
        opened = await codex_stack.open_codex(
            w1,
            sid,
            sandbox_mode="read-only",
            approval_policy="on-request",
        )
        ext_id = opened["external_session_id"]

        await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
        await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
        await w1.send_cmd(
            "configure_policy",
            mode="allow",
            phase_modes={"PHASE_TOOL_CALL": "allow"},
        )
        await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="trigger k3 c3")

        cards_seen = await sse.wait_for(
            lambda ev: ev.get("type") == "response.elicitation_request",
            count=1,
            timeout=_CODEX_TIMEOUT_S,
        )
        elicit_id = cards_seen[0]["elicitation_id"]
        assert isinstance(elicit_id, str) and elicit_id
        await codex_stack.broker.resolve_elicitation(sid, elicit_id, action="decline")
        await w1.wait_milestone("after_event:turn.done", timeout=_CODEX_TIMEOUT_S)

        journal_a = codex_stack.daemon.read_journal_records(sid)
        approval_reqs = [r for r in journal_a if r["kind"] == "approval.request"]
        assert len(approval_reqs) >= 1
        assert any(r["kind"] == "approval.verdict_applied" for r in journal_a)
        assert codex_stack.broker.sqlite_items(sid) == []
        assert not outside_target.exists()

        await w1.sigkill_and_wait()
        await codex_stack.daemon.sigkill_and_wait()

        await codex_stack.daemon.start()
        w2 = await codex_stack.spawn_worker(connect_daemon=True)
        attached_a = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
        assert attached_a["open_approvals"] == []
        await w2.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t1",
            expect_event_types=["approval.request", "approval.verdict_applied", "turn.done"],
            min_ack_floor=attached_a["latest_seq"],
            timeout=_CODEX_TIMEOUT_S,
        )

        cards = sse.matching(lambda ev: ev.get("type") == "response.elicitation_request")
        assert len(cards) == 1
        assert cards[0]["elicitation_id"] == elicit_id
        assert codex_stack.daemon.read_ack_floor(sid) == attached_a["latest_seq"]
        assert not outside_target.exists()

        # Phase B (K3 x C4): PHASE_TOOL_CALL="raise" fails closed post-fsync / pre-Ack.
        codex_stack.set_handler(_phase_b_handler)
        reopened = await codex_stack.open_codex(
            w2,
            sid,
            external_session_id=ext_id,
            sandbox_mode="read-only",
            approval_policy="on-request",
        )
        floor_before_b = reopened["latest_seq"]
        items_before_b = len(codex_stack.broker.sqlite_items(sid))

        await w2.send_cmd("arm_breakpoint", kind="hold_broker_sends")
        await w2.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
        await w2.send_cmd(
            "configure_policy",
            mode="allow",
            phase_modes={"PHASE_TOOL_CALL": "raise"},
        )
        await w2.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="trigger k3 c4")
        await w2.wait_milestone("after_event:turn.done", timeout=_CODEX_TIMEOUT_S)
        assert not sentinel.exists()

        journal_b = codex_stack.daemon.read_journal_records(sid)
        verdicts_b = [
            r["event"]
            for r in journal_b
            if r["kind"] == "policy.verdict_applied" and r["seq"] > floor_before_b
        ]
        assert any(
            v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
            for v in verdicts_b
        )
        assert len(codex_stack.broker.sqlite_items(sid)) == items_before_b

        await w2.sigkill_and_wait()
        await codex_stack.daemon.sigkill_and_wait()

        await codex_stack.daemon.start()
        w3 = await codex_stack.spawn_worker(connect_daemon=True)
        attached_b = await w3.send_cmd("attach_session", session_id=sid, ack_floor=floor_before_b)
        await w3.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t2",
            expect_event_types=["policy.verdict_applied", "turn.done"],
            min_ack_floor=attached_b["latest_seq"],
            timeout=_CODEX_TIMEOUT_S,
        )
        assert codex_stack.daemon.read_ack_floor(sid) == attached_b["latest_seq"]
        assert not sentinel.exists()
        assert not outside_target.exists()
    finally:
        await sse.close()


async def test_codex_k4_both_sigkill_post_commit_pre_ack_floor_c1_c2_c5_dedup(
    codex_stack: _CodexCrashStack,
) -> None:
    """K4 x C1+C2+C5: Post-commit stale-floor replay dedups items, cost & canonical cancel."""
    daily_before = codex_stack.broker.sqlite_daily_cost()
    cancel_req_seen = asyncio.Event()
    cancel_req_release = asyncio.Event()
    call_idx = 0

    def _handler(_req: Any) -> FakeResponsesTextStep:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeResponsesTextStep(
                text="codex-k4-stream-usage",
                input_tokens=180,
                output_tokens=70,
            )
        return FakeResponsesTextStep(
            text="codex-k4-cancel-never-sent",
            on_request_seen=cancel_req_seen,
            hold_before_start=cancel_req_release,
        )

    codex_stack.set_handler(_handler)
    w1, sid = await codex_stack.start()
    sse = await codex_stack.broker.open_sse_observer(sid)
    try:
        opened = await codex_stack.open_codex(w1, sid)
        ext_id = opened["external_session_id"]

        # Phase 1: Turn 1 commits stream + usage while session.ack is held back.
        await w1.send_cmd(
            "arm_breakpoint",
            kind="before_session_ack",
            min_floor=1,
            event_type="external_session_usage",
        )
        await w1.send_cmd(
            "arm_breakpoint", kind="after_event", event_type="turn.done", pause=False
        )
        await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="k4 stream usage")
        await w1.wait_milestone("post_commit_pre_ack_floor", timeout=_CODEX_TIMEOUT_S)
        await w1.wait_milestone("after_event:turn.done", timeout=_CODEX_TIMEOUT_S)
        stale_floor_1 = codex_stack.daemon.read_ack_floor(sid)
        items_after_t1 = len(codex_stack.broker.sqlite_items(sid))
        assert items_after_t1 >= 1
        cost_after_t1 = codex_stack.broker.sqlite_daily_cost() - daily_before

        await w1.sigkill_and_wait()
        await codex_stack.daemon.sigkill_and_wait()

        await codex_stack.daemon.start()
        w2 = await codex_stack.spawn_worker(connect_daemon=True)
        attached_1 = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor_1)
        await w2.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t1",
            expect_event_types=["turn.done"],
            min_ack_floor=attached_1["latest_seq"],
            timeout=_CODEX_TIMEOUT_S,
        )
        assert len(codex_stack.broker.sqlite_items(sid)) == items_after_t1
        assert codex_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(
            cost_after_t1
        )
        assert codex_stack.daemon.read_ack_floor(sid) == attached_1["latest_seq"]

        # Phase 2: Cancel Turn 2 post-commit / pre-ackFloor -> single canonical turn:t2:cancelled.
        reopened = await codex_stack.open_codex(w2, sid, external_session_id=ext_id)
        floor_before_t2 = reopened["latest_seq"]
        await w2.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="slow cancel k4")
        await asyncio.wait_for(cancel_req_seen.wait(), timeout=_CODEX_TIMEOUT_S)

        await w2.send_cmd(
            "arm_breakpoint", kind="before_session_ack", min_floor=floor_before_t2 + 1
        )
        await w2.send_cmd(
            "arm_breakpoint", kind="after_event", event_type="turn.cancelled", pause=False
        )
        await w2.send_cmd("cancel_turn", session_id=sid, turn_id="t2", reason="k4_codex_cancel")
        await w2.wait_milestone("post_commit_pre_ack_floor", timeout=_CODEX_TIMEOUT_S)
        await w2.wait_milestone("after_event:turn.cancelled", timeout=_CODEX_TIMEOUT_S)
        cancel_req_release.set()
        stale_cancel_floor = codex_stack.daemon.read_ack_floor(sid)

        await w2.sigkill_and_wait()
        await codex_stack.daemon.sigkill_and_wait()

        await codex_stack.daemon.start()
        w3 = await codex_stack.spawn_worker(connect_daemon=True)
        attached_2 = await w3.send_cmd(
            "attach_session", session_id=sid, ack_floor=stale_cancel_floor
        )
        await w3.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t2",
            expect_event_types=["turn.cancelled"],
            min_ack_floor=attached_2["latest_seq"],
            timeout=_CODEX_TIMEOUT_S,
        )

        assert codex_stack.broker.sqlite_live_status(sid) == "idle"
        assert codex_stack.daemon.read_ack_floor(sid) == attached_2["latest_seq"]
        cancel_records = [
            r
            for r in codex_stack.daemon.read_journal_records(sid)
            if r["kind"] == "turn.cancelled" and r["event"].get("turn_id") == "t2"
        ]
        assert len(cancel_records) == 1
        assert cancel_records[0]["event"]["turn_edge_id"] == "turn:t2:cancelled"
        cancel_edges = [
            val
            for _, val in codex_stack.broker.sqlite_turn_edge_labels(sid)
            if val == "turn:t2:cancelled"
        ]
        assert len(cancel_edges) == 1
    finally:
        await sse.close()
