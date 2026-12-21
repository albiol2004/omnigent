"""M2 Exit Gate: Real-OpenCode 4x5 Crash Matrix (20 CI Tests, ZERO Sleeps).

Proves durability, deduplication, OrphanReaper reaping, approval recovery, and
fail-closed policy safety across ALL real M2 components:
1. Real ``omnigentd`` broker + ``omg-store`` SQLite DB on an ephemeral loopback
   port with isolated temp state (never touches ``127.0.0.1:6767`` or
   ``~/.omnigent/chat.db``).
2. Real ``omg-harnessd`` daemon (``dist/harnessd.mjs``).
3. Real Python runner worker subprocesses (``_crash_worker.py``) speaking
   ``event-ack-v2`` over a real WebSocket tunnel.
4. Real ``/home/coder/.local/bin/opencode`` (``v2.0.20``) talking to the local
   loopback ``_fake_openai_server.py`` (zero external network calls).

Matrix:
- Kill modes: K1 (Python SIGKILL), K2 (daemon SIGKILL + OrphanReaper + MAX_PROCESS_LOSS=3),
  K3 (both SIGKILL post-fsync / pre-broker-Ack), K4 (both SIGKILL post-commit / pre-ackFloor).
- Concerns: C1 (stream), C2 (usage + cost_budget), C3 (approval), C4 (fail-closed policy),
  C5 (cancel / done).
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
from tests.runner.harnessd._fake_openai_server import (
    FakeOpenAiHandler,
    FakeOpenAiServer,
    FakeOpenAiTextResponse,
    FakeOpenAiToolCall,
    FakeOpenAiToolCallResponse,
    opencode_gateway_env,
    resolve_opencode_bin,
)

# Real OpenCode ACP turns can take a few seconds per process startup.
_OPENCODE_TIMEOUT_S = 45.0


def _extract_texts(sqlite_items: list[dict[str, Any]]) -> list[str]:
    texts: list[str] = []
    for row in sqlite_items:
        content = row.get("data", {}).get("content", [])
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and isinstance(block.get("text"), str):
                    texts.append(block["text"])
    return texts


def _extract_assistant_texts(sqlite_items: list[dict[str, Any]]) -> list[str]:
    texts: list[str] = []
    for row in sqlite_items:
        data = row.get("data", {})
        if data.get("role") != "assistant":
            continue
        content = data.get("content", [])
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and isinstance(block.get("text"), str):
                    texts.append(block["text"])
    return texts


def _read_child_opencode_db_exists(daemon: HarnessdProcess, session_id: str) -> Path:
    return daemon.session_dir(session_id) / "opencode" / "opencode.db"


class _OpenCodeCrashStack:
    """Manages isolated ``omnigentd``, ``omg-harnessd``, worker(s), and fake OpenAI SSE."""

    def __init__(self, root: Path, token: str) -> None:
        self.root = root
        self.cwd = root / "work"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.token = token
        self.opencode_bin = resolve_opencode_bin()
        self.broker = BrokerProcess(root / "broker")
        self.daemon = HarnessdProcess(root / "harnessd")
        self.fake_openai = FakeOpenAiServer()
        self.workers: list[CrashWorkerProcess] = []
        self.observers: list[BrokerSseObserver] = []
        self.tracked_child_pids: set[int] = set()

    def gateway_env(self) -> dict[str, str]:
        return opencode_gateway_env(
            self.fake_openai.base_url,
            opencode_path=self.opencode_bin,
        )

    def set_openai_handler(self, handler: FakeOpenAiHandler) -> None:
        self.fake_openai.set_handler(handler)

    async def start(self) -> tuple[CrashWorkerProcess, str]:
        await self.fake_openai.start()
        await self.broker.start()
        await self.daemon.start()
        worker = await self.spawn_worker(connect_daemon=True)
        session_id = await self.broker.create_session(agent_name="opencode-native-ui")
        await self.broker.bind_runner(session_id, worker.runner_id)
        return worker, session_id

    async def open_opencode(
        self,
        worker: CrashWorkerProcess,
        session_id: str,
        *,
        external_session_id: str | None = None,
        native_usage_baseline: dict[str, Any] | None = None,
        prime_after_resume: int | bool = False,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "session_id": session_id,
            "harness": "opencode",
            "cwd": str(self.cwd),
            "model": "fake/fake-model",
            "env": self.gateway_env(),
        }
        if external_session_id is not None:
            params["external_session_id"] = external_session_id
        if native_usage_baseline is not None:
            params["native_usage_baseline"] = native_usage_baseline
        opened = await worker.send_cmd("open_session", timeout=_OPENCODE_TIMEOUT_S, **params)
        self.track_child(opened["child_pid"])
        prime_count = (
            1
            if prime_after_resume is True
            else (int(prime_after_resume) if prime_after_resume else 0)
        )
        for idx in range(prime_count):
            # Workaround for an omg-harnessd session/load issue on opencode v2.0.20:
            # after session/load, one prompt+cancel per replayed prior turn clears the
            # stalled prompt state so subsequent turns dispatch normally.
            prime_id = f"prime-{opened['latest_seq']}-{idx}"
            await worker.send_cmd(
                "start_turn",
                session_id=session_id,
                turn_id=prime_id,
                prompt="resume-prime",
            )
            await worker.send_cmd(
                "cancel_turn",
                session_id=session_id,
                turn_id=prime_id,
                reason="resume_prime",
            )
            await worker.send_cmd(
                "wait_settled",
                session_id=session_id,
                turn_id=prime_id,
                expect_event_type_counts={"turn.cancelled": 2},
                min_ack_floor=0,
                timeout=_OPENCODE_TIMEOUT_S,
            )
        return opened

    async def spawn_worker(self, *, connect_daemon: bool = True) -> CrashWorkerProcess:
        runner_id = CrashWorkerProcess(
            broker_base_url=self.broker.base_url,
            broker_ws_url="",
            runner_token=self.token,
            cwd=self.cwd,
        ).runner_id
        worker = CrashWorkerProcess(
            broker_base_url=self.broker.base_url,
            broker_ws_url=self.broker.ws_tunnel_url(runner_id),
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
        """Freeze real ``opencode`` PID with SIGSTOP, SIGKILL daemon, restart, assert reaped."""
        self.track_child(child_pid)
        os.kill(child_pid, signal.SIGSTOP)
        await self.daemon.sigkill_and_wait()
        assert is_pid_alive(child_pid), "Stopped opencode child must survive daemon SIGKILL"
        stale_records = self.daemon.provider_process_files()
        assert len(stale_records) >= 1, "Expected dead daemon ownership records before restart"

        await self.daemon.start()
        assert not is_pid_alive(child_pid), (
            f"OrphanReaper failed to reap surviving opencode pid={child_pid} "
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
        with contextlib.suppress(Exception):
            await self.broker.stop()
        with contextlib.suppress(Exception):
            await self.fake_openai.stop()
        for pid in list(self.tracked_child_pids):
            if is_pid_alive(pid):
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
        shutil.rmtree(self.root, ignore_errors=True)


@pytest.fixture()
async def oc_stack(request: pytest.FixtureRequest) -> AsyncIterator[_OpenCodeCrashStack]:
    """Per-test isolated broker + daemon + worker + fake OpenAI stack for real opencode."""
    root = make_short_temp_dir("omg-m2-")
    token = f"m2-oc-token-{request.node.name}"
    stack = _OpenCodeCrashStack(root, token)
    try:
        yield stack
    finally:
        await stack.cleanup()


def _count_assistant_item_records(daemon: HarnessdProcess, session_id: str) -> int:
    return sum(
        1
        for r in daemon.read_journal_records(session_id)
        if (
            r["kind"] == "turn.item"
            and r["event"].get("item", {}).get("kind") == "assistant_message"
        )
    )


# =============================================================================
# K1: Python runner SIGKILL (daemon + real opencode survive)
# =============================================================================


async def test_oc_k1_python_sigkill_c1_stream(oc_stack: _OpenCodeCrashStack) -> None:
    """K1 x C1: Python SIGKILL mid-stream replays real OpenCode output strictly seq > ackFloor."""
    turn_idx = 0

    def _handler(_req: Any) -> FakeOpenAiTextResponse:
        nonlocal turn_idx
        turn_idx += 1
        return FakeOpenAiTextResponse(
            text=f"opencode-k1-c1-reply-{turn_idx}",
            prompt_tokens=15,
            completion_tokens=6,
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="first turn")
    t1_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    floor_after_t1 = t1_settled["acked_floor"]
    assert floor_after_t1 >= 1
    assert oc_stack.daemon.read_ack_floor(sid) == floor_after_t1
    assert "opencode-k1-c1-reply-1" in _extract_assistant_texts(oc_stack.broker.sqlite_items(sid))

    # Turn 2: hold broker sends until turn.done fsyncs, then SIGKILL Python.
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="second turn")
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)
    assert oc_stack.daemon.read_ack_floor(sid) == floor_after_t1
    assert "opencode-k1-c1-reply-2" not in _extract_assistant_texts(
        oc_stack.broker.sqlite_items(sid)
    )

    await w1.sigkill_and_wait()

    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=floor_after_t1)
    assert attached["reattached"] is True
    assert attached["exited"] is False
    latest_seq = attached["latest_seq"]
    assert latest_seq > floor_after_t1

    t2_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t2",
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=latest_seq,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert all(ev["seq"] > floor_after_t1 for ev in t2_settled["seen_events"])
    texts = _extract_assistant_texts(oc_stack.broker.sqlite_items(sid))
    assert texts == ["opencode-k1-c1-reply-1", "opencode-k1-c1-reply-2"]
    assert oc_stack.daemon.read_ack_floor(sid) == latest_seq


async def test_oc_k1_python_sigkill_c2_usage_budget(oc_stack: _OpenCodeCrashStack) -> None:
    """K1 x C2: Python SIGKILL reconciles OpenCode tokens & enforces cost_budget."""
    sentinel = oc_stack.cwd / "k1-c2-should-not-exist.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiTextResponse(
                text="usage-turn-1",
                prompt_tokens=110,
                completion_tokens=40,
            )
        if call_idx == 2:
            return FakeOpenAiTextResponse(
                text="usage-turn-2",
                prompt_tokens=130,
                completion_tokens=50,
            )
        return FakeOpenAiToolCallResponse(
            tool_calls=(
                FakeOpenAiToolCall(
                    id="call_k1_c2_budget",
                    name="shell",
                    arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                ),
            ),
            prompt_tokens=10,
            completion_tokens=5,
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(
        w1,
        sid,
        native_usage_baseline={
            "model": "fake/fake-model",
            "input_tokens": 0,
            "output_tokens": 0,
            "cost_usd": 0.60,
            "usage_seq": 1,
        },
    )

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="usage 1")
    t1_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    floor_after_t1 = t1_settled["acked_floor"]
    assert _read_child_opencode_db_exists(oc_stack.daemon, sid).is_file()

    # Turn 2: hold broker sends until turn.done fsyncs, then SIGKILL Python.
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="usage 2")
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)
    await w1.sigkill_and_wait()

    # Fresh worker attaches with baseline cost exceeding $1.00 cap.
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "cost_budget"},
        max_cost_usd=1.00,
        expensive_models=["fake/fake-model", "fake-model"],
    )
    attached = await w2.send_cmd(
        "attach_session",
        session_id=sid,
        ack_floor=floor_after_t1,
        native_usage_baseline={
            "model": "fake/fake-model",
            "input_tokens": 110,
            "output_tokens": 40,
            "cost_usd": 1.25,
            "usage_seq": 2,
        },
    )
    assert attached["reconciled_usage"] is not None
    assert attached["reconciled_usage"]["cost_usd"] == pytest.approx(1.25)
    assert attached["reconciled_usage"]["input_tokens"] >= 240
    assert attached["reconciled_usage"]["output_tokens"] >= 90

    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t2",
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )
    # Baseline $1.25 supersedes T1's $0.60 with a single $0.65 delta (no double counting).
    assert oc_stack.broker.sqlite_daily_cost() == pytest.approx(1.25)
    usage = oc_stack.broker.sqlite_session_usage(sid)
    assert usage["input_tokens"] >= 110
    assert usage["output_tokens"] >= 40

    # Turn 3 tries shell tool call -> cost_budget MUST deny ($1.25 >= $1.00).
    await w2.send_cmd("start_turn", session_id=sid, turn_id="t3", prompt="touch sentinel")
    t3_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t3",
        expect_event_types=["policy.verdict_applied"],
        expect_any_event_types=["turn.done", "turn.cancelled"],
        min_policy_verdict_count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert any(
        v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
        for v in t3_settled["policy_verdicts"]
    )
    assert not sentinel.exists()


async def test_oc_k1_python_sigkill_c3_approval(oc_stack: _OpenCodeCrashStack) -> None:
    """K1 x C3: Python SIGKILL while approval parked recovers cached verdict with 1 card."""
    sentinel = oc_stack.cwd / "k1-c3-approved.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id="call_k1_c3_ok",
                        name="shell",
                        arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="approval-k1-c3-done")

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    sse = await oc_stack.open_sse(sid)
    await oc_stack.open_opencode(w1, sid)
    await w1.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "ask"},
    )

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="run shell tool")
    matches = await sse.wait_for(
        lambda ev: ev.get("type") == "response.elicitation_request",
        count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    elicit_id = str(matches[0]["elicitation_id"])

    # SIGKILL Python while approval card is parked on omnigentd.
    await w1.sigkill_and_wait()
    await oc_stack.broker.resolve_elicitation(sid, elicit_id, action="accept")

    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "ask"},
    )
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    assert any(a["elicitation_id"] == elicit_id for a in attached["open_approvals"])

    settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["approval.verdict_applied", "turn.done"],
        min_ack_floor=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )

    cards = sse.matching(
        lambda ev: (
            ev.get("type") == "response.elicitation_request"
            and ev.get("elicitation_id") == elicit_id
        )
    )
    assert len(cards) == 1
    assert sentinel.exists()
    applied = [
        ev["event"]
        for ev in settled["seen_events"]
        if ev["type"] == "approval.verdict_applied"
        and ev["event"].get("elicitation_id") == elicit_id
    ]
    assert len(applied) == 1
    assert applied[0]["action"] == "accept"


async def test_oc_k1_python_sigkill_c4_fail_closed_policy(oc_stack: _OpenCodeCrashStack) -> None:
    """K1 x C4: Python SIGKILL during PHASE_TOOL_CALL fails CLOSED and blocks real shell tool."""
    sentinel = oc_stack.cwd / "k1-c4-forbidden.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id="call_k1_c4_deny",
                        name="shell",
                        arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="tool-was-denied")

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)
    await w1.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "hang"},
    )

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="run forbidden shell")
    await w1.wait_milestone(
        "policy_evaluator_parked",
        predicate=lambda m: m.get("phase") == "PHASE_TOOL_CALL",
        timeout=_OPENCODE_TIMEOUT_S,
    )

    # SIGKILL Python while PHASE_TOOL_CALL is parked -> daemon fails CLOSED immediately.
    await w1.sigkill_and_wait()

    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["policy.verdict_applied"],
        expect_any_event_types=["turn.done", "turn.cancelled"],
        min_ack_floor=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )

    verdicts = [
        ev["event"]
        for ev in settled["seen_events"]
        if ev["type"] == "policy.verdict_applied" and ev["event"]["phase"] == "PHASE_TOOL_CALL"
    ]
    assert len(verdicts) == 1
    assert verdicts[0]["action"] == "POLICY_ACTION_DENY"
    assert verdicts[0].get("fail_closed") is True
    assert not sentinel.exists()


async def test_oc_k1_python_sigkill_c5_cancel_done(oc_stack: _OpenCodeCrashStack) -> None:
    """K1 x C5: Python SIGKILL after turn.cancelled fsync replays terminal idle status once."""
    req_seen = asyncio.Event()
    release_req = asyncio.Event()

    def _handler(_req: Any) -> FakeOpenAiTextResponse:
        return FakeOpenAiTextResponse(
            text="should-be-cancelled",
            on_request_seen=req_seen,
            hold_before_start=release_req,
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="slow cancel turn")
    await asyncio.wait_for(req_seen.wait(), timeout=_OPENCODE_TIMEOUT_S)

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd(
        "arm_breakpoint", kind="after_event", event_type="turn.cancelled", pause=True
    )
    await w1.send_cmd("cancel_turn", session_id=sid, turn_id="t1", reason="user_cancel")
    await w1.wait_milestone("after_event:turn.cancelled", timeout=_OPENCODE_TIMEOUT_S)
    release_req.set()

    await w1.sigkill_and_wait()

    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    assert oc_stack.broker.sqlite_live_status(sid) == "idle"
    assert oc_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


# =============================================================================
# K2: omg-harnessd daemon SIGKILL (+ OrphanReaper + MAX_PROCESS_LOSS = 3)
# =============================================================================


async def test_oc_k2_daemon_sigkill_c1_stream(oc_stack: _OpenCodeCrashStack) -> None:
    """K2 x C1: Daemon SIGKILL reaps real opencode & enforces MAX_PROCESS_LOSS=3."""
    release_gates: list[asyncio.Event] = []
    seen_gates: list[asyncio.Event] = []
    turn_idx = 0

    def _handler(_req: Any) -> FakeOpenAiTextResponse:
        nonlocal turn_idx
        turn_idx += 1
        if turn_idx == 1:
            return FakeOpenAiTextResponse(text="oc-k2-persisted-turn-1")
        seen = asyncio.Event()
        hold = asyncio.Event()
        seen_gates.append(seen)
        release_gates.append(hold)
        return FakeOpenAiTextResponse(
            text=f"oc-k2-killed-{turn_idx}",
            on_request_seen=seen,
            hold_before_start=hold,
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    opened = await oc_stack.open_opencode(w1, sid)
    ext_id = opened["external_session_id"]
    child_pid = opened["child_pid"]

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="turn 1")
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert _extract_assistant_texts(oc_stack.broker.sqlite_items(sid)) == [
        "oc-k2-persisted-turn-1"
    ]

    for loss_idx in range(1, MAX_PROCESS_LOSS + 1):
        prior_seen_count = len(seen_gates)
        await w1.send_cmd(
            "start_turn",
            session_id=sid,
            turn_id=f"loss-t-{loss_idx}",
            prompt=f"hold turn {loss_idx}",
        )
        await oc_stack.fake_openai.wait_for_requests(1 + loss_idx, timeout=_OPENCODE_TIMEOUT_S)
        assert len(seen_gates) > prior_seen_count
        await asyncio.wait_for(seen_gates[-1].wait(), timeout=_OPENCODE_TIMEOUT_S)

        await oc_stack.k2_kill_daemon_and_verify_reap(child_pid)
        release_gates[-1].set()

        await w1.send_cmd(
            "connect_daemon",
            socket_path=str(oc_stack.daemon.socket_path),
            token_path=str(oc_stack.daemon.token_path),
        )
        reconciled = await w1.send_cmd(
            "reconcile",
            known_sessions=[{"session_id": sid, "status": "running"}],
        )
        orphans = [o for o in reconciled["orphaned_sessions"] if o["session_id"] == sid]
        assert len(orphans) == 1
        assert orphans[0]["process_loss_count"] == loss_idx

        reopened = await oc_stack.open_opencode(
            w1,
            sid,
            external_session_id=ext_id,
            prime_after_resume=(1 + loss_idx if loss_idx < MAX_PROCESS_LOSS else 0),
        )
        child_pid = reopened["child_pid"]
        assert reopened["process_loss_count"] == loss_idx

    with pytest.raises(WorkerCommandError) as exc_info:
        await w1.send_cmd(
            "start_turn",
            session_id=sid,
            turn_id="after-cap",
            prompt="must fail",
        )
    assert exc_info.value.error_code == RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED
    assert _extract_assistant_texts(oc_stack.broker.sqlite_items(sid)) == [
        "oc-k2-persisted-turn-1"
    ]


async def test_oc_k2_daemon_sigkill_c2_usage_budget(oc_stack: _OpenCodeCrashStack) -> None:
    """K2 x C2: Daemon SIGKILL reconciles real OPENCODE_DB usage & enforces cost_budget."""
    sentinel = oc_stack.cwd / "k2-c2-should-not-exist.txt"
    req_2_seen = asyncio.Event()
    req_2_release = asyncio.Event()
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiTextResponse(
                text="k2-c2-usage-1",
                prompt_tokens=200,
                completion_tokens=80,
            )
        if call_idx == 2:
            return FakeOpenAiTextResponse(
                text="k2-c2-in-flight",
                on_request_seen=req_2_seen,
                hold_before_start=req_2_release,
            )
        return FakeOpenAiToolCallResponse(
            tool_calls=(
                FakeOpenAiToolCall(
                    id="call_k2_c2_budget",
                    name="shell",
                    arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                ),
            )
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    opened = await oc_stack.open_opencode(
        w1,
        sid,
        native_usage_baseline={
            "model": "fake/fake-model",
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
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert _read_child_opencode_db_exists(oc_stack.daemon, sid).is_file()

    # Hold Turn 2 mid-request, then SIGKILL daemon and verify OrphanReaper reaps child.
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="mid-turn kill")
    await asyncio.wait_for(req_2_seen.wait(), timeout=_OPENCODE_TIMEOUT_S)
    await oc_stack.k2_kill_daemon_and_verify_reap(child_pid)
    req_2_release.set()

    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(oc_stack.daemon.socket_path),
        token_path=str(oc_stack.daemon.token_path),
    )
    await w1.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "cost_budget"},
        max_cost_usd=1.00,
        expensive_models=["fake/fake-model", "fake-model"],
    )
    reconciled = await w1.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1

    # Cold-resume reconciles real OPENCODE_DB tokens + higher baseline cost ($1.50 >= $1.00).
    reopened = await oc_stack.open_opencode(
        w1,
        sid,
        external_session_id=ext_id,
        native_usage_baseline={
            "model": "fake/fake-model",
            "input_tokens": 50,
            "output_tokens": 20,
            "cost_usd": 1.50,
            "usage_seq": 2,
        },
        prime_after_resume=2,
    )
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        expect_event_types=["usage.report"],
        min_ack_floor=reopened["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )
    usage = oc_stack.broker.sqlite_session_usage(sid)
    assert usage["input_tokens"] >= 200
    assert usage["output_tokens"] >= 80
    assert usage["total_cost_usd"] == pytest.approx(1.50)
    assert oc_stack.broker.sqlite_daily_cost() == pytest.approx(1.50)

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t3", prompt="run gated shell")
    t3_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t3",
        expect_event_types=["policy.verdict_applied"],
        expect_any_event_types=["turn.done", "turn.cancelled"],
        min_policy_verdict_count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert any(
        v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
        for v in t3_settled["policy_verdicts"]
    )
    assert not sentinel.exists()


async def test_oc_k2_daemon_sigkill_c3_approval(oc_stack: _OpenCodeCrashStack) -> None:
    """K2 x C3: Daemon SIGKILL reaps real opencode & settles orphaned approval card."""
    sentinel = oc_stack.cwd / "k2-c3-must-not-run.txt"

    def _handler(_req: Any) -> FakeOpenAiToolCallResponse:
        return FakeOpenAiToolCallResponse(
            tool_calls=(
                FakeOpenAiToolCall(
                    id="call_k2_c3_orphan",
                    name="shell",
                    arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                ),
            )
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    sse = await oc_stack.open_sse(sid)
    opened = await oc_stack.open_opencode(w1, sid)
    child_pid = opened["child_pid"]
    await w1.send_cmd("configure_policy", mode="allow", phase_modes={"PHASE_TOOL_CALL": "ask"})

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="ask permission")
    matches = await sse.wait_for(
        lambda ev: ev.get("type") == "response.elicitation_request",
        count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    elicit_id = str(matches[0]["elicitation_id"])
    assert (await oc_stack.broker.get_elicitation(sid, elicit_id))["status"] == "pending"

    await oc_stack.k2_kill_daemon_and_verify_reap(child_pid)

    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(oc_stack.daemon.socket_path),
        token_path=str(oc_stack.daemon.token_path),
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
    assert (await oc_stack.broker.get_elicitation(sid, elicit_id))["status"] == "resolved"
    assert not sentinel.exists()
    assert oc_stack.broker.sqlite_live_status(sid) == "failed"


async def test_oc_k2_daemon_sigkill_c4_fail_closed_policy(oc_stack: _OpenCodeCrashStack) -> None:
    """K2 x C4: Daemon SIGKILL mid-policy reaps opencode & reconciles PHASE_TOOL_CALL deny."""
    sentinel = oc_stack.cwd / "k2-c4-must-not-run.txt"

    def _handler(_req: Any) -> FakeOpenAiToolCallResponse:
        return FakeOpenAiToolCallResponse(
            tool_calls=(
                FakeOpenAiToolCall(
                    id="call_k2_c4_hang",
                    name="shell",
                    arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                ),
            )
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    opened = await oc_stack.open_opencode(w1, sid)
    child_pid = opened["child_pid"]
    await w1.send_cmd("configure_policy", mode="allow", phase_modes={"PHASE_TOOL_CALL": "hang"})

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="run hung policy tool")
    await w1.wait_milestone(
        "policy_evaluator_parked",
        predicate=lambda m: m.get("phase") == "PHASE_TOOL_CALL",
        timeout=_OPENCODE_TIMEOUT_S,
    )

    await oc_stack.k2_kill_daemon_and_verify_reap(child_pid)

    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(oc_stack.daemon.socket_path),
        token_path=str(oc_stack.daemon.token_path),
    )
    reconciled = await w1.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1

    journal = oc_stack.daemon.read_journal_records(sid)
    verdicts = [
        r["event"]
        for r in journal
        if r["kind"] == "policy.verdict_applied" and r["event"]["phase"] == "PHASE_TOOL_CALL"
    ]
    assert len(verdicts) == 1
    assert verdicts[0]["action"] == "POLICY_ACTION_DENY"
    assert verdicts[0].get("fail_closed") is True
    assert not sentinel.exists()
    assert oc_stack.broker.sqlite_live_status(sid) == "failed"


async def test_oc_k2_daemon_sigkill_c5_cancel_done(oc_stack: _OpenCodeCrashStack) -> None:
    """K2 x C5: Daemon SIGKILL mid-turn settles orphan failed, cold-resume completes idle."""
    req_1_seen = asyncio.Event()
    req_1_release = asyncio.Event()
    call_idx = 0

    def _handler(_req: Any) -> FakeOpenAiTextResponse:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiTextResponse(
                text="killed-mid-turn",
                on_request_seen=req_1_seen,
                hold_before_start=req_1_release,
            )
        return FakeOpenAiTextResponse(text="oc-k2-c5-recovered")

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    opened = await oc_stack.open_opencode(w1, sid)
    ext_id = opened["external_session_id"]
    child_pid = opened["child_pid"]

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="active turn")
    await asyncio.wait_for(req_1_seen.wait(), timeout=_OPENCODE_TIMEOUT_S)

    await oc_stack.k2_kill_daemon_and_verify_reap(child_pid)
    req_1_release.set()

    await w1.send_cmd(
        "connect_daemon",
        socket_path=str(oc_stack.daemon.socket_path),
        token_path=str(oc_stack.daemon.token_path),
    )
    reconciled = await w1.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1
    assert oc_stack.broker.sqlite_live_status(sid) == "failed"

    reopened = await oc_stack.open_opencode(
        w1,
        sid,
        external_session_id=ext_id,
        prime_after_resume=True,
    )
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="recover turn")
    await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t2",
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=reopened["latest_seq"] + 1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert oc_stack.broker.sqlite_live_status(sid) == "idle"
    assert "oc-k2-c5-recovered" in _extract_assistant_texts(oc_stack.broker.sqlite_items(sid))


# =============================================================================
# K3: Both Python + omg-harnessd SIGKILL post-fsync / pre-broker-Ack
# =============================================================================


async def test_oc_k3_both_sigkill_post_fsync_pre_ack_c1_stream(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K3 x C1: Both killed post-fsync / pre-broker-Ack replays OpenCode output with zero loss."""
    oc_stack.set_openai_handler(lambda _req: FakeOpenAiTextResponse(text="oc-k3-c1-durable"))
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="stream k3")
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)

    assert _count_assistant_item_records(oc_stack.daemon, sid) >= 1
    assert oc_stack.broker.sqlite_items(sid) == []
    assert oc_stack.daemon.read_ack_floor(sid) == 0

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    assert _extract_assistant_texts(oc_stack.broker.sqlite_items(sid)) == ["oc-k3-c1-durable"]
    assert oc_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


async def test_oc_k3_both_sigkill_post_fsync_pre_ack_c2_usage_budget(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K3 x C2: Both killed post-fsync / pre-Ack reconciles 3-way max usage & enforces budget."""
    sentinel = oc_stack.cwd / "k3-c2-blocked.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiTextResponse(
                text="oc-k3-c2-usage",
                prompt_tokens=150,
                completion_tokens=60,
            )
        return FakeOpenAiToolCallResponse(
            tool_calls=(
                FakeOpenAiToolCall(
                    id="call_k3_c2_deny",
                    name="shell",
                    arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                ),
            )
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    opened = await oc_stack.open_opencode(w1, sid)
    ext_id = opened["external_session_id"]

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="usage k3")
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)
    assert oc_stack.broker.sqlite_daily_cost() == pytest.approx(0.0)

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "cost_budget"},
        max_cost_usd=1.00,
        expensive_models=["fake/fake-model", "fake-model"],
    )
    attached = await w2.send_cmd(
        "attach_session",
        session_id=sid,
        ack_floor=0,
        native_usage_baseline={
            "model": "fake/fake-model",
            "input_tokens": 50,
            "output_tokens": 20,
            "cost_usd": 1.50,
            "usage_seq": 2,
        },
    )
    assert attached["reconciled_usage"] is not None
    assert attached["reconciled_usage"]["cost_usd"] == pytest.approx(1.50)
    assert attached["reconciled_usage"]["input_tokens"] >= 150

    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    await oc_stack.open_opencode(
        w2,
        sid,
        external_session_id=ext_id,
        prime_after_resume=True,
    )
    await w2.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="budget check")
    t2_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t2",
        expect_event_types=["policy.verdict_applied"],
        expect_any_event_types=["turn.done", "turn.cancelled"],
        min_policy_verdict_count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert any(
        v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
        for v in t2_settled["policy_verdicts"]
    )
    assert not sentinel.exists()


async def test_oc_k3_both_sigkill_post_fsync_pre_ack_c3_approval(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K3 x C3: Both killed post-verdict-fsync / pre-Ack replays with 1 card & 1 assistant item."""
    sentinel = oc_stack.cwd / "k3-c3-approved.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id="call_k3_c3_ok",
                        name="shell",
                        arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="oc-k3-c3-after-approval")

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    sse = await oc_stack.open_sse(sid)
    await oc_stack.open_opencode(w1, sid)
    await w1.send_cmd("configure_policy", mode="allow", phase_modes={"PHASE_TOOL_CALL": "ask"})
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="approval k3")
    matches = await sse.wait_for(
        lambda ev: ev.get("type") == "response.elicitation_request",
        count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    elicit_id = str(matches[0]["elicitation_id"])
    await oc_stack.broker.resolve_elicitation(sid, elicit_id, action="accept")
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)

    journal_kinds = [r["kind"] for r in oc_stack.daemon.read_journal_records(sid)]
    assert "approval.verdict" in journal_kinds
    assert "approval.verdict_applied" in journal_kinds
    assert oc_stack.broker.sqlite_items(sid) == []

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    assert attached["open_approvals"] == []
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["approval.verdict_applied", "turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    assert len(sse.matching(lambda ev: ev.get("type") == "response.elicitation_request")) == 1
    assert sentinel.exists()
    assert _extract_assistant_texts(oc_stack.broker.sqlite_items(sid)) == [
        "oc-k3-c3-after-approval"
    ]


async def test_oc_k3_both_sigkill_post_fsync_pre_ack_c4_fail_closed_policy(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K3 x C4: Both killed post-deny-fsync / pre-Ack keeps real shell tool blocked."""
    sentinel = oc_stack.cwd / "k3-c4-forbidden.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id="call_k3_c4_deny",
                        name="shell",
                        arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="oc-k3-c4-denied-reply")

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)
    await w1.send_cmd("configure_policy", mode="allow", phase_modes={"PHASE_TOOL_CALL": "raise"})
    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd(
        "arm_breakpoint",
        kind="after_event",
        event_types=["turn.done", "turn.cancelled"],
        pause=True,
    )

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="forbidden k3")
    await w1.wait_milestone("after_event:any", timeout=_OPENCODE_TIMEOUT_S)

    verdicts = [
        r["event"]
        for r in oc_stack.daemon.read_journal_records(sid)
        if r["kind"] == "policy.verdict_applied" and r["event"]["phase"] == "PHASE_TOOL_CALL"
    ]
    assert len(verdicts) == 1 and verdicts[0]["action"] == "POLICY_ACTION_DENY"
    assert not sentinel.exists()

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["policy.verdict_applied"],
        expect_any_event_types=["turn.done", "turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert not sentinel.exists()
    assert oc_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


async def test_oc_k3_both_sigkill_post_fsync_pre_ack_c5_cancel_done(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K3 x C5: Both killed post-cancel-fsync / pre-Ack replays terminal idle cleanly."""
    req_seen = asyncio.Event()
    req_release = asyncio.Event()

    def _handler(_req: Any) -> FakeOpenAiTextResponse:
        return FakeOpenAiTextResponse(
            text="cancel-k3-never-sent",
            on_request_seen=req_seen,
            hold_before_start=req_release,
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="slow cancel k3")
    await asyncio.wait_for(req_seen.wait(), timeout=_OPENCODE_TIMEOUT_S)

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd(
        "arm_breakpoint", kind="after_event", event_type="turn.cancelled", pause=True
    )
    await w1.send_cmd("cancel_turn", session_id=sid, turn_id="t1", reason="k3_cancel")
    await w1.wait_milestone("after_event:turn.cancelled", timeout=_OPENCODE_TIMEOUT_S)
    req_release.set()

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert oc_stack.broker.sqlite_live_status(sid) == "idle"
    assert oc_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


# =============================================================================
# K4: Both Python + omg-harnessd SIGKILL post-omg-store-commit / pre-ackFloor
# =============================================================================


async def test_oc_k4_both_sigkill_post_commit_pre_ack_floor_c1_stream(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K4 x C1: Replay after broker commit produces ZERO duplicate OpenCode items."""
    oc_stack.set_openai_handler(lambda _req: FakeOpenAiTextResponse(text="oc-k4-c1-deduped"))
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)

    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=1)
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=False)
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="stream k4")
    milestone = await w1.wait_milestone("post_commit_pre_ack_floor", timeout=_OPENCODE_TIMEOUT_S)
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)
    stale_floor = oc_stack.daemon.read_ack_floor(sid)
    assert stale_floor < milestone["target_ack_floor"]

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    assert _extract_assistant_texts(oc_stack.broker.sqlite_items(sid)) == ["oc-k4-c1-deduped"]
    assert oc_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


async def test_oc_k4_both_sigkill_post_commit_pre_ack_floor_c2_usage_budget(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K4 x C2: Replay after usage commit yields ZERO duplicate daily cost & enforces budget."""
    sentinel = oc_stack.cwd / "k4-c2-blocked.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiTextResponse(
                text="oc-k4-c2-usage",
                prompt_tokens=180,
                completion_tokens=70,
            )
        return FakeOpenAiToolCallResponse(
            tool_calls=(
                FakeOpenAiToolCall(
                    id="call_k4_c2_deny",
                    name="shell",
                    arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                ),
            )
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    sse = await oc_stack.open_sse(sid)
    await w1.send_cmd(
        "arm_breakpoint",
        kind="before_session_ack",
        min_floor=1,
        event_type="external_session_usage",
    )
    opened = await oc_stack.open_opencode(
        w1,
        sid,
        native_usage_baseline={
            "model": "fake/fake-model",
            "input_tokens": 0,
            "output_tokens": 0,
            "cost_usd": 1.20,
            "usage_seq": 1,
        },
    )
    ext_id = opened["external_session_id"]

    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=False)
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="usage k4")
    milestone = await w1.wait_milestone("post_commit_pre_ack_floor", timeout=_OPENCODE_TIMEOUT_S)
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)
    cost_before_kill = oc_stack.broker.sqlite_daily_cost()
    assert cost_before_kill == pytest.approx(1.20)
    stale_floor = oc_stack.daemon.read_ack_floor(sid)
    assert stale_floor < milestone["target_ack_floor"]

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "cost_budget"},
        max_cost_usd=1.00,
        expensive_models=["fake/fake-model", "fake-model"],
    )
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["usage.report", "turn.done"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    assert oc_stack.broker.sqlite_daily_cost() == pytest.approx(cost_before_kill)
    usage = oc_stack.broker.sqlite_session_usage(sid)
    assert usage["total_cost_usd"] == pytest.approx(1.20)
    assert usage["input_tokens"] >= 180
    assert usage["output_tokens"] >= 70
    assert len(sse.matching(lambda ev: ev.get("type") == "session.usage")) >= 1

    await oc_stack.open_opencode(
        w2,
        sid,
        external_session_id=ext_id,
        prime_after_resume=True,
    )
    await w2.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="budget check k4")
    t2_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t2",
        expect_event_types=["policy.verdict_applied"],
        expect_any_event_types=["turn.done", "turn.cancelled"],
        min_policy_verdict_count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert any(
        v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
        for v in t2_settled["policy_verdicts"]
    )
    assert not sentinel.exists()


async def test_oc_k4_both_sigkill_post_commit_pre_ack_floor_c3_approval(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K4 x C3: Replay after approval commit produces ZERO duplicate cards, verdicts, or items."""
    sentinel = oc_stack.cwd / "k4-c3-approved.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id="call_k4_c3_ok",
                        name="shell",
                        arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="oc-k4-c3-once")

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    sse = await oc_stack.open_sse(sid)
    await oc_stack.open_opencode(w1, sid)
    await w1.send_cmd("configure_policy", mode="allow", phase_modes={"PHASE_TOOL_CALL": "ask"})
    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=2)
    await w1.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=False)

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="approval k4")
    matches = await sse.wait_for(
        lambda ev: ev.get("type") == "response.elicitation_request",
        count=1,
        timeout=_OPENCODE_TIMEOUT_S,
    )
    elicit_id = str(matches[0]["elicitation_id"])
    await oc_stack.broker.resolve_elicitation(sid, elicit_id, action="accept")
    await w1.wait_milestone("post_commit_pre_ack_floor", timeout=_OPENCODE_TIMEOUT_S)
    await w1.wait_milestone("after_event:turn.done", timeout=_OPENCODE_TIMEOUT_S)
    stale_floor = oc_stack.daemon.read_ack_floor(sid)

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["approval.verdict_applied", "turn.item", "turn.done"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    assert len(sse.matching(lambda ev: ev.get("type") == "response.elicitation_request")) == 1
    assert sentinel.exists()
    assert _extract_assistant_texts(oc_stack.broker.sqlite_items(sid)) == ["oc-k4-c3-once"]
    applied = [
        r
        for r in oc_stack.daemon.read_journal_records(sid)
        if r["kind"] == "approval.verdict_applied" and r["event"]["elicitation_id"] == elicit_id
    ]
    assert len(applied) == 1


async def test_oc_k4_both_sigkill_post_commit_pre_ack_floor_c4_fail_closed_policy(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K4 x C4: Replay after fail-closed policy commit keeps real shell tool blocked."""
    sentinel = oc_stack.cwd / "k4-c4-forbidden.txt"
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeOpenAiToolCallResponse(
                tool_calls=(
                    FakeOpenAiToolCall(
                        id="call_k4_c4_deny",
                        name="shell",
                        arguments={"command": f"touch {json.dumps(str(sentinel))}"},
                    ),
                )
            )
        return FakeOpenAiTextResponse(text="oc-k4-c4-blocked")

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)
    await w1.send_cmd("configure_policy", mode="allow", phase_modes={"PHASE_TOOL_CALL": "raise"})
    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=2)
    await w1.send_cmd(
        "arm_breakpoint",
        kind="after_event",
        event_types=["turn.done", "turn.cancelled"],
        pause=False,
    )

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="forbidden k4")
    await w1.wait_milestone("post_commit_pre_ack_floor", timeout=_OPENCODE_TIMEOUT_S)
    await w1.wait_milestone("after_event:any", timeout=_OPENCODE_TIMEOUT_S)
    assert not sentinel.exists()
    stale_floor = oc_stack.daemon.read_ack_floor(sid)

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["policy.verdict_applied"],
        expect_any_event_types=["turn.done", "turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )
    assert not sentinel.exists()
    assert oc_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]


async def test_oc_k4_both_sigkill_post_commit_pre_ack_floor_c5_cancel_done(
    oc_stack: _OpenCodeCrashStack,
) -> None:
    """K4 x C5: Replay after cancel commit settles cleanly with zero duplicate cancel edges."""
    req_seen = asyncio.Event()
    req_release = asyncio.Event()

    def _handler(_req: Any) -> FakeOpenAiTextResponse:
        return FakeOpenAiTextResponse(
            text="cancel-k4-never-sent",
            on_request_seen=req_seen,
            hold_before_start=req_release,
        )

    oc_stack.set_openai_handler(_handler)
    w1, sid = await oc_stack.start()
    await oc_stack.open_opencode(w1, sid)

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="slow cancel k4")
    await asyncio.wait_for(req_seen.wait(), timeout=_OPENCODE_TIMEOUT_S)

    await w1.send_cmd("arm_breakpoint", kind="before_session_ack", min_floor=1)
    await w1.send_cmd(
        "arm_breakpoint", kind="after_event", event_type="turn.cancelled", pause=False
    )
    await w1.send_cmd("cancel_turn", session_id=sid, turn_id="t1", reason="k4_cancel")
    await w1.wait_milestone("post_commit_pre_ack_floor", timeout=_OPENCODE_TIMEOUT_S)
    await w1.wait_milestone("after_event:turn.cancelled", timeout=_OPENCODE_TIMEOUT_S)
    req_release.set()
    stale_floor = oc_stack.daemon.read_ack_floor(sid)

    await w1.sigkill_and_wait()
    await oc_stack.daemon.sigkill_and_wait()

    await oc_stack.daemon.start()
    w2 = await oc_stack.spawn_worker(connect_daemon=True)
    attached = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor)
    await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.cancelled"],
        min_ack_floor=attached["latest_seq"],
        timeout=_OPENCODE_TIMEOUT_S,
    )

    assert oc_stack.broker.sqlite_live_status(sid) == "idle"
    assert oc_stack.daemon.read_ack_floor(sid) == attached["latest_seq"]
    cancel_records = [
        r
        for r in oc_stack.daemon.read_journal_records(sid)
        if r["kind"] == "turn.cancelled" and r["event"].get("turn_id") == "t1"
    ]
    assert len(cancel_records) == 1
