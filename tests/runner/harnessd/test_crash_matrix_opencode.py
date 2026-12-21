"""Real-OpenCode OS-crash gate suite (``@pytest.mark.realproc``, ZERO sleeps).

Retains the three OpenCode-specific ACP/process-kill cells against a shared
module-scoped ``omnigentd`` broker and ``FakeOpenAiServer``:
1. ``test_oc_k1_python_sigkill_c1_stream``: real ``opencode`` survives Python
   ``SIGKILL`` and replays cleanly on reattach.
2. ``test_oc_k2_daemon_sigkill_c2_usage_budget``: daemon ``SIGKILL`` reconciles
   real ``OPENCODE_DB`` usage and enforces ``cost_budget`` on cold resume.
3. ``test_oc_k4_both_sigkill_post_commit_pre_ack_floor_c5_cancel_done``: verifies
   cancel deduplication under real ``SIGKILL`` post-commit / pre-``ackFloor``.

All other daemon/broker matrix cells are covered harness-agnostically by
``test_crash_invariants.py`` and ``test_crash_matrix.py``.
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
    shared_fake_openai,  # noqa: F401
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

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]

_OPENCODE_TIMEOUT_S = 45.0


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
    """Per-test ``omg-harnessd`` + worker(s) sharing module-scoped broker and fake OpenAI."""

    def __init__(
        self,
        broker: BrokerProcess,
        fake_openai: FakeOpenAiServer,
        root: Path,
        token: str,
    ) -> None:
        self.broker = broker
        self.fake_openai = fake_openai
        self.root = root
        self.cwd = root / "work"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.token = token
        self.opencode_bin = resolve_opencode_bin()
        self.daemon = HarnessdProcess(root / "harnessd")
        self.workers: list[CrashWorkerProcess] = []
        self.tracked_child_pids: set[int] = set()

    def gateway_env(self) -> dict[str, str]:
        return opencode_gateway_env(
            self.fake_openai.base_url,
            opencode_path=self.opencode_bin,
        )

    def set_openai_handler(self, handler: FakeOpenAiHandler) -> None:
        self.fake_openai.set_handler(handler)

    async def start(self) -> tuple[CrashWorkerProcess, str]:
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
            # Workaround for omg-harnessd session/load on opencode v2.0.20: one
            # prompt+cancel per replayed turn clears stalled prompt state.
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
                expect_event_type_counts={"turn.cancelled": 1},
                min_ack_floor=0,
                timeout=_OPENCODE_TIMEOUT_S,
            )
        return opened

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
async def oc_stack(
    request: pytest.FixtureRequest,
    shared_broker: BrokerProcess,  # noqa: F811
    shared_fake_openai: FakeOpenAiServer,  # noqa: F811
) -> AsyncIterator[_OpenCodeCrashStack]:
    shared_fake_openai.reset()
    root = make_short_temp_dir("omg-m2-")
    stack = _OpenCodeCrashStack(
        shared_broker,
        shared_fake_openai,
        root,
        f"m2-oc-token-{request.node.name}",
    )
    try:
        yield stack
    finally:
        await stack.cleanup()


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


async def test_oc_k2_daemon_sigkill_c2_usage_budget(oc_stack: _OpenCodeCrashStack) -> None:
    """K2 x C2: Daemon SIGKILL reconciles real OPENCODE_DB usage & enforces cost_budget."""
    daily_before = oc_stack.broker.sqlite_daily_cost()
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
    assert oc_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(1.50)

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
