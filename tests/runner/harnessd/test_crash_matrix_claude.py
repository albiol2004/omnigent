"""Real-Claude OS-crash gate suite (``@pytest.mark.realproc``, ZERO sleeps).

Exercises K1-K4 x C1-C5 against real ``omnigentd``, real ``omg-harnessd``,
real ``claude`` CLI, and loopback ``FakeAnthropicServer`` with isolated temp
``CLAUDE_CONFIG_DIR`` (never touching real ``~/.claude``):
1. ``test_claude_k1_python_sigkill_c1_stream``: Python ``SIGKILL`` mid-stream ->
   reattach, real ``claude`` child survives, zero lost deltas/items, ``ackFloor`` advances.
2. ``test_claude_k2_daemon_sigkill_c2_jsonl_usage_budget``: ``omg-harnessd``
   ``SIGKILL`` -> cold reopen reconciles real Claude JSONL usage via
   ``max(vendor, journal, baseline)``, zero duplicate daily cost, budget enforced.
3. ``test_claude_k3_both_sigkill_post_fsync_pre_ack_c3_approval_and_c4_policy``:
   Both killed post-``fsync``/pre-broker-``Ack`` -> replays ``canUseTool`` approval
   without duplicate cards AND enforces ``PHASE_TOOL_CALL`` (``PreToolUse``) fail-closed.
4. ``test_claude_k4_both_sigkill_post_commit_pre_ack_floor_c1_c2_c5_dedup``:
   Both killed post-``omg-store``-commit/pre-``ackFloor`` -> replays stream,
   usage, and cancel with zero duplicate SQLite items, zero duplicate daily cost,
   and a single canonical ``turn:<id>:cancelled`` record.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import signal
import uuid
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
    shared_fake_anthropic,  # noqa: F401
)
from tests.runner.harnessd._fake_anthropic_server import (
    FakeAnthropicHandler,
    FakeAnthropicServer,
    FakeAnthropicTextStep,
    FakeAnthropicToolUseStep,
    claude_gateway_env,
    resolve_claude_bin,
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]

_CLAUDE_TIMEOUT_S = 45.0


def _jsonl_files_under(claude_config_dir: Path) -> list[Path]:
    projects_dir = claude_config_dir / "projects"
    if not projects_dir.exists():
        return []
    return sorted(projects_dir.rglob("*.jsonl"))


def _sum_claude_jsonl_usage(jsonl_path: Path) -> tuple[int, int]:
    """Sum Claude assistant JSONL token totals, deduplicated by ``message.id``."""
    by_msg: dict[str, tuple[int, int]] = {}
    for line in jsonl_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        entry = json.loads(line)
        if entry.get("type") != "assistant":
            continue
        msg = entry.get("message")
        if not isinstance(msg, dict):
            continue
        msg_id = msg.get("id")
        usage = msg.get("usage")
        if not isinstance(msg_id, str) or not isinstance(usage, dict):
            continue
        by_msg[msg_id] = (
            int(usage.get("input_tokens") or 0),
            int(usage.get("output_tokens") or 0),
        )
    return (
        sum(inp for inp, _ in by_msg.values()),
        sum(out for _, out in by_msg.values()),
    )


def _append_claude_jsonl_assistant_turn(
    jsonl_path: Path,
    *,
    message_id: str,
    model: str,
    input_tokens: int,
    output_tokens: int,
) -> None:
    """Append a valid Claude assistant JSONL entry with a distinct ``message.id``."""
    template: dict[str, Any] | None = None
    for line in jsonl_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        entry = json.loads(line)
        if entry.get("type") == "assistant" and isinstance(entry.get("message"), dict):
            template = entry
    assert template is not None, f"No assistant JSONL entry found in {jsonl_path}"
    new_entry = dict(template)
    new_entry["uuid"] = str(uuid.uuid4())
    if isinstance(template.get("uuid"), str):
        new_entry["parentUuid"] = template["uuid"]
    new_msg = dict(template["message"])
    new_msg["id"] = message_id
    new_msg["model"] = model
    new_msg["role"] = "assistant"
    new_msg["content"] = [{"type": "text", "text": "claude-k2-vendor-only-reconciled"}]
    new_msg["stop_reason"] = "end_turn"
    new_msg["usage"] = {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_read_input_tokens": 0,
        "cache_creation_input_tokens": 0,
    }
    new_entry["message"] = new_msg
    with jsonl_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(new_entry, separators=(",", ":")) + "\n")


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


class _ClaudeCrashStack:
    """Per-test ``omg-harnessd`` + worker(s) sharing module-scoped broker & fake Anthropic."""

    def __init__(
        self,
        broker: BrokerProcess,
        fake_anthropic: FakeAnthropicServer,
        root: Path,
        token: str,
    ) -> None:
        self.broker = broker
        self.fake_anthropic = fake_anthropic
        self.root = root
        self.cwd = root / "work"
        self.claude_config_dir = root / "claude-config"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.claude_config_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.claude_config_dir, 0o700)
        real_claude = (Path.home() / ".claude").resolve(strict=False)
        assert not self.claude_config_dir.resolve(strict=False).is_relative_to(real_claude)
        self.token = token
        self.claude_bin = resolve_claude_bin()
        self.daemon = HarnessdProcess(root / "harnessd")
        self.workers: list[CrashWorkerProcess] = []
        self.tracked_child_pids: set[int] = set()

    def gateway_env(self) -> dict[str, str]:
        return claude_gateway_env(
            self.fake_anthropic.base_url,
            claude_config_dir=self.claude_config_dir,
            model=self.fake_anthropic.model_id,
            claude_bin=self.claude_bin,
        )

    def set_handler(self, handler: FakeAnthropicHandler) -> None:
        self.fake_anthropic.set_handler(handler)

    async def start(self) -> tuple[CrashWorkerProcess, str]:
        await self.daemon.start()
        worker = await self.spawn_worker(connect_daemon=True)
        session_id = await self.broker.create_session(agent_name="claude-native-ui")
        await self.broker.bind_runner(session_id, worker.runner_id)
        return worker, session_id

    async def open_claude(
        self,
        worker: CrashWorkerProcess,
        session_id: str,
        *,
        external_session_id: str | None = None,
        native_usage_baseline: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "session_id": session_id,
            "harness": "claude-native",
            "cwd": str(self.cwd),
            "model": self.fake_anthropic.model_id,
            "env": self.gateway_env(),
        }
        if external_session_id is not None:
            params["external_session_id"] = external_session_id
        if native_usage_baseline is not None:
            params["native_usage_baseline"] = native_usage_baseline
        opened = await worker.send_cmd("open_session", timeout=_CLAUDE_TIMEOUT_S, **params)
        self.track_child(opened["child_pid"])
        return opened

    async def k2_kill_daemon_and_verify_reap(self, child_pid: int) -> None:
        """Freeze real ``claude`` PID with SIGSTOP, SIGKILL daemon, restart, assert reaped."""
        self.track_child(child_pid)
        os.kill(child_pid, signal.SIGSTOP)
        await self.daemon.sigkill_and_wait()
        assert is_pid_alive(child_pid), "Stopped claude child must survive daemon SIGKILL"
        stale_records = self.daemon.provider_process_files()
        assert len(stale_records) >= 1, "Expected dead daemon ownership records before restart"

        await self.daemon.start()
        assert not is_pid_alive(child_pid), (
            f"OrphanReaper failed to reap surviving claude pid={child_pid} "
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
async def claude_stack(
    request: pytest.FixtureRequest,
    shared_broker: BrokerProcess,  # noqa: F811
    shared_fake_anthropic: FakeAnthropicServer,  # noqa: F811
) -> AsyncIterator[_ClaudeCrashStack]:
    shared_fake_anthropic.reset()
    root = make_short_temp_dir("omg-m4-")
    stack = _ClaudeCrashStack(
        shared_broker,
        shared_fake_anthropic,
        root,
        f"m4-claude-token-{request.node.name}",
    )
    try:
        yield stack
    finally:
        await stack.cleanup()


async def test_claude_k1_python_sigkill_c1_stream(claude_stack: _ClaudeCrashStack) -> None:
    """K1 x C1: Python SIGKILL mid-stream keeps real Claude alive and replays seq > ackFloor."""
    mid_seen = asyncio.Event()
    mid_release = asyncio.Event()
    turn_idx = 0

    def _handler(_req: Any) -> FakeAnthropicTextStep:
        nonlocal turn_idx
        turn_idx += 1
        if turn_idx == 1:
            return FakeAnthropicTextStep(
                text="claude-k1-c1-reply-1",
                input_tokens=30,
                output_tokens=10,
            )
        return FakeAnthropicTextStep(
            text="claude-k1-c1-reply-2-full",
            input_tokens=50,
            output_tokens=18,
            on_mid_stream=mid_seen,
            delay_event=mid_release,
        )

    claude_stack.set_handler(_handler)
    w1, sid = await claude_stack.start()
    opened = await claude_stack.open_claude(w1, sid)
    claude_pid = opened["child_pid"]

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t1", prompt="first turn")
    t1_settled = await w1.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t1",
        expect_event_types=["turn.done"],
        min_ack_floor=1,
        timeout=_CLAUDE_TIMEOUT_S,
    )
    floor_after_t1 = t1_settled["acked_floor"]
    assert floor_after_t1 >= 1
    assert claude_stack.daemon.read_ack_floor(sid) == floor_after_t1
    assert "claude-k1-c1-reply-1" in _extract_streamed_text(t1_settled["seen_events"], "t1")

    await w1.send_cmd("arm_breakpoint", kind="hold_broker_sends")
    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="second turn")
    await asyncio.wait_for(mid_seen.wait(), timeout=_CLAUDE_TIMEOUT_S)
    assert is_pid_alive(claude_pid)

    await w1.sigkill_and_wait()
    assert is_pid_alive(claude_pid), "Real claude child must survive Python worker SIGKILL"

    w2 = await claude_stack.spawn_worker(connect_daemon=True)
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
        timeout=_CLAUDE_TIMEOUT_S,
    )
    assert all(ev["seq"] > floor_after_t1 for ev in t2_settled["seen_events"])
    assert "claude-k1-c1-reply-2-full" in _extract_streamed_text(t2_settled["seen_events"], "t2")
    assert any(
        ev.get("type") == "turn.item" and ev.get("event", {}).get("turn_id") == "t2"
        for ev in t2_settled["seen_events"]
    )
    assert claude_stack.daemon.read_ack_floor(sid) >= t2_settled["latest_seq"]


async def test_claude_k2_daemon_sigkill_c2_jsonl_usage_budget(
    claude_stack: _ClaudeCrashStack,
) -> None:
    """K2 x C2: Daemon SIGKILL reconciles real Claude JSONL usage & enforces budget."""
    daily_before = claude_stack.broker.sqlite_daily_cost()
    sentinel = claude_stack.cwd / "claude-k2-c2-should-not-exist.txt"
    req_2_seen = asyncio.Event()
    req_2_release = asyncio.Event()
    call_idx = 0

    def _handler(_req: Any) -> Any:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeAnthropicTextStep(
                text="claude-k2-c2-usage-1",
                input_tokens=210,
                output_tokens=85,
            )
        if call_idx == 2:
            return FakeAnthropicTextStep(
                text="claude-k2-c2-in-flight",
                on_request_seen=req_2_seen,
                hold_before_start=req_2_release,
            )
        if call_idx == 3:
            return FakeAnthropicToolUseStep(
                tool_use_id="toolu_claude_k2_c2",
                name="Bash",
                tool_input={"command": f"touch {json.dumps(str(sentinel))}"},
            )
        return FakeAnthropicTextStep(text="claude-k2-c2-budget-blocked-done")

    claude_stack.set_handler(_handler)
    w1, sid = await claude_stack.start()
    opened = await claude_stack.open_claude(
        w1,
        sid,
        native_usage_baseline={
            "model": claude_stack.fake_anthropic.model_id,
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
        timeout=_CLAUDE_TIMEOUT_S,
    )
    jsonl_files = _jsonl_files_under(claude_stack.claude_config_dir)
    assert len(jsonl_files) >= 1
    session_jsonl = next(
        (path for path in jsonl_files if path.name == f"{ext_id}.jsonl"),
        jsonl_files[0],
    )
    usage_after_t1 = claude_stack.broker.sqlite_session_usage(sid)
    journal_in = usage_after_t1["input_tokens"]
    journal_out = usage_after_t1["output_tokens"]

    await w1.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="mid-turn kill")
    await asyncio.wait_for(req_2_seen.wait(), timeout=_CLAUDE_TIMEOUT_S)
    await claude_stack.k2_kill_daemon_and_verify_reap(child_pid)
    req_2_release.set()

    # Append a vendor-only Claude assistant JSONL turn after SIGKILL so vendor total
    # strictly exceeds both the journaled turn-1 total and the reopened baseline.
    vendor_in_before, vendor_out_before = _sum_claude_jsonl_usage(session_jsonl)
    extra_in = 400
    extra_out = 160
    _append_claude_jsonl_assistant_turn(
        session_jsonl,
        message_id="msg_k2_vendor_only_extra",
        model=claude_stack.fake_anthropic.model_id,
        input_tokens=extra_in,
        output_tokens=extra_out,
    )
    expected_vendor_in = vendor_in_before + extra_in
    expected_vendor_out = vendor_out_before + extra_out
    assert expected_vendor_in > journal_in > 50
    assert expected_vendor_out > journal_out > 20

    # Fresh worker reconnects to restarted daemon with updated cost_budget policy.
    w2 = await claude_stack.spawn_worker(connect_daemon=True)
    await w2.send_cmd(
        "configure_policy",
        mode="allow",
        phase_modes={"PHASE_TOOL_CALL": "cost_budget"},
        max_cost_usd=1.00,
        expensive_models=[claude_stack.fake_anthropic.model_id, "claude"],
    )
    reconciled = await w2.send_cmd(
        "reconcile",
        known_sessions=[{"session_id": sid, "status": "running"}],
    )
    assert reconciled["orphaned_sessions"][0]["process_loss_count"] == 1

    # Cold-resume reconciles real Claude JSONL tokens + higher baseline cost ($1.50 >= $1.00).
    reopened = await claude_stack.open_claude(
        w2,
        sid,
        external_session_id=ext_id,
        native_usage_baseline={
            "model": claude_stack.fake_anthropic.model_id,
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
        timeout=_CLAUDE_TIMEOUT_S,
    )
    usage = claude_stack.broker.sqlite_session_usage(sid)
    assert usage["input_tokens"] == expected_vendor_in
    assert usage["output_tokens"] == expected_vendor_out
    assert usage["total_cost_usd"] == pytest.approx(1.50)
    assert claude_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(1.50)

    await w2.send_cmd("start_turn", session_id=sid, turn_id="t3", prompt="run gated shell")
    t3_settled = await w2.send_cmd(
        "wait_settled",
        session_id=sid,
        turn_id="t3",
        expect_event_types=["turn.done"],
        min_policy_verdict_count=1,
        timeout=_CLAUDE_TIMEOUT_S,
    )
    assert any(
        v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
        for v in t3_settled["policy_verdicts"]
    )
    assert not sentinel.exists()


async def test_claude_k3_both_sigkill_post_fsync_pre_ack_c3_approval_and_c4_policy(
    claude_stack: _ClaudeCrashStack,
) -> None:
    """K3 x C3+C4: Post-fsync / pre-Ack replay keeps 1 approval card and fails policy closed."""
    sentinel = claude_stack.cwd / "claude-k3-c4-should-not-exist.txt"
    outside_target = claude_stack.root / "claude-k3-outside.txt"
    phase_a_calls = 0
    phase_b_calls = 0

    def _phase_a_handler(_req: Any) -> Any:
        nonlocal phase_a_calls
        phase_a_calls += 1
        if phase_a_calls == 1:
            return FakeAnthropicToolUseStep(
                tool_use_id="toolu_claude_k3_app",
                name="Bash",
                tool_input={"command": f"touch {json.dumps(str(outside_target))}"},
            )
        return FakeAnthropicTextStep(text="claude-k3-phase-a-done")

    def _phase_b_handler(_req: Any) -> Any:
        nonlocal phase_b_calls
        phase_b_calls += 1
        if phase_b_calls == 1:
            return FakeAnthropicToolUseStep(
                tool_use_id="toolu_claude_k3_tc_fail",
                name="Bash",
                tool_input={"command": f"touch {json.dumps(str(sentinel))}"},
            )
        return FakeAnthropicTextStep(text="claude-k3-phase-b-done")

    w1, sid = await claude_stack.start()
    sse = await claude_stack.broker.open_sse_observer(sid)
    try:
        # Phase A (K3 x C3): allow PHASE_TOOL_CALL so claude invokes canUseTool, journal
        # post-fsync / pre-Ack, kill both, restart, and replay without duplicate cards.
        claude_stack.set_handler(_phase_a_handler)
        opened = await claude_stack.open_claude(w1, sid)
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
            timeout=_CLAUDE_TIMEOUT_S,
        )
        elicit_id = cards_seen[0]["elicitation_id"]
        assert isinstance(elicit_id, str) and elicit_id
        await claude_stack.broker.resolve_elicitation(sid, elicit_id, action="decline")
        await w1.wait_milestone("after_event:turn.done", timeout=_CLAUDE_TIMEOUT_S)

        journal_a = claude_stack.daemon.read_journal_records(sid)
        approval_reqs = [r for r in journal_a if r["kind"] == "approval.request"]
        assert len(approval_reqs) >= 1
        assert any(r["kind"] == "approval.verdict_applied" for r in journal_a)
        assert claude_stack.broker.sqlite_items(sid) == []
        assert not outside_target.exists()

        await w1.sigkill_and_wait()
        await claude_stack.daemon.sigkill_and_wait()

        await claude_stack.daemon.start()
        w2 = await claude_stack.spawn_worker(connect_daemon=True)
        attached_a = await w2.send_cmd("attach_session", session_id=sid, ack_floor=0)
        assert attached_a["open_approvals"] == []
        await w2.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t1",
            expect_event_types=["approval.request", "approval.verdict_applied", "turn.done"],
            min_ack_floor=attached_a["latest_seq"],
            timeout=_CLAUDE_TIMEOUT_S,
        )

        cards = sse.matching(lambda ev: ev.get("type") == "response.elicitation_request")
        assert len(cards) == 1
        assert cards[0]["elicitation_id"] == elicit_id
        assert claude_stack.daemon.read_ack_floor(sid) == attached_a["latest_seq"]
        assert not outside_target.exists()

        # Phase B (K3 x C4): PHASE_TOOL_CALL="raise" fails closed (PreToolUse) post-fsync/pre-Ack.
        claude_stack.set_handler(_phase_b_handler)
        reopened = await claude_stack.open_claude(w2, sid, external_session_id=ext_id)
        floor_before_b = reopened["latest_seq"]
        items_before_b = len(claude_stack.broker.sqlite_items(sid))

        await w2.send_cmd("arm_breakpoint", kind="hold_broker_sends")
        await w2.send_cmd("arm_breakpoint", kind="after_event", event_type="turn.done", pause=True)
        await w2.send_cmd(
            "configure_policy",
            mode="allow",
            phase_modes={"PHASE_TOOL_CALL": "raise"},
        )
        await w2.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="trigger k3 c4")
        await w2.wait_milestone("after_event:turn.done", timeout=_CLAUDE_TIMEOUT_S)
        assert not sentinel.exists()

        journal_b = claude_stack.daemon.read_journal_records(sid)
        verdicts_b = [
            r["event"]
            for r in journal_b
            if r["kind"] == "policy.verdict_applied" and r["seq"] > floor_before_b
        ]
        assert any(
            v["phase"] == "PHASE_TOOL_CALL" and v["action"] == "POLICY_ACTION_DENY"
            for v in verdicts_b
        )
        assert len(claude_stack.broker.sqlite_items(sid)) == items_before_b

        await w2.sigkill_and_wait()
        await claude_stack.daemon.sigkill_and_wait()

        await claude_stack.daemon.start()
        w3 = await claude_stack.spawn_worker(connect_daemon=True)
        attached_b = await w3.send_cmd("attach_session", session_id=sid, ack_floor=floor_before_b)
        await w3.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t2",
            expect_event_types=["policy.verdict_applied", "turn.done"],
            min_ack_floor=attached_b["latest_seq"],
            timeout=_CLAUDE_TIMEOUT_S,
        )
        assert claude_stack.daemon.read_ack_floor(sid) == attached_b["latest_seq"]
        assert not sentinel.exists()
        assert not outside_target.exists()
    finally:
        await sse.close()


async def test_claude_k4_both_sigkill_post_commit_pre_ack_floor_c1_c2_c5_dedup(
    claude_stack: _ClaudeCrashStack,
) -> None:
    """K4 x C1+C2+C5: Post-commit stale-floor replay dedups items, cost & canonical cancel."""
    daily_before = claude_stack.broker.sqlite_daily_cost()
    cancel_req_seen = asyncio.Event()
    cancel_req_release = asyncio.Event()
    call_idx = 0

    def _handler(_req: Any) -> FakeAnthropicTextStep:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            return FakeAnthropicTextStep(
                text="claude-k4-stream-usage",
                input_tokens=180,
                output_tokens=70,
            )
        return FakeAnthropicTextStep(
            text="claude-k4-cancel-never-sent",
            on_request_seen=cancel_req_seen,
            hold_before_start=cancel_req_release,
        )

    claude_stack.set_handler(_handler)
    w1, sid = await claude_stack.start()
    sse = await claude_stack.broker.open_sse_observer(sid)
    try:
        opened = await claude_stack.open_claude(w1, sid)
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
        await w1.wait_milestone("post_commit_pre_ack_floor", timeout=_CLAUDE_TIMEOUT_S)
        await w1.wait_milestone("after_event:turn.done", timeout=_CLAUDE_TIMEOUT_S)
        stale_floor_1 = claude_stack.daemon.read_ack_floor(sid)
        items_after_t1 = len(claude_stack.broker.sqlite_items(sid))
        assert items_after_t1 >= 1
        cost_after_t1 = claude_stack.broker.sqlite_daily_cost() - daily_before

        await w1.sigkill_and_wait()
        await claude_stack.daemon.sigkill_and_wait()

        await claude_stack.daemon.start()
        w2 = await claude_stack.spawn_worker(connect_daemon=True)
        attached_1 = await w2.send_cmd("attach_session", session_id=sid, ack_floor=stale_floor_1)
        await w2.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t1",
            expect_event_types=["turn.done"],
            min_ack_floor=attached_1["latest_seq"],
            timeout=_CLAUDE_TIMEOUT_S,
        )
        assert len(claude_stack.broker.sqlite_items(sid)) == items_after_t1
        assert claude_stack.broker.sqlite_daily_cost() - daily_before == pytest.approx(
            cost_after_t1
        )
        assert claude_stack.daemon.read_ack_floor(sid) == attached_1["latest_seq"]

        # Phase 2: Cancel Turn 2 post-commit / pre-ackFloor -> single canonical turn:t2:cancelled.
        reopened = await claude_stack.open_claude(w2, sid, external_session_id=ext_id)
        floor_before_t2 = reopened["latest_seq"]
        await w2.send_cmd("start_turn", session_id=sid, turn_id="t2", prompt="slow cancel k4")
        await asyncio.wait_for(cancel_req_seen.wait(), timeout=_CLAUDE_TIMEOUT_S)

        await w2.send_cmd(
            "arm_breakpoint", kind="before_session_ack", min_floor=floor_before_t2 + 1
        )
        await w2.send_cmd(
            "arm_breakpoint", kind="after_event", event_type="turn.cancelled", pause=False
        )
        await w2.send_cmd("cancel_turn", session_id=sid, turn_id="t2", reason="k4_claude_cancel")
        await w2.wait_milestone("post_commit_pre_ack_floor", timeout=_CLAUDE_TIMEOUT_S)
        await w2.wait_milestone("after_event:turn.cancelled", timeout=_CLAUDE_TIMEOUT_S)
        cancel_req_release.set()
        stale_cancel_floor = claude_stack.daemon.read_ack_floor(sid)

        await w2.sigkill_and_wait()
        await claude_stack.daemon.sigkill_and_wait()

        await claude_stack.daemon.start()
        w3 = await claude_stack.spawn_worker(connect_daemon=True)
        attached_2 = await w3.send_cmd(
            "attach_session", session_id=sid, ack_floor=stale_cancel_floor
        )
        await w3.send_cmd(
            "wait_settled",
            session_id=sid,
            turn_id="t2",
            expect_event_types=["turn.cancelled"],
            min_ack_floor=attached_2["latest_seq"],
            timeout=_CLAUDE_TIMEOUT_S,
        )

        assert claude_stack.broker.sqlite_live_status(sid) == "idle"
        assert claude_stack.daemon.read_ack_floor(sid) == attached_2["latest_seq"]
        cancel_records = [
            r
            for r in claude_stack.daemon.read_journal_records(sid)
            if r["kind"] == "turn.cancelled" and r["event"].get("turn_id") == "t2"
        ]
        assert len(cancel_records) == 1
        assert cancel_records[0]["event"]["turn_edge_id"] == "turn:t2:cancelled"
        cancel_edges = [
            val
            for _, val in claude_stack.broker.sqlite_turn_edge_labels(sid)
            if val == "turn:t2:cancelled"
        ]
        assert len(cancel_edges) == 1
    finally:
        await sse.close()
