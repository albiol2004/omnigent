"""Real-OpenCode OS-crash gate suite (``@pytest.mark.realproc``, ZERO sleeps).

Retains only the two OpenCode-specific ACP/process-kill cells against a shared
module-scoped ``omnigentd`` broker and ``FakeOpenAiServer``:
1. ``test_oc_k1_python_sigkill_c1_stream``: real ``opencode`` survives Python
   ``SIGKILL`` and replays cleanly on reattach.
2. ``test_oc_k4_both_sigkill_post_commit_pre_ack_floor_c5_cancel_done``: verifies
   cancel deduplication under real ``SIGKILL`` post-commit / pre-``ackFloor``.

All other 18 daemon/broker matrix cells are covered harness-agnostically by
``test_crash_invariants.py`` and ``test_crash_matrix.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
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
    runner_id_for_token,
    shared_broker,  # noqa: F401
    shared_fake_openai,  # noqa: F401
)
from tests.runner.harnessd._fake_openai_server import (
    FakeOpenAiHandler,
    FakeOpenAiServer,
    FakeOpenAiTextResponse,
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

    async def open_opencode(self, worker: CrashWorkerProcess, session_id: str) -> dict[str, Any]:
        opened = await worker.send_cmd(
            "open_session",
            timeout=_OPENCODE_TIMEOUT_S,
            session_id=session_id,
            harness="opencode",
            cwd=str(self.cwd),
            model="fake/fake-model",
            env=self.gateway_env(),
        )
        self.track_child(opened["child_pid"])
        return opened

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
