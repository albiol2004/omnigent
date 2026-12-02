"""Native questions hold follow-up messages outside the harness turn lifetime."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import logging
import re
import threading
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI

from omnigent.entities.scheduled_task import ScheduledRunLogContext
from omnigent.harnesses.claude_native import bridge as claude_native_bridge
from omnigent.runner import app as runner_app
from omnigent.runner import create_runner_app
from omnigent.runner._entry import _run_inactivity_monitor
from omnigent.scheduled_context import SCHEDULED_RUN_HEADER
from omnigent.spec.types import AgentSpec, ExecutorSpec
from tests._helpers.polling import poll_until_async
from tests.debug_log_helpers import capture_debug_rows
from tests.runner.conftest import (
    _FakeProcessManager,
    _runner_client,
    _ScriptedHarnessClient,
    _sse,
)
from tests.runner.helpers import NullServerClient


class _SnapshotHarnessClient(_ScriptedHarnessClient):
    """Capture each turn's input before subsequent history appends."""

    on_dispatch: Callable[[], None] | None = None

    def stream(self, method: str, url: str, *, json: dict[str, Any], timeout: Any) -> Any:
        if self.on_dispatch is not None:
            self.on_dispatch()
        return super().stream(method, url, json=copy.deepcopy(json), timeout=timeout)


def _build_app(
    harness_name: str = "claude-native",
    *,
    server_client: NullServerClient | None = None,
) -> tuple[FastAPI, _SnapshotHarnessClient]:
    spec = AgentSpec(
        spec_version=1,
        name="t",
        executor=ExecutorSpec(type="omnigent", config={"harness": harness_name}),
    )

    async def resolver(agent_id: str, session_id: str | None = None) -> AgentSpec:
        return spec

    harness = _SnapshotHarnessClient(
        [
            _sse({"type": "response.created", "response": {"id": "resp_1"}}),
            _sse({"type": "response.completed", "response": {"id": "resp_1"}}),
        ]
    )
    app = create_runner_app(
        process_manager=_FakeProcessManager(harness),  # type: ignore[arg-type]
        spec_resolver=resolver,
        server_client=server_client or NullServerClient(),  # type: ignore[arg-type]
    )
    return app, harness


def _message(text: str) -> dict[str, Any]:
    return {"type": "message", "content": [{"type": "input_text", "text": text}]}


async def _until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.01)


async def _stream_failures(
    client: Any, sid: str, *, accepts_input_only_failures: bool
) -> list[dict[str, Any]]:
    """Open the session stream as the server would and return the failures it sends."""
    runner_app._session_event_queues_ref[sid].put_nowait(None)
    params = {"accepts_input_only_failures": "true"} if accepts_input_only_failures else None
    response = await client.get(f"/v1/sessions/{sid}/stream", params=params)
    assert response.status_code == 200
    events = [
        json.loads(line.removeprefix("data: "))
        for line in response.text.splitlines()
        if line.startswith("data: {")
    ]
    return [event for event in events if event.get("type") == "response.failed"]


@pytest.fixture(autouse=True)
def _default_human_wait_hold(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear an ambient human-wait hold so the default applies."""
    monkeypatch.delenv("OMNIGENT_RUNNER_HUMAN_WAIT_HOLD_S", raising=False)


@pytest.fixture
def pending_prompt(monkeypatch: pytest.MonkeyPatch) -> dict[str, bool]:
    state = {"pending": True}

    async def skip_terminal_launch(*_args: Any, **_kwargs: Any) -> bool:
        return True

    monkeypatch.setattr(runner_app, "_launch_native_terminal", skip_terminal_launch)
    monkeypatch.setattr(
        claude_native_bridge, "has_pending_user_prompt", lambda _: state["pending"]
    )
    monkeypatch.setattr(runner_app, "_CLAUDE_PENDING_PROMPT_POLL_S", 0.01)
    return state


@pytest.mark.asyncio
async def test_question_buffers_messages_and_resumes_fifo(
    monkeypatch: pytest.MonkeyPatch, pending_prompt: dict[str, bool], tmp_path: Path
) -> None:
    """An inactive delivery turn does not permit typing over a pending question."""
    app, harness = _build_app()
    sid = uuid.uuid4().hex
    inspected_dirs: list[Path] = []
    queued_run = ScheduledRunLogContext(
        task_id="queued-task",
        run_id="queued-run",
        task_workspace_id=7,
        scheduled_at=1000,
        target="connected_host",
        session_mode="continue",
    )
    harness.on_dispatch = lambda: logging.getLogger("omnigent.runner.test").info(
        "dispatch after question"
    )

    async def bridge_id(**_: Any) -> str:
        return "label-owned-bridge"

    def inspect(bridge_dir: Path) -> bool:
        inspected_dirs.append(bridge_dir)
        logging.getLogger("omnigent.runner.test").info("pending question probe")
        return pending_prompt["pending"]

    monkeypatch.setattr(runner_app, "_claude_native_bridge_id_for_session", bridge_id)
    monkeypatch.setattr(claude_native_bridge, "_TRUSTED_PARENT", tmp_path)
    monkeypatch.setattr(claude_native_bridge, "_BRIDGE_ROOT", tmp_path / "claude-native")
    monkeypatch.setattr(claude_native_bridge, "has_pending_user_prompt", inspect)
    with capture_debug_rows("runner") as rows:
        async with _runner_client(app) as client:
            created = await client.post(
                "/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex}
            )
            assert created.status_code == 201
            first = await client.post(
                f"/v1/sessions/{sid}/events",
                json=_message("first"),
                headers={SCHEDULED_RUN_HEADER: queued_run.model_dump_json()},
            )
            waiter = app.state.claude_prompt_waiters[sid]
            second = await client.post(f"/v1/sessions/{sid}/events", json=_message("second"))
            assert first.status_code == second.status_code == 202
            assert first.json()["status"] == second.json()["status"] == "buffered"
            assert app.state.claude_prompt_waiters[sid] is waiter
            assert sid not in app.state.active_turns
            assert app.state.has_active_work()
            probe_start = len(rows)
            await _until(
                lambda: any(
                    row["message"] == "pending question probe" for row in rows[probe_start:]
                )
            )
            waiter_probes = [
                row for row in rows[probe_start:] if row["message"] == "pending question probe"
            ]
            assert waiter_probes
            for row in waiter_probes:
                assert row["attributes"].get("run_id") is None
                assert row["attributes"].get("task_id") is None
                assert row["session_id"] == sid
            assert harness.posted_bodies == []
            assert len(app.state.session_message_buffers[sid]) == 2

            pending_prompt["pending"] = False
            await _until(
                lambda: (
                    len(harness.posted_bodies) == 2
                    and sid not in app.state.active_turns
                    and sid not in app.state.claude_prompt_waiters
                )
            )

    assert not app.state.session_message_buffers.get(sid)
    assert set(inspected_dirs) == {
        claude_native_bridge.bridge_dir_for_bridge_id("label-owned-bridge")
    }
    first_body, second_body = harness.posted_bodies
    assert first_body["content"][-1]["content"][0]["text"] == "first"
    assert second_body["content"][-1]["content"][0]["text"] == "second"

    dispatches = [row for row in rows if row["message"] == "dispatch after question"]
    assert [row["attributes"].get("run_id") for row in dispatches] == [queued_run.run_id, None]
    assert [row["attributes"].get("task_id") for row in dispatches] == [queued_run.task_id, None]
    assert all(row["session_id"] == sid for row in dispatches)


@pytest.mark.asyncio
async def test_each_buffered_drain_checks_for_new_question(
    pending_prompt: dict[str, bool],
) -> None:
    """A question appearing after the first queued delivery protects the second."""
    app, harness = _build_app()
    sid = uuid.uuid4().hex
    async with _runner_client(app) as client:
        await client.post("/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex})
        app.state.active_turns[sid] = None
        await client.post(f"/v1/sessions/{sid}/events", json=_message("first"))
        await client.post(f"/v1/sessions/{sid}/events", json=_message("second"))
        app.state.active_turns.pop(sid)
        await app.state.check_and_start_next_turn(sid)
        assert harness.posted_bodies == []
        assert len(app.state.session_message_buffers[sid]) == 2

        def ask_again() -> None:
            pending_prompt["pending"] = True

        harness.on_dispatch = ask_again
        pending_prompt["pending"] = False
        await _until(lambda: len(harness.posted_bodies) == 1 and sid not in app.state.active_turns)
        await asyncio.sleep(0.04)
        assert len(harness.posted_bodies) == 1
        assert len(app.state.session_message_buffers[sid]) == 1

        harness.on_dispatch = None
        pending_prompt["pending"] = False
        await _until(
            lambda: (
                len(harness.posted_bodies) == 2
                and sid not in app.state.active_turns
                and sid not in app.state.claude_prompt_waiters
            )
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["interrupt", "stop_session", "delete"])
async def test_control_cancels_question_waiter_and_queued_input(
    action: str, monkeypatch: pytest.MonkeyPatch, pending_prompt: dict[str, bool]
) -> None:
    """Explicit controls remain immediate and cannot restart a discarded message."""
    app, harness = _build_app()
    sid = uuid.uuid4().hex
    controls: list[str] = []
    monkeypatch.setattr(
        claude_native_bridge, "inject_interrupt", lambda *_a, **_k: controls.append("interrupt")
    )
    monkeypatch.setattr(
        claude_native_bridge, "kill_session", lambda *_a, **_k: controls.append("stop_session")
    )
    async with _runner_client(app) as client:
        await client.post("/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex})
        await client.post(f"/v1/sessions/{sid}/events", json=_message("do not deliver"))
        waiter = app.state.claude_prompt_waiters[sid]
        if action == "delete":
            response = await client.delete(f"/v1/sessions/{sid}")
        else:
            response = await client.post(f"/v1/sessions/{sid}/events", json={"type": action})
        assert response.status_code == (200 if action == "delete" else 204)
        if action != "delete":
            assert controls == [action]
        pending_prompt["pending"] = False
        await _until(waiter.done)
        await asyncio.sleep(0.04)
        assert sid not in app.state.claude_prompt_waiters
        assert sid not in app.state.session_message_buffers
        assert harness.posted_bodies == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("action", "control", "error"),
    [
        ("interrupt", "inject_interrupt", "claude_native_interrupt_failed"),
        ("stop_session", "kill_session", "claude_native_stop_failed"),
    ],
)
@pytest.mark.parametrize("has_active_turn", [False, True])
async def test_failed_terminal_control_still_cancels_queued_work(
    action: str,
    control: str,
    error: str,
    has_active_turn: bool,
    monkeypatch: pytest.MonkeyPatch,
    pending_prompt: dict[str, bool],
) -> None:
    """A failed terminal control must not reauthorize cancelled queued messages."""
    app, harness = _build_app()
    sid = uuid.uuid4().hex
    control_calls: list[tuple[bool, bool]] = []

    def fail_control(*_args: Any, **_kwargs: Any) -> None:
        control_calls.append(
            (
                sid in app.state.session_message_buffers,
                sid in app.state.claude_prompt_waiters,
            )
        )
        raise RuntimeError("tmux target is unavailable")

    monkeypatch.setattr(claude_native_bridge, control, fail_control)
    async with _runner_client(app) as client:
        await client.post("/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex})
        if has_active_turn:
            app.state.active_turns[sid] = None
        queued = await client.post(f"/v1/sessions/{sid}/events", json=_message("cancel this"))
        assert queued.status_code == 202
        assert queued.json()["status"] == "buffered"
        waiter = app.state.claude_prompt_waiters.get(sid)
        response = await client.post(f"/v1/sessions/{sid}/events", json={"type": action})
        assert response.status_code == 503
        assert response.json()["error"] == error
        assert control_calls == [(False, False)]
        assert (sid in app.state.active_turns) == has_active_turn
        if waiter is not None:
            await _until(waiter.done)

        pending_prompt["pending"] = False
        app.state.active_turns.pop(sid, None)
        await app.state.check_and_start_next_turn(sid)
        assert sid not in app.state.claude_prompt_waiters
        assert sid not in app.state.session_message_buffers
        assert harness.posted_bodies == []


@pytest.mark.asyncio
@pytest.mark.parametrize("from_waiter", [False, True])
async def test_stop_during_drain_probe_does_not_restart_session(
    from_waiter: bool, monkeypatch: pytest.MonkeyPatch, pending_prompt: dict[str, bool]
) -> None:
    """Stopping during the final pane read discards the in-flight queue snapshot."""
    app, harness = _build_app()
    sid = uuid.uuid4().hex
    probe_started = threading.Event()
    release_probe = threading.Event()
    calls = 0

    def inspect(_: Path) -> bool:
        nonlocal calls
        calls += 1
        if from_waiter and calls == 1:
            return True
        if calls == (3 if from_waiter else 1):
            probe_started.set()
            assert release_probe.wait(5)
        return False

    monkeypatch.setattr(claude_native_bridge, "has_pending_user_prompt", inspect)
    monkeypatch.setattr(claude_native_bridge, "kill_session", lambda *_a, **_k: None)
    async with _runner_client(app) as client:
        await client.post("/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex})
        if not from_waiter:
            app.state.active_turns[sid] = None
        await client.post(f"/v1/sessions/{sid}/events", json=_message("do not restart"))
        drain = None
        if not from_waiter:
            app.state.active_turns.pop(sid)
            drain = asyncio.create_task(app.state.check_and_start_next_turn(sid))
        try:
            await _until(probe_started.is_set)
            response = await client.post(
                f"/v1/sessions/{sid}/events", json={"type": "stop_session"}
            )
            assert response.status_code == 204
        finally:
            release_probe.set()
        if drain is not None:
            await drain
        await asyncio.sleep(0.04)
        assert sid not in app.state.claude_prompt_waiters
        assert sid not in app.state.session_message_buffers
        assert harness.posted_bodies == []


@pytest.mark.asyncio
@pytest.mark.parametrize("harness_name", ["claude-native", "claude-sdk"])
@pytest.mark.parametrize("runs", [("A", None), ("A", "B"), (None, "A"), ("A", "A")])
async def test_buffered_turn_restores_its_own_occurrence(
    monkeypatch,
    pending_prompt,
    harness_name,
    runs,
):
    """Attribution preserves native FIFO and SDK coalescing, including mixed input contexts."""
    pending_prompt["pending"] = False
    app, harness = _build_app(harness_name)
    sid = uuid.uuid4().hex
    release = asyncio.Event()
    original_stream = _ScriptedHarnessClient._StreamHandle.aiter_text
    first = True
    expected_turns = 3 if harness_name == "claude-native" else 2

    async def blocked_stream(handle):
        nonlocal first
        if first:
            first = False
            await release.wait()
        async for frame in original_stream(handle):
            yield frame

    monkeypatch.setattr(_ScriptedHarnessClient._StreamHandle, "aiter_text", blocked_stream)
    harness.on_dispatch = lambda: logging.getLogger("omnigent.runner.test").info(
        "executing queued input"
    )

    def headers(run):
        if run is None:
            return {}
        context = ScheduledRunLogContext(
            task_id="task-" + run,
            run_id=run,
            task_workspace_id=7,
            scheduled_at=1000,
            trigger_key="schedule:" + run,
            target="connected_host",
            session_mode="continue",
        )
        return {SCHEDULED_RUN_HEADER: context.model_dump_json()}

    with capture_debug_rows("runner") as rows:
        async with _runner_client(app) as client:
            await client.post(
                "/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex}
            )
            response = await client.post(
                f"/v1/sessions/{sid}/events", json=_message("first"), headers=headers(runs[0])
            )
            assert response.status_code == 202
            await _until(lambda: len(harness.posted_bodies) == 1)
            try:
                # Attribution must not change the existing SDK batch drain.
                for text, run in [("second", runs[1]), ("third", runs[0])]:
                    response = await client.post(
                        f"/v1/sessions/{sid}/events", json=_message(text), headers=headers(run)
                    )
                    assert response.json()["status"] == "buffered"
            finally:
                release.set()
            await _until(
                lambda: (
                    len(harness.posted_bodies) == expected_turns
                    and sid not in app.state.active_turns
                )
            )
    probes = [row for row in rows if row["message"] == "executing queued input"]
    expected_runs = (
        [runs[0], runs[1], runs[0]]
        if harness_name == "claude-native"
        else [runs[0], runs[0] if runs[0] == runs[1] else None]
    )
    assert [row["attributes"].get("run_id") for row in probes] == expected_runs
    assert all(row["session_id"] == sid for row in probes)
    assert [row["attributes"].get("task_id") for row in probes] == [
        "task-" + run if run else None for run in expected_runs
    ]
    if harness_name == "claude-sdk":
        texts = [
            item["content"][0]["text"]
            for item in harness.posted_bodies[1]["content"]
            if item.get("type") == "message"
        ]
        assert texts[-2:] == ["second", "third"]


@pytest.mark.asyncio
async def test_unanswered_prompt_reports_queued_messages_then_releases_runner(
    monkeypatch: pytest.MonkeyPatch, pending_prompt: dict[str, bool]
) -> None:
    """When the hold runs out, each queued message is reported as not sent, then the runner stops.

    The runner accepted these messages but holds them only in memory, so they
    must not vanish silently when an unanswered prompt lets it idle out.
    """
    monkeypatch.setenv("OMNIGENT_RUNNER_HUMAN_WAIT_HOLD_S", "0.05")
    monkeypatch.setattr(runner_app, "_server_accepts_input_only_failures", True)
    app, _harness = _build_app()
    sid = uuid.uuid4().hex
    queued = [
        {
            **_message(text),
            "pending_id": f"pending_{uuid.uuid4().hex}",
            "input_stable_id": uuid.uuid4().hex,
        }
        for text in ("first follow-up", "second follow-up")
    ]
    async with _runner_client(app) as client:
        await client.post("/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex})
        for body in queued:
            buffered = await client.post(f"/v1/sessions/{sid}/events", json=body)
            assert buffered.status_code == 202
            assert buffered.json()["status"] == "buffered"
        assert sid in app.state.claude_prompt_waiters
        assert app.state.has_active_work() is True

        loop = asyncio.get_running_loop()
        shutdowns: list[str] = []
        monitor = asyncio.create_task(
            _run_inactivity_monitor(
                idle_timeout_s=0.02,
                get_last_activity=lambda: loop.time() - 1.0,
                has_active_work=app.state.has_active_work,
                request_shutdown=lambda: shutdowns.append("shutdown"),
                poll_interval_s=0.005,
            )
        )
        try:
            await poll_until_async(lambda: sid not in app.state.claude_prompt_waiters, timeout_s=5)
            assert not app.state.session_message_buffers.get(sid)
            # No server is reading the stream: the reports hold the runner.
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(monitor), timeout=0.2)
            assert shutdowns == []
            failures = await _stream_failures(client, sid, accepts_input_only_failures=True)
            await asyncio.wait_for(monitor, timeout=5)
            assert shutdowns == ["shutdown"]
            assert [
                (
                    failure["pending_id"],
                    failure["input_stable_id"],
                    failure["error"]["code"],
                    failure["error"]["undelivered"],
                    failure["input_only"],
                    failure["input_content"],
                )
                for failure in failures
            ] == [
                (
                    body["pending_id"],
                    body["input_stable_id"],
                    "native_prompt_wait_expired",
                    True,
                    True,
                    body["content"],
                )
                for body in queued
            ]
            # Each failure names its own response, not the parked turn's.
            response_ids = [failure["response"]["id"] for failure in failures]
            assert all(re.fullmatch(r"resp_[0-9a-f]{32}", rid) for rid in response_ids)
            assert len(set(response_ids)) == len(queued)
        finally:
            monitor.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await monitor
            waiter = app.state.claude_prompt_waiters.get(sid)
            if waiter is not None:
                waiter.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await waiter


@pytest.mark.asyncio
async def test_prompt_waiter_outlives_the_hold_until_the_server_takes_input_only_failures(
    monkeypatch: pytest.MonkeyPatch, pending_prompt: dict[str, bool]
) -> None:
    """A server without ``accepts_input_only_failures`` keeps queued messages queued.

    An older server would end the parked turn on per-message failures and could
    not recover their content, so the runner keeps the prompt waiter and its
    messages past the hold and sends nothing. Once the server reopens the session
    stream advertising the capability, the expiry goes ahead.
    """
    monkeypatch.setenv("OMNIGENT_RUNNER_HUMAN_WAIT_HOLD_S", "0.05")
    monkeypatch.setattr(runner_app, "_server_accepts_input_only_failures", False)
    app, _harness = _build_app()
    sid = uuid.uuid4().hex
    queued = [
        {
            **_message(text),
            "pending_id": f"pending_{uuid.uuid4().hex}",
            "input_stable_id": uuid.uuid4().hex,
        }
        for text in ("first follow-up", "second follow-up")
    ]
    async with _runner_client(app) as client:
        await client.post("/v1/sessions", json={"session_id": sid, "agent_id": uuid.uuid4().hex})
        for body in queued:
            buffered = await client.post(f"/v1/sessions/{sid}/events", json=body)
            assert buffered.json()["status"] == "buffered"
        loop = asyncio.get_running_loop()
        shutdowns: list[str] = []
        monitor = asyncio.create_task(
            _run_inactivity_monitor(
                idle_timeout_s=0.02,
                get_last_activity=lambda: loop.time() - 1.0,
                has_active_work=app.state.has_active_work,
                request_shutdown=lambda: shutdowns.append("shutdown"),
                poll_interval_s=0.005,
            )
        )
        try:
            # Well past the hold: the older server gets nothing and the runner stays up.
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(monitor), timeout=0.3)
            assert shutdowns == []
            assert sid in app.state.claude_prompt_waiters
            assert len(app.state.session_message_buffers[sid]) == 2
            assert await _stream_failures(client, sid, accepts_input_only_failures=False) == []

            # The server reopens the session stream and advertises the capability; the
            # expiry goes ahead and the next stream it opens takes the reports.
            assert await _stream_failures(client, sid, accepts_input_only_failures=True) == []
            await poll_until_async(lambda: sid not in app.state.claude_prompt_waiters, timeout_s=5)
            failures = await _stream_failures(client, sid, accepts_input_only_failures=True)
            await asyncio.wait_for(monitor, timeout=5)
            assert shutdowns == ["shutdown"]
            assert [failure["pending_id"] for failure in failures] == [
                body["pending_id"] for body in queued
            ]
        finally:
            monitor.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await monitor
            waiter = app.state.claude_prompt_waiters.get(sid)
            if waiter is not None:
                waiter.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await waiter


def test_prompt_wait_expired_failure_carries_content_only_within_the_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The failure carries a message's content only when it fits the event size limit."""
    content = [{"type": "input_text", "text": "hi"}]
    encoded_bytes = len(json.dumps(content, separators=(",", ":")).encode())
    body = {**_message("hi"), "content": content}
    monkeypatch.setattr(runner_app, "MAX_SESSION_EVENT_REQUEST_BYTES", encoded_bytes)
    assert runner_app._prompt_wait_expired_failure(body)["input_content"] == content
    monkeypatch.setattr(runner_app, "MAX_SESSION_EVENT_REQUEST_BYTES", encoded_bytes - 1)
    assert "input_content" not in runner_app._prompt_wait_expired_failure(body)
    # Non-ASCII text counts as UTF-8 bytes, as the server's request limit does,
    # not as its longer escaped form.
    wide = [{"type": "input_text", "text": "\u6f22\u5b57" * 4}]
    wide_bytes = len(json.dumps(wide, separators=(",", ":"), ensure_ascii=False).encode())
    assert wide_bytes < len(json.dumps(wide, separators=(",", ":")).encode())
    monkeypatch.setattr(runner_app, "MAX_SESSION_EVENT_REQUEST_BYTES", wide_bytes)
    wide_body = {**body, "content": wide}
    assert runner_app._prompt_wait_expired_failure(wide_body)["input_content"] == wide
    monkeypatch.setattr(runner_app, "MAX_SESSION_EVENT_REQUEST_BYTES", wide_bytes - 1)
    assert "input_content" not in runner_app._prompt_wait_expired_failure(wide_body)
    for malformed in ("hi", [], [{"type": "input_text", "text": object()}]):
        failure = runner_app._prompt_wait_expired_failure({**body, "content": malformed})
        assert "input_content" not in failure
        assert failure["input_only"] is True


class _WakeRecordingServerClient(NullServerClient):
    """Record wake notices the runner posts to a parent's ``/events``."""

    def __init__(self) -> None:
        self.wake_notices: list[str] = []

    async def post(self, url: str, **kwargs: Any) -> Any:
        body = kwargs.get("json")
        if url.endswith("/events") and isinstance(body, dict):
            data = body.get("data") or {}
            for part in data.get("content", []):
                self.wake_notices.append(part["text"])
        return await super().post(url, **kwargs)


_REFUSED_FRAMES = [
    _sse({"type": "response.created", "response": {"id": "resp_refused"}}),
    _sse(
        {
            "type": "response.failed",
            "error": {
                "message": "A Claude question is waiting",
                "code": "claude_prompt_pending",
                "undelivered": True,
            },
        }
    ),
]

_DISK_FULL_FRAMES = [
    _sse({"type": "response.created", "response": {"id": "resp_disk_full"}}),
    _sse(
        {
            "type": "response.failed",
            "error": {"message": "disk full", "code": "host_disk_full", "undelivered": True},
        }
    ),
]


class _WakeParent:
    """A claude-native parent with three registered children and a recording server."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, pending_prompt: dict[str, bool]) -> None:
        self.server = _WakeRecordingServerClient()
        self.app, self.harness = _build_app(server_client=self.server)
        self.parent = uuid.uuid4().hex
        self.children = [uuid.uuid4().hex for _ in range(3)]
        self.prompt_checks = 0
        completed_frames = self.harness._sse_frames

        def inspect(_: Path) -> bool:
            self.prompt_checks += 1
            return pending_prompt["pending"]

        def refuse_first_wake_with_question() -> None:
            # The first wake meets a question opened while it was typed and is refused
            # after the executor's hold; later turns are delivered.
            if len(self.harness.posted_bodies) == 0:
                pending_prompt["pending"] = True
                self.harness._sse_frames = _REFUSED_FRAMES
            else:
                self.harness._sse_frames = completed_frames

        monkeypatch.setattr(claude_native_bridge, "has_pending_user_prompt", inspect)
        monkeypatch.setattr(claude_native_bridge, "inject_interrupt", lambda *_a, **_k: None)
        monkeypatch.setattr(claude_native_bridge, "kill_session", lambda *_a, **_k: None)
        self.harness.on_dispatch = refuse_first_wake_with_question

    def delivered_texts(self) -> list[str]:
        return [body["content"][-1]["content"][0]["text"] for body in self.harness.posted_bodies]

    async def finish_child(self, client: Any, index: int) -> None:
        resp = await client.post(
            f"/v1/sessions/{self.children[index]}/events",
            json={"type": "external_session_status", "data": {"status": "idle", "output": "OK"}},
        )
        assert resp.status_code == 204, resp.text

    async def refuse_first_wake(self, client: Any) -> None:
        """Finish child 0 and forward its wake as the server would; the parent refuses it."""
        await self.finish_child(client, 0)
        await _until(lambda: len(self.server.wake_notices) == 1)
        await client.post(
            f"/v1/sessions/{self.parent}/events", json=_message(self.server.wake_notices[0])
        )
        await _until(lambda: len(self.harness.posted_bodies) == 1)
        checks = self.prompt_checks
        # The queued wake waits while the question is still open.
        await _until(lambda: self.prompt_checks >= checks + 2)


@pytest.fixture
def wake_parent(monkeypatch: pytest.MonkeyPatch, pending_prompt: dict[str, bool]) -> Any:
    from omnigent.runner import subagent_work

    wake = _WakeParent(monkeypatch, pending_prompt)
    pending_prompt["pending"] = False
    subagent_work._session_inboxes_ref[wake.parent] = asyncio.Queue()
    for index, child in enumerate(wake.children):
        subagent_work.register_subagent_work(
            parent_session_id=wake.parent,
            child_session_id=child,
            agent="builder",
            title=f"slice-{index}",
        )
    yield wake
    for child in wake.children:
        subagent_work.unregister_subagent_work(child)
    subagent_work._session_inboxes_ref.pop(wake.parent, None)


async def _create_session(client: Any, session_id: str) -> None:
    created = await client.post(
        "/v1/sessions", json={"session_id": session_id, "agent_id": uuid.uuid4().hex}
    )
    assert created.status_code == 201


@pytest.mark.asyncio
async def test_refused_wake_is_delivered_once_question_is_answered(
    wake_parent: _WakeParent,
    pending_prompt: dict[str, bool],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A wake refused behind a question reaches the parent once, after the answer."""
    wake = wake_parent
    async with _runner_client(wake.app) as client:
        await _create_session(client, wake.parent)
        with caplog.at_level("WARNING", logger="omnigent.runner.app"):
            await wake.refuse_first_wake(client)
        refusals = [r.getMessage() for r in caplog.records if "wake refused" in r.getMessage()]
        assert len(refusals) == 1
        assert wake.parent in refusals[0] and wake.children[0] in refusals[0]
        # A child finishing during the question joins the queued wake.
        await wake.finish_child(client, 1)
        assert len(wake.harness.posted_bodies) == 1

        pending_prompt["pending"] = False
        await _until(
            lambda: (
                len(wake.harness.posted_bodies) == 2
                and wake.parent not in wake.app.state.active_turns
                and wake.parent not in wake.app.state.claude_prompt_waiters
            )
        )
    assert len(wake.server.wake_notices) == 1, "no second wake POST: one notice per episode"
    assert "2 results waiting in inbox" in wake.delivered_texts()[1]


@pytest.mark.asyncio
async def test_coalesced_wake_logs_skip_with_parent_and_child(
    wake_parent: _WakeParent, caplog: pytest.LogCaptureFixture
) -> None:
    """A finisher whose parent already has a wake pending is logged, not silently dropped."""
    wake = wake_parent
    async with _runner_client(wake.app) as client:
        await _create_session(client, wake.parent)
        await wake.finish_child(client, 0)
        await _until(lambda: len(wake.server.wake_notices) == 1)
        with caplog.at_level("INFO", logger="omnigent.runner.app"):
            await wake.finish_child(client, 1)
    skipped = [r.getMessage() for r in caplog.records if "wake skipped" in r.getMessage()]
    assert len(skipped) == 1
    assert wake.parent in skipped[0] and wake.children[1] in skipped[0]
    assert "already pending" in skipped[0]
    assert len(wake.server.wake_notices) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["interrupt", "stop_session"])
async def test_stop_discards_refused_wake(
    action: str, wake_parent: _WakeParent, pending_prompt: dict[str, bool]
) -> None:
    """Stop or interrupt discards a queued refused wake; answering later restarts nothing."""
    wake = wake_parent
    async with _runner_client(wake.app) as client:
        await _create_session(client, wake.parent)
        await wake.refuse_first_wake(client)
        waiter = wake.app.state.claude_prompt_waiters[wake.parent]
        response = await client.post(f"/v1/sessions/{wake.parent}/events", json={"type": action})
        assert response.status_code == 204
        pending_prompt["pending"] = False
        await _until(waiter.done)
        # A later finisher is not blocked by the discarded wake.
        await wake.finish_child(client, 1)
        await _until(lambda: len(wake.server.wake_notices) == 2)
    assert len(wake.harness.posted_bodies) == 1


@pytest.mark.asyncio
async def test_wake_refused_without_a_prompt_waits_for_reconnect(
    wake_parent: _WakeParent, _no_wake_backoff: list[float]
) -> None:
    """A wake refused for any reason but a pending prompt is not retried in a loop."""
    wake = wake_parent

    def refuse_disk_full() -> None:
        wake.harness._sse_frames = _DISK_FULL_FRAMES

    wake.harness.on_dispatch = refuse_disk_full
    async with _runner_client(wake.app) as client:
        await _create_session(client, wake.parent)
        await wake.finish_child(client, 0)
        await _until(lambda: len(wake.server.wake_notices) == 1)
        await client.post(
            f"/v1/sessions/{wake.parent}/events", json=_message(wake.server.wake_notices[0])
        )
        await _until(lambda: wake.parent not in wake.app.state.active_turns)
        # Queued behind the failed turn's own continuation, so this runs after it.
        await wake.app.state.check_and_start_next_turn(wake.parent)
        assert len(wake.harness.posted_bodies) == 1
        assert not wake.app.state.session_message_buffers.get(wake.parent)
        assert len(wake.server.wake_notices) == 1

        await wake.app.state.catch_up_scan()
        await _until(lambda: len(wake.server.wake_notices) == 2)
    assert len(wake.harness.posted_bodies) == 1


@pytest.mark.asyncio
async def test_delivered_wake_after_a_refused_one_is_not_posted_again(
    wake_parent: _WakeParent, _no_wake_backoff: list[float]
) -> None:
    """A delivered wake already names the inbox, so the earlier refusal posts nothing more."""
    wake = wake_parent

    def refuse_first_disk_full() -> None:
        refused = len(wake.harness.posted_bodies) == 0
        wake.harness._sse_frames = _DISK_FULL_FRAMES if refused else completed_frames

    completed_frames = wake.harness._sse_frames
    wake.harness.on_dispatch = refuse_first_disk_full
    async with _runner_client(wake.app) as client:
        await _create_session(client, wake.parent)
        for index in range(2):
            await wake.finish_child(client, index)
            await _until(lambda index=index: len(wake.server.wake_notices) == index + 1)
            await client.post(
                f"/v1/sessions/{wake.parent}/events",
                json=_message(wake.server.wake_notices[index]),
            )
            await _until(
                lambda index=index: (
                    len(wake.harness.posted_bodies) == index + 1
                    and wake.parent not in wake.app.state.active_turns
                )
            )
        # The next finisher's wake shows whether a duplicate is still pending ahead of it.
        await wake.finish_child(client, 2)
        await _until(lambda: len(wake.server.wake_notices) == 3)
    # One POST per finisher, in order: a duplicate would repeat a title.
    titles = [notice.split("builder/")[1].split(" ")[0] for notice in wake.server.wake_notices]
    assert titles == ["slice-0", "slice-1", "slice-2"]
