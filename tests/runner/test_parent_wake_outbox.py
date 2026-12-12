"""Unit tests for the durable parent-wake outbox, periodic sweeper, and crash wakes."""

from __future__ import annotations

import asyncio
import json
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from omnigent.runner import subagent_work
from omnigent.runner.app import _session_event_queues_ref, _session_inboxes_ref, create_runner_app
from omnigent.runner.parent_wake_outbox import (
    ParentWakeOutbox,
    sweep_parent_wake_outbox,
)
from omnigent.runner.resource_registry import TerminalExitEvent, TerminalLifecycle
from omnigent.runner.subagent_work import (
    SUBAGENT_DELIVERED_ID_LABEL_KEY,
    register_subagent_work,
    unregister_subagent_work_for_session,
)


def _make_async_client(
    handler: Any,
) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
        base_url="http://omnigent.test",
    )


def test_outbox_persists_across_restart_and_preserves_idempotency(tmp_path: Path) -> None:
    """Pending wake records survive close+reopen and preserve stable_id on upsert."""
    db_path = tmp_path / "runner" / "parent_wake_outbox.sqlite3"
    now = 1_000.0
    outbox1 = ParentWakeOutbox(db_path, clock=lambda: now)
    first = outbox1.enqueue(
        parent_session_id="conv_parent_1",
        wake_id="subagent:work_1:completed",
        stable_id="stable_original_id",
        trigger_id="subagent:work_1:completed",
        source_id="conv_child_1",
        notice=(
            "[System: sub-agent worker/a finished (completed) — "
            "results waiting in inbox. Call sys_read_inbox to collect.]"
        ),
        created_by="user_1",
        kind="stranded",
        next_retry_at=now,
    )
    # Re-enqueueing same (parent_session_id, wake_id) preserves stable_id & created_at.
    second = outbox1.enqueue(
        parent_session_id="conv_parent_1",
        wake_id="subagent:work_1:completed",
        stable_id="stable_different_id_ignored",
        trigger_id="subagent:work_1:completed",
        source_id="conv_child_1",
        notice=(
            "[System: sub-agent worker/a finished (completed) — "
            "2 results waiting in inbox. Call sys_read_inbox to collect.]"
        ),
        created_by="user_1",
        kind="stranded",
        next_retry_at=now + 5.0,
        now=now + 2.0,
    )
    assert second.stable_id == first.stable_id == "stable_original_id"
    assert second.created_at == first.created_at == now
    assert second.work_id == "work_1"
    outbox1.close()

    # Reopen from disk (simulating runner restart).
    outbox2 = ParentWakeOutbox(db_path, clock=lambda: now + 10.0)
    try:
        due = outbox2.due_entries()
        assert len(due) == 1
        assert due[0].parent_session_id == "conv_parent_1"
        assert due[0].stable_id == "stable_original_id"
        assert "2 results waiting" in due[0].notice
    finally:
        outbox2.close()


def test_outbox_exponential_backoff_and_caps(tmp_path: Path) -> None:
    """Failures back off exponentially up to max_delay_s and drop on max_attempts / TTL."""
    db_path = tmp_path / "outbox.sqlite3"
    t = [100.0]
    outbox = ParentWakeOutbox(
        db_path,
        base_delay_s=10.0,
        max_delay_s=60.0,
        max_attempts=5,
        ttl_s=300.0,
        clock=lambda: t[0],
    )
    try:
        outbox.enqueue(
            parent_session_id="conv_p",
            wake_id="subagent:w1:completed",
            stable_id="sid_1",
            trigger_id="subagent:w1:completed",
            source_id="conv_c",
            notice="wake",
            next_retry_at=100.0,
        )
        delays: list[float] = []
        for _ in range(4):
            rec = outbox.mark_failed("conv_p", "subagent:w1:completed", error="503")
            assert rec is not None
            delays.append(rec.next_retry_at - t[0])
            t[0] = rec.next_retry_at
        # 10, 20, 40, capped at 60.
        assert delays == [10.0, 20.0, 40.0, 60.0]
        # 5th failure hits max_attempts=5 and drops the entry.
        assert outbox.mark_failed("conv_p", "subagent:w1:completed", error="503") is None
        assert outbox.list_entries() == []

        # Verify TTL pruning drops expired entries even with 0 attempts.
        outbox.enqueue(
            parent_session_id="conv_p2",
            wake_id="subagent:w2:completed",
            stable_id="sid_2",
            trigger_id="subagent:w2:completed",
            source_id="conv_c2",
            notice="wake2",
            next_retry_at=t[0],
        )
        t[0] += 301.0
        assert outbox.due_entries() == []
        assert outbox.list_entries() == []
    finally:
        outbox.close()


@pytest.mark.asyncio
async def test_sweeper_retries_until_accepted_and_clears_obsolete_entries(tmp_path: Path) -> None:
    """Sweeper retries transient failures and auto-clears deleted/archived/consumed entries."""
    now = 500.0
    outbox = ParentWakeOutbox(tmp_path / "outbox.sqlite3", base_delay_s=10.0, clock=lambda: now)
    outbox.enqueue(
        parent_session_id="parent_alive",
        wake_id="subagent:w_alive:completed",
        stable_id="stable_alive",
        trigger_id="subagent:w_alive:completed",
        source_id="child_alive",
        notice="wake alive",
        next_retry_at=now,
    )
    outbox.enqueue(
        parent_session_id="parent_deleted",
        wake_id="subagent:w_del:completed",
        stable_id="stable_del",
        trigger_id="subagent:w_del:completed",
        source_id="child_del",
        notice="wake del",
        next_retry_at=now,
    )
    outbox.enqueue(
        parent_session_id="parent_archived",
        wake_id="subagent:w_arch:completed",
        stable_id="stable_arch",
        trigger_id="subagent:w_arch:completed",
        source_id="child_arch",
        notice="wake arch",
        next_retry_at=now,
    )
    outbox.enqueue(
        parent_session_id="parent_consumed",
        wake_id="subagent:w_done:completed",
        stable_id="stable_done",
        trigger_id="subagent:w_done:completed",
        source_id="child_done",
        notice="wake done",
        next_retry_at=now,
    )

    wake_posts: list[tuple[str, str]] = []
    alive_post_attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal alive_post_attempts
        path = request.url.path
        if request.method == "GET":
            if path == "/v1/sessions/parent_deleted":
                return httpx.Response(404)
            if path == "/v1/sessions/parent_archived":
                return httpx.Response(200, json={"id": "parent_archived", "archived": True})
            if path == "/v1/sessions/parent_consumed":
                return httpx.Response(200, json={"id": "parent_consumed", "archived": False})
            if path == "/v1/sessions/child_done":
                return httpx.Response(
                    200,
                    json={
                        "id": "child_done",
                        "labels": {SUBAGENT_DELIVERED_ID_LABEL_KEY: "w_done"},
                    },
                )
            if path == "/v1/sessions/parent_alive":
                return httpx.Response(200, json={"id": "parent_alive", "archived": False})
            if path == "/v1/sessions/child_alive":
                return httpx.Response(200, json={"id": "child_alive", "labels": {}})
        if request.method == "POST" and path == "/v1/sessions/parent_alive/events":
            alive_post_attempts += 1
            body = json.loads(request.content.decode())
            wake_posts.append((path, body["data"]["stable_id"]))
            if alive_post_attempts == 1:
                return httpx.Response(503, json={"error": "runner_unavailable"})
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404)

    async def fake_deliver(
        client: httpx.AsyncClient,
        parent_id: str,
        notice: str,
        *,
        created_by: str | None = None,
        stable_id: str | None = None,
    ) -> bool:
        del notice, created_by
        resp = await client.post(
            f"/v1/sessions/{parent_id}/events",
            json={"type": "message", "data": {"stable_id": stable_id}},
        )
        return resp.status_code == 200

    async with _make_async_client(handler) as client:
        # First sweep: deleted/archived/consumed cleared; alive fails with 503 and backs off.
        delivered_1 = await sweep_parent_wake_outbox(
            outbox,
            server_client=client,
            is_wake_in_flight=lambda _pid: False,
            is_local_inbox_drained=lambda _pid: False,
            deliver_wake=fake_deliver,
            now=now,
        )
        assert delivered_1 == 0
        remaining = outbox.list_entries()
        assert len(remaining) == 1
        assert remaining[0].parent_session_id == "parent_alive"
        assert remaining[0].attempt_count == 1
        assert remaining[0].next_retry_at == now + 10.0

        # Second sweep once backoff elapses: accepted and cleared with same stable_id.
        delivered_2 = await sweep_parent_wake_outbox(
            outbox,
            server_client=client,
            is_wake_in_flight=lambda _pid: False,
            is_local_inbox_drained=lambda _pid: False,
            deliver_wake=fake_deliver,
            now=now + 10.0,
        )
        assert delivered_2 == 1
        assert outbox.list_entries() == []
        assert wake_posts == [
            ("/v1/sessions/parent_alive/events", "stable_alive"),
            ("/v1/sessions/parent_alive/events", "stable_alive"),
        ]
    outbox.close()


@pytest.mark.asyncio
async def test_runner_app_persists_failed_wake_across_restart_and_delivers_on_sweep(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wake failing transiently before restart is persisted and delivered after restart."""

    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(subagent_work, "_wake_retry_sleep", _no_sleep)
    db_path = tmp_path / "runner_outbox.sqlite3"
    parent_id = f"conv_parent_{uuid.uuid4().hex[:8]}"
    child_id = f"conv_child_{uuid.uuid4().hex[:8]}"

    posted_stable_ids: list[str] = []
    server_up = False

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{parent_id}":
            return httpx.Response(200, json={"id": parent_id, "archived": False})
        if request.method == "GET" and request.url.path == f"/v1/sessions/{child_id}":
            return httpx.Response(200, json={"id": child_id, "labels": {}})
        if request.method == "POST" and request.url.path == f"/v1/sessions/{parent_id}/events":
            body = json.loads(request.content.decode())
            posted_stable_ids.append(body["data"]["stable_id"])
            if not server_up:
                return httpx.Response(503, json={"error": "RUNNER_UNAVAILABLE"})
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404)

    async with _make_async_client(handler) as client:
        app1 = create_runner_app(server_client=client, wake_outbox_path=db_path)
        _session_inboxes_ref[parent_id] = asyncio.Queue()
        try:
            register_subagent_work(
                parent_session_id=parent_id,
                child_session_id=child_id,
                agent="worker",
                title="job",
                work_id="subagent_w_restart",
            )
            ack = app1.state.mark_subagent_terminal_and_wake(
                child_id,
                status="completed",
                output="all done",
            )
            assert ack.delivered_now is True
            # Let the background wake POST exhaust its immediate retries against 503.
            for _ in range(20):
                await asyncio.sleep(0)
            entries = app1.state.parent_wake_outbox.list_entries(parent_session_id=parent_id)
            assert len(entries) == 1
            persisted_stable_id = entries[0].stable_id
            assert entries[0].kind == "stranded"
            app1.state.parent_wake_outbox.close()

            # Simulate runner restart: fresh in-memory state + brand-new app on same DB.
            _session_inboxes_ref.pop(parent_id, None)
            unregister_subagent_work_for_session(parent_id)
            server_up = True

            app2 = create_runner_app(server_client=client, wake_outbox_path=db_path)
            try:
                recovered = app2.state.parent_wake_outbox.list_entries(parent_session_id=parent_id)
                assert len(recovered) == 1
                assert recovered[0].stable_id == persisted_stable_id

                delivered = await app2.state.sweep_parent_wake_outbox(
                    now=recovered[0].next_retry_at + 1.0
                )
                assert delivered == 1
                assert app2.state.parent_wake_outbox.list_entries() == []
                assert posted_stable_ids[-1] == persisted_stable_id
            finally:
                app2.state.parent_wake_outbox.close()
        finally:
            _session_inboxes_ref.pop(parent_id, None)
            unregister_subagent_work_for_session(parent_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("terminal_name", "exit_status", "session_was_idle", "session_was_waiting"),
    [
        ("antigravity", 0, False, False),
        ("antigravity", 137, False, False),
        ("claude", 1, True, False),
        ("codex", 1, False, True),
    ],
)
async def test_unexpected_subagent_terminal_exit_fails_and_enqueues_durable_wake(
    tmp_path: Path,
    terminal_name: str,
    exit_status: int,
    session_was_idle: bool,
    session_was_waiting: bool,
) -> None:
    """Unsettled sub-agent whose terminal exits unexpectedly fails and wakes parent."""
    parent_id = f"conv_parent_{uuid.uuid4().hex[:8]}"
    child_id = f"conv_child_{uuid.uuid4().hex[:8]}"
    db_path = tmp_path / "crash_outbox.sqlite3"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    async with _make_async_client(handler) as client:
        app = create_runner_app(server_client=client, wake_outbox_path=db_path)
        publish_exit = app.state.session_resource_registry._terminal_exit_publisher
        assert callable(publish_exit)
        try:
            # Parent inbox intentionally missing to verify durable crash outbox fallback.
            register_subagent_work(
                parent_session_id=parent_id,
                child_session_id=child_id,
                agent="worker",
                title="crash-test",
                work_id="subagent_w_crash",
            )
            publish_exit(
                TerminalExitEvent(
                    session_id=child_id,
                    terminal_id=f"terminal_{terminal_name}_main",
                    terminal_name=terminal_name,
                    session_key="main",
                    lifecycle=TerminalLifecycle.REQUIRED,
                    exit_status=exit_status,
                    session_was_idle=session_was_idle,
                    session_was_waiting=session_was_waiting,
                )
            )
            entry = subagent_work.get_subagent_work(child_id)
            assert entry is not None
            assert entry.status == "failed"

            # Verify child published session.status=failed.
            q = _session_event_queues_ref.get(child_id)
            assert q is not None
            events: list[dict[str, Any]] = []
            while not q.empty():
                evt = q.get_nowait()
                if isinstance(evt, dict):
                    events.append(evt)
            assert any(
                e.get("type") == "session.status" and e.get("status") == "failed" for e in events
            )

            # Verify durable parent wake was enqueued even without a local parent inbox.
            outbox_entries = app.state.parent_wake_outbox.list_entries(parent_session_id=parent_id)
            assert len(outbox_entries) == 1
            assert outbox_entries[0].source_id == child_id
            assert "failed" in outbox_entries[0].notice
        finally:
            app.state.parent_wake_outbox.close()
            _session_event_queues_ref.pop(child_id, None)
            unregister_subagent_work_for_session(parent_id)
            unregister_subagent_work_for_session(child_id)
