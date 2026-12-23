"""Regression tests for v2 stop/interrupt races (Bug A) and orphan unknown turn status (Bug B)."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import httpx
import pytest

from omnigent.runner.harness_v2_config import HARNESS_V2_ENV_VAR
from omnigent.runner.harnessd import (
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
)
from omnigent.runner.harnessd.bridge import translate_session_events
from omnigent.runner.harnessd.protocol import SessionEventEnvelope
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame
from tests.runner.harnessd._fake_daemon import FakeClock, yield_loop
from tests.runner.harnessd.test_v2_router import (
    _ConcurrentFakeHarnessdServer,
    _NoV1ProcessManager,
    _shutdown_dispatcher,
)

_ALL_V2_CAPS: tuple[str, ...] = (
    "structured-harness-v1",
    "event-ack-v2",
    "harness-v2:claude",
    "harness-v2:codex",
    "harness-v2:opencode",
    "harness-v2:agy",
    "harness-v2:cursor",
)


class _RecordingDispatcher(RunnerEventDispatcher):
    def __init__(self, *, clock: FakeClock) -> None:
        super().__init__(sleep=clock.sleep, clock=clock)
        self.submitted: list[tuple[str, list[dict[str, Any]]]] = []

    async def submit(self, session_id: str, events: list[dict[str, Any]]) -> EventAckFrame:
        self.submitted.append((session_id, [dict(ev) for ev in events]))
        return EventAckFrame(
            id=f"ack-{len(self.submitted)}",
            applied=len(events),
            status=200,
            outcome="applied",
        )


def _drain_queue(app: Any, session_id: str) -> list[dict[str, Any]]:
    queue = app.state.session_event_queues.get(session_id)
    if queue is None:
        return []
    out: list[dict[str, Any]] = []
    while not queue.empty():
        out.append(queue.get_nowait())
    return out


def _user_texts_in_broker_posts(
    broker_posts: list[dict[str, Any]],
    dispatcher: _RecordingDispatcher,
) -> list[str]:
    texts: list[str] = []
    for body in broker_posts:
        if body.get("type") == "external_conversation_item":
            data = body.get("data") or {}
            item_data = data.get("item_data") or {}
            if item_data.get("role") == "user":
                for part in item_data.get("content") or []:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        texts.append(part["text"])
    for _, events in dispatcher.submitted:
        for ev in events:
            if ev.get("type") == "external_conversation_item":
                data = ev.get("data") or {}
                item_data = data.get("item_data") or {}
                if item_data.get("role") == "user":
                    for part in item_data.get("content") or []:
                        if isinstance(part, dict) and isinstance(part.get("text"), str):
                            texts.append(part["text"])
    return texts


def _make_broker_transport(
    session_id: str,
    harness: str,
    broker_posts: list[dict[str, Any]],
    *,
    snapshot_gate: asyncio.Event | None = None,
    snapshot_entered: asyncio.Event | None = None,
    gate_first_only: bool = True,
) -> httpx.MockTransport:
    snapshot_hits = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal snapshot_hits
        path = request.url.path
        if request.method == "POST" and path.endswith("/events"):
            broker_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"accepted": True})
        if request.method == "POST" and path.endswith("/runner-adapter"):
            return httpx.Response(200, json={"runner_adapter": "v2"})
        if request.method == "GET" and path == f"/v1/sessions/{session_id}":
            snapshot_hits += 1
            if snapshot_gate is not None and (not gate_first_only or snapshot_hits == 1):
                if snapshot_entered is not None:
                    snapshot_entered.set()
                await snapshot_gate.wait()
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "harness": harness,
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json={"ok": True})

    return httpx.MockTransport(handler)


@pytest.mark.parametrize("harness", ["codex-native", "antigravity-native"])
async def test_stop_phase1_before_runner_opens_session_persists_message_and_idles(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    harness: str,
) -> None:
    """Phase 1: interrupt before session.open persists user msg, emits idle, no error log."""
    from omnigent.runner.app import create_runner_app
    from omnigent.spec.types import AgentSpec, ExecutorSpec

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex,agy")
    spec = AgentSpec(
        spec_version=1,
        name=f"test-{harness}",
        description="Test agent",
        instructions="Test.",
        executor=ExecutorSpec(
            type="omnigent",
            model="test-model",
            config={"harness": harness},
        ),
    )

    async def _spec_resolver(_agent_id: str, _sid: str | None = None) -> AgentSpec:
        return spec

    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    snapshot_entered = asyncio.Event()
    snapshot_gate = asyncio.Event()
    broker_posts: list[dict[str, Any]] = []
    session_id = f"sess-p1-{harness}"

    async def handle_turn_interrupt(
        _method: str,
        _params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        raise RuntimeError("session_not_found")

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.item",
                "turn_id": params["turn_id"],
                "source_id": f"{harness}:{params['turn_id']}:assistant:0",
                "item": {"kind": "assistant_message", "role": "assistant", "text": "ok2"},
            },
            writer=writer,
        )
        await server.emit_session_event(
            params["session_id"],
            2,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"turn:{params['turn_id']}:done",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_transport = _make_broker_transport(
        session_id,
        harness,
        broker_posts,
        snapshot_gate=snapshot_gate,
        snapshot_entered=snapshot_entered,
    )
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
                spec_resolver=_spec_resolver,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:
                    caplog.set_level(logging.WARNING)
                    first_task = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events",
                            json={
                                "type": "message",
                                "agent_id": "agent-1",
                                "harness": harness,
                                "harness_override": harness,
                                "content": [{"type": "text", "text": "first-msg-p1"}],
                            },
                        )
                    )
                    await snapshot_entered.wait()

                    stop_task = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events",
                            json={"type": "interrupt"},
                        )
                    )
                    await yield_loop(5)
                    snapshot_gate.set()
                    stop = await stop_task
                    assert stop.status_code == 204
                    first = await first_task
                    assert first.status_code in (200, 202, 409, 500)
                    await yield_loop(10)

                    # Wait for any background persist task created by bridge.
                    bg_tasks = [t for t in bridge._background_tasks if not t.done()]
                    if bg_tasks:
                        await asyncio.gather(*bg_tasks, return_exceptions=True)

                    events = _drain_queue(app, session_id)
                    statuses = [
                        ev["status"] for ev in events if ev.get("type") == "session.status"
                    ]
                    assert statuses, f"expected session.status events, got {events}"
                    assert statuses[-1] == "idle", f"status stayed {statuses[-1]!r}: {statuses}"
                    assert not any(
                        "Interrupt forward to omg-harnessd v2 failed" in rec.getMessage()
                        for rec in caplog.records
                    )
                    assert not any(m == "turn.interrupt" for m, _ in server.received_calls)
                    user_texts = _user_texts_in_broker_posts(broker_posts, dispatcher)
                    assert "first-msg-p1" in user_texts, f"lost user msg; got {user_texts}"

                    # Next message must succeed normally.
                    second = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "agent_id": "agent-1",
                            "harness": harness,
                            "content": [{"type": "text", "text": "second-msg-p1"}],
                        },
                    )
                    assert second.status_code == 200
                    sse = [
                        json.loads(line.removeprefix("data: "))
                        for line in second.text.splitlines()
                        if line.startswith("data: ")
                    ]
                    assert sse[-1]["type"] == "response.completed"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_stop_phase2_during_session_open_persists_message_and_skips_turn_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Phase 2: interrupt during session.open persists message, emits idle, skips turn.start."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    open_entered = asyncio.Event()
    release_open = asyncio.Event()
    broker_posts: list[dict[str, Any]] = []
    session_id = "sess-p2-codex"
    turn_starts: list[dict[str, Any]] = []

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        if not open_entered.is_set():
            open_entered.set()
            await release_open.wait()
        return {
            "session_id": params["session_id"],
            "external_session_id": "ext-p2",
            "reattached": False,
            "ack_floor": 0,
            "latest_seq": 0,
        }

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        turn_starts.append(params)
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"turn:{params['turn_id']}:done",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_transport = _make_broker_transport(session_id, "codex-native", broker_posts)
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:

                    async def _run_first() -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "first-msg-p2"}],
                            },
                        ) as resp:
                            assert resp.status_code == 200
                            async for chunk in resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    first_task = asyncio.create_task(_run_first())
                    await open_entered.wait()

                    stop_task = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events",
                            json={"type": "interrupt"},
                        )
                    )
                    await yield_loop(5)
                    release_open.set()
                    stop = await stop_task
                    assert stop.status_code == 204
                    raw_sse = await first_task

                    bg_tasks = [t for t in bridge._background_tasks if not t.done()]
                    if bg_tasks:
                        await asyncio.gather(*bg_tasks, return_exceptions=True)

                    sse = [
                        json.loads(line.removeprefix("data: "))
                        for line in raw_sse.splitlines()
                        if line.startswith("data: ")
                    ]
                    assert sse[-1]["type"] == "response.cancelled"
                    assert turn_starts == [], "turn.start must not run after stop during open"
                    events = _drain_queue(app, session_id)
                    statuses = [
                        ev["status"] for ev in events if ev.get("type") == "session.status"
                    ]
                    assert statuses[-1] == "idle", f"status stayed {statuses!r}"
                    user_texts = _user_texts_in_broker_posts(broker_posts, dispatcher)
                    assert user_texts.count("first-msg-p2") == 1, user_texts

                    # Next message works.
                    second = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "second-msg-p2"}],
                        },
                    )
                    assert second.status_code == 200
                    assert len(turn_starts) == 1
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_stop_phase3_before_first_event_and_phase4_no_duplicate_user_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Phase 3 persists user msg once before first event; Phase 4 skips duplicate user msg."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    turn_started = asyncio.Event()
    release_start = asyncio.Event()
    emit_user_first = False
    broker_posts: list[dict[str, Any]] = []
    session_id = "sess-p3-p4-cursor"
    seq = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        if emit_user_first:
            seq += 1
            await server.emit_session_event(
                params["session_id"],
                seq,
                {
                    "type": "turn.item",
                    "turn_id": params["turn_id"],
                    "source_id": f"cursor:{params['turn_id']}:user:0",
                    "item": {
                        "kind": "user_message",
                        "role": "user",
                        "text": params["prompt"],
                    },
                },
                writer=writer,
            )
            await yield_loop(3)
        turn_started.set()
        await release_start.wait()
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        seq += 1
        await server.emit_session_event(
            params["session_id"],
            seq,
            {
                "type": "turn.cancelled",
                "turn_id": params.get("turn_id", ""),
                "turn_edge_id": f"edge-{seq}",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_start.set()
        return {"session_id": params["session_id"], "interrupted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_transport = _make_broker_transport(session_id, "cursor-native", broker_posts)
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:

                    async def _run_turn(text: str) -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "cursor-native",
                                "content": [{"type": "text", "text": text}],
                            },
                        ) as resp:
                            assert resp.status_code == 200
                            async for chunk in resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    # Phase 3: no user_message event emitted before interrupt.
                    p3_task = asyncio.create_task(_run_turn("msg-phase3"))
                    await turn_started.wait()
                    stop3 = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "interrupt"},
                    )
                    assert stop3.status_code == 204
                    await p3_task
                    await yield_loop(5)
                    bg_tasks = [t for t in bridge._background_tasks if not t.done()]
                    if bg_tasks:
                        await asyncio.gather(*bg_tasks, return_exceptions=True)

                    texts = _user_texts_in_broker_posts(broker_posts, dispatcher)
                    assert texts.count("msg-phase3") == 1, texts
                    assert texts.index("msg-phase3") < texts.index(
                        "[Request interrupted by user]"
                    ), texts

                    # Phase 4: harnessd already emitted user_message item; must not duplicate.
                    emit_user_first = True
                    turn_started.clear()
                    release_start.clear()
                    p4_task = asyncio.create_task(_run_turn("msg-phase4"))
                    await turn_started.wait()
                    stop4 = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "interrupt"},
                    )
                    assert stop4.status_code == 204
                    await p4_task
                    await yield_loop(5)
                    bg_tasks = [t for t in bridge._background_tasks if not t.done()]
                    if bg_tasks:
                        await asyncio.gather(*bg_tasks, return_exceptions=True)

                    texts = _user_texts_in_broker_posts(broker_posts, dispatcher)
                    assert texts.count("msg-phase4") == 1, texts

                    # Phase 5: interrupt after turn already ended emits idle without error RPC.
                    calls_before = len(server.received_calls)
                    stop5 = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "interrupt"},
                    )
                    assert stop5.status_code == 204
                    new_calls = server.received_calls[calls_before:]
                    assert not any(m == "turn.interrupt" for m, _ in new_calls)
                    events = _drain_queue(app, session_id)
                    statuses = [
                        ev["status"] for ev in events if ev.get("type") == "session.status"
                    ]
                    assert statuses and statuses[-1] == "idle", statuses
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize("raw_status", ["status", "requesting", "steering", "running"])
def test_orphan_unknown_turn_status_translates_to_empty(raw_status: str) -> None:
    """Bug B: turn.status with turn_id='unknown' must not emit running."""
    out = translate_session_events(
        SessionEventEnvelope(
            session_id="sess-claude",
            seq=10,
            ts_ms=1_700_000_000_010,
            event={
                "type": "turn.status",
                "turn_id": "unknown",
                "status": raw_status,
            },
        )
    )
    assert out == []


async def test_bridge_ignores_orphan_unknown_turn_status_after_turn_done_and_acks() -> None:
    """Bug B: orphan unknown turn.status after turn.done keeps bridge idle and advances ack."""
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                await bridge.open_session("sess-b", "claude", "/tmp")
                await bridge.start_turn("sess-b", "t1", "first")
                await server.emit_session_event(
                    "sess-b",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "t1",
                        "status": "completed",
                        "turn_edge_id": "turn:t1:done",
                    },
                )
                await server.emit_session_event(
                    "sess-b",
                    2,
                    {
                        "type": "turn.status",
                        "turn_id": "unknown",
                        "status": "steering",
                    },
                )
                await yield_loop(10)

                state = bridge.get_session("sess-b")
                assert state is not None
                assert state.status == "idle"
                assert state.active_turn_id is None
                forwarded_statuses = [
                    ev["data"]["status"]
                    for _, batch in dispatcher.submitted
                    for ev in batch
                    if ev.get("type") == "external_session_status"
                ]
                assert forwarded_statuses == ["idle"], forwarded_statuses
                assert state.ack_tracker.is_committed(2)
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
