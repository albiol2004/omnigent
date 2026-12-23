"""Regression tests for v2 turn-owned stop/interrupt races, Codex decline, and orphan status."""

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
from omnigent.runner.harnessd.v2_router import BrokerApprovalProxy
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
    def __init__(self, *, clock: FakeClock, submit_delay_yields: int = 0) -> None:
        super().__init__(sleep=clock.sleep, clock=clock)
        self.submitted: list[tuple[str, list[dict[str, Any]]]] = []
        self.submit_delay_yields = submit_delay_yields
        self.persist_gate: asyncio.Event | None = None
        self.persist_entered: asyncio.Event | None = None
        self._gated_once = False

    async def submit(self, session_id: str, events: list[dict[str, Any]]) -> EventAckFrame:
        has_user_item = any(
            ev.get("type") == "external_conversation_item"
            and (ev.get("data") or {}).get("item_data", {}).get("role") == "user"
            and "[Request interrupted by user]"
            not in str((ev.get("data") or {}).get("item_data", {}).get("content"))
            for ev in events
        )
        if has_user_item and self.persist_gate is not None and not self._gated_once:
            self._gated_once = True
            if self.persist_entered is not None:
                self.persist_entered.set()
            await self.persist_gate.wait()
        if self.submit_delay_yields > 0:
            await yield_loop(self.submit_delay_yields)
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


def _user_texts(
    broker_posts: list[dict[str, Any]],
    dispatcher: _RecordingDispatcher,
) -> list[str]:
    texts: list[str] = []
    for body in broker_posts:
        if body.get("type") == "external_conversation_item":
            item_data = (body.get("data") or {}).get("item_data") or {}
            if item_data.get("role") == "user":
                for part in item_data.get("content") or []:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        texts.append(part["text"])
    for _, events in dispatcher.submitted:
        for ev in events:
            if ev.get("type") == "external_conversation_item":
                item_data = (ev.get("data") or {}).get("item_data") or {}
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
            if snapshot_gate is not None and snapshot_hits == 1:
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


@pytest.mark.parametrize(
    "phase",
    ["before_open", "during_open", "after_submit", "during_turn"],
)
@pytest.mark.parametrize("control_type", ["interrupt", "stop_session"])
@pytest.mark.parametrize("stream", [True, False])
@pytest.mark.parametrize("immediate_new", [False, True])
async def test_stop_matrix_preserves_first_message_and_never_cancels_new(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    phase: str,
    control_type: str,
    stream: bool,
    immediate_new: bool,
) -> None:
    """Stop targets only the captured _V2Turn across await points, controls, and stream modes."""
    from omnigent.runner.app import create_runner_app
    from omnigent.spec.types import AgentSpec, ExecutorSpec

    if phase == "before_open" and stream:
        # In stream=True mode the HTTP handler itself waits on snapshot before returning headers;
        # use non-blocking snapshot so before_open is covered via stream=False.
        pytest.skip("before_open background race is non-streaming")

    harness = "codex-native" if phase == "before_open" else "cursor-native"
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex,cursor,agy")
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

    session_id = f"sess-m-{phase}-{control_type}-{int(stream)}-{int(immediate_new)}"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    snapshot_entered = asyncio.Event()
    snapshot_gate = asyncio.Event()
    open_entered = asyncio.Event()
    release_open = asyncio.Event()
    start_entered = asyncio.Event()
    release_start = asyncio.Event()
    turn_starts: list[dict[str, Any]] = []
    turn_interrupts: list[dict[str, Any]] = []
    seq = 0
    first_prompt = "first-msg-matrix"
    new_prompt = "new-msg-after-stop"

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        if phase == "during_open" and not open_entered.is_set():
            open_entered.set()
            await release_open.wait()
        return {
            "session_id": params["session_id"],
            "external_session_id": f"ext-{session_id}",
            "reattached": False,
            "ack_floor": 0,
            "latest_seq": 0,
        }

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        turn_starts.append(params)
        if params["prompt"] == first_prompt:
            if phase == "during_turn":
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
                await yield_loop(2)
            start_entered.set()
            await release_start.wait()
            return {
                "session_id": params["session_id"],
                "turn_id": params["turn_id"],
                "accepted": True,
                "resend_count": 0,
            }
        # NEW message completes normally.
        seq += 1
        await server.emit_session_event(
            params["session_id"],
            seq,
            {
                "type": "turn.item",
                "turn_id": params["turn_id"],
                "source_id": f"cursor:{params['turn_id']}:assistant:0",
                "item": {"kind": "assistant_message", "role": "assistant", "text": "new-ok"},
            },
            writer=writer,
        )
        seq += 1
        await server.emit_session_event(
            params["session_id"],
            seq,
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

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        turn_interrupts.append(params)
        seq += 1
        await server.emit_session_event(
            params["session_id"],
            seq,
            {
                "type": "turn.cancelled",
                "turn_id": params.get("turn_id", ""),
                "turn_edge_id": f"turn:{params.get('turn_id', '')}:cancelled",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_start.set()
        return {"session_id": params["session_id"], "interrupted": True}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    if immediate_new:
        dispatcher.persist_gate = asyncio.Event()
        dispatcher.persist_entered = asyncio.Event()
    broker_posts: list[dict[str, Any]] = []
    broker_transport = _make_broker_transport(
        session_id,
        harness,
        broker_posts,
        snapshot_gate=snapshot_gate if phase == "before_open" else None,
        snapshot_entered=snapshot_entered if phase == "before_open" else None,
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

                    async def _send(text: str, *, use_stream: bool) -> list[dict[str, Any]]:
                        url = f"/v1/sessions/{session_id}/events" + (
                            "?stream=true" if use_stream else ""
                        )
                        payload = {
                            "type": "message",
                            "agent_id": "agent-1",
                            "harness": harness,
                            "harness_override": harness,
                            "content": [{"type": "text", "text": text}],
                        }
                        if not use_stream:
                            resp = await http_client.post(url, json=payload)
                            assert resp.status_code in (200, 202), resp.text
                            return []
                        chunks: list[str] = []
                        async with http_client.stream("POST", url, json=payload) as resp:
                            assert resp.status_code == 200
                            async for chunk in resp.aiter_text():
                                chunks.append(chunk)
                        raw = "".join(chunks)
                        return [
                            json.loads(line.removeprefix("data: "))
                            for line in raw.splitlines()
                            if line.startswith("data: ")
                        ]

                    first_task = asyncio.create_task(_send(first_prompt, use_stream=stream))
                    if phase == "before_open":
                        await snapshot_entered.wait()
                    elif phase == "during_open":
                        await open_entered.wait()
                    else:
                        await start_entered.wait()

                    stop_task = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events",
                            json={"type": control_type},
                        )
                    )
                    await yield_loop(5)
                    if phase == "before_open":
                        snapshot_gate.set()
                    elif phase == "during_open":
                        release_open.set()

                    if immediate_new and dispatcher.persist_entered is not None:
                        await dispatcher.persist_entered.wait()
                        if dispatcher.persist_gate is not None:
                            dispatcher.persist_gate.set()

                    stop_resp = await stop_task
                    assert stop_resp.status_code == 204
                    await first_task
                    new_sse = await _send(new_prompt, use_stream=True)
                    await yield_loop(5)

                    # Wait for background tasks and queued bridge forwards to finish.
                    state = bridge.get_session(session_id)
                    if state is not None:
                        await state.forward_queue.join()
                    bg = [t for t in bridge._background_tasks if not t.done()]
                    if bg:
                        await asyncio.gather(*bg, return_exceptions=True)
                    for t in list(app.state.active_turns.values()):
                        if isinstance(t, asyncio.Task) and not t.done():
                            await t

                    assert not any(
                        "Interrupt forward to omg-harnessd v2 failed" in rec.getMessage()
                        for rec in caplog.records
                    )
                    texts = _user_texts(broker_posts, dispatcher)
                    assert texts.count(first_prompt) == 1, texts
                    if phase in ("after_submit", "during_turn"):
                        assert len(turn_interrupts) == 1, turn_interrupts
                        assert turn_interrupts[0]["turn_id"] == turn_starts[0]["turn_id"]
                        assert texts.index(first_prompt) < texts.index(
                            "[Request interrupted by user]"
                        ), texts
                    else:
                        assert turn_starts == [
                            p for p in turn_starts if p["prompt"] == new_prompt
                        ], f"turn.start ran for stopped first turn in {phase}: {turn_starts}"
                        assert turn_interrupts == []

                    assert new_sse[-1]["type"] == "response.completed", new_sse
                    assert any(p["prompt"] == new_prompt for p in turn_starts)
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


@pytest.mark.parametrize("control_type", ["interrupt", "stop_session"])
async def test_stop_with_delayed_dispatcher_still_forwards_turn_interrupt(
    monkeypatch: pytest.MonkeyPatch,
    control_type: str,
) -> None:
    """Reproduces review finding #2: delayed dispatcher submit must not skip turn.interrupt."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    session_id = f"sess-delay-{control_type}"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    start_entered = asyncio.Event()
    release_start = asyncio.Event()
    interrupts: list[dict[str, Any]] = []
    seq = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        start_entered.set()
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
        interrupts.append(params)
        seq += 1
        await server.emit_session_event(
            params["session_id"],
            seq,
            {
                "type": "turn.cancelled",
                "turn_id": params.get("turn_id", ""),
                "turn_edge_id": f"turn:{params.get('turn_id', '')}:cancelled",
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
    dispatcher = _RecordingDispatcher(clock=clock, submit_delay_yields=20)
    broker_posts: list[dict[str, Any]] = []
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

                    async def _stream() -> list[dict[str, Any]]:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "cursor-native",
                                "content": [{"type": "text", "text": "delayed-msg"}],
                            },
                        ) as resp:
                            assert resp.status_code == 200
                            async for chunk in resp.aiter_text():
                                chunks.append(chunk)
                        return [
                            json.loads(line.removeprefix("data: "))
                            for line in "".join(chunks).splitlines()
                            if line.startswith("data: ")
                        ]

                    turn_task = asyncio.create_task(_stream())
                    await start_entered.wait()
                    stop = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": control_type},
                    )
                    assert stop.status_code == 204
                    sse = await turn_task
                    assert sse[-1]["type"] == "response.cancelled"
                    assert len(interrupts) == 1, interrupts
                    state = bridge.get_session(session_id)
                    if state is not None:
                        await state.forward_queue.join()
                    bg = [t for t in bridge._background_tasks if not t.done()]
                    if bg:
                        await asyncio.gather(*bg, return_exceptions=True)
                    texts = _user_texts(broker_posts, dispatcher)
                    assert texts.count("delayed-msg") == 1
                    assert "[Request interrupted by user]" in texts
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_harness_initiated_turn_cancelled_does_not_duplicate_codex_user_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reproduces evidence5(b): harness-side turn.cancelled must not re-persist user message."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    session_id = "sess-codex-self-cancel"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)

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
                "source_id": f"codex:{params['turn_id']}:user:0",
                "item": {
                    "type": "userMessage",
                    "id": "um-1",
                    "content": [{"type": "text", "text": params["prompt"]}],
                },
            },
            writer=writer,
        )
        await server.emit_session_event(
            params["session_id"],
            2,
            {
                "type": "turn.cancelled",
                "turn_id": params["turn_id"],
                "turn_edge_id": f"turn:{params['turn_id']}:cancelled",
                "reason": "declined",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_posts: list[dict[str, Any]] = []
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
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "parallel-cmds"}],
                        },
                    )
                    assert resp.status_code == 200
                    assert "response.cancelled" in resp.text
                    await yield_loop(5)
                    bg = [t for t in bridge._background_tasks if not t.done()]
                    if bg:
                        await asyncio.gather(*bg, return_exceptions=True)
                    texts = _user_texts(broker_posts, dispatcher)
                    assert texts.count("parallel-cmds") == 1, texts
                    assert "[Request interrupted by user]" in texts
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize("assistant", ["codex", "claude"])
async def test_approval_proxy_sets_interrupt_on_decline_false(assistant: str) -> None:
    """Declining one parallel command must not interrupt the whole turn."""
    captured: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"action": "decline", "content": None})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(handler),
    ) as broker:
        proxy = BrokerApprovalProxy(broker)
        verdict = await proxy.request_approval(
            f"sess-{assistant}",
            f"elicit_{assistant}_123",
            "digest-123",
            {"message": "Allow command?"},
        )
        assert verdict.action == "decline"
        assert len(captured) == 1
        assert captured[0]["elicitation_id"] == f"elicit_{assistant}_123"
        assert captured[0]["interrupt_on_decline"] is False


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


@pytest.mark.parametrize("control_type", ["interrupt", "stop_session"])
async def test_autonomous_turn_adopted_and_stoppable(
    monkeypatch: pytest.MonkeyPatch,
    control_type: str,
) -> None:
    """Autonomous daemon turn (auto_*) is adopted as _V2Turn on running and stopped cleanly."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    session_id = f"sess-auto-{control_type}"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    interrupts: list[dict[str, Any]] = []

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        interrupts.append(params)
        await server.emit_session_event(
            params["session_id"],
            2,
            {
                "type": "turn.cancelled",
                "turn_id": params.get("turn_id", ""),
                "turn_edge_id": f"turn:{params.get('turn_id', '')}:cancelled",
                "reason": "interrupt",
            },
            writer=writer,
        )
        return {"session_id": params["session_id"], "interrupted": True}

    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_posts: list[dict[str, Any]] = []
    broker_transport = _make_broker_transport(session_id, "claude-native", broker_posts)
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
                await bridge.open_session(session_id, "claude", "/tmp")
                await server.emit_session_event(
                    session_id,
                    1,
                    {"type": "turn.status", "turn_id": "auto_123", "status": "running"},
                )
                await yield_loop(5)

                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": control_type},
                    )
                    assert resp.status_code == 204

                state = bridge.get_session(session_id)
                assert state is not None
                await state.forward_queue.join()
                assert len(interrupts) == 1, interrupts
                assert interrupts[0]["turn_id"] == "auto_123"
                assert state.status == "idle"
                assert state.active_turn_id is None
                texts = _user_texts(broker_posts, dispatcher)
                assert texts == ["[Request interrupted by user]"], texts
            finally:
                app.state.cleanup_v2_listeners()
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


_HARNESS_USER_ITEM_CASES = [
    (
        "cursor-native",
        "cursor-ext",
        lambda text, item_id, _phase: {
            "kind": "user_message",
            "role": "user",
            "text": text,
            "item_id": item_id,
        },
        False,
    ),
    (
        "antigravity-native",
        "agy-ext",
        lambda text, item_id, _phase: {
            "kind": "user_message",
            "role": "user",
            "text": text,
            "item_id": item_id,
        },
        False,
    ),
    (
        "claude-native",
        "claude",
        lambda text, item_id, _phase: {
            "type": "text",
            "role": "user",
            "text": text,
            "item_id": item_id,
        },
        False,
    ),
    (
        "codex-native",
        "codex",
        lambda text, item_id, phase: {
            "type": "userMessage",
            "id": item_id,
            "phase": phase,
            "content": [{"type": "text", "text": text}],
        },
        True,
    ),
]


@pytest.mark.parametrize("steer_first", [False, True])
@pytest.mark.parametrize(
    ("harness", "source_prefix", "item_factory", "two_phase"),
    _HARNESS_USER_ITEM_CASES,
)
async def test_late_user_echo_after_fallback_dropped_but_steering_kept(
    monkeypatch: pytest.MonkeyPatch,
    harness: str,
    source_prefix: str,
    item_factory: Any,
    two_phase: bool,
    steer_first: bool,
) -> None:
    """Late native echo drops by content in either order; steering and two-phase preserved."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor,agy,claude,codex")
    session_id = f"sess-late-echo-{harness}-{steer_first}"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    start_entered = asyncio.Event()
    release_start = asyncio.Event()
    captured_turn_id: list[str] = []
    seq = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        captured_turn_id.append(params["turn_id"])
        start_entered.set()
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
        tid = params.get("turn_id", "")
        echo_phases = ("started", "completed") if two_phase else ("completed",)
        events_to_emit: list[tuple[str, Any]] = [
            (
                f"{source_prefix}:{tid}:user:u1:{phase}",
                item_factory("first-late", "u1", phase),
            )
            for phase in echo_phases
        ]
        steer_event = (
            f"{source_prefix}:{tid}:user:u2:text:0",
            item_factory("steered-msg", "u2", "completed"),
        )
        ordered = [steer_event, *events_to_emit] if steer_first else [*events_to_emit, steer_event]
        for source_id, item in ordered:
            seq += 1
            await server.emit_session_event(
                session_id,
                seq,
                {
                    "type": "turn.item",
                    "turn_id": tid,
                    "source_id": source_id,
                    "item": item,
                },
                writer=writer,
            )
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.cancelled",
                "turn_id": tid,
                "turn_edge_id": f"turn:{tid}:cancelled",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_start.set()
        return {"session_id": session_id, "interrupted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_posts: list[dict[str, Any]] = []
    broker_transport = _make_broker_transport(session_id, harness, broker_posts)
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

                    async def _stream() -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": harness,
                                "content": [{"type": "text", "text": "first-late"}],
                            },
                        ) as resp:
                            assert resp.status_code == 200
                            async for chunk in resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    turn_task = asyncio.create_task(_stream())
                    await start_entered.wait()
                    stop = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "interrupt"},
                    )
                    assert stop.status_code == 204
                    raw_sse = await turn_task
                    assert "response.cancelled" in raw_sse

                state = bridge.get_session(session_id)
                assert state is not None
                await state.forward_queue.join()
                bg = [t for t in bridge._background_tasks if not t.done()]
                if bg:
                    await asyncio.gather(*bg, return_exceptions=True)

                texts = _user_texts(broker_posts, dispatcher)
                assert texts.count("first-late") == 1, texts
                assert texts.count("steered-msg") == 1, texts
                assert texts.index("first-late") < texts.index("[Request interrupted by user]")
            finally:
                app.state.cleanup_v2_listeners()
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    ("harness", "source_prefix", "item_factory", "two_phase"),
    _HARNESS_USER_ITEM_CASES,
)
async def test_late_user_echo_after_next_turn_started(
    monkeypatch: pytest.MonkeyPatch,
    harness: str,
    source_prefix: str,
    item_factory: Any,
    two_phase: bool,
) -> None:
    """Late T1 echo arriving during T2 is dropped; turn_id-less M2 echo is kept."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor,agy,claude,codex")
    session_id = f"sess-late-next-{harness}"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    t1_entered = asyncio.Event()
    release_t1 = asyncio.Event()
    turn_ids: list[str] = []
    seq = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        tid = params["turn_id"]
        turn_ids.append(tid)
        if len(turn_ids) == 1:
            t1_entered.set()
            await release_t1.wait()
            return {
                "session_id": params["session_id"],
                "turn_id": tid,
                "accepted": True,
                "resend_count": 0,
            }
        # T2 starts while T1's fallback echo is still open.
        # First emit M2's echo without turn_id: must NOT be dropped by T1's pending echo.
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.item",
                "source_id": f"{source_prefix}:no-turn:user:u2:text:0",
                "item": item_factory("second-msg", "u2", "completed"),
            },
            writer=writer,
        )
        # Then emit T1's late echo (with turn_id T1): MUST be dropped (both phases for Codex).
        tid1 = turn_ids[0]
        phases = ("started", "completed") if two_phase else ("completed",)
        for phase in phases:
            seq += 1
            await server.emit_session_event(
                session_id,
                seq,
                {
                    "type": "turn.item",
                    "turn_id": tid1,
                    "source_id": f"{source_prefix}:{tid1}:user:u1:{phase}",
                    "item": item_factory("first-msg", "u1", phase),
                },
                writer=writer,
            )
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.done",
                "turn_id": tid,
                "turn_edge_id": f"turn:{tid}:done",
                "outcome": "completed",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": tid,
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        tid = params.get("turn_id", "")
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.cancelled",
                "turn_id": tid,
                "turn_edge_id": f"turn:{tid}:cancelled",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_t1.set()
        return {"session_id": session_id, "interrupted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_posts: list[dict[str, Any]] = []
    broker_transport = _make_broker_transport(session_id, harness, broker_posts)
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

                    async def _stream(text: str) -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": harness,
                                "content": [{"type": "text", "text": text}],
                            },
                        ) as resp:
                            assert resp.status_code == 200
                            async for chunk in resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    t1_task = asyncio.create_task(_stream("first-msg"))
                    await t1_entered.wait()
                    stop = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "interrupt"},
                    )
                    assert stop.status_code == 204
                    assert "response.cancelled" in await t1_task

                    # Immediately send M2 while T1's fallback echo is still pending.
                    assert "response.completed" in await _stream("second-msg")

                state = bridge.get_session(session_id)
                assert state is not None
                await state.forward_queue.join()
                bg = [t for t in bridge._background_tasks if not t.done()]
                if bg:
                    await asyncio.gather(*bg, return_exceptions=True)

                texts = _user_texts(broker_posts, dispatcher)
                assert texts.count("first-msg") == 1, texts
                assert texts.count("second-msg") == 1, texts
                assert (
                    texts.index("first-msg")
                    < texts.index("[Request interrupted by user]")
                    < texts.index("second-msg")
                ), texts
            finally:
                app.state.cleanup_v2_listeners()
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize("control_type", ["interrupt", "stop_session"])
async def test_streaming_pre_open_stop_concurrent_with_new_message(
    monkeypatch: pytest.MonkeyPatch,
    control_type: str,
) -> None:
    """Concurrent stop during streaming session.open cancels only turn 1; NEW completes."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    session_id = f"sess-stream-preopen-{control_type}"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    open_entered = asyncio.Event()
    release_open = asyncio.Event()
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
            "external_session_id": f"ext-{session_id}",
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
            session_id,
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
            "session_id": session_id,
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    dispatcher.persist_gate = asyncio.Event()
    dispatcher.persist_entered = asyncio.Event()
    broker_posts: list[dict[str, Any]] = []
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

                    async def _stream(text: str) -> list[dict[str, Any]]:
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
                        return [
                            json.loads(line.removeprefix("data: "))
                            for line in "".join(chunks).splitlines()
                            if line.startswith("data: ")
                        ]

                    t1 = asyncio.create_task(_stream("first-preopen"))
                    await open_entered.wait()
                    stop_task = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events",
                            json={"type": control_type},
                        )
                    )
                    await dispatcher.persist_entered.wait()
                    release_open.set()
                    sse1 = await t1
                    assert sse1[-1]["type"] == "response.cancelled"
                    # Start NEW while OLD's stop is still awaiting persist_gate!
                    t2 = asyncio.create_task(_stream("new-after-preopen"))
                    await yield_loop(5)
                    dispatcher.persist_gate.set()
                    assert (await stop_task).status_code == 204
                    sse2 = await t2
                    assert sse2[-1]["type"] == "response.completed", sse2
                    assert [p["prompt"] for p in turn_starts] == ["new-after-preopen"]
                    texts = _user_texts(broker_posts, dispatcher)
                    assert texts.count("first-preopen") == 1, texts
            finally:
                app.state.cleanup_v2_listeners()
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_codex_late_completed_phase_after_t2_finished_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Codex T1 completed echo arriving after T2 has already finished is still dropped."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    session_id = "sess-codex-phase-after-t2"
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    t1_entered = asyncio.Event()
    release_t1 = asyncio.Event()
    turn_ids: list[str] = []
    t2_writer: list[asyncio.StreamWriter] = []
    seq = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        tid = params["turn_id"]
        turn_ids.append(tid)
        if len(turn_ids) == 1:
            t1_entered.set()
            await release_t1.wait()
            return {
                "session_id": params["session_id"],
                "turn_id": tid,
                "accepted": True,
                "resend_count": 0,
            }
        t2_writer.append(writer)
        tid1 = turn_ids[0]
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.item",
                "turn_id": tid1,
                "source_id": f"codex:{tid1}:user:u1:started",
                "item": {
                    "type": "userMessage",
                    "id": "u1",
                    "phase": "started",
                    "content": [{"type": "text", "text": "first-msg"}],
                },
            },
            writer=writer,
        )
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.item",
                "turn_id": tid,
                "source_id": f"codex:{tid}:user:u2:completed",
                "item": {
                    "type": "userMessage",
                    "id": "u2",
                    "phase": "completed",
                    "content": [{"type": "text", "text": "second-msg"}],
                },
            },
            writer=writer,
        )
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.done",
                "turn_id": tid,
                "turn_edge_id": f"turn:{tid}:done",
                "outcome": "completed",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": tid,
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq
        tid = params.get("turn_id", "")
        seq += 1
        await server.emit_session_event(
            session_id,
            seq,
            {
                "type": "turn.cancelled",
                "turn_id": tid,
                "turn_edge_id": f"turn:{tid}:cancelled",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_t1.set()
        return {"session_id": session_id, "interrupted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_posts: list[dict[str, Any]] = []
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
                async with app.router.lifespan_context(app):
                    asgi_transport = httpx.ASGITransport(app=app)
                    async with httpx.AsyncClient(
                        base_url="http://runner.test",
                        transport=asgi_transport,
                    ) as http_client:

                        async def _stream(text: str) -> str:
                            chunks: list[str] = []
                            async with http_client.stream(
                                "POST",
                                f"/v1/sessions/{session_id}/events?stream=true",
                                json={
                                    "type": "message",
                                    "harness": "codex-native",
                                    "content": [{"type": "text", "text": text}],
                                },
                            ) as resp:
                                assert resp.status_code == 200
                                async for chunk in resp.aiter_text():
                                    chunks.append(chunk)
                            return "".join(chunks)

                        t1_task = asyncio.create_task(_stream("first-msg"))
                        await t1_entered.wait()
                        stop = await http_client.post(
                            f"/v1/sessions/{session_id}/events",
                            json={"type": "interrupt"},
                        )
                        assert stop.status_code == 204
                        assert "response.cancelled" in await t1_task
                        assert "response.completed" in await _stream("second-msg")

                    tid1 = turn_ids[0]
                    seq += 1
                    await server.emit_session_event(
                        session_id,
                        seq,
                        {
                            "type": "turn.item",
                            "turn_id": tid1,
                            "source_id": f"codex:{tid1}:user:u1:completed",
                            "item": {
                                "type": "userMessage",
                                "id": "u1",
                                "phase": "completed",
                                "content": [{"type": "text", "text": "first-msg"}],
                            },
                        },
                        writer=t2_writer[0],
                    )
                    state = bridge.get_session(session_id)
                    assert state is not None
                    await state.forward_queue.join()
                    bg = [t for t in bridge._background_tasks if not t.done()]
                    if bg:
                        await asyncio.gather(*bg, return_exceptions=True)

                    texts = _user_texts(broker_posts, dispatcher)
                    assert texts.count("first-msg") == 1, texts
                    assert texts.count("second-msg") == 1, texts
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_shutdown_unregisters_v2_listener() -> None:
    """Creating and shutting down runner apps restores client listener count to baseline."""
    from omnigent.runner.app import create_runner_app

    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    broker_transport = _make_broker_transport("sess-shutdown", "cursor-native", [])
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            baseline = len(client._global_listeners)
            try:
                for _ in range(2):
                    app = create_runner_app(
                        process_manager=process_manager,  # type: ignore[arg-type]
                        server_client=broker,
                        harnessd_v2_runner=runner,
                    )
                    assert len(client._global_listeners) == baseline + 1
                    async with app.router.lifespan_context(app):
                        pass
                    assert len(client._global_listeners) == baseline
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_fingerprint_bound_preamble_and_attachments() -> None:
    """Per-session fingerprints cap at 8 (newest win) and match stripped/attachment content."""
    server = _ConcurrentFakeHarnessdServer(capabilities=_ALL_V2_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = _RecordingDispatcher(clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                sid = "sess-fp"
                bridge.record_injected_fork_preamble(sid, "t0", "[fork]\n")
                await bridge.persist_turn_user_message(
                    sid,
                    "t0",
                    "hello",
                    # A tuple, as the runner's message extractor returns it.
                    input_items=(
                        {"type": "input_text", "text": "[fork]\nhello"},
                        {"type": "image", "source": "x"},
                    ),
                )
                state = bridge.get_session(sid)
                assert state is not None
                assert list(state.persisted_user_message_fingerprints) == [("t0", "hello", 1)]
                for idx in range(1, 10):
                    await bridge.persist_turn_user_message(sid, f"t{idx}", f"msg-{idx}")
                fps = list(state.persisted_user_message_fingerprints)
                assert len(fps) == 8
                assert ("t0", "hello", 1) not in fps
                assert ("t1", "msg-1", 0) not in fps
                assert fps[-1] == ("t9", "msg-9", 0)
            finally:
                await bridge.close()
                assert not state.persisted_user_message_fingerprints
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
