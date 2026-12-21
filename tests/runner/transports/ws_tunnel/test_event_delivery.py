"""Native event batches retain their source cursor until a tunnel acknowledgement."""

from __future__ import annotations

import asyncio
import gc
import json
from typing import Any
from urllib.parse import unquote

import httpx
import pytest
from websockets.exceptions import ConnectionClosedError

from omnigent.errors import ErrorCode
from omnigent.runner.transports.ws_tunnel.event_delivery import (
    RunnerEventDispatcher,
    TunnelEventClient,
    compute_retry_backoff_s,
)
from omnigent.runner.transports.ws_tunnel.frames import (
    EventAckFrame,
    EventBatchFrame,
    EventReadyFrame,
    decode_frame,
    encode_frame,
)
from omnigent.runner.transports.ws_tunnel.serve import _handle_tunnel_frame

_URL = "/v1/sessions/session-a/events"
_ITEM = {
    "type": "external_conversation_item",
    "data": {
        "source_id": "record-1",
        "item_type": "message",
        "item_data": {"role": "assistant", "content": []},
    },
}


def _client(dispatcher: RunnerEventDispatcher, http_posts: list[object]) -> TunnelEventClient:
    def handler(request: httpx.Request) -> httpx.Response:
        http_posts.append(json.loads(request.content))
        return httpx.Response(202, json={"queued": False})

    return TunnelEventClient(
        event_dispatcher=dispatcher,
        transport=httpx.MockTransport(handler),
        base_url="http://server",
    )


async def test_runner_handler_routes_ready_and_ack_to_delivery_queue() -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []
    sent: list[EventBatchFrame] = []

    async def noop_app(*_args: Any) -> None:
        pass

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent.append(frame)
        await _handle_tunnel_frame(
            noop_app,
            encode_frame(EventAckFrame(frame.id, 1)),
            send,
            {},
            {},
            event_dispatcher=dispatcher,
        )

    await _handle_tunnel_frame(
        noop_app,
        encode_frame(EventReadyFrame()),
        send,
        {},
        {},
        event_dispatcher=dispatcher,
    )
    async with _client(dispatcher, http_posts) as client:
        response = await client.post(_URL, json=_ITEM)
    assert response.status_code == 202
    assert len(sent) == 1 and http_posts == []


async def test_acknowledged_item_uses_tunnel_not_http() -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []
    frames: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        frames.append(frame)
        dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    dispatcher.ready(send)
    async with _client(dispatcher, http_posts) as client:
        response = await client.post(_URL, json=_ITEM)
    assert response.status_code == 202
    assert frames[0].session_id == "session-a"
    assert frames[0].events == [_ITEM]
    assert http_posts == []


@pytest.mark.parametrize("bytes_over_limit", [-1, 0, 1])
@pytest.mark.parametrize("path_session_id", ["session-a", "session%2Dwith%2Descaped%2Didentifier"])
async def test_full_wire_frame_size_selects_http_fallback(
    bytes_over_limit: int, path_session_id: str
) -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []
    frames: list[EventBatchFrame] = []
    session_id = unquote(path_session_id)
    item = {
        **_ITEM,
        "data": {
            **_ITEM["data"],
            "item_data": {"role": "assistant", "content": [{"type": "output_text", "text": ""}]},
        },
    }
    frame_bytes = len(encode_frame(EventBatchFrame("0" * 32, session_id, [item])).encode())
    item["data"]["item_data"]["content"][0]["text"] = "x" * (
        256 * 1024 - frame_bytes + bytes_over_limit
    )

    async def send(text: str) -> None:
        # This is the limit enforced by the receiving server, including the envelope.
        assert len(text.encode()) <= 256 * 1024
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        frames.append(frame)
        dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    dispatcher.ready(send)
    async with _client(dispatcher, http_posts) as client:
        response = await asyncio.wait_for(
            client.post(f"/v1/sessions/{path_session_id}/events", json=item), timeout=2
        )
    assert response.status_code == 202
    if bytes_over_limit > 0:
        assert http_posts == [item]
        assert frames == []
    else:
        assert http_posts == []
        assert len(frames) == 1
        assert frames[0].session_id == session_id
        assert frames[0].events == [item]


async def test_lost_ack_replays_after_tunnel_reconnect() -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []
    frames: list[EventBatchFrame] = []

    async def first_send(text: str) -> None:
        assert dispatcher.has_pending
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        frames.append(frame)
        # The server may already have applied it, but its ACK was lost.
        dispatcher.disconnected()
        asyncio.get_running_loop().call_soon(dispatcher.ready, second_send)

    async def second_send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        frames.append(frame)
        dispatcher.acknowledge(EventAckFrame(frame.id, 1))

    dispatcher.ready(first_send)
    async with _client(dispatcher, http_posts) as client:
        response = await asyncio.wait_for(client.post(_URL, json=_ITEM), timeout=2)
    assert response.status_code == 202
    assert [frame.events[0]["data"]["source_id"] for frame in frames] == ["record-1", "record-1"]
    assert http_posts == []
    assert not dispatcher.has_pending


async def test_stalled_session_leaves_a_worker_for_other_sessions() -> None:
    dispatcher = RunnerEventDispatcher()
    started = asyncio.Event()
    release = asyncio.Event()
    sent: list[str] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent.append(frame.session_id)
        if frame.session_id == "session-a" and not release.is_set():
            started.set()
            await release.wait()
        dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    dispatcher.ready(send)
    first = asyncio.create_task(dispatcher.submit("session-a", [_ITEM]))
    tasks = [first]
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        second = asyncio.create_task(dispatcher.submit("session-a", [_ITEM]))
        tasks.append(second)
        await asyncio.sleep(0)
        other = asyncio.create_task(dispatcher.submit("session-b", [_ITEM]))
        tasks.append(other)
        assert (await asyncio.wait_for(other, timeout=2)).applied == 1
        assert sent == ["session-a", "session-b"]
        release.set()
        assert [ack.applied for ack in await asyncio.gather(first, second)] == [1, 1]
        assert sent == ["session-a", "session-b", "session-a"]
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


@pytest.mark.parametrize("retrying_sessions", [1, 2])
@pytest.mark.parametrize("healthy_sessions", [1, 33])
async def test_retrying_sessions_do_not_starve_healthy_delivery(
    retrying_sessions: int, healthy_sessions: int
) -> None:
    dispatcher = RunnerEventDispatcher()
    release = asyncio.Event()
    rejected = asyncio.Event()
    blocked = {f"session-{index}" for index in range(retrying_sessions)}
    retried: set[str] = set()
    sent: dict[str, list[list[str]]] = {}
    second_item = {**_ITEM, "data": {**_ITEM["data"], "source_id": "record-2"}}
    later_item = {**_ITEM, "data": {**_ITEM["data"], "source_id": "record-3"}}

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        batches = sent.setdefault(frame.session_id, [])
        batches.append([event["data"]["source_id"] for event in frame.events])
        if frame.session_id in blocked and not release.is_set():
            # Commit the prefix once, then reject only the remaining item.
            applied = 1 if len(batches) == 1 else 0
            dispatcher.acknowledge(EventAckFrame(frame.id, applied, "busy", retryable=True))
            retried.add(frame.session_id)
            if retried == blocked:
                rejected.set()
        else:
            dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    dispatcher.ready(send)
    tasks = [
        asyncio.create_task(dispatcher.submit(session_id, [_ITEM, second_item]))
        for session_id in sorted(blocked)
    ]
    healthy_tasks: list[asyncio.Task[EventAckFrame]] = []
    try:
        await asyncio.wait_for(rejected.wait(), timeout=2)
        tasks.append(asyncio.create_task(dispatcher.submit("session-0", [later_item])))
        healthy_tasks = [
            asyncio.create_task(dispatcher.submit(f"healthy-{index}", [_ITEM]))
            for index in range(healthy_sessions)
        ]
        healthy = await asyncio.wait_for(asyncio.gather(*healthy_tasks), timeout=2)
        assert all(ack.applied == 1 for ack in healthy)
        assert all(not task.done() for task in tasks)
        release.set()
        results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=2)
        assert [ack.applied for ack in results] == [2] * retrying_sessions + [1]
        for session_id in blocked:
            batches = sent[session_id]
            assert batches[0] == ["record-1", "record-2"]
            remainder = batches[1:-1] if session_id == "session-0" else batches[1:]
            assert remainder and all(batch == ["record-2"] for batch in remainder)
        assert sent["session-0"][-1] == ["record-3"]
        assert not dispatcher.has_pending
    finally:
        release.set()
        await asyncio.wait_for(
            asyncio.gather(*tasks, *healthy_tasks, return_exceptions=True), timeout=2
        )
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_cancelled_admission_does_not_send_or_block_a_later_item() -> None:
    dispatcher = RunnerEventDispatcher()
    started = asyncio.Event()
    release = asyncio.Event()
    sent: list[str] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        source_id = frame.events[0]["data"]["source_id"]
        sent.append(source_id)
        if source_id == "first":
            started.set()
            await release.wait()
        dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    def item(source_id: str) -> dict[str, Any]:
        return {**_ITEM, "data": {**_ITEM["data"], "source_id": source_id}}

    dispatcher.ready(send)
    first = asyncio.create_task(dispatcher.submit("session-a", [item("first")]))
    tasks = [first]
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        waiting = asyncio.create_task(dispatcher.submit("session-a", [item("cancelled")]))
        tasks.append(waiting)
        await asyncio.sleep(0)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        release.set()
        assert (await asyncio.wait_for(first, timeout=2)).applied == 1
        assert (
            await asyncio.wait_for(dispatcher.submit("session-a", [item("fresh")]), 2)
        ).applied == 1
        assert sent == ["first", "fresh"]
        assert not dispatcher.has_pending
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_cancelled_delivery_keeps_order_while_another_session_progresses() -> None:
    dispatcher = RunnerEventDispatcher()
    started = asyncio.Event()
    cleaning = asyncio.Event()
    release_cleanup = asyncio.Event()
    sent: list[str] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        source_id = frame.events[0]["data"]["source_id"]
        sent.append(source_id)
        if source_id == "first":
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release_cleanup.wait()
        dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    def item(source_id: str) -> dict[str, Any]:
        return {**_ITEM, "data": {**_ITEM["data"], "source_id": source_id}}

    dispatcher.ready(send)
    first = asyncio.create_task(dispatcher.submit("session-a", [item("first")]))
    tasks = [first]
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        await asyncio.wait_for(cleaning.wait(), timeout=2)
        second = asyncio.create_task(dispatcher.submit("session-a", [item("second")]))
        tasks.append(second)
        await asyncio.sleep(0)
        ack = await asyncio.wait_for(dispatcher.submit("session-b", [item("other")]), timeout=2)
        assert ack.applied == 1
        assert sent == ["first", "other"]
        release_cleanup.set()
        assert (await asyncio.wait_for(second, timeout=2)).applied == 1
        assert sent == ["first", "other", "second"]
        assert not dispatcher.has_pending
    finally:
        release_cleanup.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_cancelled_queue_admission_releases_session_for_later_delivery() -> None:
    dispatcher = RunnerEventDispatcher()
    release = asyncio.Event()
    started = asyncio.Event()
    sent: list[str] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent.append(frame.session_id)
        if len(sent) == 2:
            started.set()
        await release.wait()
        dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    async def wait_for_backpressure() -> None:
        while not dispatcher._capacity.locked():
            await asyncio.sleep(0)

    dispatcher.ready(send)
    tasks = [asyncio.create_task(dispatcher.submit(f"session-{i}", [_ITEM])) for i in range(35)]
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        await asyncio.wait_for(wait_for_backpressure(), timeout=2)
        # Cancel one queued item and one producer still waiting for queue space.
        for index in (2, 34):
            tasks[index].cancel()
            with pytest.raises(asyncio.CancelledError):
                await tasks[index]
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for index in (2, 34):
            session_id = f"session-{index}"
            assert session_id not in sent
            assert (await asyncio.wait_for(dispatcher.submit(session_id, [_ITEM]), 2)).applied == 1
        assert not dispatcher.has_pending
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_single_item_child_array_preserves_http_acknowledgement() -> None:
    dispatcher = RunnerEventDispatcher()
    tunneled: list[str] = []
    posts: list[object] = []

    async def send(text: str) -> None:
        tunneled.append(text)

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(json.loads(request.content))
        return httpx.Response(202, json=[{"queued": False, "item_id": "item-child"}])

    dispatcher.ready(send)
    async with TunnelEventClient(
        event_dispatcher=dispatcher,
        transport=httpx.MockTransport(handler),
        base_url="http://server",
    ) as client:
        response = await client.post(
            _URL,
            content=json.dumps([_ITEM]).encode(),
            headers={"content-type": "application/json"},
        )
    assert response.json() == [{"queued": False, "item_id": "item-child"}]
    assert posts == [[_ITEM]]
    assert tunneled == []


async def test_old_server_and_unacknowledged_child_batch_use_http() -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []
    async with _client(dispatcher, http_posts) as client:
        response = await client.post(_URL, json=_ITEM)
        child = await client.post(_URL, json=[_ITEM, _ITEM])
    assert response.status_code == child.status_code == 202
    assert http_posts == [_ITEM, [_ITEM, _ITEM]]


async def test_reconnect_to_old_server_retries_pending_item_over_http() -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []
    started = asyncio.Event()

    async def first_send(_text: str) -> None:
        started.set()
        dispatcher.disconnected()

    async def old_server_send(_text: str) -> None:
        raise AssertionError("old server must never receive an event batch")

    dispatcher.ready(first_send)
    async with _client(dispatcher, http_posts) as client:
        pending = asyncio.create_task(client.post(_URL, json=_ITEM))
        await started.wait()
        dispatcher.connected(old_server_send)
        response = await asyncio.wait_for(pending, timeout=2)
        # Unsupported is cached for this generation; no second negotiation delay.
        second = await asyncio.wait_for(client.post(_URL, json=_ITEM), timeout=0.35)
    assert response.status_code == second.status_code == 202
    assert http_posts == [_ITEM, _ITEM]


async def test_cancelled_delivery_does_not_send_stale_item_after_reconnect() -> None:
    dispatcher = RunnerEventDispatcher()
    sent: list[list[dict[str, Any]]] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent.append(frame.events)
        dispatcher.acknowledge(EventAckFrame(frame.id, 1))

    dispatcher.ready(send)
    dispatcher.disconnected()
    abandoned = [asyncio.create_task(dispatcher.submit("session-a", [_ITEM])) for _ in range(2)]
    for _ in range(20):
        if dispatcher._queue.empty():
            break
        await asyncio.sleep(0.01)
    assert dispatcher._queue.empty()  # Both workers are waiting for the tunnel.
    for task in abandoned:
        task.cancel()
    await asyncio.gather(*abandoned, return_exceptions=True)
    dispatcher.ready(send)
    fresh = {**_ITEM, "data": {**_ITEM["data"], "source_id": "fresh-record"}}
    ack = await asyncio.wait_for(dispatcher.submit("session-a", [fresh]), timeout=1)
    assert ack.applied == 1
    assert sent == [[fresh]]


async def test_synthetic_ack_invokes_http_response_hooks() -> None:
    dispatcher = RunnerEventDispatcher()
    hooks: list[int] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(EventAckFrame(frame.id, 1))

    async def response_hook(response: httpx.Response) -> None:
        hooks.append(response.status_code)

    dispatcher.ready(send)
    async with _client(dispatcher, []) as client:
        client.event_hooks["response"].append(response_hook)
        await client.post(_URL, json=_ITEM)
    assert hooks == [202]


@pytest.mark.parametrize(
    ("ack_error", "expected_status"),
    [
        # The server's wrong-runner refusal: the session is bound elsewhere.
        pytest.param(ErrorCode.FORBIDDEN, 403, id="forbidden"),
        pytest.param(ErrorCode.INVALID_INPUT, 422, id="invalid-input"),
        pytest.param("invalid session event", 422, id="free-text-rejection"),
    ],
)
async def test_non_retryable_ack_maps_to_synthetic_http_status(
    ack_error: str, expected_status: int
) -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        # Round-trip the ack through the wire codec like a real tunnel frame.
        ack = decode_frame(encode_frame(EventAckFrame(frame.id, 0, ack_error)))
        assert isinstance(ack, EventAckFrame)
        dispatcher.acknowledge(ack)

    dispatcher.ready(send)
    async with _client(dispatcher, http_posts) as client:
        response = await asyncio.wait_for(client.post(_URL, json=_ITEM), timeout=2)
    assert response.status_code == expected_status
    assert response.json() == {"detail": ack_error}
    assert http_posts == []
    assert not dispatcher.has_pending


async def test_preview_drops_when_negotiated_tunnel_is_down() -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []

    async def send(_text: str) -> None:
        raise AssertionError("disconnected tunnel must not send")

    dispatcher.ready(send)
    dispatcher.disconnected()
    preview = {"type": "external_output_text_delta", "data": {"delta": "hi"}}
    async with _client(dispatcher, http_posts) as client:
        response = await asyncio.wait_for(client.post(_URL, json=preview), timeout=3)
    assert response.status_code == 503
    assert http_posts == []


async def test_acknowledged_batch_stamps_last_dispatch_at() -> None:
    dispatcher = RunnerEventDispatcher()
    loop = asyncio.get_running_loop()
    assert dispatcher.last_dispatch_at is None

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

    dispatcher.ready(send)
    async with _client(dispatcher, []) as client:
        before = loop.time()
        response = await client.post(_URL, json=_ITEM)
    assert response.status_code == 202
    dispatched = dispatcher.last_dispatch_at
    assert dispatched is not None and before <= dispatched <= loop.time()


@pytest.mark.parametrize("send_error", ["pending_ack", "transport", "websocket"])
async def test_unacknowledged_batch_does_not_stamp_last_dispatch_at(send_error: str) -> None:
    dispatcher = RunnerEventDispatcher()

    async def send(_text: str) -> None:
        # The tunnel drops before any ACK: nothing reached the server.
        dispatcher.disconnected()
        if send_error == "transport":
            raise OSError("tunnel transport failed")
        if send_error == "websocket":
            raise ConnectionClosedError(None, None)

    dispatcher.ready(send)
    preview = {"type": "external_output_text_delta", "data": {"delta": "hi"}}
    async with _client(dispatcher, []) as client:
        response = await asyncio.wait_for(client.post(_URL, json=preview), timeout=3)
        assert response.status_code == 503
        assert dispatcher.last_dispatch_at is None

        async def recovered_send(text: str) -> None:
            frame = decode_frame(text)
            assert isinstance(frame, EventBatchFrame)
            dispatcher.acknowledge(EventAckFrame(frame.id, len(frame.events)))

        dispatcher.ready(recovered_send)
        recovered = await asyncio.wait_for(client.post(_URL, json=_ITEM), timeout=3)
    assert recovered.status_code == 202
    assert dispatcher.last_dispatch_at is not None


async def test_disconnect_during_failed_send_leaves_no_unretrieved_future_error() -> None:
    dispatcher = RunnerEventDispatcher()
    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _loop, context: reported.append(context))

    async def send(_text: str) -> None:
        # The tunnel drops mid-send: the pending future fails, then the send itself fails.
        dispatcher.disconnected()
        raise OSError("socket closed")

    dispatcher.ready(send)
    delivery = asyncio.create_task(dispatcher._deliver("session-a", [_ITEM]))
    for _ in range(20):
        await asyncio.sleep(0.01)
        if delivery.done() or dispatcher._state == "disconnected":
            break
    delivery.cancel()
    await asyncio.gather(delivery, return_exceptions=True)
    del delivery  # The cancelled task's traceback would otherwise keep the future alive.
    gc.collect()
    await asyncio.sleep(0)
    assert dispatcher._pending == {}
    assert not reported


async def test_status_and_usage_events_travel_on_event_batch_preserving_turn_edge_id() -> None:
    dispatcher = RunnerEventDispatcher()
    http_posts: list[object] = []
    frames: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        frames.append(frame)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    status_event = {
        "type": "external_session_status",
        "data": {"status": "idle", "turn_edge_id": "edge-turn-1"},
    }
    usage_event = {
        "type": "external_session_usage",
        "data": {"input_tokens": 120, "output_tokens": 45, "turn_edge_id": "edge-turn-1"},
    }
    async with _client(dispatcher, http_posts) as client:
        status_resp = await client.post(_URL, json=status_event)
        usage_resp = await client.post(_URL, json=usage_event)
    assert status_resp.status_code == 202
    assert usage_resp.status_code == 202
    assert http_posts == []
    assert [frame.events for frame in frames] == [[status_event], [usage_event]]
    assert frames[0].events[0]["data"]["turn_edge_id"] == "edge-turn-1"
    assert frames[1].events[0]["data"]["turn_edge_id"] == "edge-turn-1"


async def test_moved_ack_returns_409_skips_applied_hook_and_halts_session() -> None:
    applied_calls: list[tuple[str, str, list[dict[str, Any]], EventAckFrame]] = []
    dispatcher = RunnerEventDispatcher(
        on_ack_applied=lambda sid, bid, evs, ack: applied_calls.append((sid, bid, evs, ack))
    )
    http_posts: list[object] = []
    sent: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent.append(frame)
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=0,
                error="session_moved",
                retryable=False,
                status=409,
                outcome="moved",
            )
        )

    dispatcher.ready(send)
    async with _client(dispatcher, http_posts) as client:
        first = await client.post(_URL, json=_ITEM)
        second = await client.post(_URL, json=_ITEM)
    assert first.status_code == 409
    assert first.json() == {"detail": "session_moved"}
    assert second.status_code == 409
    assert dispatcher.is_session_halted("session-a")
    assert len(sent) == 1
    assert applied_calls == []
    assert http_posts == []


async def test_not_found_ack_returns_404_skips_applied_hook_and_halts_session() -> None:
    applied_calls: list[tuple[str, str, list[dict[str, Any]], EventAckFrame]] = []
    dispatcher = RunnerEventDispatcher(
        on_ack_applied=lambda sid, bid, evs, ack: applied_calls.append((sid, bid, evs, ack))
    )
    http_posts: list[object] = []
    sent: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent.append(frame)
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=0,
                error="not_found",
                retryable=False,
                status=404,
                outcome="not_found",
            )
        )

    dispatcher.ready(send)
    async with _client(dispatcher, http_posts) as client:
        first = await client.post(_URL, json=_ITEM)
        second = await client.post(_URL, json=_ITEM)
    assert first.status_code == 404
    assert first.json() == {"detail": "not_found"}
    assert second.status_code == 404
    assert dispatcher.is_session_halted("session-a")
    assert len(sent) == 1
    assert applied_calls == []
    assert http_posts == []


async def test_terminal_halt_short_circuits_queued_events_without_affecting_other_sessions() -> (
    None
):
    dispatcher = RunnerEventDispatcher()
    release_first = asyncio.Event()
    first_sent = asyncio.Event()
    sent_sessions: list[str] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_sessions.append(frame.session_id)
        if frame.session_id == "session-a":
            first_sent.set()
            await release_first.wait()
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="session_moved",
                    retryable=False,
                    status=409,
                    outcome="moved",
                )
            )
        else:
            dispatcher.acknowledge(
                EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
            )

    dispatcher.ready(send)
    first = asyncio.create_task(dispatcher.submit("session-a", [_ITEM]))
    await first_sent.wait()
    queued_for_same_session = asyncio.create_task(dispatcher.submit("session-a", [_ITEM]))
    await asyncio.sleep(0)
    release_first.set()
    first_ack, second_ack = await asyncio.gather(first, queued_for_same_session)
    other_ack = await dispatcher.submit("session-b", [_ITEM])

    assert first_ack.outcome == "moved" and first_ack.status == 409
    assert second_ack.outcome == "moved" and second_ack.status == 409
    assert other_ack.outcome == "applied" and other_ack.status == 202
    assert sent_sessions == ["session-a", "session-b"]

    dispatcher.clear_session_halt("session-a")
    assert not dispatcher.is_session_halted("session-a")


async def test_applied_ack_returns_202_and_invokes_sync_and_async_listeners() -> None:
    sync_calls: list[tuple[str, str, list[dict[str, Any]], EventAckFrame]] = []
    async_calls: list[tuple[str, str, list[dict[str, Any]], EventAckFrame]] = []

    async def on_async_applied(
        session_id: str,
        batch_id: str,
        events: list[dict[str, Any]],
        ack: EventAckFrame,
    ) -> None:
        async_calls.append((session_id, batch_id, events, ack))

    dispatcher = RunnerEventDispatcher(
        on_ack_applied=lambda sid, bid, evs, ack: sync_calls.append((sid, bid, evs, ack))
    )
    unregister = dispatcher.register_applied_listener(on_async_applied)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=len(frame.events),
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    batch = [
        {"type": "external_session_status", "data": {"status": "running", "turn_edge_id": "e1"}},
        {"type": "external_session_usage", "data": {"input_tokens": 50, "turn_edge_id": "e1"}},
    ]
    async with _client(dispatcher, []) as client:
        response = await client.post(_URL, json=batch)
    assert response.status_code == 202
    assert len(sync_calls) == 1
    assert len(async_calls) == 1
    sid, bid, evs, ack = sync_calls[0]
    assert sid == "session-a"
    assert bid == ack.id
    assert evs == batch
    assert ack.applied == 2 and ack.status == 202 and ack.outcome == "applied"

    # Unregistering stops further callbacks on that listener.
    unregister()
    async with _client(dispatcher, []) as client:
        response2 = await client.post(_URL, json=batch[0])
    assert response2.status_code == 202
    assert len(sync_calls) == 2
    assert len(async_calls) == 1


@pytest.mark.parametrize(
    ("ack_kwargs", "expected_status"),
    [
        pytest.param(
            {
                "applied": 0,
                "error": "forbidden",
                "retryable": False,
                "status": 403,
                "outcome": "rejected",
            },
            403,
            id="rejected-explicit-403",
        ),
        pytest.param(
            {
                "applied": 0,
                "error": "bad_payload",
                "retryable": False,
                "status": None,
                "outcome": "rejected",
            },
            422,
            id="rejected-default-422",
        ),
    ],
)
async def test_rejected_outcome_maps_status_and_never_invokes_applied_hook(
    ack_kwargs: dict[str, Any], expected_status: int
) -> None:
    applied_calls: list[object] = []
    dispatcher = RunnerEventDispatcher(
        on_ack_applied=lambda sid, bid, evs, ack: applied_calls.append(ack)
    )

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(EventAckFrame(frame.id, **ack_kwargs))

    dispatcher.ready(send)
    async with _client(dispatcher, []) as client:
        response = await client.post(_URL, json=_ITEM)
    assert response.status_code == expected_status
    assert applied_calls == []
    assert not dispatcher.is_session_halted("session-a")


async def test_retryable_acks_use_capped_jittered_backoff_and_reset_on_success() -> None:
    recorded_sleeps: list[float] = []
    applied_calls: list[EventAckFrame] = []
    now = [100.0]

    async def fake_sleep(delay: float) -> None:
        recorded_sleeps.append(delay)
        now[0] += delay

    dispatcher = RunnerEventDispatcher(
        sleep=fake_sleep,
        clock=lambda: now[0],
        rng=lambda _lo, _hi: 1.0,
        on_ack_applied=lambda _sid, _bid, _evs, ack: applied_calls.append(ack),
    )

    attempts = 0

    async def send(text: str) -> None:
        nonlocal attempts
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        attempts += 1
        # 7 consecutive retryable acks -> sleeps 1, 2, 4, 8, 16, 30, 30, then applied.
        if attempts <= 7:
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="busy",
                    retryable=True,
                    status=503,
                    outcome="retry",
                )
            )
            return
        # On a second submission, fail once more to verify backoff reset to 1.0s.
        if attempts == 9:
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="busy",
                    retryable=True,
                    status=503,
                    outcome="retry",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(frame.id, applied=len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(send)
    first_ack = await dispatcher.submit("session-a", [_ITEM])
    assert first_ack.applied == 1 and first_ack.outcome == "applied"
    assert recorded_sleeps == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0]
    assert len(applied_calls) == 1
    assert dispatcher.last_dispatch_at == now[0]

    # Second submission after a successful applied ack resets backoff back to 1.0s.
    second_ack = await dispatcher.submit("session-a", [_ITEM])
    assert second_ack.applied == 1 and second_ack.outcome == "applied"
    assert recorded_sleeps == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 1.0]
    assert len(applied_calls) == 2


def test_compute_retry_backoff_respects_jitter_bounds_and_cap() -> None:
    low = [compute_retry_backoff_s(i, rng=lambda lo, _hi: lo) for i in range(7)]
    high = [compute_retry_backoff_s(i, rng=lambda _lo, hi: hi) for i in range(7)]
    assert low == [0.75, 1.5, 3.0, 6.0, 12.0, 22.5, 22.5]
    assert high == [1.25, 2.5, 5.0, 10.0, 20.0, 30.0, 30.0]


def test_compute_retry_backoff_clamps_high_attempt_without_overflow() -> None:
    assert compute_retry_backoff_s(1024, rng=lambda _lo, hi: hi) == 30.0
    assert compute_retry_backoff_s(1024, rng=lambda lo, _hi: lo) == 22.5
    assert compute_retry_backoff_s(1024, rng=lambda _lo, _hi: 1.0) == 30.0


async def test_legacy_ack_without_outcome_returns_202_but_never_invokes_applied_listener() -> None:
    applied_calls: list[tuple[str, str, list[dict[str, Any]], EventAckFrame]] = []
    dispatcher = RunnerEventDispatcher(
        on_ack_applied=lambda sid, bid, evs, ack: applied_calls.append((sid, bid, evs, ack))
    )

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(EventAckFrame(frame.id, applied=len(frame.events)))

    dispatcher.ready(send)
    async with _client(dispatcher, []) as client:
        response = await client.post(_URL, json=_ITEM)
    assert response.status_code == 202
    assert applied_calls == []


async def test_retry_prefix_then_applied_notifies_listeners_with_actual_applied_slice_only() -> (
    None
):
    applied_calls: list[tuple[str, str, list[dict[str, Any]], EventAckFrame]] = []
    recorded_sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        recorded_sleeps.append(delay)

    dispatcher = RunnerEventDispatcher(
        sleep=fake_sleep,
        rng=lambda _lo, _hi: 1.0,
        on_ack_applied=lambda sid, bid, evs, ack: applied_calls.append((sid, bid, evs, ack)),
    )
    second_item = {**_ITEM, "data": {**_ITEM["data"], "source_id": "record-2"}}
    sent_frames: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_frames.append(frame)
        if len(sent_frames) == 1:
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=1,
                    error="busy",
                    retryable=True,
                    status=503,
                    outcome="retry",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=1,
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    result_ack = await dispatcher.submit("session-a", [_ITEM, second_item])
    assert result_ack.applied == 2
    assert result_ack.outcome == "applied"
    assert recorded_sleeps == [1.0]
    assert len(applied_calls) == 1
    sid, bid, committed_events, broker_ack = applied_calls[0]
    assert sid == "session-a"
    assert bid == sent_frames[1].id
    assert committed_events == [second_item]
    assert broker_ack == EventAckFrame(
        id=sent_frames[1].id,
        applied=1,
        error=None,
        retryable=False,
        status=202,
        outcome="applied",
    )


async def test_stale_moved_ack_from_prior_generation_does_not_halt_rebound_session() -> None:
    dispatcher = RunnerEventDispatcher()
    first_in_flight = asyncio.Event()
    release_first_ack = asyncio.Event()
    sent_batches: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_batches.append(frame)
        if len(sent_batches) == 1:
            first_in_flight.set()
            await release_first_ack.wait()
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="session_moved",
                    retryable=False,
                    status=409,
                    outcome="moved",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=len(frame.events),
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    stale_item = {**_ITEM, "data": {**_ITEM["data"], "source_id": "stale-1"}}
    fresh_item = {**_ITEM, "data": {**_ITEM["data"], "source_id": "fresh-2"}}

    first_task = asyncio.create_task(dispatcher.submit("session-a", [stale_item]))
    await first_in_flight.wait()

    # Rebind / clear halt while generation 0 delivery is still in flight.
    gen = dispatcher.rebind_session("session-a")
    assert gen == 1
    second_task = asyncio.create_task(dispatcher.submit("session-a", [fresh_item]))
    release_first_ack.set()

    first_ack, second_ack = await asyncio.gather(first_task, second_task)
    assert first_ack.outcome == "moved" and first_ack.status == 409
    assert not dispatcher.is_session_halted("session-a")
    assert second_ack.outcome == "applied" and second_ack.status == 202
    assert [frame.events[0]["data"]["source_id"] for frame in sent_batches] == [
        "stale-1",
        "fresh-2",
    ]


async def test_queued_submission_before_rebind_does_not_halt_rebound_session() -> None:
    dispatcher = RunnerEventDispatcher()
    first_in_flight = asyncio.Event()
    release_first_ack = asyncio.Event()
    sent_batches: list[EventBatchFrame] = []

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        sent_batches.append(frame)
        source_id = frame.events[0]["data"]["source_id"]
        if source_id == "in-flight-a":
            first_in_flight.set()
            await release_first_ack.wait()
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="session_moved",
                    retryable=False,
                    status=409,
                    outcome="moved",
                )
            )
            return
        if source_id == "queued-b":
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="not_found",
                    retryable=False,
                    status=404,
                    outcome="not_found",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=len(frame.events),
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    item_a = {**_ITEM, "data": {**_ITEM["data"], "source_id": "in-flight-a"}}
    item_b = {**_ITEM, "data": {**_ITEM["data"], "source_id": "queued-b"}}
    item_c = {**_ITEM, "data": {**_ITEM["data"], "source_id": "fresh-c"}}

    first_task = asyncio.create_task(dispatcher.submit("session-a", [item_a]))
    tasks: list[asyncio.Task[EventAckFrame]] = [first_task]
    try:
        await asyncio.wait_for(first_in_flight.wait(), timeout=2)
        second_task = asyncio.create_task(dispatcher.submit("session-a", [item_b]))
        tasks.append(second_task)
        # Let second_task enter submit() and block on the per-session lock without sleeping.
        queued = asyncio.Event()
        asyncio.get_running_loop().call_soon(queued.set)
        await queued.wait()
        assert dispatcher._outstanding == 2
        assert dispatcher._locks["session-a"].locked()

        # Rebind while A is in flight and B is queued from generation 0.
        gen = dispatcher.rebind_session("session-a")
        assert gen == 1

        release_first_ack.set()
        first_ack, second_ack = await asyncio.wait_for(
            asyncio.gather(first_task, second_task), timeout=2
        )
        assert first_ack.outcome == "moved" and first_ack.status == 409
        assert second_ack.outcome == "not_found" and second_ack.status == 404
        assert not dispatcher.is_session_halted("session-a")
        assert dispatcher.halted_ack("session-a") is None

        third_ack = await asyncio.wait_for(dispatcher.submit("session-a", [item_c]), timeout=2)
        assert third_ack.outcome == "applied"
        assert third_ack.status == 202
        assert third_ack.applied == 1
        assert not dispatcher.is_session_halted("session-a")
        assert [frame.events[0]["data"]["source_id"] for frame in sent_batches] == [
            "in-flight-a",
            "queued-b",
            "fresh-c",
        ]
    finally:
        release_first_ack.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_stale_retry_ack_after_rebind_does_not_mutate_rebound_backoff() -> None:
    recorded_sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        recorded_sleeps.append(delay)

    dispatcher = RunnerEventDispatcher(sleep=fake_sleep, rng=lambda _lo, _hi: 1.0)
    first_in_flight = asyncio.Event()
    release_first_ack = asyncio.Event()
    attempts_by_source: dict[str, int] = {}

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        source_id = frame.events[0]["data"]["source_id"]
        attempts_by_source[source_id] = attempts_by_source.get(source_id, 0) + 1
        if source_id == "stale-a":
            first_in_flight.set()
            await release_first_ack.wait()
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="busy",
                    retryable=True,
                    status=503,
                    outcome="retry",
                )
            )
            return
        if attempts_by_source[source_id] == 1:
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="busy",
                    retryable=True,
                    status=503,
                    outcome="retry",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=len(frame.events),
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    stale_item = {**_ITEM, "data": {**_ITEM["data"], "source_id": "stale-a"}}
    fresh_item = {**_ITEM, "data": {**_ITEM["data"], "source_id": "fresh-b"}}

    first_task = asyncio.create_task(dispatcher.submit("session-a", [stale_item]))
    try:
        await asyncio.wait_for(first_in_flight.wait(), timeout=2)
        assert dispatcher.rebind_session("session-a") == 1
        release_first_ack.set()
        stale_ack = await asyncio.wait_for(first_task, timeout=2)
        assert stale_ack.outcome == "retry" and stale_ack.retryable
        assert recorded_sleeps == []

        fresh_ack = await asyncio.wait_for(dispatcher.submit("session-a", [fresh_item]), timeout=2)
        assert fresh_ack.outcome == "applied" and fresh_ack.status == 202
        # Fresh generation starts its backoff from attempt 0 (1.0s), untouched by stale_a.
        assert recorded_sleeps == [1.0]
    finally:
        release_first_ack.set()
        await asyncio.wait_for(asyncio.gather(first_task, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_stale_queued_applied_ack_after_rebind_does_not_notify_listeners() -> None:
    applied_source_ids: list[str] = []
    dispatcher = RunnerEventDispatcher(
        on_ack_applied=lambda _sid, _bid, evs, _ack: applied_source_ids.extend(
            event["data"]["source_id"] for event in evs
        )
    )
    first_in_flight = asyncio.Event()
    release_first_ack = asyncio.Event()

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        source_id = frame.events[0]["data"]["source_id"]
        if source_id == "A":
            first_in_flight.set()
            await release_first_ack.wait()
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="session_moved",
                    retryable=False,
                    status=409,
                    outcome="moved",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=len(frame.events),
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    item_a = {**_ITEM, "data": {**_ITEM["data"], "source_id": "A"}}
    item_b = {**_ITEM, "data": {**_ITEM["data"], "source_id": "B"}}
    item_c = {**_ITEM, "data": {**_ITEM["data"], "source_id": "C"}}

    first_task = asyncio.create_task(dispatcher.submit("session-a", [item_a]))
    tasks: list[asyncio.Task[EventAckFrame]] = [first_task]
    try:
        await asyncio.wait_for(first_in_flight.wait(), timeout=2)
        second_task = asyncio.create_task(dispatcher.submit("session-a", [item_b]))
        tasks.append(second_task)
        queued = asyncio.Event()
        asyncio.get_running_loop().call_soon(queued.set)
        await queued.wait()
        assert dispatcher._outstanding == 2
        assert dispatcher._locks["session-a"].locked()

        assert dispatcher.rebind_session("session-a") == 1
        release_first_ack.set()

        first_ack, second_ack = await asyncio.wait_for(
            asyncio.gather(first_task, second_task), timeout=2
        )
        assert first_ack.outcome == "moved" and first_ack.status == 409
        assert second_ack.outcome == "applied" and second_ack.status == 202
        assert applied_source_ids == []
        assert not dispatcher.is_session_halted("session-a")

        third_ack = await asyncio.wait_for(dispatcher.submit("session-a", [item_c]), timeout=2)
        assert third_ack.outcome == "applied" and third_ack.status == 202
        assert applied_source_ids == ["C"]
    finally:
        release_first_ack.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_stale_in_flight_applied_and_queued_retry_after_rebind_do_not_notify_listeners() -> (
    None
):
    applied_source_ids: list[str] = []
    recorded_sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        recorded_sleeps.append(delay)

    dispatcher = RunnerEventDispatcher(
        sleep=fake_sleep,
        rng=lambda _lo, _hi: 1.0,
        on_ack_applied=lambda _sid, _bid, evs, _ack: applied_source_ids.extend(
            event["data"]["source_id"] for event in evs
        ),
    )
    first_in_flight = asyncio.Event()
    release_first_ack = asyncio.Event()

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        source_id = frame.events[0]["data"]["source_id"]
        if source_id == "A":
            first_in_flight.set()
            await release_first_ack.wait()
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=len(frame.events),
                    error=None,
                    retryable=False,
                    status=202,
                    outcome="applied",
                )
            )
            return
        if source_id == "B":
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=0,
                    error="busy",
                    retryable=True,
                    status=503,
                    outcome="retry",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=len(frame.events),
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    item_a = {**_ITEM, "data": {**_ITEM["data"], "source_id": "A"}}
    item_b = {**_ITEM, "data": {**_ITEM["data"], "source_id": "B"}}
    item_c = {**_ITEM, "data": {**_ITEM["data"], "source_id": "C"}}

    first_task = asyncio.create_task(dispatcher.submit("session-a", [item_a]))
    tasks: list[asyncio.Task[EventAckFrame]] = [first_task]
    try:
        await asyncio.wait_for(first_in_flight.wait(), timeout=2)
        second_task = asyncio.create_task(dispatcher.submit("session-a", [item_b]))
        tasks.append(second_task)
        queued = asyncio.Event()
        asyncio.get_running_loop().call_soon(queued.set)
        await queued.wait()
        assert dispatcher._outstanding == 2
        assert dispatcher._locks["session-a"].locked()

        assert dispatcher.rebind_session("session-a") == 1
        release_first_ack.set()

        first_ack, second_ack = await asyncio.wait_for(
            asyncio.gather(first_task, second_task), timeout=2
        )
        assert first_ack.outcome == "applied" and first_ack.status == 202
        assert second_ack.outcome == "retry" and second_ack.retryable
        assert recorded_sleeps == []
        assert applied_source_ids == []

        third_ack = await asyncio.wait_for(dispatcher.submit("session-a", [item_c]), timeout=2)
        assert third_ack.outcome == "applied" and third_ack.status == 202
        assert applied_source_ids == ["C"]
    finally:
        release_first_ack.set()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def test_stale_partial_applied_ack_after_rebind_does_not_notify_listeners() -> None:
    applied_source_ids: list[str] = []
    dispatcher = RunnerEventDispatcher(
        on_ack_applied=lambda _sid, _bid, evs, _ack: applied_source_ids.extend(
            event["data"]["source_id"] for event in evs
        )
    )
    first_in_flight = asyncio.Event()
    release_first_ack = asyncio.Event()

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        source_id = frame.events[0]["data"]["source_id"]
        if source_id == "A1":
            first_in_flight.set()
            await release_first_ack.wait()
            dispatcher.acknowledge(
                EventAckFrame(
                    frame.id,
                    applied=1,
                    error=None,
                    retryable=False,
                    status=202,
                    outcome="applied",
                )
            )
            return
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=len(frame.events),
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    item_a1 = {**_ITEM, "data": {**_ITEM["data"], "source_id": "A1"}}
    item_a2 = {**_ITEM, "data": {**_ITEM["data"], "source_id": "A2"}}
    item_c = {**_ITEM, "data": {**_ITEM["data"], "source_id": "C"}}

    first_task = asyncio.create_task(dispatcher.submit("session-a", [item_a1, item_a2]))
    try:
        await asyncio.wait_for(first_in_flight.wait(), timeout=2)
        assert dispatcher.rebind_session("session-a") == 1
        release_first_ack.set()

        first_ack = await asyncio.wait_for(first_task, timeout=2)
        assert first_ack.outcome == "applied" and first_ack.applied == 1
        assert applied_source_ids == []

        fresh_ack = await asyncio.wait_for(dispatcher.submit("session-a", [item_c]), timeout=2)
        assert fresh_ack.outcome == "applied" and fresh_ack.status == 202
        assert applied_source_ids == ["C"]
    finally:
        release_first_ack.set()
        await asyncio.wait_for(asyncio.gather(first_task, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


@pytest.mark.parametrize(
    ("applied_count", "expected_stale_ids"),
    [
        pytest.param(2, ["A1", "A2"], id="full-applied"),
        pytest.param(1, ["A1"], id="partial-applied"),
    ],
)
async def test_rebind_during_applied_listener_await_skips_subsequent_listeners(
    applied_count: int, expected_stale_ids: list[str]
) -> None:
    listener1_started = asyncio.Event()
    release_listener1 = asyncio.Event()
    listener1_source_ids: list[str] = []
    listener2_source_ids: list[str] = []

    async def listener1(
        _sid: str, _bid: str, evs: list[dict[str, Any]], _ack: EventAckFrame
    ) -> None:
        source_ids = [event["data"]["source_id"] for event in evs]
        listener1_source_ids.extend(source_ids)
        if "A1" in source_ids:
            listener1_started.set()
            await release_listener1.wait()

    def listener2(_sid: str, _bid: str, evs: list[dict[str, Any]], _ack: EventAckFrame) -> None:
        listener2_source_ids.extend(event["data"]["source_id"] for event in evs)

    dispatcher = RunnerEventDispatcher(on_ack_applied=listener1)
    dispatcher.register_applied_listener(listener2)

    async def send(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        source_id = frame.events[0]["data"]["source_id"]
        ack_applied = applied_count if source_id == "A1" else len(frame.events)
        dispatcher.acknowledge(
            EventAckFrame(
                frame.id,
                applied=ack_applied,
                error=None,
                retryable=False,
                status=202,
                outcome="applied",
            )
        )

    dispatcher.ready(send)
    item_a1 = {**_ITEM, "data": {**_ITEM["data"], "source_id": "A1"}}
    item_a2 = {**_ITEM, "data": {**_ITEM["data"], "source_id": "A2"}}
    item_c = {**_ITEM, "data": {**_ITEM["data"], "source_id": "C"}}

    first_task = asyncio.create_task(dispatcher.submit("session-a", [item_a1, item_a2]))
    try:
        await asyncio.wait_for(listener1_started.wait(), timeout=2)
        assert listener2_source_ids == []

        assert dispatcher.rebind_session("session-a") == 1
        release_listener1.set()

        first_ack = await asyncio.wait_for(first_task, timeout=2)
        assert first_ack.outcome == "applied" and first_ack.applied == applied_count
        assert listener1_source_ids == expected_stale_ids
        assert listener2_source_ids == []

        fresh_ack = await asyncio.wait_for(dispatcher.submit("session-a", [item_c]), timeout=2)
        assert fresh_ack.outcome == "applied" and fresh_ack.status == 202
        assert listener1_source_ids == [*expected_stale_ids, "C"]
        assert listener2_source_ids == ["C"]
    finally:
        release_listener1.set()
        await asyncio.wait_for(asyncio.gather(first_task, return_exceptions=True), timeout=2)
        for worker in dispatcher._workers:
            worker.cancel()
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)
