"""Unit tests for :func:`_stream_live_events` disconnect / completion cleanup.

Pins the contract that ``finally`` is cleanup-only (presence + nested
subscriber teardown) and that ``data: [DONE]`` is emitted only on
normal stream completion — never during ``aclose`` / ``GeneratorExit``.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from omnigent.runtime import session_stream
from omnigent.server import presence, shutdown_state
from omnigent.server.routes.sessions import _stream_live_events

pytestmark = pytest.mark.asyncio

SESSION_ID = "conv_stream_live_aclose"
USER_ID = "alice@example.com"


class _ConnectedRequest:
    """Minimal request stand-in: client stays connected."""

    async def is_disconnected(self) -> bool:
        return False


@pytest.fixture(autouse=True)
def _reset_presence_and_subscribers() -> Any:
    """Isolate module-global presence + session_stream state per test."""
    presence.reset_for_tests()
    shutdown_state.reset_for_tests()
    session_stream.reset_for_tests()
    yield
    presence.reset_for_tests()
    shutdown_state.reset_for_tests()
    session_stream.reset_for_tests()


async def test_aclose_cleans_presence_and_subscribers_without_runtime_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Client ``aclose`` must not raise, and must tear down presence + slots.

    Regression: yielding ``[DONE]`` from the generator ``finally`` during
    ``aclose`` raised ``RuntimeError: async generator ignored GeneratorExit``,
    which could skip or obscure cleanup.
    """
    monkeypatch.setattr(presence, "_LEAVE_GRACE_S", 0.05)

    gen = _stream_live_events(
        _ConnectedRequest(),  # type: ignore[arg-type]
        SESSION_ID,
        viewer_user_id=USER_ID,
        viewer_idle=False,
        presence_root_id=SESSION_ID,
    )
    # Ready heartbeat proves the subscribe slot is registered before aclose.
    first = await asyncio.wait_for(gen.__anext__(), timeout=2.0)
    assert "session.heartbeat" in first
    assert SESSION_ID in session_stream._subscribers
    assert [v["user_id"] for v in presence.snapshot(SESSION_ID, SESSION_ID)["viewers"]] == [
        USER_ID
    ]

    # Direct close — the path StreamingResponse takes on client disconnect.
    await gen.aclose()

    assert SESSION_ID not in session_stream._subscribers, (
        "subscribe finally must drop the subscriber slot on aclose"
    )
    # Disconnect schedules leave after grace; wait past the shrunken window.
    for _ in range(50):
        if presence.snapshot(SESSION_ID, SESSION_ID)["viewers"] == []:
            break
        await asyncio.sleep(0.02)
    assert presence.snapshot(SESSION_ID, SESSION_ID)["viewers"] == [], (
        "presence.disconnect in finally must clear the viewer after grace"
    )


async def test_server_shutdown_ends_stream_without_done_for_browser_reconnect() -> None:
    gen = _stream_live_events(
        _ConnectedRequest(),  # type: ignore[arg-type]
        SESSION_ID,
    )
    assert "session.heartbeat" in await asyncio.wait_for(gen.__anext__(), timeout=2.0)
    assert SESSION_ID in session_stream._subscribers

    assert "session.caught_up" in await asyncio.wait_for(gen.__anext__(), timeout=2.0)
    shutdown_state.mark_server_shutting_down()
    session_stream.shutdown_all()
    assert [frame async for frame in gen] == []
    assert SESSION_ID not in session_stream._subscribers


async def test_normal_completion_emits_done_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Subscribe end-of-stream still yields ``[DONE]`` then cleans up."""
    monkeypatch.setattr(presence, "_LEAVE_GRACE_S", 0.05)

    gen = _stream_live_events(
        _ConnectedRequest(),  # type: ignore[arg-type]
        SESSION_ID,
        viewer_user_id=USER_ID,
        viewer_idle=False,
        presence_root_id=SESSION_ID,
    )
    first = await asyncio.wait_for(gen.__anext__(), timeout=2.0)
    assert "session.heartbeat" in first
    assert SESSION_ID in session_stream._subscribers

    session_stream.close(SESSION_ID)
    chunks: list[str] = []
    async for chunk in gen:
        chunks.append(chunk)

    assert chunks[-1] == "data: [DONE]\n\n", (
        f"normal completion must emit [DONE]; got trailing {chunks[-1]!r}"
    )
    assert SESSION_ID not in session_stream._subscribers
    for _ in range(50):
        if presence.snapshot(SESSION_ID, SESSION_ID)["viewers"] == []:
            break
        await asyncio.sleep(0.02)
    assert presence.snapshot(SESSION_ID, SESSION_ID)["viewers"] == []


def _sse_frame(chunk: str) -> tuple[str | None, dict[str, Any]]:
    """Split one SSE chunk into its ``id`` (if any) and decoded data."""
    event_id = None
    data: dict[str, Any] = {}
    for line in chunk.strip().splitlines():
        if line.startswith("id: "):
            event_id = line[len("id: ") :]
        elif line.startswith("data: "):
            data = json.loads(line[len("data: ") :])
    return event_id, data


async def test_frames_carry_ids_and_resume_or_resync_on_the_wire() -> None:
    """Every SSE frame has an ``id:``; a resume replays, a bad cursor resyncs.

    Bug caught: frames without ``id:`` give ``EventSource`` / Suite nothing to
    send as ``Last-Event-ID``, and an unmodelled ``session.resync`` would fail
    the wire-boundary validation instead of reaching the client.
    """
    status = {"type": "session.status", "conversation_id": SESSION_ID, "status": "running"}
    first = _stream_live_events(_ConnectedRequest(), SESSION_ID)  # type: ignore[arg-type]
    ready_id, ready = _sse_frame(await asyncio.wait_for(first.__anext__(), timeout=2.0))
    assert ready["type"] == "session.heartbeat"
    assert ready_id is not None and ready_id.endswith(":0")
    caught_id, caught = _sse_frame(await asyncio.wait_for(first.__anext__(), timeout=2.0))
    assert caught_id == ready["head"] == caught["head"]
    assert caught["type"] == "session.caught_up"
    session_stream.publish(SESSION_ID, status)
    seen_id, seen = _sse_frame(await asyncio.wait_for(first.__anext__(), timeout=2.0))
    assert seen["status"] == "running"
    assert seen_id == ready_id.removesuffix(":0") + ":1"
    await first.aclose()

    session_stream.publish(SESSION_ID, {**status, "status": "waiting"})
    resumed = _stream_live_events(_ConnectedRequest(), SESSION_ID, after=seen_id)  # type: ignore[arg-type]
    try:
        frames = [
            _sse_frame(await asyncio.wait_for(resumed.__anext__(), timeout=2.0)) for _ in range(3)
        ]
    finally:
        await resumed.aclose()
    assert frames[0][0] == seen_id
    assert frames[0][1]["type"] == "session.heartbeat"
    assert frames[1][1]["status"] == "waiting"
    assert frames[2][1]["type"] == "session.caught_up"
    assert frames[2][0] == frames[2][1]["head"] == frames[0][1]["head"]

    bad = _stream_live_events(_ConnectedRequest(), SESSION_ID, after="bogus")  # type: ignore[arg-type]
    try:
        bad_ready = _sse_frame(await asyncio.wait_for(bad.__anext__(), timeout=2.0))
        resync_id, resync = _sse_frame(await asyncio.wait_for(bad.__anext__(), timeout=2.0))
        marker_id, marker = _sse_frame(await asyncio.wait_for(bad.__anext__(), timeout=2.0))
    finally:
        await bad.aclose()
    assert bad_ready[0] is None
    assert resync["type"] == "session.resync"
    assert resync["reason"] == "invalid"
    assert resync_id == resync["event_cursor"] == frames[1][0]
    assert marker["type"] == "session.caught_up"
    assert marker_id == marker["head"] == bad_ready[1]["head"]


async def test_shared_sse_encodings_encode_a_published_event_once_for_all_viewers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Viewers of one published event share its wire string; another event object encodes anew."""
    from omnigent.server.routes._sessions import helpers

    encoded: list[str] = []
    real_format_sse = helpers._format_sse

    def counting_format_sse(
        event_type: str, data: dict[str, Any], event_id: str | None = None
    ) -> str:
        encoded.append(event_type)
        return real_format_sse(event_type, data, event_id)

    monkeypatch.setattr(helpers, "_format_sse", counting_format_sse)
    cache = helpers._SharedSseEncodings(max_entries=8, max_chars=1024 * 1024)
    event = {"type": "response.output_text.delta", "delta": "Hello"}

    first = cache.encode(event, "response.output_text.delta")
    again = cache.encode(event, "response.output_text.delta")
    # An equal event published separately is its own object: encoded again.
    other = cache.encode(dict(event), "response.output_text.delta")

    assert (
        first
        == again
        == other
        == real_format_sse(
            "response.output_text.delta",
            helpers._SERVER_STREAM_EVENT_ADAPTER.validate_python(event).model_dump(),
        )
    )
    assert len(encoded) == 2


async def test_shared_sse_encodings_stay_within_their_bounds() -> None:
    """Oldest entries go first past either bound; an over-size event is encoded but not kept."""
    from omnigent.server.routes._sessions import helpers

    cache = helpers._SharedSseEncodings(max_entries=2, max_chars=400)
    events = [{"type": "response.output_text.delta", "delta": f"d{i}"} for i in range(3)]
    for event in events:
        cache.encode(event, "response.output_text.delta")
    assert [entry[0] for entry in cache._entries.values()] == events[1:]

    big = {"type": "response.output_text.delta", "delta": "x" * 1000}
    wire = cache.encode(big, "response.output_text.delta")
    assert "x" * 1000 in wire
    assert all(entry[0] is not big for entry in cache._entries.values())
    assert cache._chars == sum(len(entry[1]) for entry in cache._entries.values()) <= 400
