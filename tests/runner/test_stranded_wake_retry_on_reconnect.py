"""Tests for re-delivering sub-agent wakes lost to a server outage.

A sub-agent completion is delivered to the parent's inbox locally, then a
``[System: ... waiting in inbox]`` wake notice is POSTed to the parent's event
stream — the sole signal that makes an idle parent surface the result. When
the server is unreachable at completion time (redeploy, tunnel blip) the wake
POST exhausts its bounded retries and, before this fix, nothing ever
re-attempted it: the result sat stranded until the user manually bumped the
parent. These tests pin the recovery paths: the tunnel-reconnect catch-up scan
re-attempts stranded wakes, and a drained inbox clears the stranded record.
"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest

from omnigent.runner import create_runner_app, subagent_work
from tests.runner.conftest import _FakeProcessManager, _runner_client, _ScriptedHarnessClient
from tests.runner.helpers import NullServerClient


class _OutageServerClient(NullServerClient):
    """Fails wake POSTs to a parent's ``/events`` while ``down``; 200 after.

    Every other runner→server call gets :class:`NullServerClient`'s benign
    stub 200. POSTs to the watched parent's ``/events`` path return a real
    ``httpx.Response`` so ``raise_for_status`` behaves like production: 503
    while the outage lasts, 200 once ``down`` is cleared.
    """

    def __init__(self, parent_id: str) -> None:
        """
        :param parent_id: Parent session whose ``/events`` POSTs to intercept,
            e.g. ``"22b91e208e5501fb8d2b502837391f04"``.
        """
        self._parent_events_path = f"/v1/sessions/{parent_id}/events"
        self.down = True
        self.failed_posts: list[dict[str, Any]] = []
        self.delivered_posts: list[dict[str, Any]] = []
        self.delivered_seen = asyncio.Event()
        self.failure_seen = asyncio.Event()

    async def post(self, url: str, **kwargs: Any) -> Any:
        """Return 503 (down) or 200 (up) for the parent wake path.

        :param url: Request URL, e.g. ``"/v1/sessions/<parent>/events"``.
        :param kwargs: Request kwargs; the wake notice body is in ``json``.
        :returns: Real ``httpx.Response`` for the wake path, stub otherwise.
        """
        if url != self._parent_events_path:
            return await super().post(url, **kwargs)
        body = kwargs.get("json")
        request = httpx.Request("POST", f"http://runner.test{url}")
        if self.down:
            if isinstance(body, dict):
                self.failed_posts.append(body)
            self.failure_seen.set()
            return httpx.Response(503, request=request, json={"error": "RUNNER_UNAVAILABLE"})
        if isinstance(body, dict):
            self.delivered_posts.append(body)
        self.delivered_seen.set()
        return httpx.Response(200, request=request, json={})


async def _strand_a_completion(
    client: Any,
    server_client: _OutageServerClient,
    parent_id: str,
    child_id: str,
) -> None:
    """Complete *child_id* into a dead server so its wake POST is stranded.

    :param client: HTTP test client bound to the runner app.
    :param server_client: The outage-simulating server client (must be down).
    :param parent_id: Parent session id being watched.
    :param child_id: Child session id to report terminal.
    """
    resp = await client.post(
        f"/v1/sessions/{child_id}/events",
        json={
            "type": "external_session_status",
            "data": {"status": "idle", "output": "CHILD_DONE"},
        },
    )
    assert resp.status_code == 204, resp.text
    await asyncio.wait_for(server_client.failure_seen.wait(), timeout=5.0)
    # Let the wake task burn through its bounded retries and give up.
    deadline = asyncio.get_running_loop().time() + 5.0
    while len(server_client.failed_posts) < 3:
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(
                f"wake POST made only {len(server_client.failed_posts)} attempt(s) "
                f"within 5s; expected all 3 bounded retries against the dead server"
            )
        await asyncio.sleep(0.01)
    for _ in range(10):
        await asyncio.sleep(0)
    assert not server_client.delivered_posts, "no wake should be delivered while down"


@pytest.mark.asyncio
async def test_reconnect_redelivers_wake_stranded_by_server_outage(
    _no_wake_backoff: list[float],
) -> None:
    """The catch-up scan must re-POST a wake that failed during an outage.

    A child completes while the server is unreachable: the result lands in the
    parent's inbox but the wake POST exhausts its bounded retries. When the
    tunnel reconnects (server back up), the catch-up scan must re-attempt the
    wake so the idle parent learns its child finished — without this, the
    completion is stranded until the next user message.
    """

    parent_id = "5f0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    child_id = "9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d"
    session_inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    server_client = _OutageServerClient(parent_id)
    pm = _FakeProcessManager(_ScriptedHarnessClient([]))
    app = create_runner_app(
        process_manager=pm,  # type: ignore[arg-type]
        server_client=server_client,  # type: ignore[arg-type]
    )

    subagent_work._session_inboxes_ref[parent_id] = session_inbox
    subagent_work.register_subagent_work(
        parent_session_id=parent_id,
        child_session_id=child_id,
        agent="researcher",
        title="wake-loss",
    )
    try:
        async with _runner_client(app) as client:
            await _strand_a_completion(client, server_client, parent_id, child_id)
            assert session_inbox.qsize() == 1, "completion must be in the parent inbox"

            # Recovery: the server is back and the tunnel reconnected.
            server_client.down = False
            await app.state.catch_up_scan()
            try:
                await asyncio.wait_for(server_client.delivered_seen.wait(), timeout=5.0)
            except TimeoutError:
                raise AssertionError(
                    "The catch-up scan never re-attempted the stranded wake: the "
                    "sub-agent completion sits in the parent inbox with no wake "
                    "notice delivered after the reconnect, so an idle parent "
                    "never learns its child finished."
                ) from None
            assert len(server_client.delivered_posts) == 1, (
                f"Expected exactly one re-delivered wake, got "
                f"{len(server_client.delivered_posts)}."
            )
            # Reconnect must reuse the failed trigger's identity, not mint a second message.
            retried = server_client.failed_posts + server_client.delivered_posts
            assert len({post["data"]["stable_id"] for post in retried}) == 1
            notice_text = str(server_client.delivered_posts[0])
            assert "waiting in inbox" in notice_text, (
                f"Re-delivered POST is not a wake notice: {notice_text!r}"
            )
    finally:
        subagent_work.unregister_subagent_work(child_id)
        subagent_work._session_inboxes_ref.pop(parent_id, None)


@pytest.mark.asyncio
async def test_reconnect_skips_stranded_wake_for_drained_inbox(
    _no_wake_backoff: list[float],
) -> None:
    """A stranded wake whose inbox has since drained must NOT be re-posted.

    If the parent drained its inbox between the failed wake and the reconnect
    (e.g. the user bumped it manually), a re-delivered wake would announce
    work that no longer exists; the catch-up scan must stay silent.
    """

    parent_id = "1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f"
    child_id = "6f5e4d3c2b1a0f9e8d7c6b5a4f3e2d1c"
    session_inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    server_client = _OutageServerClient(parent_id)
    pm = _FakeProcessManager(_ScriptedHarnessClient([]))
    app = create_runner_app(
        process_manager=pm,  # type: ignore[arg-type]
        server_client=server_client,  # type: ignore[arg-type]
    )

    subagent_work._session_inboxes_ref[parent_id] = session_inbox
    subagent_work.register_subagent_work(
        parent_session_id=parent_id,
        child_session_id=child_id,
        agent="researcher",
        title="wake-loss",
    )
    try:
        async with _runner_client(app) as client:
            await _strand_a_completion(client, server_client, parent_id, child_id)

            # The user bumped the parent; the inbox drained before reconnect.
            session_inbox.get_nowait()

            server_client.down = False
            await app.state.catch_up_scan()
            # Generous yields so a (wrongly) scheduled wake would land.
            for _ in range(20):
                await asyncio.sleep(0)
            assert not server_client.delivered_posts, (
                f"A wake was re-delivered for an already-drained inbox: "
                f"{server_client.delivered_posts}."
            )
    finally:
        subagent_work.unregister_subagent_work(child_id)
        subagent_work._session_inboxes_ref.pop(parent_id, None)


class _ParkingServerClient(NullServerClient):
    """Parks the first wake POST until released; later POSTs succeed at once.

    Also serves one finished child with a missing delivery receipt on the
    parent's ``child_sessions`` listing when ``undelivered_child`` is set.
    """

    def __init__(self, parent_id: str) -> None:
        self._events_path = f"/v1/sessions/{parent_id}/events"
        self._children_path = f"/v1/sessions/{parent_id}/child_sessions"
        self.release_first = asyncio.Event()
        self.first_started = asyncio.Event()
        self.delivered_posts: list[str] = []
        self.child_listing: list[dict[str, Any]] = []
        self.deny_first = False
        self.post_count = 0
        self.children_gets = 0
        self.cancelled_posts = 0

    async def post(self, url: str, **kwargs: Any) -> Any:
        if url != self._events_path:
            return await super().post(url, **kwargs)
        self.post_count += 1
        first = self.post_count == 1
        request = httpx.Request("POST", f"http://runner.test{url}")
        if first:
            self.first_started.set()
            try:
                await self.release_first.wait()
            except asyncio.CancelledError:
                self.cancelled_posts += 1
                raise
            if self.deny_first:
                return httpx.Response(
                    200, request=request, json={"queued": False, "denied": True, "reason": "no"}
                )
        self.delivered_posts.append(kwargs["json"]["data"]["content"][0]["text"])
        return httpx.Response(200, request=request, json={})

    async def get(self, url: str, **kwargs: Any) -> Any:
        request = httpx.Request("GET", f"http://runner.test{url}")
        if url == self._children_path:
            self.children_gets += 1
            return httpx.Response(200, request=request, json={"data": self.child_listing})
        if url.endswith("/items"):
            return httpx.Response(200, request=request, json={"data": []})
        return await super().get(url, **kwargs)


async def _complete(client: Any, child_id: str) -> None:
    resp = await client.post(
        f"/v1/sessions/{child_id}/events",
        json={"type": "external_session_status", "data": {"status": "idle", "output": "DONE"}},
    )
    assert resp.status_code == 204, resp.text


@pytest.mark.asyncio
async def test_wake_post_parked_on_approval_is_never_replaced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wake POST waiting on a human ASK must stay the only POST, however old.

    Bug caught: re-posting a pending wake after a staleness window cancels the
    POST parked on the approval card and publishes a second card for the same
    parent. A later finisher must leave the open POST alone.
    """
    parent_id = "aa0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    children = ("bb8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d", "cc8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d")
    now = [1000.0]
    monkeypatch.setattr("omnigent.runner.subagent_work._wake_clock", lambda: now[0], raising=False)
    server_client = _ParkingServerClient(parent_id)
    app = create_runner_app(
        process_manager=_FakeProcessManager(_ScriptedHarnessClient([])),  # type: ignore[arg-type]
        server_client=server_client,  # type: ignore[arg-type]
    )
    subagent_work._session_inboxes_ref[parent_id] = asyncio.Queue()
    for child_id in children:
        subagent_work.register_subagent_work(
            parent_session_id=parent_id, child_session_id=child_id, agent="r", title=child_id[:2]
        )
    try:
        async with _runner_client(app) as client:
            await _complete(client, children[0])
            await server_client.first_started.wait()
            now[0] += 100_000.0
            await _complete(client, children[1])
            for _ in range(30):
                await asyncio.sleep(0)
            assert server_client.post_count == 1
            assert not server_client.cancelled_posts

            server_client.release_first.set()
            for _ in range(30):
                await asyncio.sleep(0)
            assert len(server_client.delivered_posts) == 1
            assert server_client.post_count == 1
    finally:
        for child_id in children:
            subagent_work.unregister_subagent_work(child_id)
        subagent_work._session_inboxes_ref.pop(parent_id, None)


@pytest.mark.asyncio
async def test_denied_wake_lets_next_finisher_wake_parent() -> None:
    """A wake the server answers ``200 {"denied": true}`` must not stick forever.

    Bug caught: the denied reply counted as delivered, so the pending flag
    stayed set and every later finisher was skipped; the parent stayed silent.
    """
    parent_id = "ab0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    children = ("bb8b7c6d5e4f3a2b1c0d9e8f7a6b5c4e", "cc8b7c6d5e4f3a2b1c0d9e8f7a6b5c4e")
    server_client = _ParkingServerClient(parent_id)
    server_client.release_first.set()
    server_client.deny_first = True
    app = create_runner_app(
        process_manager=_FakeProcessManager(_ScriptedHarnessClient([])),  # type: ignore[arg-type]
        server_client=server_client,  # type: ignore[arg-type]
    )
    subagent_work._session_inboxes_ref[parent_id] = asyncio.Queue()
    for child_id in children:
        subagent_work.register_subagent_work(
            parent_session_id=parent_id, child_session_id=child_id, agent="r", title=child_id[:2]
        )
    try:
        async with _runner_client(app) as client:
            await _complete(client, children[0])
            for _ in range(30):
                await asyncio.sleep(0)
            assert server_client.post_count == 1
            await _complete(client, children[1])
            for _ in range(30):
                await asyncio.sleep(0)
            assert server_client.post_count == 2
            assert "r/cc finished" in server_client.delivered_posts[-1]
    finally:
        for child_id in children:
            subagent_work.unregister_subagent_work(child_id)
        subagent_work._session_inboxes_ref.pop(parent_id, None)


def _finished_child(child_id: str, *, delivered: bool) -> dict[str, Any]:
    labels = {"omnigent.subagent.dispatch_id": "subagent_aaaaaaaaaaaa"}
    if delivered:
        labels["omnigent.subagent.delivered_id"] = "subagent_aaaaaaaaaaaa"
    return {
        "id": child_id,
        "current_task_status": "completed",
        "labels": labels,
        "agent_name": "builder",
        "session_name": "slice",
    }


@pytest.mark.asyncio
async def test_parent_idle_wakes_once_for_undelivered_child_only() -> None:
    """A parent going idle must collect a result its child's runner never delivered.

    Bug caught: when the child's runner is gone, nothing re-wakes the parent, so
    a child whose ``dispatch_id`` differs from ``delivered_id`` stays stranded.
    Delivered children must not wake it, and repeating the idle edge must not
    wake it twice.
    """
    parent_id = "dd0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    stranded = "ee8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d"
    delivered = "ff8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d"
    server_client = _ParkingServerClient(parent_id)
    server_client.release_first.set()
    app = create_runner_app(
        process_manager=_FakeProcessManager(_ScriptedHarnessClient([])),  # type: ignore[arg-type]
        server_client=server_client,  # type: ignore[arg-type]
    )
    subagent_work._session_inboxes_ref[parent_id] = asyncio.Queue()
    subagent_work.register_subagent_work(
        parent_session_id=parent_id,
        child_session_id=stranded,
        agent="r",
        title="slice",
        work_id="subagent_aaaaaaaaaaaa",
    ).status = "waiting"
    server_client.child_listing = [
        _finished_child(delivered, delivered=True),
        _finished_child(stranded, delivered=False),
    ]
    try:
        async with _runner_client(app):

            async def idle_edge() -> None:
                app.state.on_proxy_stream_end(parent_id)
                for _ in range(30):
                    await asyncio.sleep(0)

            await idle_edge()
            assert len(server_client.delivered_posts) == 1, server_client.delivered_posts
            # The parent drains the inbox, which stamps the receipt on the child.
            subagent_work._session_inboxes_ref[parent_id].get_nowait()
            server_client.child_listing = [
                _finished_child(stranded, delivered=True),
                _finished_child(delivered, delivered=True),
            ]
            await idle_edge()
            await idle_edge()
            assert len(server_client.delivered_posts) == 1, server_client.delivered_posts
            assert "waiting in inbox" in server_client.delivered_posts[0]
    finally:
        for child_id in (stranded, delivered):
            subagent_work.unregister_subagent_work(child_id)
        subagent_work._session_inboxes_ref.pop(parent_id, None)
        subagent_work._subagent_recovery_done.discard(parent_id)


async def _undelivered_running_child_setup(
    parent_id: str, child_id: str
) -> tuple[Any, _ParkingServerClient]:
    """Build an app whose parent has a local ``running`` child the server says finished."""
    server_client = _ParkingServerClient(parent_id)
    server_client.release_first.set()
    app = create_runner_app(
        process_manager=_FakeProcessManager(_ScriptedHarnessClient([])),  # type: ignore[arg-type]
        server_client=server_client,  # type: ignore[arg-type]
    )
    subagent_work._session_inboxes_ref[parent_id] = asyncio.Queue()
    entry = subagent_work.register_subagent_work(
        parent_session_id=parent_id,
        child_session_id=child_id,
        agent="r",
        title="slice",
        work_id="subagent_aaaaaaaaaaaa",
    )
    entry.status = "running"
    server_client.child_listing = [_finished_child(child_id, delivered=False)]
    return app, server_client


def _cleanup_child(parent_id: str, child_id: str) -> None:
    subagent_work.unregister_subagent_work(child_id)
    subagent_work._session_inboxes_ref.pop(parent_id, None)
    subagent_work._subagent_recovery_done.discard(parent_id)


@pytest.mark.asyncio
async def test_server_terminal_status_wins_over_local_running_entry() -> None:
    """A child the server says completed wakes the parent even if locally ``running``.

    Bug caught: recovery skipped any local entry that was not ``waiting``, so a
    completion that never reached this runner left the parent silent. Repeated
    idle edges must still wake it exactly once.
    """
    parent_id = "ac0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    child_id = "dd8b7c6d5e4f3a2b1c0d9e8f7a6b5c4e"
    app, server_client = await _undelivered_running_child_setup(parent_id, child_id)
    try:
        async with _runner_client(app):
            app.state.on_proxy_stream_end(parent_id)
            for _ in range(30):
                await asyncio.sleep(0)
            assert len(server_client.delivered_posts) == 1, server_client.delivered_posts
            # The parent drains its inbox, stamping the receipt on the child.
            subagent_work._session_inboxes_ref[parent_id].get_nowait()
            server_client.child_listing = [_finished_child(child_id, delivered=True)]
            for _ in range(2):
                app.state.on_proxy_stream_end(parent_id)
                for _ in range(30):
                    await asyncio.sleep(0)
            assert len(server_client.delivered_posts) == 1, server_client.delivered_posts
    finally:
        _cleanup_child(parent_id, child_id)


@pytest.mark.asyncio
async def test_launching_redispatch_not_completed_by_previous_turn_status() -> None:
    """A re-dispatched ``launching`` entry ignores the child's previous-turn completion.

    Bug caught: the server still reports the prior turn as ``completed`` until the
    child publishes ``running``, so recovery marked the new dispatch done and woke
    the parent with the previous turn's stale text.
    """
    parent_id = "bc0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    child_id = "de8b7c6d5e4f3a2b1c0d9e8f7a6b5c4e"
    app, server_client = await _undelivered_running_child_setup(parent_id, child_id)
    entry = subagent_work.get_subagent_work(child_id)
    assert entry is not None
    entry.status = "launching"
    entry.work_id = "subagent_bbbbbbbbbbbb"
    child = _finished_child(child_id, delivered=False)
    child["labels"] = {
        "omnigent.subagent.dispatch_id": "subagent_bbbbbbbbbbbb",
        "omnigent.subagent.delivered_id": "subagent_aaaaaaaaaaaa",
    }
    server_client.child_listing = [child]
    try:
        async with _runner_client(app):
            app.state.on_proxy_stream_end(parent_id)
            for _ in range(30):
                await asyncio.sleep(0)
            assert entry.status == "launching"
            assert server_client.delivered_posts == []
            assert subagent_work._session_inboxes_ref[parent_id].empty()
    finally:
        _cleanup_child(parent_id, child_id)


@pytest.mark.asyncio
async def test_reconnect_rescans_undelivered_children() -> None:
    """The reconnect catch-up must rescan parents for results lost while disconnected.

    Bug caught: with no rescan call in the catch-up scan, a child that finished
    during a server outage is never collected until the parent's next idle edge.
    """
    parent_id = "ad0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    child_id = "de8b7c6d5e4f3a2b1c0d9e8f7a6b5c4e"
    app, server_client = await _undelivered_running_child_setup(parent_id, child_id)
    try:
        async with _runner_client(app):
            await app.state.catch_up_scan()
            for _ in range(30):
                await asyncio.sleep(0)
            assert len(server_client.delivered_posts) == 1, server_client.delivered_posts
    finally:
        _cleanup_child(parent_id, child_id)


@pytest.mark.asyncio
async def test_reconnect_burst_and_leaf_sessions_do_not_flood_child_listing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Back-to-back reconnects rescan a parent once; sessions without children never.

    Bug caught: every reconnect and every idle edge of every session issued a
    ``child_sessions`` GET, including leaf sessions that dispatched nothing.
    """
    parent_id = "ae0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    leaf_id = "af0d5a5f7f2a4be7b6a13f6a9f1c2d3e"
    child_id = "df8b7c6d5e4f3a2b1c0d9e8f7a6b5c4e"
    monkeypatch.setattr("omnigent.runner.subagent_work._wake_clock", lambda: 50.0, raising=False)
    app, server_client = await _undelivered_running_child_setup(parent_id, child_id)
    subagent_work._session_inboxes_ref[leaf_id] = asyncio.Queue()
    try:
        async with _runner_client(app):
            for _ in range(3):
                await app.state.catch_up_scan()
                for _ in range(30):
                    await asyncio.sleep(0)
            app.state.on_proxy_stream_end(leaf_id)
            for _ in range(30):
                await asyncio.sleep(0)
            assert server_client.children_gets == 1
    finally:
        _cleanup_child(parent_id, child_id)
        subagent_work._session_inboxes_ref.pop(leaf_id, None)
