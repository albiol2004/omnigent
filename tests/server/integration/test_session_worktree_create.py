"""
Integration tests for git worktree creation on ``POST /v1/sessions``.

Drives the JSON create path with a `git` block through the full app and
a fake host that auto-replies to the worktree control frames. Verifies
that the request's branch_name + base_branch reach the host's
``host.create_worktree`` frame, and that the created worktree path and
branch are persisted on the session. See designs/SESSION_GIT_WORKTREE.md.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

from omnigent.errors import OmnigentError
from omnigent.host.frames import (
    CAP_SESSION_ENV,
    CAP_SESSION_HOOKS,
    CAP_WORKTREE_SETUP,
    HOST_CAPABILITIES,
    HostCreateWorktreeFrame,
    HostHelloFrame,
    HostLaunchRunnerFrame,
    HostRemoveWorktreeFrame,
    HostStatFrame,
    decode_host_frame,
)
from omnigent.server.auth import RESERVED_USER_LOCAL
from omnigent.server.host_registry import HostConnection
from omnigent.server.routes._sessions.helpers import _launch_runner_on_host_impl
from omnigent.server.schemas import SessionCreateRequest
from omnigent.stores.conversation_store.sqlalchemy_store import SqlAlchemyConversationStore
from omnigent.stores.host_store import HostStore
from tests.server.helpers import build_agent_bundle, create_test_agent

pytestmark = pytest.mark.asyncio

_HOST_ID = "2b8753b34a61b09af35a01136d40fadf"
_SOURCE_REPO = "/Users/alice/myrepo"


class _FakeWebSocket:
    """Minimal WebSocket stand-in (the registry only enqueues)."""

    async def send_text(self, data: str) -> None:
        """No-op send — frames flow through the outbound queue.

        :param data: JSON-encoded frame text (ignored).
        """


@dataclass
class _HostCapture:
    """
    Frames a fake host received during one ``POST /v1/sessions`` create.

    :param create: ``host.create_worktree`` frames received.
    :param remove: ``host.remove_worktree`` frames received (a non-empty
        list proves the create-rollback path fired).
    """

    create: list[HostCreateWorktreeFrame] = field(default_factory=list)
    remove: list[HostRemoveWorktreeFrame] = field(default_factory=list)
    launches: list[HostLaunchRunnerFrame] = field(default_factory=list)


# Factory yielded by the ``register_worktree_host`` fixture:
# register(*, create_status=, create_error=) -> _HostCapture.
RegisterHost = Callable[..., _HostCapture]


@pytest_asyncio.fixture()
async def register_worktree_host(
    app: FastAPI,
    db_uri: str,
) -> AsyncIterator[RegisterHost]:
    """Yield a factory that registers a fake host with a replying drain.

    The drain answers ``host.stat`` (so workspace validation passes) and
    ``host.create_worktree`` (capturing each frame). Every drain started
    during the test is poisoned and awaited at teardown, so no background
    task leaks into the next test's event loop (mirrors the cleanup in
    ``test_host_worktree.py``).

    :param app: App whose ``host_registry`` to register into.
    :param db_uri: DB URI so the ``host_id`` FK target row exists.
    :returns: Async iterator yielding a ``register`` factory. Its
        kwargs: ``create_status`` (``"ok"`` returns a worktree path,
        ``"failed"`` simulates a host git failure such as a bad base
        ref) and ``create_error`` (the failure message). Returns a
        ``_HostCapture`` whose ``.create`` / ``.remove`` lists accumulate
        the create- and remove-worktree frames the host received.
    """
    conns: list[HostConnection] = []

    def _register(
        *,
        create_status: str = "ok",
        create_error: str | None = None,
        workspace: str | None = None,
        capabilities: list[str] | None = None,
        setup_report: dict[str, Any] | None = None,
        execute_setup_at: Path | None = None,
        related_supported: bool = True,
    ) -> _HostCapture:
        HostStore(db_uri).upsert_on_connect(_HOST_ID, "wt-host", RESERVED_USER_LOCAL)
        conn = app.state.host_registry.register(
            host_id=_HOST_ID,
            ws=_FakeWebSocket(),  # type: ignore[arg-type] — duck-typed
            hello=HostHelloFrame(
                version="0.1.0-test",
                frame_protocol_version=1,
                name="wt-host",
                capabilities=HOST_CAPABILITIES if capabilities is None else capabilities,
            ),
            owner=RESERVED_USER_LOCAL,
        )
        cap = _HostCapture()

        async def _drain() -> None:
            """Answer stat + create/remove-worktree frames; capture them."""
            while True:
                frame_text = await conn.outbound_queue.get()
                if frame_text is None:
                    return
                frame = decode_host_frame(frame_text.data)
                if isinstance(frame, HostStatFrame):
                    fut = conn.pending_stats.pop(frame.request_id, None)
                    if fut is not None and not fut.done():
                        related = None
                        if frame.creator_workspace is not None and related_supported:
                            from omnigent.runner.tool_dispatch import _validate_child_workspace

                            try:
                                _validate_child_workspace(frame.path, frame.creator_workspace)
                                related = True
                            except ValueError:
                                related = False
                        fut.set_result(
                            {
                                "workspace_related": related,
                                "status": "ok",
                                "exists": True,
                                "type": "directory",
                                "canonical_path": frame.path,
                                "error": None,
                            }
                        )
                elif isinstance(frame, HostCreateWorktreeFrame):
                    cap.create.append(frame)
                    fut = conn.pending_create_worktrees.pop(frame.request_id, None)
                    if fut is not None and not fut.done():
                        if create_status == "ok":
                            dirname = frame.branch_name.replace("/", "-")
                            report = setup_report
                            if execute_setup_at is not None:
                                from omnigent.host.worktree_setup import run_setup_script

                                result = run_setup_script(
                                    frame.setup or "",
                                    cwd=execute_setup_at,
                                    env=frame.setup_env or {},
                                    timeout_s=30,
                                    session_env=frame.setup_env,
                                )
                                report = {
                                    "copied": [],
                                    "setup_ran": True,
                                    "setup_output_note": result.output_tail,
                                }
                            fut.set_result(
                                {
                                    "status": "ok",
                                    "worktree_path": f"{_SOURCE_REPO}-worktrees/{dirname}",
                                    "workspace": workspace,
                                    "branch": frame.branch_name,
                                    "error": None,
                                    "setup_report": report,
                                }
                            )
                        else:
                            fut.set_result(
                                {
                                    "status": "failed",
                                    "worktree_path": None,
                                    "branch": None,
                                    "error": create_error,
                                }
                            )
                elif isinstance(frame, HostRemoveWorktreeFrame):
                    cap.remove.append(frame)
                    fut = conn.pending_remove_worktrees.pop(frame.request_id, None)
                    if fut is not None and not fut.done():
                        fut.set_result({"status": "ok", "error": None})
                elif isinstance(frame, HostLaunchRunnerFrame):
                    cap.launches.append(frame)
                    fut = conn.pending_launches.pop(frame.request_id, None)
                    if fut is not None and not fut.done():
                        fut.set_result({"status": "launched", "error": None})

        conn._drain_task_for_test = asyncio.create_task(_drain())  # type: ignore[attr-defined]
        conns.append(conn)
        return cap

    yield _register

    # Poison each queue so the drain returns, then await/cancel it.
    for conn in conns:
        conn.outbound_queue.put_nowait(None)
        task = conn._drain_task_for_test  # type: ignore[attr-defined]
        with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError, Exception):
            await asyncio.wait_for(asyncio.shield(task), timeout=1.0)
        if not task.done():
            task.cancel()


async def _create_git_session(
    client: httpx.AsyncClient,
    agent_id: str,
    git: dict[str, Any],
    *,
    bundled: bool = False,
) -> httpx.Response:
    """POST a JSON or bundled session-create with a ``git`` block.

    :param client: The test HTTP client.
    :param agent_id: Agent to bind.
    :param git: The ``git`` block, e.g.
        ``{"branch_name": "feature/x", "base_branch": "main"}``.
    :returns: The raw create response.
    """
    metadata = {"host_id": _HOST_ID, "workspace": _SOURCE_REPO, "git": git}
    if bundled:
        response = await client.post(
            "/v1/sessions",
            data={"metadata": json.dumps(metadata)},
            files={
                "bundle": (
                    "agent.tar.gz",
                    build_agent_bundle("worktree-worker"),
                    "application/gzip",
                )
            },
        )
        assert response.status_code == 201, response.text
        return response
    return await client.post("/v1/sessions", json={"agent_id": agent_id, **metadata})


async def test_create_passes_branch_and_base_branch_to_host(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """The request's branch_name + base_branch reach host.create_worktree,
    and the resulting worktree path + branch are persisted on the session.

    Proves the server route threads ``git.base_branch`` through
    ``_create_session_worktree`` → ``create_worktree_on_host`` → the
    frame. If base_branch were dropped on the route, the captured
    frame's base_branch would be ``None`` and this fails.
    """
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-create-agent")

    resp = await _create_git_session(
        client, agent["id"], {"branch_name": "feature/login", "base_branch": "main"}
    )
    assert resp.status_code == 201, resp.text

    # The host received exactly one create-worktree frame carrying both
    # the new branch and the requested base ref.
    assert len(cap.create) == 1, f"expected one create_worktree frame, got {len(cap.create)}"
    frame = cap.create[0]
    assert frame.repo_path == _SOURCE_REPO
    assert frame.branch_name == "feature/login"
    assert frame.base_branch == "main"

    # The returned worktree path becomes the session workspace, and the
    # branch is persisted (drives sidebar display + delete cleanup).
    body = resp.json()
    assert body["git_branch"] == "feature/login"
    assert body["workspace"] == f"{_SOURCE_REPO}-worktrees/feature-login"


async def test_bundled_create_persists_server_created_worktree(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    cap = register_worktree_host()
    response = await client.post(
        "/v1/sessions",
        data={
            "metadata": json.dumps(
                {
                    "host_id": _HOST_ID,
                    "workspace": _SOURCE_REPO,
                    "git": {"branch_name": "feature/bundled", "base_branch": "main"},
                }
            )
        },
        files={
            "bundle": (
                "agent.tar.gz",
                build_agent_bundle("bundled-worktree-agent"),
                "application/gzip",
            )
        },
    )

    assert response.status_code == 201, response.text
    assert len(cap.create) == 1
    assert cap.create[0].branch_name == "feature/bundled"
    session = SqlAlchemyConversationStore(db_uri).get_conversation(response.json()["session_id"])
    assert session is not None
    assert session.workspace == f"{_SOURCE_REPO}-worktrees/feature-bundled"
    assert session.git_branch == "feature/bundled"


async def test_create_without_base_branch_sends_none(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """Omitting base_branch sends ``None`` to the host (branch from HEAD).

    Pairs with the test above to pin both directions: a provided base
    threads through, an omitted one stays ``None`` so the host branches
    from the source repo's current HEAD.
    """
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-create-agent-2")

    resp = await _create_git_session(client, agent["id"], {"branch_name": "wip"})
    assert resp.status_code == 201, resp.text

    assert len(cap.create) == 1
    assert cap.create[0].branch_name == "wip"
    assert cap.create[0].base_branch is None


async def test_create_with_invalid_base_branch_fails_400(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """An invalid base branch fails the create with 400 INVALID_INPUT.

    The host rejects the bad base ref (``host.create_worktree`` →
    ``status: failed``); the server maps that to INVALID_INPUT (400),
    NOT 500 — it's user-correctable input — and surfaces the host's
    reason. Worktree creation fails before ``create_conversation``, so
    no session row is created (the response carries no session id).
    """
    register_worktree_host(
        create_status="failed",
        create_error="base branch does not exist: nope-not-a-branch",
    )
    agent = await create_test_agent(client, name="wt-bad-base-agent")

    resp = await _create_git_session(
        client,
        agent["id"],
        {"branch_name": "feature/x", "base_branch": "nope-not-a-branch"},
    )

    # 400 (not 500): a bad base ref is user input, not a server fault.
    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["error"]["code"] == "invalid_input"
    # The host's reason is surfaced verbatim so the UI can show it.
    assert "base branch does not exist" in body["error"]["message"]


@pytest.mark.parametrize("select_registry", [False, True])
async def test_create_with_existing_worktree_persists_without_creating(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    app: FastAPI,
    select_registry: bool,
) -> None:
    """Starting in an existing worktree persists its branch, creates nothing.

    ``git.existing_worktree`` binds the session straight to a
    pre-existing worktree directory: no create-worktree frame is sent
    to the host, and ``branch_name`` is persisted as ``git_branch`` so
    the sidebar shows it and the opt-in delete flow can offer to remove it.
    """
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-existing-agent")
    if select_registry:
        from omnigent.server.mcp_registry import McpRegistry, McpRegistryConfig, McpService

        app.state.mcp_registry = McpRegistry(
            McpRegistryConfig(
                services=[
                    McpService(
                        id="tracker",
                        title="Tracker",
                        url="https://example.test/mcp",
                        auth="none",
                        tools=["read_ticket"],
                    )
                ]
            ),
            None,
        )

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "feature/existing", "existing_worktree": True},
            **({"mcp_registry_services": ["tracker"]} if select_registry else {}),
        },
    )
    assert resp.status_code == 201, resp.text

    # No worktree was created — the host received no create frame.
    assert len(cap.create) == 0, f"expected no create_worktree frame, got {len(cap.create)}"

    # The existing worktree's branch is persisted; the workspace is the
    # supplied directory verbatim (no worktree-path rewrite).
    body = resp.json()
    assert body["agent_id"] == agent["id"]
    assert body["git_branch"] == "feature/existing"
    assert body["workspace"] == _SOURCE_REPO
    if select_registry:
        assert body["labels"]["omnigent.mcp_service.tracker"] == "1"
        selected = await client.get(f"/v1/sessions/{body['id']}/agent")
        assert selected.status_code == 200, selected.text
        assert selected.json()["mcp_servers"][0]["name"] == "tracker"
        assert selected.json()["mcp_servers"][0]["url"] is None


async def test_create_with_invalid_existing_worktree_branch_fails_400(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """An invalid bind-mode ``branch_name`` fails the create with 400.

    The host never runs git for this path, so the server is the only
    gate on the name; a malformed branch is user-correctable input and
    maps to INVALID_INPUT (400), not 500.
    """
    register_worktree_host()
    agent = await create_test_agent(client, name="wt-existing-bad-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "bad..branch", "existing_worktree": True},
        },
    )

    assert resp.status_code == 400, resp.text
    body = resp.json()
    assert body["error"]["code"] == "invalid_input"
    # The failed create returned an error, not a session.
    assert "id" not in body


@pytest.mark.parametrize("bundled", [False, True])
async def test_create_failure_never_removes_existing_worktree(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    bundled: bool,
) -> None:
    """A create_conversation failure must NOT destroy the user's worktree.

    Regression: the ``existing_worktree`` bind path sets ``git_branch``
    for a *pre-existing* worktree without Omnigent creating one. The
    create-rollback (``git worktree remove --force`` + ``git branch -D``)
    is gated on Omnigent having created a worktree, NOT on ``git_branch``
    being set — otherwise a persistence failure would force-remove the
    user's own worktree and delete their branch. Assert no remove frame
    is sent when ``create_conversation`` raises on this path.
    """
    from omnigent.stores.conversation_store.sqlalchemy_store import (
        SqlAlchemyConversationStore,
    )

    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-no-destroy-agent")

    # Force the persistence step to fail after the bind path has already
    # set git_branch — the exact window the rollback guards. Patch the class
    # method (the store is a thin, stateless db_uri wrapper, and the route
    # uses its own instance) so the failure hits regardless of which
    # instance the router closed over.
    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("simulated create_conversation failure")

    monkeypatch.setattr(
        SqlAlchemyConversationStore,
        "create_conversation",
        _boom,
    )

    # The in-process ASGI transport re-raises unhandled server errors, so
    # the simulated failure surfaces here rather than as a 500 response.
    # Either way the create failed; what matters is the side effect below.
    with pytest.raises(RuntimeError, match="simulated create_conversation failure"):
        await _create_git_session(
            client,
            agent["id"],
            {"branch_name": "feature/existing", "existing_worktree": True},
            bundled=bundled,
        )

    # Critically, the user's worktree is left untouched: the create-rollback
    # did NOT fire, so no remove_worktree frame reached the host.
    assert cap.remove == [], (
        f"create-rollback force-removed the user's existing worktree: {cap.remove}"
    )


@pytest.mark.parametrize(
    "bundled,failure_stage",
    [
        (False, "persistence"),
        (True, "persistence"),
        (False, "profile"),
        (True, "profile"),
        (False, "snapshot"),
    ],
)
async def test_create_failure_rolls_back_omnigent_created_worktree(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
    bundled: bool,
    failure_stage: str,
) -> None:
    """A create that fails DOES clean up an Omnigent-made worktree.

    The counterpart to the data-loss guard: when Omnigent creates the
    worktree (the ``git`` path) and persistence then fails, the orphan
    worktree it just made must be force-removed. Proves the narrowed
    rollback guard (gated on Omnigent having created a worktree) still
    fires for the case it is meant to clean up. A failure after the
    session was stored (its profile record, or the response snapshot)
    removes the session too, so no half-made session stays listed.
    """
    from omnigent.server.routes._sessions import orchestration
    from omnigent.server.routes.sessions import routes_core
    from omnigent.stores.conversation_store.sqlalchemy_store import (
        SqlAlchemyConversationStore,
    )

    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-rollback-agent")
    stored: list[str] = []

    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("simulated create_conversation failure")

    async def _boom_after_storing(_first: Any, session_id: str, *args: Any, **kwargs: Any) -> Any:
        stored.append(session_id)
        _boom()

    if failure_stage == "profile":
        monkeypatch.setattr(
            routes_core if bundled else orchestration, "record_profile", _boom_after_storing
        )
    elif failure_stage == "snapshot":
        monkeypatch.setattr(orchestration, "_get_session_snapshot", _boom_after_storing)
    else:
        monkeypatch.setattr(SqlAlchemyConversationStore, "create_conversation", _boom)

    with pytest.raises(RuntimeError, match="simulated create_conversation failure"):
        await _create_git_session(
            client, agent["id"], {"branch_name": "feature/orphan"}, bundled=bundled
        )

    # Omnigent created the worktree, so the rollback force-removed it: one
    # remove frame for the worktree it just made, deleting the branch too.
    assert len(cap.create) == 1, cap.create
    assert len(cap.remove) == 1, f"expected a create-rollback remove frame, got {cap.remove}"
    assert cap.remove[0].branch == "feature/orphan"
    assert cap.remove[0].delete_branch is True
    assert len(stored) == (0 if failure_stage == "persistence" else 1)
    store = SqlAlchemyConversationStore(db_uri)
    assert [store.get_conversation(session_id) for session_id in stored] == [None] * len(stored)


async def test_cancelled_child_create_whose_insert_fails_removes_its_worktree(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A child create cancelled while its insert runs, which then fails, removes its worktree.

    The insert finishes in its thread after the cancellation, so its name clash never
    reaches the create's own error handling. The request's undo removes the worktree
    instead, and a second cancellation while it does so doesn't cut that short.
    """
    import threading

    from omnigent.server.routes._sessions import orchestration

    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-cancelled-clash-agent")
    parent = await client.post("/v1/sessions", json={"agent_id": agent["id"]})
    assert parent.status_code == 201, parent.text
    parent_id = parent.json()["id"]
    child = {"agent_id": agent["id"], "parent_session_id": parent_id, "title": "reviewer"}
    sibling = await client.post("/v1/sessions", json=child)
    assert sibling.status_code == 201, sibling.text
    inserting, inserted = threading.Event(), threading.Event()
    removing, removed = asyncio.Event(), asyncio.Event()
    create = SqlAlchemyConversationStore.create_conversation
    remove = orchestration._remove_session_worktree_best_effort

    def held_create(self: SqlAlchemyConversationStore, *args: Any, **kwargs: Any) -> Any:
        if kwargs.get("git_branch") == "feature/clash":
            inserting.set()
            assert inserted.wait(5)
        # The sibling holds the title, so the real insert fails with a name clash.
        return create(self, *args, **kwargs)

    async def held_remove(**kwargs: Any) -> None:
        removing.set()
        await removed.wait()
        await remove(**kwargs)

    monkeypatch.setattr(SqlAlchemyConversationStore, "create_conversation", held_create)
    monkeypatch.setattr(orchestration, "_remove_session_worktree_best_effort", held_remove)
    body = {
        **child,
        "host_id": _HOST_ID,
        "workspace": _SOURCE_REPO,
        "git": {"branch_name": "feature/clash"},
    }
    request = asyncio.create_task(client.post("/v1/sessions", json=body))
    try:
        assert await asyncio.to_thread(inserting.wait, 5)
        request.cancel()
        inserted.set()
        await asyncio.wait_for(removing.wait(), timeout=5)
        request.cancel()
        await asyncio.sleep(0.2)
        assert not request.done()
        removed.set()
        with pytest.raises(asyncio.CancelledError):
            await request
    finally:
        inserted.set()
        removed.set()
        request.cancel()
        await asyncio.gather(request, return_exceptions=True)

    assert len(cap.create) == 1, cap.create
    assert [frame.branch for frame in cap.remove] == ["feature/clash"]
    children = SqlAlchemyConversationStore(db_uri).list_child_conversation_ids_by_parent(
        [parent_id]
    )
    assert children.get(parent_id) == [sibling.json()["id"]]


async def test_create_rollback_survives_a_file_cleanup_failure(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing file-metadata cleanup still lets the undo delete the session and worktree."""
    from omnigent.server.routes._sessions import orchestration
    from omnigent.stores.conversation_store.sqlalchemy_store import (
        SqlAlchemyConversationStore,
    )
    from omnigent.stores.file_store.sqlalchemy_store import SqlAlchemyFileStore

    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-file-cleanup-agent")
    stored: list[str] = []

    async def _failing_snapshot(_store: Any, session_id: str, *_: Any, **__: Any) -> Any:
        stored.append(session_id)
        raise RuntimeError("simulated snapshot failure")

    def _failing_file_cleanup(self: Any, session_id: str) -> Any:
        raise RuntimeError("simulated file cleanup failure")

    monkeypatch.setattr(orchestration, "_get_session_snapshot", _failing_snapshot)
    monkeypatch.setattr(SqlAlchemyFileStore, "delete_all_for_session", _failing_file_cleanup)

    # The create's own error reaches the caller, not the cleanup's.
    with pytest.raises(RuntimeError, match="simulated snapshot failure"):
        await _create_git_session(client, agent["id"], {"branch_name": "feature/files"})

    [session_id] = stored
    assert SqlAlchemyConversationStore(db_uri).get_conversation(session_id) is None
    assert len(cap.remove) == 1, cap.remove
    assert cap.remove[0].branch == "feature/files"


async def test_failed_create_clears_its_terminal_pending_flag(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A terminal-first create that fails after flagging its spin-up leaves no flag.

    The undo deletes the session, so a flag left set would stay cached for a session
    that no longer exists.
    """
    from omnigent._wrapper_labels import (
        CLAUDE_NATIVE_WRAPPER_VALUE,
        UI_MODE_LABEL_KEY,
        UI_MODE_TERMINAL_VALUE,
        WRAPPER_LABEL_KEY,
    )
    from omnigent.server.routes import sessions as sessions_module
    from omnigent.stores.conversation_store.sqlalchemy_store import (
        SqlAlchemyConversationStore,
    )

    register_worktree_host()
    agent = await create_test_agent(client, name="claude-native-ui")
    flagged: list[str] = []

    async def _failing_runner_lookup(session_id: str, *_: Any, **__: Any) -> Any:
        # The runner lookup runs just after the create flags the terminal spin-up.
        if sessions_module._session_terminal_pending_cache.get(session_id):
            flagged.append(session_id)
        raise RuntimeError("simulated runner lookup failure")

    monkeypatch.setattr(sessions_module, "_get_runner_client", _failing_runner_lookup)

    with pytest.raises(RuntimeError, match="simulated runner lookup failure"):
        await client.post(
            "/v1/sessions",
            json={
                "agent_id": agent["id"],
                "host_id": _HOST_ID,
                "workspace": _SOURCE_REPO,
                "labels": {
                    UI_MODE_LABEL_KEY: UI_MODE_TERMINAL_VALUE,
                    WRAPPER_LABEL_KEY: CLAUDE_NATIVE_WRAPPER_VALUE,
                },
            },
        )

    [session_id] = flagged
    assert sessions_module._session_terminal_pending_cache.get(session_id) is None
    assert SqlAlchemyConversationStore(db_uri).get_conversation(session_id) is None


@pytest.mark.parametrize("bundled", [False, True])
async def test_create_failure_rollback_preserves_existing_branch(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    bundled: bool,
) -> None:
    """Create-rollback of an ``existing_branch`` recreate keeps the branch.

    The deleted-worktree recreate path checks out a branch that predates
    the request (it may carry unpushed commits). When persistence fails
    after the worktree was recreated, rollback still removes the
    directory but must NOT ``git branch -D`` the user's branch.
    """
    from omnigent.stores.conversation_store.sqlalchemy_store import (
        SqlAlchemyConversationStore,
    )

    cap = register_worktree_host()
    agent = await create_test_agent(client, name="wt-existing-branch-rollback-agent")

    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("simulated create_conversation failure")

    monkeypatch.setattr(
        SqlAlchemyConversationStore,
        "create_conversation",
        _boom,
    )

    with pytest.raises(RuntimeError, match="simulated create_conversation failure"):
        await _create_git_session(
            client,
            agent["id"],
            {"branch_name": "feature/kept", "existing_branch": True},
            bundled=bundled,
        )

    assert len(cap.create) == 1, cap.create
    assert cap.create[0].existing_branch is True
    assert len(cap.remove) == 1, f"expected a create-rollback remove frame, got {cap.remove}"
    assert cap.remove[0].branch == "feature/kept"
    assert cap.remove[0].delete_branch is False, (
        "rollback of an existing-branch recreate must preserve the user's "
        "pre-existing branch (unpushed commits would be lost)"
    )


async def test_create_preserves_selected_subdirectory(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """Persist the relocated subdirectory returned by the host as the session workspace."""
    workspace = f"{_SOURCE_REPO}-worktrees/worktree-1234abcd/packages/app"
    cap = register_worktree_host(workspace=workspace)
    agent = await create_test_agent(client, name="subdirectory-agent")
    response = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": f"{_SOURCE_REPO}/packages/app",
            "git": {"branch_name": "worktree-1234abcd"},
        },
    )
    assert response.status_code == 201, response.text
    assert cap.create[0].repo_path == f"{_SOURCE_REPO}/packages/app"
    assert response.json()["workspace"] == workspace
    detail = await client.get(f"/v1/sessions/{response.json()['id']}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["workspace"] == workspace
    from omnigent.server.routes._host_worktree import (
        WORKTREE_ROOT_LABEL_KEY,
        worktree_root_fingerprint,
    )

    assert detail.json()["labels"][WORKTREE_ROOT_LABEL_KEY] == worktree_root_fingerprint(
        f"{_SOURCE_REPO}-worktrees/worktree-1234abcd"
    )


@pytest.mark.parametrize(
    "label_key",
    ["omnigent.git.worktree_root_sha256", "omnigent.scheduled_task_worktree_source_sha256"],
)
async def test_create_rejects_forged_worktree_identity(
    client: httpx.AsyncClient,
    label_key: str,
) -> None:
    """Clients cannot redirect the server-owned cleanup identity."""

    agent = await create_test_agent(client, name="forged-root-agent")
    response = await client.post(
        "/v1/sessions",
        json={"agent_id": agent["id"], "labels": {label_key: "forged"}},
    )
    assert response.status_code == 400, response.text


async def test_registry_create_persists_overrides_and_worktree_atomically(
    register_worktree_host, client, app, monkeypatch
):
    from omnigent.server.mcp_registry import McpRegistry, McpRegistryConfig, McpService
    from omnigent.server.routes._host_worktree import (
        WORKTREE_ROOT_LABEL_KEY,
        worktree_root_fingerprint,
    )
    from omnigent.stores.conversation_store.sqlalchemy_store import SqlAlchemyConversationStore

    app.state.mcp_registry = McpRegistry(
        McpRegistryConfig(
            services=[
                McpService(
                    id="tracker",
                    title="Tracker",
                    url="https://example.test/mcp",
                    auth="none",
                    tools=["read_ticket"],
                )
            ]
        ),
        None,
    )
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="registry-worktree-atomic")
    persisted = []
    original_create = SqlAlchemyConversationStore.create_conversation

    def capture(self, **kwargs):
        result = original_create(self, **kwargs)
        persisted.append((kwargs, self.get_conversation(result.id)))
        return result

    monkeypatch.setattr(SqlAlchemyConversationStore, "create_conversation", capture)
    overrides = {
        "cost_control_mode_override": "off",
        "subagent_routing_override": "off",
        "harness_override": "openai-agents",
    }
    response = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "feature/registry"},
            "mcp_registry_services": ["tracker"],
            **overrides,
        },
    )
    assert response.status_code == 201, response.text
    assert len(cap.create) == len(persisted) == 1
    assert not cap.remove
    initial, stored = persisted[0]
    assert stored.id == response.json()["id"]
    workspace = f"{_SOURCE_REPO}-worktrees/feature-registry"
    for key, value in {
        "agent_id": agent["id"],
        "host_id": _HOST_ID,
        "workspace": workspace,
        "git_branch": "feature/registry",
        **overrides,
    }.items():
        assert initial[key] == value
        assert getattr(stored, key) == value
    assert initial["labels"] == stored.labels
    assert stored.labels["omnigent.mcp_service.tracker"] == "1"
    assert stored.labels[WORKTREE_ROOT_LABEL_KEY] == worktree_root_fingerprint(workspace)


_SECRET = "hunter2-very-secret"
_OLD_HOST_CAPABILITIES = [
    cap for cap in HOST_CAPABILITIES if cap not in (CAP_WORKTREE_SETUP, CAP_SESSION_ENV)
]


async def test_create_with_env_persists_hides_values_and_reaches_every_launch(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    app: FastAPI,
    db_uri: str,
) -> None:
    """Session env is stored, only its names are returned, and the runner launch frame carries it.

    Catches env that is dropped before the launch frame (the runner never sees
    it), or one echoed back in a create/GET/list response.
    """
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="env-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "env": {"API_BASE": "http://localhost:9", "TOKEN": _SECRET},
        },
    )
    assert resp.status_code == 201, resp.text
    session_id = resp.json()["id"]
    assert resp.json()["env_keys"] == ["API_BASE", "TOKEN"]

    # Every (re)launch of the session's runner carries the stored env.
    store = SqlAlchemyConversationStore(db_uri)
    host_conn = app.state.host_registry.get(_HOST_ID)
    for _ in range(2):
        conv = store.get_conversation(session_id)
        assert conv is not None
        await _launch_runner_on_host_impl(conv, store, app.state.host_registry, host_conn)
    assert len(cap.launches) == 2
    assert all(
        launch.session_env == {"API_BASE": "http://localhost:9", "TOKEN": _SECRET}
        for launch in cap.launches
    )

    for text in (
        resp.text,
        (await client.get(f"/v1/sessions/{session_id}")).text,
        (await client.get("/v1/sessions")).text,
    ):
        assert _SECRET not in text


@pytest.mark.parametrize(
    "env",
    [
        {"1BAD": _SECRET},
        {"has-dash": _SECRET},
        {"PATH": _SECRET},
        {"OMNIGENT_RUNNER_ID": _SECRET},
        {"TOO_BIG": "x" * (8 * 1024 + 1)},
        {f"V{i}": "x" for i in range(101)},
        {f"V{i}": "x" * 8000 for i in range(7)},
    ],
    ids=["digit-first", "dash", "PATH", "omnigent-prefix", "value-too-big", "too-many", "total"],
)
async def test_create_rejects_invalid_or_reserved_env_without_echoing_values(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    env: dict[str, str],
) -> None:
    """Bad env fails 422 before any worktree exists, and the 422 body never echoes a value."""
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="env-bad-agent")

    resp = await client.post(
        "/v1/sessions",
        json={"agent_id": agent["id"], "host_id": _HOST_ID, "workspace": _SOURCE_REPO, "env": env},
    )

    assert resp.status_code == 422, resp.text
    assert _SECRET not in resp.text
    assert cap.create == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"host_id": None, "git": {"branch_name": "b"}},
        {"sandbox_provider": "modal"},
        {"agent_id": None},
        {"env": {"API_KEY": [_SECRET]}},
        {"env": f"API_KEY={_SECRET}"},
    ],
    ids=["git-without-host", "provider-on-external", "no-agent", "bad-value", "env-string"],
)
async def test_request_validation_errors_never_echo_env_values(
    client: httpx.AsyncClient,
    overrides: dict[str, Any],
) -> None:
    """A 422 from body validation masks env, which pydantic otherwise echoes in ``input``."""
    body = {"agent_id": "ag_x", "host_id": _HOST_ID, "env": {"API_KEY": _SECRET}, **overrides}

    resp = await client.post("/v1/sessions", json=body)

    assert resp.status_code == 422, resp.text
    assert _SECRET not in resp.text
    assert resp.json()["detail"][0]["msg"]


async def test_relaunch_on_a_host_without_session_env_support_fails_clearly(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    app: FastAPI,
    db_uri: str,
) -> None:
    """A downgraded host is never sent a launch that would drop the session's env."""
    register_worktree_host()
    agent = await create_test_agent(client, name="downgraded-host-agent")
    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "env": {"A": "1"},
        },
    )
    assert resp.status_code == 201, resp.text
    cap = register_worktree_host(capabilities=_OLD_HOST_CAPABILITIES)
    store = SqlAlchemyConversationStore(db_uri)
    conv = store.get_conversation(resp.json()["id"])
    assert conv is not None

    with pytest.raises(OmnigentError, match="too old"):
        await _launch_runner_on_host_impl(
            conv, store, app.state.host_registry, app.state.host_registry.get(_HOST_ID)
        )

    assert cap.launches == []
    stored = store.get_conversation(conv.id)
    assert stored is not None
    assert stored.runner_id == conv.runner_id


async def test_copy_survives_revalidating_a_dumped_create_body() -> None:
    """The project-config merge re-validates a dump; ``copy`` must not vanish there."""
    body = SessionCreateRequest.model_validate({"agent_id": "ag_x", "copy": [".env"]})

    assert SessionCreateRequest.model_validate(body.model_dump()).copy_files == [".env"]


async def test_create_with_copy_and_setup_threads_them_and_records_the_outcome(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """copy/setup/env reach the host frame; the report returns and only the outcome is labelled.

    Catches fields dropped between the request and ``host.create_worktree``, or
    the whole script log being stored in labels.
    """
    cap = register_worktree_host(
        setup_report={
            "copied": [".env"],
            "setup_ran": True,
            "setup_duration_s": 2.5,
            "setup_output_tail": "installed\n",
        }
    )
    agent = await create_test_agent(client, name="setup-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "feature/setup"},
            "copy": [".env*"],
            "setup": "npm ci",
            "setup_timeout_s": 120,
            "env": {"TOKEN": _SECRET},
        },
    )

    assert resp.status_code == 201, resp.text
    frame = cap.create[0]
    assert frame.copy == (".env*",)
    assert frame.setup == "npm ci"
    assert frame.setup_timeout_s == 120
    assert frame.setup_env == {"TOKEN": _SECRET}
    body = resp.json()
    assert body["worktree_setup"]["copied"] == [".env"]
    assert body["worktree_setup"]["setup_output_tail"] == "installed\n"
    assert body["labels"]["omnigent.worktree.setup"] == "ok"
    assert body["labels"]["omnigent.worktree.setup_duration_s"] == "2.5"
    assert "installed" not in json.dumps(body["labels"])
    assert _SECRET not in resp.text


async def test_failed_setup_fails_the_create_with_exit_code_and_output_and_no_session(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """A host-reported setup failure returns 400 with its text and creates no session."""
    register_worktree_host(
        create_status="failed",
        create_error="worktree setup script failed with exit code 3\nnpm ERR! boom",
    )
    agent = await create_test_agent(client, name="setup-fail-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "feature/fail"},
            "setup": "exit 3",
        },
    )

    assert resp.status_code == 400, resp.text
    assert "exit code 3" in resp.json()["error"]["message"]
    assert "npm ERR! boom" in resp.json()["error"]["message"]
    listing = (await client.get("/v1/sessions")).json()["data"]
    assert [item for item in listing if item.get("git_branch") == "feature/fail"] == []


@pytest.mark.parametrize(
    "field", [{"setup": "echo hi"}, {"copy": [".env"]}], ids=["setup", "copy"]
)
async def test_old_host_refuses_copy_and_setup_instead_of_skipping_them(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    field: dict[str, Any],
) -> None:
    """A host without the capability fails the create (409) and is never asked for a worktree."""
    cap = register_worktree_host(capabilities=_OLD_HOST_CAPABILITIES)
    agent = await create_test_agent(client, name="old-host-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "feature/old"},
            **field,
        },
    )

    assert resp.status_code == 409, resp.text
    assert "too old" in resp.json()["error"]["message"]
    assert cap.create == []


async def test_old_host_refuses_env(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """env on a host that would ignore it fails 409 instead of silently running without it."""
    register_worktree_host(capabilities=_OLD_HOST_CAPABILITIES)
    agent = await create_test_agent(client, name="old-host-env-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "env": {"TOKEN": _SECRET},
        },
    )

    assert resp.status_code == 409, resp.text
    assert _SECRET not in resp.text


async def test_create_launch_never_sends_env_to_a_host_that_would_drop_it(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    app: FastAPI,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The create-time launch refuses an old host even when the early check let it through.

    Catches a launch frame sent to a host that ignores ``session_env``, which
    would start the runner without the session's variables.
    """
    cap = register_worktree_host(capabilities=_OLD_HOST_CAPABILITIES)
    app.state.host_store = HostStore(db_uri)
    # The early check fails open for a host it cannot see yet.
    monkeypatch.setattr(app.state.host_registry, "host_may_support", lambda *_: True)
    agent = await create_test_agent(client, name="old-host-create-launch-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "env": {"TOKEN": _SECRET},
        },
    )

    assert resp.status_code == 201, resp.text
    assert cap.launches == []
    assert "too old to apply them" in caplog.text
    assert _SECRET not in resp.text + caplog.text


@pytest.mark.parametrize(
    "git",
    [
        None,
        {"branch_name": "b", "existing_worktree": True},
        {"branch_name": "b", "existing_branch": True},
    ],
    ids=["no-git", "existing-worktree", "existing-branch"],
)
async def test_copy_and_setup_require_a_new_worktree(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    git: dict[str, Any] | None,
) -> None:
    """copy/setup without a brand-new worktree is a 422, not a silent no-op."""
    register_worktree_host()
    agent = await create_test_agent(client, name="setup-nogit-agent")
    body: dict[str, Any] = {
        "agent_id": agent["id"],
        "host_id": _HOST_ID,
        "workspace": _SOURCE_REPO,
        "setup": "echo hi",
    }
    if git is not None:
        body["git"] = git

    resp = await client.post("/v1/sessions", json=body)

    assert resp.status_code == 422, resp.text


async def test_create_without_new_fields_is_unchanged(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """A create that uses none of env/copy/setup sends no new frame keys and returns none."""
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="plain-agent")

    resp = await _create_git_session(client, agent["id"], {"branch_name": "plain"})

    assert resp.status_code == 201, resp.text
    frame = cap.create[0]
    assert (frame.copy, frame.setup, frame.setup_env) == ((), None, None)
    body = resp.json()
    assert body.get("env_keys") is None and body.get("worktree_setup") is None
    assert body.get("hook_count") is None
    assert not any(key.startswith("omnigent.worktree.setup") for key in body["labels"])


_HOOK_SECRET = "./guard.sh --token hunter3-hook-secret"


async def _create_hooks_agent(client: httpx.AsyncClient, name: str) -> dict[str, Any]:
    """An agent whose harness is in none of the hook families, so every hook is accepted."""
    return await create_test_agent(
        client, name=name, executor={"type": "omnigent", "config": {"harness": "openai-agents"}}
    )


_HOOKS = [
    {"harness": "claude", "event": "PreToolUse", "matcher": "Bash", "command": _HOOK_SECRET},
    {"harness": "codex", "event": "Stop", "command": _HOOK_SECRET, "timeout_s": 30},
    {"harness": "cursor", "event": "beforeShellExecution", "command": _HOOK_SECRET},
]


async def test_create_with_hooks_persists_hides_commands_and_reaches_every_launch(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    app: FastAPI,
    db_uri: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Hooks for every harness are stored, only counted in replies, and sent on every launch.

    Catches hooks dropped before the launch frame (the harness never gets them),
    hooks for another harness rejected instead of ignored, or a command echoed
    in a create/GET/list response or a log line.
    """
    cap = register_worktree_host()
    agent = await _create_hooks_agent(client, "hooks-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "hooks": _HOOKS,
        },
    )
    assert resp.status_code == 201, resp.text
    session_id = resp.json()["id"]
    assert resp.json()["hook_count"] == 3

    store = SqlAlchemyConversationStore(db_uri)
    host_conn = app.state.host_registry.get(_HOST_ID)
    for _ in range(2):
        conv = store.get_conversation(session_id)
        assert conv is not None
        await _launch_runner_on_host_impl(conv, store, app.state.host_registry, host_conn)
    assert len(cap.launches) == 2
    for launch in cap.launches:
        assert launch.session_hooks is not None
        assert [(hook["harness"], hook["event"]) for hook in launch.session_hooks] == [
            ("claude", "PreToolUse"),
            ("codex", "Stop"),
            ("cursor", "beforeShellExecution"),
        ]
        assert launch.session_hooks[0]["matcher"] == "Bash"
        assert launch.session_hooks[1]["timeout_s"] == 30

    for text in (
        resp.text,
        (await client.get(f"/v1/sessions/{session_id}")).text,
        (await client.get("/v1/sessions")).text,
        caplog.text,
    ):
        assert "hunter3-hook-secret" not in text


@pytest.mark.parametrize(
    ("hooks", "message"),
    [
        (
            [{"harness": "claude", "event": "preToolUse", "command": "x"}],
            "unknown claude hook event",
        ),
        (
            [{"harness": "cursor", "event": "PreToolUse", "command": "x"}],
            "unknown cursor hook event",
        ),
        (
            [{"harness": "codex", "event": "Notification", "command": "x"}],
            "unknown codex hook event",
        ),
        ([{"harness": "claude", "event": "Stop", "command": "x"}] * 101, "at most 100"),
        ([{"harness": "claude", "event": "Stop", "command": "x" * (8 * 1024 + 1)}], "8192 bytes"),
        ([{"harness": "claude", "event": "Stop", "command": "x" * 8000}] * 9, "JSON-encoded"),
        ([{"harness": "claude", "event": "Stop", "command": "x", "timeout_s": 0}], "1-600"),
        ([{"harness": "claude", "event": "Stop", "command": "x", "timeout_s": 601}], "1-600"),
        ([{"harness": "claude", "event": "Stop", "command": "  "}], "non-empty"),
    ],
    ids=[
        "claude-camelcase",
        "cursor-pascalcase",
        "codex-unknown",
        "too-many",
        "command-too-big",
        "total",
        "timeout-zero",
        "timeout-over",
        "blank-command",
    ],
)
async def test_create_rejects_invalid_hooks_with_400_before_any_worktree(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    hooks: list[dict[str, Any]],
    message: str,
) -> None:
    """An invalid hook is a 400 naming the problem, before a worktree or session exists."""
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="hooks-bad-agent")

    resp = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "hooks-bad"},
            "hooks": hooks,
        },
    )

    assert resp.status_code == 400, resp.text
    assert message in resp.json()["error"]["message"]
    assert cap.create == []


async def test_hooks_require_a_host(client: httpx.AsyncClient) -> None:
    """Hooks reach the harness only through a host launch, so a host-less create is a 400."""
    agent = await create_test_agent(client, name="hooks-nohost-agent")

    resp = await client.post("/v1/sessions", json={"agent_id": agent["id"], "hooks": _HOOKS})

    assert resp.status_code == 400, resp.text
    assert "hooks require host_id" in resp.json()["error"]["message"]


@pytest.mark.parametrize(
    ("headers", "extra"),
    [
        ({"X-Omnigent-Runner-Tunnel-Token": "tok"}, {}),
        ({}, {"parent_session_id": "conv_parent"}),
    ],
    ids=["runner-token", "child-session"],
)
async def test_agents_and_runners_cannot_set_hooks(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    headers: dict[str, str],
    extra: dict[str, Any],
) -> None:
    """Hooks from a runner or an agent-created child are a 403, before anything is created.

    Catches an agent (sys_session_create / sys_session_send run through the
    runner) planting a hook command that runs with the user's privileges.
    """
    cap = register_worktree_host()
    agent = await create_test_agent(client, name="hooks-agent-caller")

    resp = await client.post(
        "/v1/sessions",
        headers=headers,
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "hooks-403"},
            "hooks": _HOOKS,
            **extra,
        },
    )

    assert resp.status_code == 403, resp.text
    assert "hunter3-hook-secret" not in resp.text
    assert cap.create == []


async def test_orchestration_source_cannot_set_hooks(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    app: FastAPI,
) -> None:
    """An agent-created independent session (orchestration header) cannot carry hooks."""
    from types import SimpleNamespace

    from omnigent.server.routes.sessions import routes_core

    cap = register_worktree_host()
    # Keep the create on the independent-session path, past sibling placement.
    monkeypatch.setattr(app.state, "feature_flags", SimpleNamespace(enabled=lambda _flag: False))
    monkeypatch.setattr(
        routes_core,
        "require_orchestration_source",
        lambda *_: SimpleNamespace(id="conv_src", labels={}, project_id=None, host_id=_HOST_ID),
    )
    monkeypatch.setattr(
        routes_core,
        "routing_host_session",
        lambda *_: SimpleNamespace(host_id=_HOST_ID, workspace=_SOURCE_REPO),
    )
    agent = await create_test_agent(client, name="hooks-orch-agent")

    resp = await client.post(
        "/v1/sessions",
        headers={"X-Omnigent-Orchestration-Source": "conv_src"},
        json={"agent_id": agent["id"], "hooks": _HOOKS},
    )

    assert resp.status_code == 403, resp.text
    assert cap.create == []


async def test_request_validation_errors_never_echo_hook_commands(
    client: httpx.AsyncClient,
) -> None:
    """A 422 from body validation masks hooks, which pydantic otherwise echoes in ``input``."""
    body = {
        "agent_id": "ag_x",
        "host_id": _HOST_ID,
        "hooks": [{"harness": "vim", "event": "Stop", "command": _HOOK_SECRET}],
    }

    resp = await client.post("/v1/sessions", json=body)

    assert resp.status_code == 422, resp.text
    assert "hunter3-hook-secret" not in resp.text


async def test_old_host_refuses_hooks(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    app: FastAPI,
    db_uri: str,
) -> None:
    """Hooks on a host that would drop them fail 409 at create and at relaunch."""
    old = [cap for cap in HOST_CAPABILITIES if cap != CAP_SESSION_HOOKS]
    register_worktree_host(capabilities=old)
    agent = await _create_hooks_agent(client, "old-host-hooks-agent")
    body = {
        "agent_id": agent["id"],
        "host_id": _HOST_ID,
        "workspace": _SOURCE_REPO,
        "hooks": _HOOKS,
    }

    resp = await client.post("/v1/sessions", json=body)
    assert resp.status_code == 409, resp.text
    assert "hunter3-hook-secret" not in resp.text

    register_worktree_host()
    resp = await client.post("/v1/sessions", json=body)
    assert resp.status_code == 201, resp.text
    cap = register_worktree_host(capabilities=old)
    store = SqlAlchemyConversationStore(db_uri)
    conv = store.get_conversation(resp.json()["id"])
    assert conv is not None
    with pytest.raises(OmnigentError, match="too old"):
        await _launch_runner_on_host_impl(
            conv, store, app.state.host_registry, app.state.host_registry.get(_HOST_ID)
        )
    assert cap.launches == []


@pytest.mark.parametrize("sdk_harness", ["codex", "cursor"])
async def test_hooks_for_the_agents_own_family_on_a_harness_that_skips_them_are_a_400(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    sdk_harness: str,
) -> None:
    """Own-family hooks on the Codex or Cursor SDK are refused; other families' are ignored.

    Catches a guard hook answered 2xx but never run (fail-open), Cursor SDK
    hooks accepted and then merged into the workspace's shared hooks.json
    (every Cursor process there would run them), the limits route advertising
    such a harness as applying hooks (Smart Routing would count them applied),
    and the opposite: a per-repo hook list refused because it names other CLIs.
    """
    cap = register_worktree_host()
    agent = await create_test_agent(
        client,
        name=f"hooks-{sdk_harness}-sdk-agent",
        executor={"type": "omnigent", "config": {"harness": sdk_harness}},
    )
    body = {"agent_id": agent["id"], "host_id": _HOST_ID, "workspace": _SOURCE_REPO}

    refused = await client.post("/v1/sessions", json={**body, "hooks": _HOOKS})
    other_families = [hook for hook in _HOOKS if hook["harness"] != sdk_harness]
    accepted = await client.post("/v1/sessions", json={**body, "hooks": other_families})
    limits = (await client.get("/v1/session-hooks/limits")).json()

    assert refused.status_code == 400, refused.text
    assert refused.json()["error"]["message"] == (
        f"hooks are not supported for this agent's harness ({sdk_harness})"
    )
    assert sdk_harness not in limits["applying_harnesses"]
    assert "hunter3-hook-secret" not in refused.text
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["hook_count"] == 2
    assert len(cap.launches) <= 1


async def test_setup_secret_is_withheld_in_create_response(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    tmp_path: Path,
) -> None:
    """A short session secret echoed by setup never appears in the create response."""
    register_worktree_host(execute_setup_at=tmp_path)
    agent = await create_test_agent(client, name="private-setup")
    response = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
            "git": {"branch_name": "feature/private"},
            "setup": 'echo "$PIN"',
            "env": {"PIN": "123"},
        },
    )
    assert response.status_code == 201, response.text
    assert "123" not in response.text
    report = response.json()["worktree_setup"]
    assert report.get("setup_output_tail") is None
    assert "withheld" in report["setup_output_note"].lower()


@pytest.mark.parametrize("placement", ["child", "same_host"])
@pytest.mark.parametrize("related", [False, True])
async def test_explicit_related_workspace_is_checked_on_host(
    placement: str,
    related: bool,
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
    app: FastAPI,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    db_uri: str,
) -> None:
    """Both create routes reject unrelated directories and accept a linked worktree."""
    from omnigent.host.git_worktree import create_worktree
    from omnigent.server.routes.sessions import routes_core
    from tests.host.test_git_worktree import _git

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    (repo / "file").write_text("content")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "initial")
    linked = Path(create_worktree(repo_path=str(repo), branch_name="feature/linked").worktree_path)
    unrelated = tmp_path / "unrelated"
    unrelated.mkdir()
    workspace = str(linked if related else unrelated)
    register_worktree_host()
    agent = await create_test_agent(client, name="workspace-agent")
    parent = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": str(repo),
        },
    )
    assert parent.status_code == 201, parent.text
    parent_id = parent.json()["id"]
    headers = {}
    body = {"agent_id": agent["id"], "workspace": workspace}
    if placement == "child":
        body["parent_session_id"] = parent_id
    else:
        monkeypatch.setattr(
            app.state, "feature_flags", SimpleNamespace(enabled=lambda _flag: False)
        )
        monkeypatch.setattr(
            routes_core,
            "require_orchestration_source",
            lambda *_: SqlAlchemyConversationStore(db_uri).get_conversation(parent_id),
        )
        headers["X-Omnigent-Orchestration-Source"] = parent_id
        body["host_type"] = "external"
    route = "/v1/sessions/orchestrated" if placement == "same_host" else "/v1/sessions"
    response = await client.post(route, headers=headers, json=body)
    assert response.status_code == (201 if related else 400), response.text


async def test_child_workspace_rejects_old_host_without_containment_reply(
    register_worktree_host: RegisterHost,
    client: httpx.AsyncClient,
) -> None:
    """Old hosts cannot silently bypass the workspace containment check."""
    register_worktree_host(related_supported=False)
    agent = await create_test_agent(client, name="old-host-workspace")
    parent = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "host_id": _HOST_ID,
            "workspace": _SOURCE_REPO,
        },
    )
    assert parent.status_code == 201, parent.text
    response = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "parent_session_id": parent.json()["id"],
            "workspace": _SOURCE_REPO,
        },
    )
    assert response.status_code == 400, response.text
