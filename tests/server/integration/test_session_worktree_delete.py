"""
Integration tests for opt-in git worktree cleanup on session delete.

Drives ``DELETE /v1/sessions/{id}`` through the full app with a fake
host registered in ``app.state.host_registry``. Verifies the
``?delete_branch`` flag gates whether a ``host.remove_worktree`` frame
is sent, and that the stored worktree path + branch (not request input)
are used. See designs/SESSION_GIT_WORKTREE.md.
"""

from __future__ import annotations

import asyncio
import functools
import json
import os
import shutil
import subprocess
from collections.abc import AsyncIterator, Iterator
from dataclasses import asdict
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import jsonschema
import pytest
import pytest_asyncio
from fastapi import FastAPI

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.host import worktree_setup
from omnigent.host.frames import (
    CAP_ARCHIVE_SCRIPT,
    HostHelloFrame,
    HostListWorktreesFrame,
    HostRemoveWorktreeFrame,
    HostRunArchiveScriptFrame,
    HostStatFrame,
    HostWorktreeRemovalRisksFrame,
    decode_host_frame,
)
from omnigent.host.git_worktree import (
    WorktreeError,
    create_worktree,
    list_worktrees,
    remove_worktree,
)
from omnigent.server.auth import RESERVED_USER_LOCAL
from omnigent.server.routes import sessions as _sessions_facade
from omnigent.server.routes._host_worktree import (
    WORKTREE_ROOT_LABEL_KEY,
    worktree_root_fingerprint,
)
from omnigent.server.routes._sessions import orchestration as _sessions_orchestration
from omnigent.server.routes._workspace_validation import WorkspaceValidationError
from omnigent.stores.conversation_store.sqlalchemy_store import (
    SqlAlchemyConversationStore,
)
from omnigent.stores.host_store import HostStore
from tests.host.test_git_worktree import _branch_exists, _git
from tests.server.helpers import create_test_session

pytestmark = pytest.mark.asyncio

_HOST_ID = "a65b7d8e4613a95946c9134383308ac7"


@pytest.fixture(autouse=True)
def _immediate_archive_cleanup() -> Iterator[None]:
    with patch.object(_sessions_facade, "_ARCHIVE_STOP_UNDO_GRACE_S", 0.0):
        yield


async def _finish_archive(session_id: str) -> None:
    task = _sessions_orchestration._pending_archive_stops.get(session_id)
    if task is not None:
        await task
    else:
        await asyncio.gather(*list(_sessions_orchestration._detached_stop_tasks))


def _cleanup_labels(db_uri: str, session_id: str) -> dict[str, str]:
    conv = SqlAlchemyConversationStore(db_uri).get_conversation(session_id)
    assert conv is not None
    return conv.labels


class _FakeWebSocket:
    """Minimal WebSocket stand-in (the registry only enqueues)."""

    async def send_text(self, data: str) -> None:
        """No-op send — frames flow through the outbound queue.

        :param data: JSON-encoded frame text (ignored).
        """


async def _register_fake_host(
    app: FastAPI,
    db_uri: str,
    *,
    worktree_path: str | None = None,
    risks: dict[str, object] | None = None,
    branch_delete_error: bool = False,
    capabilities: list[str] | None = None,
) -> list[HostRemoveWorktreeFrame]:
    """Register a fake host and start a drain that captures remove frames.

    :param app: The app whose ``host_registry`` to register into.
    :param db_uri: DB URI so the host row (FK target) can be upserted.
    :param worktree_path: Optional root returned by the host's worktree listing.
    :param capabilities: Hello capabilities; with ``CAP_ARCHIVE_SCRIPT`` the host
        runs archive scripts for real.
    :returns: A list that accumulates every ``HostRemoveWorktreeFrame``
        the server sends to this host.
    """
    # Upsert the host row so the conversation's host_id FK resolves.
    HostStore(db_uri).upsert_on_connect(_HOST_ID, "wt-host", RESERVED_USER_LOCAL)
    registry = app.state.host_registry
    conn = registry.register(
        host_id=_HOST_ID,
        ws=_FakeWebSocket(),  # type: ignore[arg-type] — duck-typed
        hello=HostHelloFrame(
            version="0.1.0-test",
            frame_protocol_version=1,
            name="wt-host",
            capabilities=list(capabilities or []),
        ),
        owner=RESERVED_USER_LOCAL,
    )
    captured: list[HostRemoveWorktreeFrame] = []

    async def _drain() -> None:
        """Capture remove-worktree frames and reply ok."""
        while True:
            frame_text = await conn.outbound_queue.get()
            if frame_text is None:
                return
            frame = decode_host_frame(frame_text.data)
            if isinstance(frame, HostRunArchiveScriptFrame):
                report = await asyncio.to_thread(
                    worktree_setup.run_archive_script, frame=frame, host_environment=os.environ
                )
                fut = conn.pending_remove_worktrees.pop(frame.request_id, None)
                if fut is not None and not fut.done():
                    fut.set_result({"status": "ok", "error": json.dumps(report)})
            elif isinstance(frame, HostWorktreeRemovalRisksFrame):
                fut = conn.pending_remove_worktrees.pop(frame.request_id, None)
                if fut is not None and not fut.done():
                    fut.set_result(
                        {
                            "status": "ok",
                            "error": json.dumps(
                                {
                                    **(
                                        risks
                                        or {"dirty": 0, "unpushed": 0, "branch": "feature/login"}
                                    ),
                                    "guarded_remove": True,
                                }
                            ),
                        }
                    )
            elif isinstance(frame, HostRemoveWorktreeFrame):
                captured.append(frame)
                fut = conn.pending_remove_worktrees.pop(frame.request_id, None)
                if fut is not None and not fut.done():
                    fut.set_result(
                        {
                            "status": "failed" if branch_delete_error else "ok",
                            "error": "branch deletion failed" if branch_delete_error else None,
                            "worktree_removed": branch_delete_error,
                        }
                    )
            elif isinstance(frame, HostStatFrame):
                fut = conn.pending_stats.pop(frame.request_id, None)
                if fut is not None and not fut.done():
                    fut.set_result(
                        {
                            "status": "ok",
                            "exists": True,
                            "type": "directory",
                            "canonical_path": os.path.realpath(frame.path),
                            "error": None,
                        }
                    )
            elif isinstance(frame, HostListWorktreesFrame):
                fut = conn.pending_list_worktrees.pop(frame.request_id, None)
                if fut is not None and not fut.done():
                    fut.set_result(
                        {
                            "status": "ok",
                            "worktrees": [
                                {
                                    "path": worktree_path or _WORKTREE_PATH,
                                    "branch": "feature/login",
                                    "is_main": False,
                                }
                            ],
                        }
                    )

    task = asyncio.create_task(_drain())
    # Stash so the caller can stop the drain on teardown.
    conn._drain_task_for_test = task  # type: ignore[attr-defined]
    return captured


_WORKTREE_PATH = "/Users/alice/myrepo-worktrees/feature-login"


def _make_worktree_conversation(
    db_uri: str,
    workspace: str = _WORKTREE_PATH,
    worktree_root: str | None = _WORKTREE_PATH,
    agent_id: str | None = None,
    session_env: dict[str, str] | None = None,
) -> str:
    """Create a session row that looks like a server-created worktree.

    :param db_uri: DB URI for the conversation store.
    :param workspace: Worktree path to record; defaults to the shared
        fixture path so two calls produce two sessions in one directory.
    :param worktree_root: Recorded cleanup root, or None for a legacy session.
    :param session_env: Session environment variables (secrets).
    :returns: The new conversation id.
    """
    conv_store = SqlAlchemyConversationStore(db_uri)
    conv = conv_store.create_conversation(
        agent_id=agent_id,
        host_id=_HOST_ID,
        workspace=workspace,
        git_branch="feature/login",
        session_env=session_env,
        labels=(
            {WORKTREE_ROOT_LABEL_KEY: worktree_root_fingerprint(worktree_root)}
            if worktree_root is not None
            else None
        ),
    )
    return conv.id


@pytest.mark.parametrize("delete_branch", [False, True])
async def test_archive_guard_preserves_unsaved_work_and_force_deletes(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str, delete_branch: bool
) -> None:
    """An archive must not destroy unpushed commits without explicit force."""
    captured = await _register_fake_host(app, db_uri)
    seed = await create_test_session(client, name="archive-worktree-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    risks = {"dirty": 0 if delete_branch else 1, "unpushed": 1, "branch": "feature/login"}
    with (
        patch(
            "omnigent.server.routes._host_worktree.worktree_removal_risks_on_host",
            new=AsyncMock(return_value=risks),
        ),
        patch("omnigent.server.routes.sessions._best_effort_stop", new=AsyncMock()) as stop,
    ):
        response = await client.patch(
            f"/v1/sessions/{conv_id}",
            json={"archived": True, "delete_worktree": True, "delete_branch": delete_branch},
        )
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "WORKTREE_HAS_UNSAVED_WORK"
        assert response.json()["detail"]["dirty"] == risks["dirty"]
        assert response.json()["detail"]["unpushed"] == 1
        conv = SqlAlchemyConversationStore(db_uri).get_conversation(conv_id)
        assert conv is not None and not conv.archived
        assert captured == []
        stop.assert_not_awaited()
        response = await client.patch(
            f"/v1/sessions/{conv_id}",
            json={
                "archived": True,
                "delete_worktree": True,
                "delete_branch": delete_branch,
                "force": True,
            },
        )
        await _finish_archive(conv_id)
    assert response.status_code == 200, response.text
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup"] == "removed"
    assert captured[0].delete_branch is delete_branch


async def test_archive_guard_refuses_offline_host(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """An offline host cannot verify that work is safe to remove."""
    HostStore(db_uri).upsert_on_connect(_HOST_ID, "wt-host", RESERVED_USER_LOCAL)
    conv_id = _make_worktree_conversation(db_uri)
    response = await client.patch(
        f"/v1/sessions/{conv_id}", json={"archived": True, "delete_worktree": True}
    )
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "HOST_OFFLINE"
    conv = SqlAlchemyConversationStore(db_uri).get_conversation(conv_id)
    assert conv is not None and not conv.archived


async def test_archive_force_reports_offline_cleanup_skip(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """Forced archive reports that an offline host kept its worktree."""
    HostStore(db_uri).upsert_on_connect(_HOST_ID, "wt-host", RESERVED_USER_LOCAL)
    seed = await create_test_session(client, name="archive-offline-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={"archived": True, "delete_worktree": True, "force": True},
    )
    await _finish_archive(conv_id)
    assert response.status_code == 200
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup"] == "skipped"
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup_reason"] == "host_offline"


async def test_rearchive_clears_earlier_cleanup_outcome_and_stamps_generation(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """A client polling labels after a re-archive must never read the earlier
    archive's outcome as this one's; the new outcome names its generation."""
    captured = await _register_fake_host(app, db_uri)
    seed = await create_test_session(client, name="rearchive-labels-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    SqlAlchemyConversationStore(db_uri).set_labels(
        conv_id,
        {
            "omnigent.worktree.cleanup": "skipped",
            "omnigent.worktree.cleanup_reason": "shared_workspace",
        },
    )
    assert (await client.patch(f"/v1/sessions/{conv_id}", json={"archived": False})).is_success

    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={"archived": True, "delete_worktree": True, "force": True},
    )
    assert response.status_code == 200, response.text
    generation = response.json()["labels"]["omnigent.archive.generation"]
    stale = {key for key in response.json()["labels"] if key.startswith("omnigent.worktree.")}
    assert stale == set(), "the PATCH answer carries the earlier archive's outcome"
    await _finish_archive(conv_id)
    labels = _cleanup_labels(db_uri, conv_id)
    assert len(captured) == 1
    assert labels["omnigent.worktree.cleanup"] == "removed"
    assert "omnigent.worktree.cleanup_reason" in labels
    assert labels["omnigent.worktree.cleanup_generation"] == generation


async def test_archive_does_not_send_unforced_removal_to_old_host(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """An old host must never receive a removal it would force."""
    captured = await _register_fake_host(app, db_uri)
    seed = await create_test_session(client, name="old-host-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    old_reply = {"dirty": 0, "unpushed": 0, "branch": "feature/login"}
    with patch(
        "omnigent.server.routes._host_worktree.worktree_removal_risks_on_host",
        new=AsyncMock(return_value=old_reply),
    ):
        response = await client.patch(
            f"/v1/sessions/{conv_id}", json={"archived": True, "delete_worktree": True}
        )
        await _finish_archive(conv_id)
    assert response.status_code == 200
    assert captured == []
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup_reason"] == "unsafe_host"


async def test_archive_clean_worktree_deletes_branch_without_force(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """Clean worktrees and remotely reachable branches can be removed normally."""
    captured = await _register_fake_host(app, db_uri)
    seed = await create_test_session(client, name="archive-clean-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={
            "archived": True,
            "delete_worktree": True,
            "delete_branch": True,
        },
    )
    await _finish_archive(conv_id)
    assert response.status_code == 200, response.text
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup"] == "removed"
    assert captured[0].delete_branch is True


async def test_archive_worktree_undo_keeps_directory_and_runner(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    tmp_path: Path,
    real_host_repo: tuple[Path, Path],
) -> None:
    """Undo during the grace period must cancel the stop, the archive script and removal."""
    _repo, worktree_path = real_host_repo
    captured = await _register_fake_host(
        app, db_uri, worktree_path=str(worktree_path), capabilities=[CAP_ARCHIVE_SCRIPT]
    )
    seed = await create_test_session(client, name="archive-undo-seed")
    conv_id = _make_worktree_conversation(
        db_uri,
        workspace=str(worktree_path),
        worktree_root=str(worktree_path),
        agent_id=seed["agent_id"],
    )
    marker = tmp_path / "archive-marker"

    async def wait_for_undo(_seconds: float) -> None:
        await asyncio.Event().wait()

    with (
        patch.object(_sessions_orchestration, "_wait_archive_grace", new=wait_for_undo),
        patch.object(_sessions_facade, "_best_effort_stop", new=AsyncMock()) as stop,
    ):
        response = await client.patch(
            f"/v1/sessions/{conv_id}",
            json={
                "archived": True,
                "delete_worktree": True,
                "archive_script": f'touch "{marker}"',
            },
        )
        assert response.status_code == 200
        task = _sessions_orchestration._pending_archive_stops[conv_id]
        undo = await client.patch(f"/v1/sessions/{conv_id}", json={"archived": False})
        assert undo.status_code == 200
        await asyncio.gather(task, return_exceptions=True)
    assert worktree_path.is_dir()
    assert captured == []
    stop.assert_not_awaited()
    assert not marker.exists(), "an Undo during the grace must not run the archive script"
    labels = _cleanup_labels(db_uri, conv_id)
    assert "omnigent.worktree.cleanup" not in labels
    assert "omnigent.worktree.archive_script" not in labels


async def test_archive_keeps_work_created_during_stop(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """Work appearing after preflight must not be deleted during teardown."""
    captured = await _register_fake_host(app, db_uri)
    seed = await create_test_session(client, name="archive-race-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    with patch(
        "omnigent.server.routes._host_worktree.worktree_removal_risks_on_host",
        new=AsyncMock(side_effect=[{"dirty": 0, "unpushed": 0}, {"dirty": 1, "unpushed": 0}]),
    ):
        response = await client.patch(
            f"/v1/sessions/{conv_id}", json={"archived": True, "delete_worktree": True}
        )
        await _finish_archive(conv_id)
    assert response.status_code == 200
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup"] == "skipped"
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup_reason"] == "unsaved_work"
    assert captured == []


async def test_archive_reports_branch_failure_after_worktree_removal(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """A branch deletion error must not claim the removed directory still exists."""
    await _register_fake_host(app, db_uri, branch_delete_error=True)
    seed = await create_test_session(client, name="archive-branch-error-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={
            "archived": True,
            "delete_worktree": True,
            "delete_branch": True,
        },
    )
    await _finish_archive(conv_id)
    assert response.status_code == 200
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup"] == "removed"
    assert (
        "branch deletion failed"
        in _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup_reason"]
    )


@pytest.mark.parametrize("skip_reason", ["shared_workspace", "root_mismatch"])
async def test_archive_reports_existing_cleanup_skip(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str, skip_reason: str
) -> None:
    """Archiving must preserve shared or repurposed worktrees and report why."""
    captured = await _register_fake_host(app, db_uri)
    seed = await create_test_session(client, name="archive-skip-seed")
    root = "/different-root" if skip_reason == "root_mismatch" else _WORKTREE_PATH
    conv_id = _make_worktree_conversation(db_uri, worktree_root=root, agent_id=seed["agent_id"])
    if skip_reason == "shared_workspace":
        _make_worktree_conversation(db_uri)
    response = await client.patch(
        f"/v1/sessions/{conv_id}", json={"archived": True, "delete_worktree": True}
    )
    await _finish_archive(conv_id)
    assert response.status_code == 200
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup"] == "skipped"
    assert _cleanup_labels(db_uri, conv_id)["omnigent.worktree.cleanup_reason"] == skip_reason
    assert captured == []


async def test_delete_guard_preserves_unsaved_work_and_session(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """Permanent deletion must not stop or delete a session with unsaved work."""
    captured = await _register_fake_host(
        app, db_uri, risks={"dirty": 2, "unpushed": 1, "branch": "feature/login"}
    )
    seed = await create_test_session(client, name="delete-guard-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    with patch(
        "omnigent.server.routes.sessions.routes_events._best_effort_stop", new=AsyncMock()
    ) as stop:
        response = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "WORKTREE_HAS_UNSAVED_WORK"
        assert response.json()["detail"]["dirty"] == 2
        assert SqlAlchemyConversationStore(db_uri).get_conversation(conv_id) is not None
        stop.assert_not_awaited()
    assert captured == []
    forced = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true&force=true")
    assert forced.status_code == 200
    assert len(captured) == 1 and captured[0].force is True


@pytest.mark.parametrize("change", ["undone", "rearchived", "session_attached"])
async def test_archive_cleanup_rechecks_after_its_last_await(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str, change: str
) -> None:
    """A forced removal must not follow an Undo, a newer archive or a new sharer
    that arrives while the host is still listing worktrees."""
    captured = await _register_fake_host(app, db_uri)
    seed = await create_test_session(client, name="archive-recheck-seed")
    conv_id = _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
    store = SqlAlchemyConversationStore(db_uri)

    async def change_during_listing(**_: object) -> list[dict[str, object]]:
        if change == "undone":
            store.update_conversation_with_changes(conv_id, archived=False)
        elif change == "rearchived":
            store.set_labels(conv_id, {"omnigent.archive.generation": "newer"})
        else:
            _make_worktree_conversation(db_uri, agent_id=seed["agent_id"])
        return [{"path": _WORKTREE_PATH, "branch": "feature/login", "is_main": False}]

    with patch(
        "omnigent.server.routes._host_worktree.list_worktrees_on_host",
        new=change_during_listing,
    ):
        response = await client.patch(
            f"/v1/sessions/{conv_id}",
            json={"archived": True, "delete_worktree": True, "force": True},
        )
        await _finish_archive(conv_id)

    assert response.status_code == 200, response.text
    assert captured == []
    labels = _cleanup_labels(db_uri, conv_id)
    if change == "session_attached":
        assert labels["omnigent.worktree.cleanup_reason"] == "shared_workspace"
    else:
        assert "omnigent.worktree.cleanup" not in labels


async def test_delete_with_flag_sends_remove_worktree(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    ``?delete_branch=true`` on a worktree session sends a
    host.remove_worktree frame carrying the stored path + branch.

    If no frame is captured, the delete-flow gate or the proxy call
    is broken and the user's checkbox would silently do nothing. The
    path/branch assertions prove the server uses the *stored* values
    (not request input), which is the multi-user-safe contract.
    """
    captured = await _register_fake_host(app, db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    resp = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
    assert resp.status_code == 200

    # Exactly one remove frame, with the stored worktree path/branch
    # and delete_branch=True (the box was checked).
    assert len(captured) == 1, (
        f"Expected exactly one host.remove_worktree frame, got {len(captured)}. "
        "0 means the delete-flow cleanup gate didn't fire; >1 means it fired twice."
    )
    frame = captured[0]
    assert frame.worktree_path == "/Users/alice/myrepo-worktrees/feature-login"
    assert frame.branch == "feature/login"
    assert frame.delete_branch is True


async def test_delete_without_flag_sends_no_remove_worktree(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    Deleting a worktree session WITHOUT the flag leaves the worktree
    alone — no host.remove_worktree frame is sent.

    If a frame is captured here, the cleanup is happening
    unconditionally and would destroy worktrees/branches the user
    never asked to remove.
    """
    captured = await _register_fake_host(app, db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    resp = await client.delete(f"/v1/sessions/{conv_id}")
    assert resp.status_code == 200
    # Default is delete_branch=false → no cleanup.
    assert captured == []


@pytest.mark.parametrize(
    ("first_subdir", "second_subdir"),
    [("", ""), ("/web", ""), ("", "/web"), ("/web", "/packages/app")],
)
async def test_delete_shared_worktree_keeps_it_until_the_last_session(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    first_subdir: str,
    second_subdir: str,
) -> None:
    """
    Two sessions in one worktree: deleting the first leaves the directory,
    deleting the last removes it.

    A fork reusing the source's worktree, or two sessions attached to the
    same existing one, both run in the same cwd. If the first delete
    removed it, the survivor's runner would be left on a deleted
    directory and stop responding.
    """
    captured = await _register_fake_host(app, db_uri)
    first = _make_worktree_conversation(db_uri, _WORKTREE_PATH + first_subdir)
    second = _make_worktree_conversation(db_uri, _WORKTREE_PATH + second_subdir)
    assert first != second

    resp = await client.delete(f"/v1/sessions/{first}?delete_branch=true")
    assert resp.status_code == 200
    assert captured == [], (
        "worktree removed while another live session still runs there — "
        "that session's runner is now on a deleted directory"
    )

    resp = await client.delete(f"/v1/sessions/{second}?delete_branch=true")
    assert resp.status_code == 200
    assert len(captured) == 1, "the last session out must remove the worktree"
    assert captured[0].worktree_path == _WORKTREE_PATH
    assert captured[0].delete_branch is True


async def test_delete_preserves_worktree_shared_with_archived_session(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    Archived sessions retain their workspace so they can be restored.
    """
    captured = await _register_fake_host(app, db_uri)
    conv_store = SqlAlchemyConversationStore(db_uri)
    archived = _make_worktree_conversation(db_uri)
    conv_store.update_conversation(archived, archived=True)
    live = _make_worktree_conversation(db_uri)

    resp = await client.delete(f"/v1/sessions/{live}?delete_branch=true")
    assert resp.status_code == 200
    assert captured == [], "restoring an archived session must retain its files"
    assert conv_store.get_conversation(archived).host_id == _HOST_ID


def test_has_other_live_session_in_workspace(db_uri: str) -> None:
    """The store gate itself: other live sessions count, self and archived
    sessions don't, and a different path never does."""
    conv_store = SqlAlchemyConversationStore(db_uri)
    mine = _make_worktree_conversation(db_uri)

    # Alone in the directory.
    assert not conv_store.has_other_live_session_in_workspace(
        host_id=_HOST_ID, workspace=_WORKTREE_PATH, exclude_conversation_id=mine
    )

    # A fork reusing the directory — visible from either side.
    theirs = _make_worktree_conversation(db_uri)
    for viewer in (mine, theirs):
        assert conv_store.has_other_live_session_in_workspace(
            host_id=_HOST_ID, workspace=_WORKTREE_PATH, exclude_conversation_id=viewer
        )

    # Archiving the other one frees the directory.
    conv_store.update_conversation(theirs, archived=True)
    assert not conv_store.has_other_live_session_in_workspace(
        host_id=_HOST_ID, workspace=_WORKTREE_PATH, exclude_conversation_id=mine
    )

    # A different path, and a different host, never count.
    assert not conv_store.has_other_live_session_in_workspace(
        host_id=_HOST_ID, workspace="/Users/alice/elsewhere", exclude_conversation_id=mine
    )
    assert not conv_store.has_other_live_session_in_workspace(
        host_id="b" * 32, workspace=_WORKTREE_PATH, exclude_conversation_id=mine
    )


def test_has_other_live_session_answers_in_use_past_the_scan_bound(db_uri: str) -> None:
    """More sharers than the scan bound answers "in use" without checking
    archived state — the safe direction, since a wrong "free" deletes a
    directory a running session is sitting in."""
    from omnigent.stores.conversation_store import sqlalchemy_store

    conv_store = SqlAlchemyConversationStore(db_uri)
    mine = _make_worktree_conversation(db_uri)
    others = [
        _make_worktree_conversation(db_uri)
        for _ in range(sqlalchemy_store._WORKSPACE_SHARER_SCAN_LIMIT + 1)
    ]
    # Archived to the last one: the bound short-circuits before archived state
    # is consulted, so the answer is still "in use".
    for cid in others:
        conv_store.update_conversation(cid, archived=True)

    assert conv_store.has_other_live_session_in_workspace(
        host_id=_HOST_ID, workspace=_WORKTREE_PATH, exclude_conversation_id=mine
    )


def test_shared_worktree_check_stays_cheap(db_uri: str) -> None:
    """
    The gate's cost, which the delete path is sensitive to: one query when
    nothing else is in the directory, and a second only when it really is
    shared.

    A regression here is invisible behaviourally — the delete still returns
    the right answer, just slower on every session delete.
    """
    from sqlalchemy import event

    conv_store = SqlAlchemyConversationStore(db_uri)
    mine = _make_worktree_conversation(db_uri)

    statements: list[str] = []
    for engine in {conv_store._engine, conv_store._conv_engine}:
        event.listen(
            engine,
            "before_cursor_execute",
            # PRAGMAs are per-connection setup, not work this gate asked for.
            lambda conn, cur, stmt, params, ctx, many: (
                statements.append(stmt) if not stmt.startswith("PRAGMA") else None
            ),
        )

    assert not conv_store.has_other_live_session_in_workspace(
        host_id=_HOST_ID, workspace=_WORKTREE_PATH, exclude_conversation_id=mine
    )
    assert len(statements) == 1, (
        f"expected a single query when the directory is unshared, got {len(statements)}: "
        f"{statements}. The archived filter must not open the second database "
        "on the common path."
    )

    _make_worktree_conversation(db_uri)
    statements.clear()
    assert conv_store.has_other_live_session_in_workspace(
        host_id=_HOST_ID, workspace=_WORKTREE_PATH, exclude_conversation_id=mine
    )
    assert len(statements) == 2, (
        f"a shared directory should cost the candidate query plus the archived "
        f"filter, got {len(statements)}: {statements}"
    )

    # Past the bound the answer is already settled, so the archived filter is
    # skipped and its IN list can never grow with the directory.
    from omnigent.stores.conversation_store import sqlalchemy_store

    for _ in range(sqlalchemy_store._WORKSPACE_SHARER_SCAN_LIMIT):
        _make_worktree_conversation(db_uri)
    statements.clear()
    assert conv_store.has_other_live_session_in_workspace(
        host_id=_HOST_ID, workspace=_WORKTREE_PATH, exclude_conversation_id=mine
    )
    assert len(statements) == 1, (
        "past the scan bound the answer is already known, so the archived filter "
        f"must not run: {statements}"
    )


async def test_delete_non_worktree_session_ignores_flag(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    ``?delete_branch=true`` on a session with no worktree
    (``git_branch`` NULL) is a no-op — no remove frame.

    The gate keys off ``git_branch IS NOT NULL``; without that check a
    plain session delete would try to remove a worktree that doesn't
    exist.
    """
    captured = await _register_fake_host(app, db_uri)
    conv_store = SqlAlchemyConversationStore(db_uri)
    # Plain session: no host, no workspace, no git_branch.
    conv = conv_store.create_conversation(agent_id=None)

    resp = await client.delete(f"/v1/sessions/{conv.id}?delete_branch=true")
    assert resp.status_code == 200
    assert captured == []


def _upsert_host_row(db_uri: str) -> None:
    """Insert the host row without registering a live tunnel.

    :param db_uri: DB URI so the conversation's host_id FK resolves.
    """
    HostStore(db_uri).upsert_on_connect(_HOST_ID, "wt-host", RESERVED_USER_LOCAL)


class _OfflineRunnerRouter:
    """Runner router that reports every bound session's runner as offline."""

    def client_for_session_resources(self, session_id: str, **kwargs: object) -> object:
        del session_id, kwargs
        raise OmnigentError(
            "runner 'runner_token_offline' is offline",
            code=ErrorCode.RUNNER_UNAVAILABLE,
        )

    client_for_session_control = client_for_session_resources


def _assert_worktree_offline_conflict(resp: httpx.Response) -> None:
    """Assert the Option B 409 body for offline worktree cleanup.

    :param resp: DELETE response that should refuse the cleanup.
    """
    assert resp.status_code == 409, resp.text
    error = resp.json()["error"]
    assert error["code"] == "conflict"
    assert "runner offline" in error["message"]
    assert "delete_branch=false" in error["message"]


def _assert_session_still_exists(db_uri: str, conv_id: str) -> None:
    """The conversation row must still be in the store.

    These fixture sessions have no agent binding, so ``GET /v1/sessions/{id}``
    500s on snapshot build. The store read is the existence check.

    :param db_uri: DB URI for the conversation store.
    :param conv_id: Session id that must still exist.
    """
    conv = SqlAlchemyConversationStore(db_uri).get_conversation(conv_id)
    assert conv is not None, (
        f"session {conv_id} was deleted; it must remain after a refused worktree cleanup"
    )


async def test_delete_offline_conflict_body_matches_openapi(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """Generated clients decode the 409 from openapi.json, so it must describe it."""
    _upsert_host_row(db_uri)
    conv_id = _make_worktree_conversation(db_uri)
    response = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
    assert response.status_code == 409

    spec = json.loads((Path(__file__).parents[3] / "openapi.json").read_text())
    operation = spec["paths"]["/v1/sessions/{session_id}"]["delete"]
    schema = operation["responses"]["409"]["content"]["application/json"]["schema"]
    jsonschema.validate(response.json(), {**schema, "components": spec["components"]})


async def test_delete_with_flag_when_host_offline_returns_conflict(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    ``?delete_branch=true`` on a worktree session whose host is not
    connected must 409 with an actionable message — not 404, and not
    a silent skip that leaves the caller thinking the session is gone.

    The git worktree lives on the host; an offline host cannot run
    ``git worktree remove``. The session must remain so the user can
    retry with ``delete_branch=false``.
    """
    _upsert_host_row(db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    resp = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
    _assert_worktree_offline_conflict(resp)
    _assert_session_still_exists(db_uri, conv_id)


async def test_refused_delete_keeps_session_files(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    A 409-refused delete must be non-destructive end to end: the
    session's files must survive alongside the row, so a later retry
    (runner back online, or without the flag) deletes a fully intact
    session rather than one whose files were already destroyed.
    """
    from omnigent.stores.file_store.sqlalchemy_store import SqlAlchemyFileStore

    _upsert_host_row(db_uri)
    conv_id = _make_worktree_conversation(db_uri)
    file_store = SqlAlchemyFileStore(db_uri)
    stored = file_store.create("notes.txt", 4, "text/plain", session_id=conv_id)

    resp = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
    _assert_worktree_offline_conflict(resp)
    _assert_session_still_exists(db_uri, conv_id)
    assert file_store.get(stored.id, session_id=conv_id) is not None, (
        "the refused delete must not have destroyed the session's files"
    )


async def test_delete_without_flag_when_host_offline_still_deletes(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """Without ``delete_branch``, an offline host must not block delete."""
    _upsert_host_row(db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    resp = await client.delete(f"/v1/sessions/{conv_id}")
    assert resp.status_code == 200
    assert resp.json()["deleted"] is True

    get_resp = await client.get(f"/v1/sessions/{conv_id}")
    assert get_resp.status_code == 404


async def test_delete_with_flag_when_runner_offline_and_host_offline_returns_conflict(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    Worktree session, runner unreachable, delete_branch set. Must not
    map to 404 (session-not-found); the session exists and
    the user owns it — cleanup cannot proceed because the host/runner
    tunnel is down.
    """
    from omnigent.runtime import _globals, set_runner_router

    _upsert_host_row(db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    prior = _globals._runner_router
    set_runner_router(_OfflineRunnerRouter())  # type: ignore[arg-type]
    try:
        resp = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
    finally:
        set_runner_router(prior)

    _assert_worktree_offline_conflict(resp)
    _assert_session_still_exists(db_uri, conv_id)


async def test_delete_with_flag_when_runner_offline_but_host_online_cleans_up(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    Git cleanup rides the host tunnel, not the runner. A dead runner on
    a still-connected host must still send ``host.remove_worktree`` and
    delete the session — failing this would block cleanup that can proceed.
    """
    from omnigent.runtime import _globals, set_runner_router

    captured = await _register_fake_host(app, db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    prior = _globals._runner_router
    set_runner_router(_OfflineRunnerRouter())  # type: ignore[arg-type]
    try:
        resp = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
    finally:
        set_runner_router(prior)

    assert resp.status_code == 200, resp.text
    assert len(captured) == 1
    assert captured[0].delete_branch is True

    get_resp = await client.get(f"/v1/sessions/{conv_id}")
    assert get_resp.status_code == 404


async def test_delete_shared_worktree_when_host_offline_still_deletes_non_last(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    An offline host must not 409 deleting a session that shares its
    worktree — that delete would not have removed the directory.
    """
    _upsert_host_row(db_uri)
    first = _make_worktree_conversation(db_uri)
    second = _make_worktree_conversation(db_uri)

    resp = await client.delete(f"/v1/sessions/{first}?delete_branch=true")
    assert resp.status_code == 200, resp.text

    # Last remaining session still needs the host to clean up.
    resp = await client.delete(f"/v1/sessions/{second}?delete_branch=true")
    _assert_worktree_offline_conflict(resp)
    _assert_session_still_exists(db_uri, second)


async def test_delete_with_flag_when_host_drops_during_remove_returns_conflict(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host that drops mid-remove is the same as offline: 409, session stays."""
    from omnigent.server.routes._host_worktree import WorktreeHostUnavailableError

    await _register_fake_host(app, db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    async def _unavailable(**_kwargs: object) -> None:
        raise WorktreeHostUnavailableError("host connection lost during worktree removal")

    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.remove_worktree_on_host",
        _unavailable,
    )

    resp = await client.delete(f"/v1/sessions/{conv_id}?delete_branch=true")
    _assert_worktree_offline_conflict(resp)
    _assert_session_still_exists(db_uri, conv_id)


@pytest.mark.parametrize("force", [False, True])
async def test_delete_git_failure_requires_force(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
    force: bool,
) -> None:
    """An unforced delete must treat host errors as unsafe."""
    from omnigent.server.routes._host_worktree import WorktreeProxyError

    await _register_fake_host(app, db_uri)
    conv_id = _make_worktree_conversation(db_uri)

    async def _git_failed(**_kwargs: object) -> None:
        raise WorktreeProxyError("worktree removal failed: not a git repo")

    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.remove_worktree_on_host",
        _git_failed,
    )

    resp = await client.delete(
        f"/v1/sessions/{conv_id}?delete_branch=true&force={str(force).lower()}"
    )
    assert resp.status_code == (200 if force else 409), resp.text
    conv = SqlAlchemyConversationStore(db_uri).get_conversation(conv_id)
    assert (conv is None) is force


@pytest.mark.parametrize(
    "change", ["rename", "delete", "replace-with-file", "symlink", "symlink-to-repo"]
)
async def test_delete_worktree_after_workspace_disappears(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    """Resolve and remove the real Git worktree after its session directory disappears."""
    await _register_fake_host(app, db_uri)
    repo = (tmp_path / "repo").resolve()
    source = repo / "packages" / "app"
    source.mkdir(parents=True)
    (source / "README.md").write_text("tracked project")
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "init")
    created = create_worktree(repo_path=str(source), branch_name="feature/login")
    session_id = _make_worktree_conversation(db_uri, created.workspace, created.worktree_path)
    root = Path(created.worktree_path)
    packages = root / "packages"
    if change == "rename":
        packages.rename(root / "renamed-packages")
    else:
        shutil.rmtree(packages)
        if change == "replace-with-file":
            packages.write_text("now a file")
        elif change.startswith("symlink"):
            target = (tmp_path / "external").resolve()
            target.mkdir()
            (target / "keep.txt").write_text("unrelated data")
            if change == "symlink-to-repo":
                _git(target, "init", "-q", "-b", "main")
            packages.symlink_to(target, target_is_directory=True)

    removed: list[str] = []

    async def list_on_host(
        *, repo_path: str, for_cleanup: bool = False, **_kwargs: object
    ) -> list[dict[str, object]]:
        return [
            asdict(tree) for tree in list_worktrees(repo_path=repo_path, for_cleanup=for_cleanup)
        ]

    async def remove_on_host(
        *, worktree_path: str, branch: str, delete_branch: bool, **_kwargs: object
    ) -> None:
        removed.append(worktree_path)
        remove_worktree(worktree_path=worktree_path, branch=branch, delete_branch=delete_branch)

    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.list_worktrees_on_host", list_on_host
    )
    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.remove_worktree_on_host", remove_on_host
    )
    response = await client.delete(f"/v1/sessions/{session_id}?delete_branch=true")
    assert response.status_code == 200, response.text
    assert removed == [created.worktree_path]
    assert not root.exists()
    assert not _branch_exists(repo, created.branch)
    if change.startswith("symlink"):
        assert (tmp_path / "external" / "keep.txt").read_text() == "unrelated data"


@pytest.mark.parametrize(
    ("root", "other", "in_use"),
    [
        ("/repo-worktrees/feature", "/repo-worktrees/feature/web", True),
        ("/repo-worktrees/feature", "/repo-worktrees/Feature/web", False),
        ("/repo-worktrees/feature", "/repo-worktrees/feature-other/web", False),
        ("/repo-worktrees/feature_%", "/repo-worktrees/feature_%/web", True),
        ("/repo-worktrees/feature_%", "/repo-worktrees/feature-abc/web", False),
        ("C:/repo-worktrees/feature", r"c:\repo-worktrees\feature\web", True),
        ("C:/Wörk/Ärger", r"C:\Wörk\Ärger\web", True),
        ("C:/Wörk/Ärger", r"c:\wörk\ärger\web", True),
        ("c:/wörk/ärger", r"C:\WÖRK\ÄRGER\web", True),
        ("C:/Wörk/Ärger", r"C:\Wörk\Ärger-other\web", False),
        ("//SÉRVER/share/Ärger", r"\\sérver\share\ärger\web", True),
    ],
)
async def test_worktree_sharing_includes_descendants(
    db_uri: str, root: str, other: str, in_use: bool
) -> None:
    """Descendant matching respects path boundaries, SQL wildcards, and Windows separators."""
    _upsert_host_row(db_uri)
    mine = _make_worktree_conversation(db_uri, root)
    sibling = _make_worktree_conversation(db_uri, other)
    store = SqlAlchemyConversationStore(db_uri)
    assert (
        store.has_other_live_session_in_workspace(
            host_id=_HOST_ID,
            workspace=root,
            exclude_conversation_id=mine,
            include_subdirectories=True,
        )
        is in_use
    )
    store.update_conversation(sibling, archived=True)
    assert not store.has_other_live_session_in_workspace(
        host_id=_HOST_ID,
        workspace=root,
        exclude_conversation_id=mine,
        include_subdirectories=True,
    )

    assert (
        store.has_other_live_session_in_workspace(
            host_id=_HOST_ID,
            workspace=root,
            exclude_conversation_id=mine,
            include_subdirectories=True,
            include_archived=True,
        )
        is in_use
    )


async def test_windows_sharing_limit_preserves_worktree(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A full Windows candidate batch cannot prove that later sessions do not share it."""
    from omnigent.stores.conversation_store import sqlalchemy_store

    monkeypatch.setattr(sqlalchemy_store, "_WORKSPACE_SHARER_SCAN_LIMIT", 2)
    mine = _make_worktree_conversation(db_uri, "C:/Wörk/Ärger")
    for index in range(3):
        _make_worktree_conversation(db_uri, f"C:/unrelated/{index}")
    store = SqlAlchemyConversationStore(db_uri)
    assert store.has_other_live_session_in_workspace(
        host_id=_HOST_ID,
        workspace="C:/Wörk/Ärger",
        exclude_conversation_id=mine,
        include_subdirectories=True,
    )


@pytest.mark.parametrize(
    ("root", "workspace"),
    [
        (r"\\server\share\repo-worktrees\feature", r"\\server\share\repo-worktrees\feature\web"),
        ("//server/share/repo-worktrees/feature", r"\\SERVER\share\repo-worktrees\feature\web"),
        (r"\\SERVER\share\repo-worktrees\feature", "//server/share/repo-worktrees/feature/web"),
    ],
)
async def test_delete_unc_worktree_preserves_sharers_and_cleans_up_last_session(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    root: str,
    workspace: str,
) -> None:
    """UNC subdirectories share a cleanup root even with mixed separators and casing."""
    captured = await _register_fake_host(app, db_uri, worktree_path=root)
    first = _make_worktree_conversation(db_uri, root, root)
    second = _make_worktree_conversation(db_uri, workspace, root)
    response = await client.delete(f"/v1/sessions/{first}?delete_branch=true")
    assert response.status_code == 200, response.text
    assert captured == []
    response = await client.delete(f"/v1/sessions/{second}?delete_branch=true")
    assert response.status_code == 200, response.text
    assert len(captured) == 1
    assert captured[0].worktree_path == root
    assert captured[0].delete_branch is True


@pytest.mark.parametrize("record_root", [True, False])
async def test_delete_does_not_remove_enclosing_worktree(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    record_root: bool,
) -> None:
    """A missing nested checkout must never transfer cleanup to its enclosing repo."""
    from omnigent.server.routes._host_worktree import WorktreeProxyError

    await _register_fake_host(app, db_uri)
    repo = (tmp_path / "outer").resolve()
    repo.mkdir()
    (repo / "keep.txt").write_text("outer data")
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "outer")
    outer = create_worktree(repo_path=str(repo), branch_name="feature/login")
    inner = Path(outer.worktree_path) / "inner"
    source = inner / "web"
    source.mkdir(parents=True)
    (source / "README").write_text("inner")
    _git(inner, "init", "-q", "-b", "main")
    _git(inner, "add", ".")
    _git(inner, "commit", "-qm", "inner")
    created = create_worktree(repo_path=str(source), branch_name="feature/login")
    session_id = _make_worktree_conversation(
        db_uri, created.workspace, created.worktree_path if record_root else None
    )
    shutil.rmtree(created.worktree_path)
    removed: list[str] = []

    async def list_on_host(
        *, repo_path: str, for_cleanup: bool = False, **_kwargs: object
    ) -> list[dict[str, object]]:
        try:
            return [
                asdict(tree)
                for tree in list_worktrees(repo_path=repo_path, for_cleanup=for_cleanup)
            ]
        except WorktreeError as exc:
            raise WorktreeProxyError(str(exc)) from exc

    async def remove_on_host(*, worktree_path: str, **_kwargs: object) -> None:
        removed.append(worktree_path)

    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.list_worktrees_on_host", list_on_host
    )
    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.remove_worktree_on_host", remove_on_host
    )
    response = await client.delete(f"/v1/sessions/{session_id}?delete_branch=true")
    assert response.status_code == 200, response.text
    assert removed == []
    assert (Path(outer.worktree_path) / "keep.txt").exists()


async def test_legacy_root_session_still_cleans_up(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str
) -> None:
    """Older sessions lack a fingerprint but may still remove their exact root."""
    captured = await _register_fake_host(app, db_uri)
    session_id = _make_worktree_conversation(db_uri, worktree_root=None)
    response = await client.delete(f"/v1/sessions/{session_id}?delete_branch=true")
    assert response.status_code == 200, response.text
    assert [frame.worktree_path for frame in captured] == [_WORKTREE_PATH]


async def test_cleanup_uses_one_sharing_lookup_for_recorded_root(
    app: FastAPI, client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Root recovery adds no scan: one lookup up front, one recheck before the send."""
    captured = await _register_fake_host(app, db_uri)
    session_id = _make_worktree_conversation(db_uri, f"{_WORKTREE_PATH}/web")
    calls: list[tuple[str, bool]] = []
    original = SqlAlchemyConversationStore.has_other_live_session_in_workspace

    def check(
        self: SqlAlchemyConversationStore,
        *,
        host_id: str,
        workspace: str,
        exclude_conversation_id: str,
        include_subdirectories: bool = False,
        include_archived: bool = False,
    ) -> bool:
        calls.append((workspace, include_subdirectories))
        return original(
            self,
            host_id=host_id,
            workspace=workspace,
            exclude_conversation_id=exclude_conversation_id,
            include_subdirectories=include_subdirectories,
            include_archived=include_archived,
        )

    monkeypatch.setattr(SqlAlchemyConversationStore, "has_other_live_session_in_workspace", check)
    response = await client.delete(f"/v1/sessions/{session_id}?delete_branch=true")
    assert response.status_code == 200, response.text
    assert calls == [(_WORKTREE_PATH, True)] * 2
    assert len(captured) == 1


@pytest.mark.parametrize("deleted_host", [False, True])
async def test_managed_worktree_lives_until_sandbox_teardown(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    deleted_host: bool,
) -> None:
    captured = await _register_fake_host(app, db_uri)
    hosts = HostStore(db_uri)
    app.state.host_store = hosts
    assert hosts.bind_sandbox(_HOST_ID, provider="modal", sandbox_id="managed-worktree")
    session_id = _make_worktree_conversation(db_uri)
    if deleted_host:
        hosts.delete_host(_HOST_ID)
        app.state.host_registry.deregister(_HOST_ID)
    # A deleted host detaches the session, so cleanup can't be verified without force.
    force = "&force=true" if deleted_host else ""
    response = await client.delete(f"/v1/sessions/{session_id}?delete_branch=true{force}")
    assert response.status_code == 200, response.text
    assert captured == []
    tombstone = hosts.get_host(_HOST_ID, include_deleted=True)
    assert tombstone is not None and tombstone.deleted_at is not None


# --- DELETE /v1/hosts/{host_id}/worktrees: removal with no session -----------


@pytest_asyncio.fixture
async def hosts_client(app: FastAPI, db_uri: str) -> AsyncIterator[httpx.AsyncClient]:
    """Client for the hosts router on its own app (the shared test app has no host store)."""
    from omnigent.server.routes.hosts import create_hosts_router

    hosts_app = FastAPI()
    hosts_app.include_router(
        create_hosts_router(
            app.state.host_registry, HostStore(db_uri), SqlAlchemyConversationStore(db_uri)
        ),
        prefix="/v1",
    )
    transport = httpx.ASGITransport(app=hosts_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as hosts_client:
        yield hosts_client


@pytest.fixture
def real_host_repo(
    app: FastAPI, db_uri: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, Path]:
    """A registered host whose worktree frames run real git on a temp repo.

    The repo has an ``origin`` that already has ``main``, so a fresh worktree has no unpushed
    commits. Returns ``(repo, worktree_root)`` for branch ``feature/login``.
    """
    from omnigent.host.git_worktree import remove_worktree_if_safe, worktree_removal_risks
    from omnigent.server.routes._host_worktree import (
        WorktreeBranchRemovalError,
        WorktreeProxyError,
        WorktreeUnsavedError,
    )

    repo = (tmp_path / "repo").resolve()
    repo.mkdir()
    (repo / "README.md").write_text("tracked")
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "init")
    origin = tmp_path / "origin.git"
    _git(tmp_path, "init", "-q", "--bare", str(origin))
    _git(repo, "remote", "add", "origin", str(origin))
    _git(repo, "push", "-q", "origin", "main")
    created = create_worktree(repo_path=str(repo), branch_name="feature/login")

    async def list_on_host(*, repo_path: str, **_kwargs: object) -> list[dict[str, object]]:
        try:
            return [
                dict[str, object](asdict(tree)) for tree in list_worktrees(repo_path=repo_path)
            ]
        except WorktreeError as exc:
            raise WorktreeProxyError(str(exc)) from exc

    async def risks_on_host(*, worktree_path: str, **_kwargs: object) -> dict[str, object]:
        return {**worktree_removal_risks(worktree_path), "guarded_remove": True}

    async def remove_on_host(
        *, worktree_path: str, branch: str, delete_branch: bool, force: bool = True, **_kw: object
    ) -> None:
        try:
            if force:
                remove_worktree(
                    worktree_path=worktree_path, branch=branch, delete_branch=delete_branch
                )
            elif risks := remove_worktree_if_safe(
                worktree_path=worktree_path, branch=branch, delete_branch=delete_branch
            ):
                raise WorktreeUnsavedError(dict(risks))
        except WorktreeError as exc:
            raise WorktreeBranchRemovalError(str(exc)) from exc

    module = "omnigent.server.routes._host_worktree"
    monkeypatch.setattr(f"{module}.list_worktrees_on_host", list_on_host)
    monkeypatch.setattr(f"{module}.worktree_removal_risks_on_host", risks_on_host)
    monkeypatch.setattr(f"{module}.remove_worktree_on_host", remove_on_host)
    return repo, Path(created.worktree_path)


async def _delete_host_worktree(
    client: httpx.AsyncClient, path: Path | str, **params: object
) -> httpx.Response:
    query = {"path": str(path), **{key: str(value).lower() for key, value in params.items()}}
    return await client.delete(f"/v1/hosts/{_HOST_ID}/worktrees", params=query)


async def test_host_worktree_delete_removes_clean_worktree_and_branch(
    app: FastAPI, hosts_client: httpx.AsyncClient, db_uri: str, real_host_repo: tuple[Path, Path]
) -> None:
    """A session-less clean worktree can be removed, with its branch on request."""
    await _register_fake_host(app, db_uri)
    repo, worktree = real_host_repo
    response = await _delete_host_worktree(hosts_client, worktree, delete_branch=True)
    assert response.status_code == 200, response.text
    assert response.json() == {"removed": True, "branch_deleted": True, "reason": None}
    assert not worktree.exists()
    assert not _branch_exists(repo, "feature/login")


@pytest.mark.parametrize("risk", ["dirty", "unpushed"])
@pytest.mark.parametrize("delete_branch", [False, True])
async def test_host_worktree_delete_refuses_unsaved_work_until_forced(
    app: FastAPI,
    hosts_client: httpx.AsyncClient,
    db_uri: str,
    real_host_repo: tuple[Path, Path],
    risk: str,
    delete_branch: bool,
) -> None:
    """Unsaved work (or an unpushed branch on delete_branch) survives unless force is sent."""
    await _register_fake_host(app, db_uri)
    repo, worktree = real_host_repo
    (worktree / "notes.txt").write_text("unsaved")
    if risk == "unpushed":
        _git(worktree, "add", ".")
        _git(worktree, "commit", "-qm", "local only")
    response = await _delete_host_worktree(hosts_client, worktree, delete_branch=delete_branch)
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "WORKTREE_HAS_UNSAVED_WORK"
    assert detail[risk] >= 1
    assert detail["branch"] == "feature/login"
    assert detail["path"] == str(worktree)
    assert (worktree / "notes.txt").exists()
    assert _branch_exists(repo, "feature/login")

    forced = await _delete_host_worktree(
        hosts_client, worktree, force=True, delete_branch=delete_branch
    )
    assert forced.status_code == 200, forced.text
    assert forced.json()["branch_deleted"] is delete_branch
    assert not worktree.exists()
    assert _branch_exists(repo, "feature/login") is not delete_branch


async def test_host_worktree_delete_refuses_main_checkout_and_unknown_paths(
    app: FastAPI,
    hosts_client: httpx.AsyncClient,
    db_uri: str,
    real_host_repo: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    """The main checkout and non-worktree paths are never removed."""
    await _register_fake_host(app, db_uri)
    repo, worktree = real_host_repo
    main = await _delete_host_worktree(hosts_client, repo, force=True)
    assert main.status_code == 409
    assert main.json()["detail"]["code"] == "WORKTREE_IS_MAIN_CHECKOUT"
    assert (repo / ".git").exists()

    inside = await _delete_host_worktree(hosts_client, worktree / "nested-dir", force=True)
    outside = await _delete_host_worktree(hosts_client, tmp_path, force=True)
    for response in (inside, outside):
        assert response.status_code == 404
        assert response.json()["detail"]["code"] == "WORKTREE_NOT_FOUND"
    assert worktree.exists()


@pytest.mark.parametrize("session_dir", ["", "packages/app"])
async def test_host_worktree_delete_refuses_worktree_used_by_live_session(
    app: FastAPI,
    hosts_client: httpx.AsyncClient,
    db_uri: str,
    real_host_repo: tuple[Path, Path],
    session_dir: str,
) -> None:
    """A live session in the worktree, or a subdirectory, blocks even a forced removal."""
    await _register_fake_host(app, db_uri)
    _repo, worktree = real_host_repo
    _make_worktree_conversation(db_uri, str(worktree / session_dir), None)
    response = await _delete_host_worktree(hosts_client, worktree, force=True)
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "WORKTREE_IN_USE"
    assert worktree.exists()


async def test_host_worktree_delete_ignores_archived_sessions(
    app: FastAPI, hosts_client: httpx.AsyncClient, db_uri: str, real_host_repo: tuple[Path, Path]
) -> None:
    """Archived sessions run nothing, so they must not keep a worktree from being removed."""
    await _register_fake_host(app, db_uri)
    _repo, worktree = real_host_repo
    archived = _make_worktree_conversation(db_uri, str(worktree), None)
    SqlAlchemyConversationStore(db_uri).update_conversation(archived, archived=True)
    response = await _delete_host_worktree(hosts_client, worktree)
    assert response.status_code == 200, response.text
    assert not worktree.exists()


@pytest.mark.parametrize("force", [False, True])
async def test_host_worktree_delete_refuses_offline_host(
    app: FastAPI, hosts_client: httpx.AsyncClient, db_uri: str, force: bool
) -> None:
    """Nothing can run on an offline host, forced or not."""
    _upsert_host_row(db_uri)
    response = await _delete_host_worktree(hosts_client, _WORKTREE_PATH, force=force)
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "HOST_OFFLINE"


async def test_host_worktree_delete_sees_session_under_canonical_spelling(
    app: FastAPI,
    hosts_client: httpx.AsyncClient,
    db_uri: str,
    real_host_repo: tuple[Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A session stored at the realpath blocks removal of a worktree git lists via a symlink.

    Catches matching only the listed spelling: a forced delete would remove a live cwd.
    """
    await _register_fake_host(app, db_uri)
    _repo, worktree = real_host_repo
    link = tmp_path / "link"
    link.symlink_to(worktree.parent)
    listed = link / worktree.name

    async def list_symlinked(**_kwargs: object) -> list[dict[str, object]]:
        return [{"path": str(listed), "branch": "feature/login", "is_main": False}]

    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.list_worktrees_on_host", list_symlinked
    )
    _make_worktree_conversation(db_uri, str(worktree), None)
    response = await _delete_host_worktree(hosts_client, listed, force=True)
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "WORKTREE_IN_USE"
    assert worktree.exists()


async def test_host_worktree_delete_refuses_when_path_cannot_be_resolved(
    app: FastAPI, hosts_client: httpx.AsyncClient, db_uri: str, real_host_repo: tuple[Path, Path]
) -> None:
    """A failed canonical-path lookup refuses (409 HOST_OFFLINE) instead of skipping the check."""
    await _register_fake_host(app, db_uri)
    _repo, worktree = real_host_repo
    with patch(
        "omnigent.server.routes.hosts._ask_host_stat",
        AsyncMock(side_effect=WorkspaceValidationError("stat failed")),
    ):
        response = await _delete_host_worktree(hosts_client, worktree, force=True)
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "HOST_OFFLINE"
    assert worktree.exists()


async def test_host_worktree_delete_force_on_host_without_guarded_removal(
    app: FastAPI,
    hosts_client: httpx.AsyncClient,
    db_uri: str,
    real_host_repo: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without guarded removal, unforced is refused as offline and force removes like archive."""
    await _register_fake_host(app, db_uri)
    _repo, worktree = real_host_repo

    async def legacy_risks(**_kwargs: object) -> dict[str, object]:
        return {"dirty": 0, "unpushed": 0, "branch": "feature/login"}

    monkeypatch.setattr(
        "omnigent.server.routes._host_worktree.worktree_removal_risks_on_host", legacy_risks
    )
    unforced = await _delete_host_worktree(hosts_client, worktree)
    assert unforced.status_code == 409, unforced.text
    assert unforced.json()["detail"]["code"] == "HOST_OFFLINE"
    assert worktree.exists()

    forced = await _delete_host_worktree(hosts_client, worktree, force=True)
    assert forced.status_code == 200, forced.text
    assert not worktree.exists()


# ── Archive script ──────────────────────────────────────

_ARCHIVE_SECRET = "archive-s3cr3t-token"


def _archive_script_outcome(db_uri: str, session_id: str) -> dict[str, str]:
    return {
        key.removeprefix("omnigent.worktree."): value
        for key, value in _cleanup_labels(db_uri, session_id).items()
        if key.startswith("omnigent.worktree.archive_script")
    }


@pytest.mark.parametrize("exit_code", [0, 3])
async def test_archive_script_runs_in_worktree_before_removal_and_never_blocks(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    tmp_path: Path,
    real_host_repo: tuple[Path, Path],
    exit_code: int,
) -> None:
    """The script runs in the worktree, with the vars and session env, before removal.

    Catches a script that runs after the worktree is gone, in the wrong directory,
    without the session env, a failure that blocks the archive, or a secret leaked
    into the reported output.
    """
    await _register_fake_host(app, db_uri, capabilities=[CAP_ARCHIVE_SCRIPT])
    repo, worktree = real_host_repo
    seed = await create_test_session(client, name="archive-script-seed")
    conv_id = _make_worktree_conversation(
        db_uri,
        workspace=str(worktree),
        worktree_root=str(worktree),
        agent_id=seed["agent_id"],
        session_env={"TOKEN": _ARCHIVE_SECRET},
    )
    marker = tmp_path / "archive-marker"
    script = (
        f'test -f README.md && echo "$PWD|$OMNIGENT_WORKTREE_PATH|$OMNIGENT_ROOT_PATH|'
        f'$OMNIGENT_BRANCH|$TOKEN" > "{marker}"; echo "token=$TOKEN"; echo oops >&2; '
        f"exit {exit_code}"
    )
    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={"archived": True, "delete_worktree": True, "archive_script": script},
    )
    assert response.status_code == 200, response.text
    generation = response.json()["labels"]["omnigent.archive.generation"]
    await _finish_archive(conv_id)

    cwd, worktree_var, root_var, branch, token = marker.read_text().strip().split("|")
    assert Path(cwd) == worktree and Path(worktree_var) == worktree
    assert Path(root_var) == repo
    assert (branch, token) == ("feature/login", _ARCHIVE_SECRET)
    assert not worktree.exists(), "the archive must still remove the worktree"
    outcome = _archive_script_outcome(db_uri, conv_id)
    assert outcome["archive_script"] == ("ok" if exit_code == 0 else "failed")
    assert outcome["archive_script_exit_code"] == str(exit_code)
    assert "oops" in outcome["archive_script_output_tail"]
    assert _ARCHIVE_SECRET not in outcome["archive_script_output_tail"]
    assert outcome["archive_script_generation"] == generation
    labels = _cleanup_labels(db_uri, conv_id)
    assert labels["omnigent.worktree.cleanup"] == "removed"
    assert SqlAlchemyConversationStore(db_uri).get_conversation(conv_id).archived  # type: ignore[union-attr]


async def test_archive_script_timeout_is_reported_and_archive_proceeds(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    real_host_repo: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A script that outlives its timeout is reported as such; the worktree is still removed."""

    def expire(process: object, timeout_s: float) -> None:
        raise subprocess.TimeoutExpired("archive", timeout_s)

    monkeypatch.setattr(
        worktree_setup,
        "run_setup_script",
        functools.partial(worktree_setup.run_setup_script, wait_for_exit=expire),
    )
    await _register_fake_host(app, db_uri, capabilities=[CAP_ARCHIVE_SCRIPT])
    _repo, worktree = real_host_repo
    seed = await create_test_session(client, name="archive-script-timeout-seed")
    conv_id = _make_worktree_conversation(
        db_uri, workspace=str(worktree), worktree_root=str(worktree), agent_id=seed["agent_id"]
    )
    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={
            "archived": True,
            "delete_worktree": True,
            "archive_script": "echo started",
            "archive_timeout_s": 5,
        },
    )
    assert response.status_code == 200, response.text
    await _finish_archive(conv_id)
    outcome = _archive_script_outcome(db_uri, conv_id)
    assert outcome["archive_script"] == "timeout"
    assert outcome["archive_script_exit_code"] == ""
    assert not worktree.exists()


@pytest.mark.parametrize(
    ("host", "worktree", "status", "reason"),
    [
        ("current", "none", "skipped", "no_worktree"),
        ("current", "root_mismatch", "skipped", "root_mismatch"),
        ("offline", "recorded", "skipped", "host_offline"),
        ("old", "recorded", "unsupported", "host_too_old"),
    ],
)
async def test_archive_script_outcome_without_a_runnable_host(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    host: str,
    worktree: str,
    status: str,
    reason: str,
) -> None:
    """No worktree, a root mismatch, an offline or an old host skip the script; archive proceeds.

    Catches an old host being sent a frame kind it cannot decode, a script sent to a
    directory whose recorded worktree root no longer matches, or a missing outcome
    that leaves a polling client waiting forever.
    """
    HostStore(db_uri).upsert_on_connect(_HOST_ID, "wt-host", RESERVED_USER_LOCAL)
    captured: list[HostRemoveWorktreeFrame] = []
    if host != "offline":
        capabilities = [CAP_ARCHIVE_SCRIPT] if host == "current" else []
        captured = await _register_fake_host(app, db_uri, capabilities=capabilities)
    seed = await create_test_session(client, name=f"archive-script-{host}-seed")
    if worktree == "none":
        conv_id = seed["id"]
    else:
        conv_id = _make_worktree_conversation(
            db_uri,
            agent_id=seed["agent_id"],
            worktree_root="/different-root" if worktree == "root_mismatch" else _WORKTREE_PATH,
        )
    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={"archived": True, "archive_script": "touch should-not-run"},
    )
    assert response.status_code == 200, response.text
    await _finish_archive(conv_id)
    outcome = _archive_script_outcome(db_uri, conv_id)
    assert (outcome["archive_script"], outcome["archive_script_reason"]) == (status, reason)
    assert (
        outcome["archive_script_generation"]
        == response.json()["labels"]["omnigent.archive.generation"]
    )
    assert captured == [], "archive_script alone must not remove the worktree"
    assert SqlAlchemyConversationStore(db_uri).get_conversation(conv_id).archived  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "body",
    [
        {"archive_script": "true"},
        {"archived": False, "archive_script": "true"},
        {"archived": True, "archive_timeout_s": 10},
        {"archived": True, "archive_script": "true", "archive_timeout_s": 0},
        {"archived": True, "archive_script": "true", "archive_timeout_s": 1801},
        {"archived": True, "archive_script": "   "},
    ],
)
async def test_archive_script_request_validation(
    client: httpx.AsyncClient, db_uri: str, body: dict[str, object]
) -> None:
    """An archive script outside an archive, or past the setup caps, is refused unapplied."""
    conv_id = _make_worktree_conversation(db_uri)
    response = await client.patch(f"/v1/sessions/{conv_id}", json=body)
    assert response.status_code == 400, response.text
    conv = SqlAlchemyConversationStore(db_uri).get_conversation(conv_id)
    assert conv is not None and not conv.archived


@pytest.mark.parametrize("change", ["undone", "rearchived"])
async def test_archive_script_skipped_when_superseded_during_stop(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    tmp_path: Path,
    real_host_repo: tuple[Path, Path],
    change: str,
) -> None:
    """Catches an older archive's task running its script after an Undo or a newer archive.

    The change lands during the runner stop, past the grace, so only the
    generation recheck before the script can stop it.
    """
    await _register_fake_host(app, db_uri, capabilities=[CAP_ARCHIVE_SCRIPT])
    _repo, worktree = real_host_repo
    seed = await create_test_session(client, name=f"archive-script-{change}-seed")
    conv_id = _make_worktree_conversation(
        db_uri, workspace=str(worktree), worktree_root=str(worktree), agent_id=seed["agent_id"]
    )
    store = SqlAlchemyConversationStore(db_uri)

    async def supersede_during_stop(*_args: object) -> None:
        if change == "undone":
            store.update_conversation_with_changes(conv_id, archived=False)
        else:
            store.set_labels(conv_id, {"omnigent.archive.generation": "newer"})

    marker = tmp_path / "archive-marker"
    with patch.object(_sessions_facade, "_best_effort_stop", new=supersede_during_stop):
        response = await client.patch(
            f"/v1/sessions/{conv_id}",
            json={"archived": True, "archive_script": f'touch "{marker}"'},
        )
        assert response.status_code == 200, response.text
        await _finish_archive(conv_id)
    assert not marker.exists()
    assert _archive_script_outcome(db_uri, conv_id) == {}
    assert worktree.is_dir()


async def test_archive_script_runs_from_recorded_root_for_subdirectory_workspace(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    tmp_path: Path,
    real_host_repo: tuple[Path, Path],
) -> None:
    """Catches a script sent to the session's subdirectory, which the host refuses as no root."""
    await _register_fake_host(app, db_uri, capabilities=[CAP_ARCHIVE_SCRIPT])
    _repo, worktree = real_host_repo
    subdir = worktree / "packages" / "app"
    subdir.mkdir(parents=True)
    seed = await create_test_session(client, name="archive-script-subdir-seed")
    conv_id = _make_worktree_conversation(
        db_uri, workspace=str(subdir), worktree_root=str(worktree), agent_id=seed["agent_id"]
    )
    marker = tmp_path / "archive-marker"
    response = await client.patch(
        f"/v1/sessions/{conv_id}",
        json={"archived": True, "archive_script": f'echo "$PWD" > "{marker}"'},
    )
    assert response.status_code == 200, response.text
    await _finish_archive(conv_id)
    assert Path(marker.read_text().strip()) == worktree
    assert _archive_script_outcome(db_uri, conv_id)["archive_script"] == "ok"


async def test_rearchive_without_script_clears_earlier_archive_script_outcome(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
    real_host_repo: tuple[Path, Path],
) -> None:
    """Catches a re-archive without a script still showing the previous archive's ``ok``."""
    await _register_fake_host(app, db_uri, capabilities=[CAP_ARCHIVE_SCRIPT])
    _repo, worktree = real_host_repo
    seed = await create_test_session(client, name="archive-script-rearchive-seed")
    conv_id = _make_worktree_conversation(
        db_uri, workspace=str(worktree), worktree_root=str(worktree), agent_id=seed["agent_id"]
    )
    first = await client.patch(
        f"/v1/sessions/{conv_id}", json={"archived": True, "archive_script": "true"}
    )
    assert first.status_code == 200, first.text
    await _finish_archive(conv_id)
    assert _archive_script_outcome(db_uri, conv_id)["archive_script"] == "ok"
    assert (await client.patch(f"/v1/sessions/{conv_id}", json={"archived": False})).is_success

    second = await client.patch(f"/v1/sessions/{conv_id}", json={"archived": True})
    assert second.status_code == 200, second.text
    await _finish_archive(conv_id)
    assert _archive_script_outcome(db_uri, conv_id) == {}
