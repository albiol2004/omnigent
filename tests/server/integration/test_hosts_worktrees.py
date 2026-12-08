"""
Integration tests for ``GET /v1/hosts/{id}/worktrees``.

Wires up a real host tunnel + REST router pair, drives a fake host
that auto-replies to ``host.list_worktrees`` frames, and exercises
the endpoint's contract end-to-end. Backs the Web UI's new-session
worktree picker (branch prefill / start-in-existing-worktree).
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

import pytest
from asgiref.testing import ApplicationCommunicator
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.host.frames import (
    CAP_REPO_CLONE,
    CAP_REPO_HOOK_READS,
    CAP_REPO_REQUESTS,
    HostHelloFrame,
    HostListWorktreesFrame,
    HostListWorktreesResultFrame,
    HostRepoRequestFrame,
    HostRepoResultFrame,
    decode_host_frame,
    encode_host_frame,
)
from omnigent.runner.identity import ORCHESTRATION_SOURCE_HEADER, RUNNER_TUNNEL_TOKEN_HEADER
from omnigent.server.host_registry import HostRegistry
from omnigent.server.routes.host_tunnel import create_host_tunnel_router
from omnigent.server.routes.hosts import create_hosts_router
from omnigent.stores.conversation_store.sqlalchemy_store import (
    SqlAlchemyConversationStore,
)
from omnigent.stores.host_store import HostStore
from tests.server.helpers import websocket_scope as _websocket_scope

# Same liveness-race flake mitigation as test_hosts_filesystem: the
# mock-WS host can be deregistered under parallel CI load, yielding a
# spurious 409. Tests are sub-second; retry masks the race.
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.flaky(reruns=2, reruns_delay=1),
]

_HOST_ID = "7f6bda8f5e302e51cee65f7094f3d49e"
_HOST_NAME = "wt-test-laptop"


def _hello_text(name: str = _HOST_NAME, capabilities: list[str] | None = None) -> str:
    """Encode a hello frame for tests.

    :param name: Host name reported in the hello frame.
    :param capabilities: Capability tokens the host advertises (repo routes need
        ``CAP_REPO_REQUESTS``; the default models an older host).
    :returns: JSON-encoded hello frame.
    """
    return encode_host_frame(
        HostHelloFrame(
            version="0.1.0-test",
            frame_protocol_version=1,
            name=name,
            capabilities=capabilities or [],
        )
    )


@pytest.fixture()
def wt_app(
    db_uri: str,
) -> tuple[FastAPI, HostRegistry, HostStore, SqlAlchemyConversationStore]:
    """
    App with host tunnel + REST routes for worktree-list tests.

    :param db_uri: SQLite URI fixture.
    :returns: (app, registry, host_store, conv_store).
    """
    registry = HostRegistry()
    host_store = HostStore(db_uri)
    conv_store = SqlAlchemyConversationStore(db_uri)
    app = FastAPI()
    app.include_router(create_host_tunnel_router(registry, host_store), prefix="/v1")
    app.include_router(
        create_hosts_router(registry, host_store, conv_store),
        prefix="/v1",
    )
    return app, registry, host_store, conv_store


@pytest.fixture()
async def wt_setup(
    wt_app: tuple[FastAPI, HostRegistry, HostStore, SqlAlchemyConversationStore],
) -> AsyncIterator[
    tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]]
]:
    """
    Connect a mock host and auto-reply to list_worktrees frames.

    Tests register fake replies in ``replies`` (repo_path → reply
    dict) before calling the REST endpoint. The auto-replier decodes
    outbound frames and resolves the matching pending future — the
    same wiring host_tunnel.py does in production.

    :param wt_app: The fixture above.
    :returns: Async iterator yielding the wired-up state.
    """
    app, registry, _hs, _cs = wt_app
    path = f"/v1/hosts/{_HOST_ID}/tunnel"
    comm = ApplicationCommunicator(app, _websocket_scope(path))
    await comm.send_input({"type": "websocket.connect"})
    accepted = await comm.receive_output(timeout=1.0)
    assert accepted["type"] == "websocket.accept"
    hello = _hello_text(capabilities=[CAP_REPO_REQUESTS, CAP_REPO_HOOK_READS, CAP_REPO_CLONE])
    await comm.send_input({"type": "websocket.receive", "text": hello})
    while registry.get(_HOST_ID) is None:
        await asyncio.sleep(0.01)

    replies: dict[str, dict[str, Any]] = {}
    repo_frames: list[HostRepoRequestFrame] = []
    app.state.repo_frames_for_test = repo_frames

    async def _drain() -> None:
        """Drain outbound WS frames and feed back the configured reply."""
        while True:
            output = await comm.receive_output(timeout=None)
            if output.get("type") != "websocket.send":
                continue
            text = output.get("text")
            if not isinstance(text, str):
                continue
            frame = decode_host_frame(text)
            if isinstance(frame, HostRepoRequestFrame):
                # Repo replies are keyed "<op>:<path>"; the frame is recorded for assertions.
                repo_frames.append(frame)
                repo_reply = replies.get(f"{frame.op}:{frame.params['path']}", {})
                await comm.send_input(
                    {
                        "type": "websocket.receive",
                        "text": encode_host_frame(
                            HostRepoResultFrame(
                                request_id=frame.request_id,
                                status=repo_reply.get("status", "ok"),
                                data=repo_reply.get("data"),
                                error=repo_reply.get("error"),
                                code=repo_reply.get("code"),
                                current_sha256=repo_reply.get("current_sha256"),
                            )
                        ),
                    }
                )
                continue
            if not isinstance(frame, HostListWorktreesFrame):
                continue
            reply = replies.get(frame.repo_path)
            if reply is not None:
                reply["requested_status"] = frame.with_status
            if reply is None:
                reply_frame = HostListWorktreesResultFrame(
                    request_id=frame.request_id,
                    status="failed",
                    error="not a git repository",
                )
            else:
                reply_frame = HostListWorktreesResultFrame(
                    request_id=frame.request_id,
                    status=reply.get("status", "ok"),
                    worktrees=reply.get("worktrees"),
                    error=reply.get("error"),
                )
            await comm.send_input(
                {"type": "websocket.receive", "text": encode_host_frame(reply_frame)}
            )

    drain_task = asyncio.create_task(_drain())
    try:
        yield app, registry, comm, replies
    finally:
        drain_task.cancel()
        try:
            with contextlib.suppress(asyncio.CancelledError):
                await drain_task
        finally:
            await comm.send_input({"type": "websocket.disconnect", "code": 1000})
            await comm.wait(timeout=5.0)


async def test_list_worktrees_survives_idle_mock_host(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """The mock host remains connected while no requests are in flight."""
    app, registry, comm, replies = wt_setup
    replies["/projects/repo"] = {"worktrees": []}
    await asyncio.sleep(0.75)
    assert not comm.future.done()
    assert registry.get(_HOST_ID) is not None
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(
            f"/v1/hosts/{_HOST_ID}/worktrees", params={"path": "/projects/repo"}
        )
    assert response.status_code == 200, response.text
    assert response.json()["data"] == []


@pytest.mark.parametrize("legacy_provider", [False, True])
async def test_list_worktrees_returns_data(
    legacy_provider: bool,
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """The endpoint returns ``{"object": "list", "data": [...]}`` from the host."""
    app, _reg, _comm, replies = wt_setup
    replies["/Users/corey/repo"] = {
        "worktrees": [
            {
                "path": "/Users/corey/repo",
                "branch": "main",
                "is_main": True,
                "detached": False,
                **({"remote_provider": "github"} if legacy_provider else {}),
                "updated_at": 1_700_000_000,
            },
            {
                "path": "/Users/corey/repo-worktrees/feature-x",
                "branch": "feature/x",
                "is_main": False,
                "detached": False,
                **({"remote_provider": "github"} if legacy_provider else {}),
                "updated_at": 1_700_000_100,
            },
        ],
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(
            f"/v1/hosts/{_HOST_ID}/worktrees",
            params={"path": "/Users/corey/repo"},
        )
    assert resp.status_code == 200, resp.text
    payload = resp.json()
    assert payload["object"] == "list"
    branches = [w["branch"] for w in payload["data"]]
    assert branches == ["main", "feature/x"]
    assert payload["data"][1]["is_main"] is False
    assert payload["data"] == [
        {**tree, "status_state": "not_requested"}
        for tree in replies["/Users/corey/repo"]["worktrees"]
    ]
    assert [worktree["updated_at"] for worktree in payload["data"]] == [
        1_700_000_000,
        1_700_000_100,
    ]


async def test_list_worktrees_passes_through_legacy_entries_without_metadata(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """An older host response remains valid without optional metadata."""
    app, _reg, _comm, replies = wt_setup
    replies["/Users/corey/legacy"] = {
        "worktrees": [
            {
                "path": "/Users/corey/legacy",
                "branch": "main",
                "is_main": True,
                "detached": False,
            }
        ],
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(
            f"/v1/hosts/{_HOST_ID}/worktrees",
            params={"path": "/Users/corey/legacy", "status": "1"},
        )
    assert resp.status_code == 200, resp.text
    assert resp.json()["data"] == [
        {**tree, "status_state": "unsupported"}
        for tree in replies["/Users/corey/legacy"]["worktrees"]
    ]
    assert replies["/Users/corey/legacy"]["requested_status"] is True


async def test_list_worktrees_status_flag_reaches_host_and_preserves_fields(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """The opt-in flag and host status must survive the REST and frame boundary."""
    app, _reg, _comm, replies = wt_setup
    entry = {"path": "/repo", "branch": "main", "is_main": True, "detached": False}
    status = {
        "ahead": 2,
        "behind": 1,
        "upstream": "origin/main",
        "upstream_kind": "tracking",
        "dirty": 2,
        "last_commit_subject": "feature",
    }
    replies["/repo"] = {"worktrees": [entry]}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(
            f"/v1/hosts/{_HOST_ID}/worktrees", params={"path": "/repo", "status": "0"}
        )
        assert response.json()["data"] == [{**entry, "status_state": "not_requested"}]
        assert replies["/repo"]["requested_status"] is False
        replies["/repo"]["worktrees"] = [
            {**entry, **status, "status_state": "ready"},
            {**entry, "path": "/clean", "dirty": 0, "status_state": "ready"},
            {**entry, "path": "/failed", "status_state": "error", "status_error": "git failed"},
        ]
        response = await client.get(
            f"/v1/hosts/{_HOST_ID}/worktrees", params={"path": "/repo", "status": "1"}
        )
    assert response.status_code == 200
    assert replies["/repo"]["requested_status"] is True
    assert response.json()["data"] == replies["/repo"]["worktrees"]


async def test_list_worktrees_non_git_path_400(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """A non-git path (host reports failed) maps to 400 so the picker shows nothing."""
    app, _reg, _comm, _replies = wt_setup
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # No reply registered → the drain replies "failed: not a git repository".
        resp = await client.get(
            f"/v1/hosts/{_HOST_ID}/worktrees",
            params={"path": "/tmp/not-a-repo"},
        )
    assert resp.status_code == 400, resp.text


async def test_list_worktrees_missing_path_param_422(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """The ``path`` query param is required."""
    app, _reg, _comm, _replies = wt_setup
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(f"/v1/hosts/{_HOST_ID}/worktrees")
    assert resp.status_code == 422, resp.text


async def test_list_worktrees_unknown_host_404(
    wt_app: tuple[FastAPI, HostRegistry, HostStore, SqlAlchemyConversationStore],
) -> None:
    """An unknown host id yields 404 (existence is gated before the offline check)."""
    app, _reg, _hs, _cs = wt_app
    # Use a host id that no other test or tunnel registers — never "offline", just absent.
    unknown_id = "1e498b8cd21815434fca9278770ff1d1"
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(
            f"/v1/hosts/{unknown_id}/worktrees",
            params={"path": "/Users/corey/repo"},
        )
    # No host record exists for this id → 404, not 409 ("offline").
    assert resp.status_code == 404, resp.text


async def test_branches_route_proxies_limit_and_returns_host_payload(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """GET /branches forwards path+limit and returns the host's payload verbatim."""
    app, _reg, _comm, replies = wt_setup
    payload = {
        "repo_root": "/r",
        "default_base": "origin/main",
        "local": [{"name": "main", "updated_at": 5, "checked_out_at": "/r"}],
        "remote": [],
        "truncated": False,
    }
    replies["branches:/r/sub"] = {"data": payload}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(
            f"/v1/hosts/{_HOST_ID}/branches", params={"path": "/r/sub", "limit": 7}
        )
        too_big = await client.get(
            f"/v1/hosts/{_HOST_ID}/branches", params={"path": "/r/sub", "limit": 1001}
        )
    assert resp.status_code == 200, resp.text
    assert resp.json() == payload
    assert app.state.repo_frames_for_test[0].params == {"path": "/r/sub", "limit": 7}
    assert too_big.status_code == 422


async def test_repo_config_put_conflict_returns_409_with_current_sha(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """A stale if_match must surface as 409 carrying the sha so the client can re-read."""
    app, _reg, _comm, replies = wt_setup
    replies["repo_config_write:/r"] = {
        "status": "failed",
        "code": "conflict",
        "error": "config changed since it was read",
        "current_sha256": "abc",
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.put(
            f"/v1/hosts/{_HOST_ID}/repo-config",
            params={"path": "/r"},
            json={"content": "a = 1\n", "if_match": "old"},
        )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["current_sha256"] == "abc"


@pytest.mark.parametrize(("code", "status"), [("unprocessable", 422), ("invalid", 400)])
async def test_repo_config_put_maps_host_failure_classes(
    code: str,
    status: int,
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """Invalid TOML maps to 422 and unsafe targets/non-repos to 400, with the host message."""
    app, _reg, _comm, replies = wt_setup
    replies["repo_config_write:/r"] = {"status": "failed", "code": code, "error": "boom"}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.put(
            f"/v1/hosts/{_HOST_ID}/repo-config",
            params={"path": "/r"},
            json={"content": "x", "if_match": None},
        )
    assert resp.status_code == status
    assert resp.json()["detail"] == "boom"


async def test_repo_config_put_rejects_oversized_body_before_host(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """A body over the cap is 422 at the edge; the host is never contacted."""
    app, _reg, _comm, _replies = wt_setup
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.put(
            f"/v1/hosts/{_HOST_ID}/repo-config",
            params={"path": "/r"},
            json={"content": "#" * 65537, "if_match": None},
        )
    assert resp.status_code == 422
    assert app.state.repo_frames_for_test == []


async def test_repo_routes_409_for_offline_host(
    wt_app: tuple[FastAPI, HostRegistry, HostStore, SqlAlchemyConversationStore],
) -> None:
    """A known host with no live tunnel yields 409, not a hang or 500."""
    app, _reg, host_store, _cs = wt_app
    host_store.upsert_on_connect(host_id=_HOST_ID, name=_HOST_NAME, user_id="local")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for route in ("branches", "repo-config"):
            # The bare test app has no global handler; the raised error maps to 409 there.
            with pytest.raises(OmnigentError) as caught:
                await client.get(f"/v1/hosts/{_HOST_ID}/{route}", params={"path": "/r"})
            assert caught.value.code == ErrorCode.CONFLICT


async def test_repo_routes_old_host_without_capability_409_without_waiting(
    wt_app: tuple[FastAPI, HostRegistry, HostStore, SqlAlchemyConversationStore],
) -> None:
    """A host that lacks CAP_REPO_REQUESTS gets a clear 409 at once (it would drop the frame)."""
    app, registry, host_store, _cs = wt_app
    host_store.upsert_on_connect(host_id=_HOST_ID, name=_HOST_NAME, user_id="local")
    ws = type("WS", (), {"send_text": lambda self, d: None})()
    conn = registry.register(
        host_id=_HOST_ID,
        ws=ws,  # type: ignore[arg-type]
        hello=HostHelloFrame(version="0.21.0", frame_protocol_version=1, name=_HOST_NAME),
        owner=None,
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(f"/v1/hosts/{_HOST_ID}/branches", params={"path": "/r"})
    assert resp.status_code == 409, resp.text
    assert "update omnigent on the host" in resp.json()["detail"]
    assert conn.outbound_queue.empty()


@pytest.mark.parametrize(
    ("route", "op"),
    [("repo-native-hooks", "repo_native_hooks_read"), ("repo-remote", "repo_remote_read")],
)
async def test_repo_read_routes_send_their_op_and_return_host_payload(
    route: str,
    op: str,
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """Catches a route wired to the wrong host op or reshaping the host's answer."""
    app, _reg, _comm, replies = wt_setup
    payload = {"repo_root": "/r", "remote_url": None, "files": []}
    replies[f"{op}:/r/sub"] = {"data": payload}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(f"/v1/hosts/{_HOST_ID}/{route}", params={"path": "/r/sub"})
    assert resp.status_code == 200, resp.text
    assert resp.json() == payload
    sent = app.state.repo_frames_for_test[0]
    assert (sent.op, sent.params) == (op, {"path": "/r/sub"})


async def test_repo_read_routes_old_host_409_without_sending(
    wt_app: tuple[FastAPI, HostRegistry, HostStore, SqlAlchemyConversationStore],
) -> None:
    """Catches a host with repo-config but no hook reads being sent a frame it can't run."""
    app, registry, host_store, _cs = wt_app
    host_store.upsert_on_connect(host_id=_HOST_ID, name=_HOST_NAME, user_id="local")
    ws = type("WS", (), {"send_text": lambda self, d: None})()
    conn = registry.register(
        host_id=_HOST_ID,
        ws=ws,  # type: ignore[arg-type]
        hello=HostHelloFrame(
            version="0.24.0",
            frame_protocol_version=1,
            name=_HOST_NAME,
            capabilities=[CAP_REPO_REQUESTS],
        ),
        owner=None,
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        responses = [
            await client.get(f"/v1/hosts/{_HOST_ID}/{route}", params={"path": "/r"})
            for route in ("repo-native-hooks", "repo-remote")
        ]
        responses.append(
            await client.post(
                f"/v1/hosts/{_HOST_ID}/repo-clone",
                json={"url": "https://github.com/acme/app", "destination": "/r"},
            )
        )
    assert [r.status_code for r in responses] == [409, 409, 409]
    assert all("update omnigent on the host" in r.json()["detail"] for r in responses)
    assert conn.outbound_queue.empty()


_CLONE_BODY = {"url": "git@github.com:Acme/App.git", "destination": "/code/app"}


async def test_repo_clone_sends_url_and_destination_and_returns_host_payload(
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """Catches the clone route sending the wrong op or refusing a matching repo_key."""
    app, _reg, _comm, replies = wt_setup
    payload = {"path": "/code/app", "remote_url": "github.com:Acme/App.git"}
    replies["repo_clone:/code/app"] = {"data": payload}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(
            f"/v1/hosts/{_HOST_ID}/repo-clone",
            json={**_CLONE_BODY, "repo_key": "github.com/acme/app"},
        )
    assert resp.status_code == 200, resp.text
    assert resp.json() == payload
    [sent] = app.state.repo_frames_for_test
    assert (sent.op, sent.params) == (
        "repo_clone",
        {"path": "/code/app", "url": _CLONE_BODY["url"]},
    )


@pytest.mark.parametrize(
    ("code", "status"),
    [
        ("invalid_destination", 400),
        ("destination_not_allowed", 400),
        ("destination_not_empty", 409),
        ("clone_failed", 422),
    ],
)
async def test_repo_clone_maps_host_failures_to_typed_errors(
    code: str,
    status: int,
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """Catches the client losing why a clone was refused."""
    app, _reg, _comm, replies = wt_setup
    replies["repo_clone:/code/app"] = {"status": "failed", "error": "no", "code": code}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(f"/v1/hosts/{_HOST_ID}/repo-clone", json=_CLONE_BODY)
    assert resp.status_code == status, resp.text
    assert resp.json()["detail"] == {"code": code, "message": "no"}


@pytest.mark.parametrize(
    ("body", "code"),
    [
        ({"url": "https://u:tok@github.com/acme/app"}, "invalid_clone_url"),
        ({"url": "file:///srv/acme/app"}, "invalid_clone_url"),
        ({"repo_key": "github.com/acme/other"}, "repo_key_mismatch"),
        ({"destination": " "}, "invalid_destination"),
    ],
)
async def test_repo_clone_refuses_bad_url_before_the_host(
    body: dict[str, str],
    code: str,
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """Catches a secret-bearing, local or mislabelled URL reaching the host."""
    app, _reg, _comm, _replies = wt_setup
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(f"/v1/hosts/{_HOST_ID}/repo-clone", json={**_CLONE_BODY, **body})
    assert resp.status_code == 400, resp.text
    assert resp.json()["detail"]["code"] == code
    assert "tok" not in resp.text
    assert app.state.repo_frames_for_test == []


@pytest.mark.parametrize("header", ["runner", "agent"])
async def test_repo_clone_refuses_runners_and_agents(
    header: str,
    wt_setup: tuple[FastAPI, HostRegistry, ApplicationCommunicator, dict[str, dict[str, Any]]],
) -> None:
    """Catches an agent or runner cloning onto the user's machine."""
    app, _reg, _comm, _replies = wt_setup
    name = ORCHESTRATION_SOURCE_HEADER if header == "agent" else RUNNER_TUNNEL_TOKEN_HEADER
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        with pytest.raises(OmnigentError) as caught:
            await client.post(
                f"/v1/hosts/{_HOST_ID}/repo-clone", json=_CLONE_BODY, headers={name: "x"}
            )
    assert caught.value.code == ErrorCode.APPROVAL_REQUIRES_USER
    assert caught.value.http_status == 403
    assert app.state.repo_frames_for_test == []


async def test_repo_routes_owner_only(
    wt_app: tuple[FastAPI, HostRegistry, HostStore, SqlAlchemyConversationStore],
) -> None:
    """Another user's host is 403 on every repo route, before any frame is sent."""
    from omnigent.server.auth import AuthProvider

    _app, _reg, host_store, conv_store = wt_app

    class _Stub(AuthProvider):
        """Reads the caller from X-Test-User."""

        def get_user_id(self, request: Any) -> str | None:
            """Return the X-Test-User header.

            :param request: FastAPI request.
            :returns: Header value or ``None``.
            """
            return request.headers.get("X-Test-User")

    registry = HostRegistry()
    auth_app = FastAPI()
    auth_app.include_router(
        create_hosts_router(registry, host_store, conv_store, auth_provider=_Stub()),
        prefix="/v1",
    )
    host_store.upsert_on_connect(host_id=_HOST_ID, name=_HOST_NAME, user_id="alice@example.com")
    headers = {"X-Test-User": "bob@example.com"}
    async with AsyncClient(
        transport=ASGITransport(app=auth_app), base_url="http://test"
    ) as client:
        url = f"/v1/hosts/{_HOST_ID}"
        responses = [
            await client.get(f"{url}/branches", params={"path": "/r"}, headers=headers),
            await client.get(f"{url}/repo-config", params={"path": "/r"}, headers=headers),
            await client.put(
                f"{url}/repo-config",
                params={"path": "/r"},
                json={"content": "", "if_match": None},
                headers=headers,
            ),
            await client.get(f"{url}/repo-native-hooks", params={"path": "/r"}, headers=headers),
            await client.get(f"{url}/repo-remote", params={"path": "/r"}, headers=headers),
            await client.post(
                f"{url}/repo-clone",
                json={"url": "https://github.com/acme/app", "destination": "/r"},
                headers=headers,
            ),
        ]
    assert [r.status_code for r in responses] == [403] * 6
