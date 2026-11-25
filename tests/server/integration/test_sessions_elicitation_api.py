"""
Integration tests for the elicitation REST API endpoints.

Covers the ``GET`` and ``POST`` elicitation endpoints exercised as a
standalone REST flow (no REPL, no SSE client). The companion file
``test_sessions_elicitation_resolve_url.py`` covers the round-trip
resolve path (park a real Future, resolve via URL, assert the hook
returns the correct decision). This file fills the remaining gaps:

- GET returns the correct pending-request shape (fields, types).
- POST resolve for an already-resolved elicitation is idempotent (202).
- GET after resolution returns ``status: "resolved"``.
- GET/POST against a valid session with a nonexistent elicitation id.
- ``GET /v1/elicitations/pending`` discovery: pending, resolved, sub-agent
  attribution, visibility, and constant cost in the session count.

Uses the shared ``client`` fixture (real stores + mock LLM) and the
``_park_permission_hook`` helper from the resolve-URL module to create
real parked elicitations without duplicating the hook machinery.
"""

from __future__ import annotations

import asyncio
import contextlib

import httpx
import pytest

from omnigent.stores.conversation_store.sqlalchemy_store import SqlAlchemyConversationStore
from tests.server.helpers import create_test_agent

# Re-use the hook-parking helpers from the sibling module so we don't
# duplicate the SSE-drain + PermissionRequest machinery.
from tests.server.integration.test_sessions_elicitation_resolve_url import (
    _claude_permission_payload,
    _create_child_session,
    _create_session,
    _park_permission_hook,
    _park_permission_hook_on,
)

pytestmark = pytest.mark.asyncio


# ── GET /sessions/{id}/elicitations/{eid} ────────────────


async def test_get_pending_elicitation_shape(client: httpx.AsyncClient) -> None:
    """
    GET on a pending elicitation returns status "pending" with the
    expected top-level keys and correct types.
    """
    from omnigent.runtime import pending_elicitations

    agent = await create_test_agent(client, "test-get-pending-shape")
    session_id = await _create_session(client, agent["id"])
    hook_task, elicitation_id = await _park_permission_hook(client, session_id)

    try:
        resp = await client.get(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}",
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()

        # Shape assertions: every expected key present with correct type.
        assert data["status"] == "pending"
        assert isinstance(data["message"], str) and data["message"]
        assert isinstance(data["phase"], str)
        assert isinstance(data["policy_name"], str)
        assert isinstance(data["content_preview"], str)

        # Clean up: resolve so the hook doesn't leak.
        await client.post(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
            json={"action": "decline"},
        )
        async with asyncio.timeout(5):
            _ = await hook_task
    finally:
        if not hook_task.done():
            hook_task.cancel()
            await asyncio.gather(hook_task, return_exceptions=True)
        pending_elicitations.reset_for_tests()


async def test_get_nonexistent_elicitation_on_valid_session(
    client: httpx.AsyncClient,
) -> None:
    """
    GET with a valid session but unknown elicitation id returns
    ``status: "resolved"`` (not 404), since the elicitation may have
    been resolved before the page loaded.
    """
    agent = await create_test_agent(client, "test-get-nonexistent-eid")
    session_id = await _create_session(client, agent["id"])

    resp = await client.get(
        f"/v1/sessions/{session_id}/elicitations/elicit_does_not_exist",
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["status"] == "resolved"
    # Resolved responses must NOT leak pending-only fields.
    assert "message" not in data
    assert "phase" not in data
    assert "policy_name" not in data


async def test_get_nonexistent_session_returns_404(
    client: httpx.AsyncClient,
) -> None:
    """
    GET against a session that does not exist returns 404.
    """
    resp = await client.get(
        "/v1/sessions/conv_no_such_session/elicitations/elicit_irrelevant",
    )
    assert resp.status_code == 404, resp.text


async def test_get_after_resolution_returns_resolved(
    client: httpx.AsyncClient,
) -> None:
    """
    After resolving an elicitation, GET returns ``status: "resolved"``.

    Parks a real elicitation, resolves it, then asserts the GET
    endpoint no longer reports it as pending.
    """
    from omnigent.runtime import pending_elicitations

    agent = await create_test_agent(client, "test-get-after-resolve")
    session_id = await _create_session(client, agent["id"])
    hook_task, elicitation_id = await _park_permission_hook(client, session_id)

    try:
        # Resolve it.
        verdict = await client.post(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
            json={"action": "accept"},
        )
        assert verdict.status_code == 202, verdict.text
        async with asyncio.timeout(5):
            _ = await hook_task

        # GET should now show resolved.
        resp = await client.get(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}",
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["status"] == "resolved"
    finally:
        if not hook_task.done():
            hook_task.cancel()
            await asyncio.gather(hook_task, return_exceptions=True)
        pending_elicitations.reset_for_tests()


# ── POST /sessions/{id}/elicitations/{eid}/resolve ───────


async def test_post_resolve_nonexistent_session_returns_404(
    client: httpx.AsyncClient,
) -> None:
    """
    POST resolve against a nonexistent session returns 404.
    """
    resp = await client.post(
        "/v1/sessions/conv_no_such_session/elicitations/elicit_irrelevant/resolve",
        json={"action": "accept"},
    )
    assert resp.status_code == 404, resp.text


async def test_post_resolve_already_resolved_is_idempotent(
    client: httpx.AsyncClient,
) -> None:
    """
    Resolving an already-resolved elicitation returns 202 (no-op).

    The ``_resolve_elicitation`` helper skips a done Future gracefully,
    so a double-submit from the UI must not error.
    """
    from omnigent.runtime import pending_elicitations

    agent = await create_test_agent(client, "test-double-resolve")
    session_id = await _create_session(client, agent["id"])
    hook_task, elicitation_id = await _park_permission_hook(client, session_id)

    try:
        # First resolve — actually wakes the hook.
        first = await client.post(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
            json={"action": "accept"},
        )
        assert first.status_code == 202, first.text
        async with asyncio.timeout(5):
            _ = await hook_task

        # Second resolve — the Future is already done; should still 202.
        second = await client.post(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
            json={"action": "decline"},
        )
        assert second.status_code == 202, second.text
        assert second.json() == {"queued": False}
    finally:
        if not hook_task.done():
            hook_task.cancel()
            await asyncio.gather(hook_task, return_exceptions=True)
        pending_elicitations.reset_for_tests()


async def test_post_resolve_nonexistent_elicitation_on_valid_session(
    client: httpx.AsyncClient,
) -> None:
    """
    POST resolve with a valid session but unknown elicitation id
    returns 202 (idempotent no-op) — the elicitation may have already
    been resolved by timeout or another tab.
    """
    agent = await create_test_agent(client, "test-resolve-unknown-eid")
    session_id = await _create_session(client, agent["id"])

    resp = await client.post(
        f"/v1/sessions/{session_id}/elicitations/elicit_does_not_exist/resolve",
        json={"action": "accept"},
    )
    assert resp.status_code == 202, resp.text
    assert resp.json() == {"queued": False}


async def test_post_resolve_invalid_action_returns_422(
    client: httpx.AsyncClient,
) -> None:
    """
    A body with an invalid ``action`` value is rejected with 422
    before any resolution logic runs.
    """
    agent = await create_test_agent(client, "test-resolve-bad-action")
    session_id = await _create_session(client, agent["id"])

    resp = await client.post(
        f"/v1/sessions/{session_id}/elicitations/elicit_whatever/resolve",
        json={"action": "yolo"},
    )
    assert resp.status_code == 422, resp.text


# ── GET /elicitations/pending (approval discovery) ───────


def _pending_rows(resp: httpx.Response) -> dict[str, dict]:
    """Index a ``GET /v1/elicitations/pending`` response by ``session_id``."""
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["object"] == "list"
    rows = {row["session_id"]: row for row in body["data"]}
    assert len(rows) == len(body["data"]), "a session must be listed once"
    return rows


async def test_pending_discovery_lists_then_drops_resolved_prompt(
    client: httpx.AsyncClient,
) -> None:
    """
    A parked prompt is listed with its snapshot-shaped event, and drops off
    once resolved.

    Bug caught: the endpoint missing live prompts (relay never sees them) or
    serving a stale one after the verdict (relay re-raises a dead prompt).
    """
    from omnigent.runtime import pending_elicitations

    agent = await create_test_agent(client, "test-pending-discovery")
    session_id = await _create_session(client, agent["id"])
    assert _pending_rows(await client.get("/v1/elicitations/pending")) == {}

    hook_task, elicitation_id = await _park_permission_hook(client, session_id)
    try:
        rows = _pending_rows(await client.get("/v1/elicitations/pending"))
        assert set(rows) == {session_id}
        row = rows[session_id]
        assert row["agent_id"] == agent["id"]
        assert isinstance(row["updated_at"], int)
        assert row["parent_session_id"] is None
        assert row["root_session_id"] == session_id
        # Same event dicts the session snapshot exposes, so parsers are shared.
        snapshot = (await client.get(f"/v1/sessions/{session_id}")).json()
        assert row["pending_elicitations"] == snapshot["pending_elicitations"]
        assert [event["elicitation_id"] for event in row["pending_elicitations"]] == [
            elicitation_id
        ]

        verdict = await client.post(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
            json={"action": "accept"},
        )
        assert verdict.status_code == 202, verdict.text
        async with asyncio.timeout(5):
            _ = await hook_task
        assert _pending_rows(await client.get("/v1/elicitations/pending")) == {}
    finally:
        if not hook_task.done():
            hook_task.cancel()
            await asyncio.gather(hook_task, return_exceptions=True)
        pending_elicitations.reset_for_tests()


async def test_pending_discovery_attributes_child_prompt_to_child(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    A sub-agent's prompt is listed once, under the child that owns it, even
    though the parent's index also holds a mirrored copy.

    Bug caught: relying on the parent row's own count/snapshot hides a prompt
    raised only by a sub-agent, and listing the mirror too would show the
    same prompt twice (once under a session that cannot resolve it).
    """
    from omnigent.runtime import pending_elicitations

    agent = await create_test_agent(client, "test-pending-discovery-child")
    parent_id = await _create_session(client, agent["id"])
    child_id = _create_child_session(db_uri, parent_id=parent_id, agent_id=agent["id"])

    hook_task: asyncio.Task[httpx.Response] | None = None
    try:
        hook_task, event = await _park_permission_hook_on(
            client, child_id, parent_id, payload=_claude_permission_payload("Bash")
        )
        # Premise: the parent really holds the mirror, so dedup is exercised.
        assert pending_elicitations.snapshot_for(parent_id)

        rows = _pending_rows(await client.get("/v1/elicitations/pending"))
        assert set(rows) == {child_id}
        row = rows[child_id]
        assert row["parent_session_id"] == parent_id
        assert row["root_session_id"] == parent_id
        assert [e["elicitation_id"] for e in row["pending_elicitations"]] == [
            event["elicitation_id"]
        ]

        resp = await client.post(
            f"/v1/sessions/{child_id}/elicitations/{event['elicitation_id']}/resolve",
            json={"action": "decline"},
        )
        assert resp.status_code == 202, resp.text
        _ = await hook_task
        assert _pending_rows(await client.get("/v1/elicitations/pending")) == {}
    finally:
        if hook_task is not None and not hook_task.done():
            hook_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await hook_task
        pending_elicitations.reset_for_tests()


async def test_pending_discovery_lists_child_prompt_without_parent_mirror(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    A child prompt that never reached the parent's index is still listed.

    Bug caught: the list row's ``pending_elicitations_count`` only counts a
    session's own index entry, so a prompt whose ancestor mirror is missing
    (failed mirror, restart race) was invisible to any parent-based scan.
    """
    from omnigent.runtime import pending_elicitations

    agent = await create_test_agent(client, "test-pending-discovery-no-mirror")
    parent_id = await _create_session(client, agent["id"])
    child_id = _create_child_session(db_uri, parent_id=parent_id, agent_id=agent["id"])
    pending_elicitations.record_publish(
        child_id,
        {
            "type": "response.elicitation_request",
            "elicitation_id": "elicit_child_only",
            "params": {"message": "child asks"},
        },
    )
    try:
        listing = (await client.get("/v1/sessions?limit=200")).json()["data"]
        assert {item["id"]: item["pending_elicitations_count"] for item in listing}[
            parent_id
        ] == 0, "premise: the parent row does not report the child's prompt"

        rows = _pending_rows(await client.get("/v1/elicitations/pending"))
        assert set(rows) == {child_id}
        assert rows[child_id]["pending_elicitations"][0]["elicitation_id"] == "elicit_child_only"
        assert rows[child_id]["root_session_id"] == parent_id
    finally:
        pending_elicitations.reset_for_tests()


async def test_pending_discovery_hides_sessions_caller_cannot_see(
    auth_client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    Callers see only prompts on sessions (and sub-agents of sessions) they can
    read.

    Bug caught: the endpoint reading the global index without the session
    ACL, leaking one user's prompt text and session titles to every other
    user on a shared server.
    """
    from omnigent.runtime import pending_elicitations

    alice, bob = "alice@example.com", "bob@example.com"
    agent = await create_test_agent(auth_client, "test-pending-discovery-acl", user=alice)
    alice_session = await _create_session(auth_client, agent["id"], user=alice)
    alice_child = _create_child_session(db_uri, parent_id=alice_session, agent_id=agent["id"])
    bob_agent = await create_test_agent(auth_client, "test-pending-discovery-acl-bob", user=bob)
    bob_session = await _create_session(auth_client, bob_agent["id"], user=bob)
    for session_id in (alice_session, alice_child, bob_session):
        pending_elicitations.record_publish(
            session_id,
            {"type": "response.elicitation_request", "elicitation_id": f"elicit_{session_id}"},
        )
    try:
        as_alice = _pending_rows(
            await auth_client.get("/v1/elicitations/pending", headers={"X-Forwarded-Email": alice})
        )
        as_bob = _pending_rows(
            await auth_client.get("/v1/elicitations/pending", headers={"X-Forwarded-Email": bob})
        )
        assert set(as_alice) == {alice_session, alice_child}
        assert set(as_bob) == {bob_session}
    finally:
        pending_elicitations.reset_for_tests()


async def test_pending_discovery_cost_is_independent_of_session_count(
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    With many idle sessions, the handler reads only the conversation rows of
    the sessions that have a pending prompt: no session listing, no
    transcript/item reads.

    Bug caught: the relay's slow path (paging every session, loading each
    transcript) creeping into the discovery endpoint, so its latency grows
    with the ~700 sessions again. Counts calls rather than timing.
    """
    from omnigent.runtime import pending_elicitations

    agent = await create_test_agent(client, "test-pending-discovery-cost")
    busy_session = await _create_session(client, agent["id"])
    store = SqlAlchemyConversationStore(db_uri)
    idle_count = 60
    for index in range(idle_count):
        store.create_conversation(title=f"idle-{index}", agent_id=agent["id"])
    pending_elicitations.record_publish(
        busy_session,
        {"type": "response.elicitation_request", "elicitation_id": "elicit_busy"},
    )

    calls: list[str] = []

    def _spy(name: str, original):
        def wrapper(self, *args, **kwargs):
            calls.append(name)
            return original(self, *args, **kwargs)

        return wrapper

    for name, member in list(vars(SqlAlchemyConversationStore).items()):
        if callable(member) and not name.startswith("_"):
            monkeypatch.setattr(SqlAlchemyConversationStore, name, _spy(name, member))
    try:
        rows = _pending_rows(await client.get("/v1/elicitations/pending"))
    finally:
        pending_elicitations.reset_for_tests()

    assert set(rows) == {busy_session}
    # Only the pending session's own row is read; nothing scales with idle_count.
    assert set(calls) <= {"get_conversation", "get_conversations"}, calls
    assert len(calls) <= 3, calls
