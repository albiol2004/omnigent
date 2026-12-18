"""Conditional fallback bookkeeping must not erase a newer model selection."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from omnigent.server.routes._sessions.helpers import _persist_external_model_change
from omnigent.server.routes.sessions import routes_core
from omnigent.server.schemas import SessionEventInput
from omnigent.stores.conversation_store.sqlalchemy_store import SqlAlchemyConversationStore
from tests.server.helpers import create_test_agent

pytestmark = pytest.mark.asyncio

_REJECTED_PICK = "gpt-5.4-retired"
_NEW_PICK = "gpt-5.6-sol"


async def _create_pinned_session(client: httpx.AsyncClient) -> str:
    """Create a session with the rejected pick and an unrelated effort setting."""
    agent = await create_test_agent(client)
    response = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "initial_items": [],
            "model_override": _REJECTED_PICK,
            "reasoning_effort": "high",
        },
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def test_conditional_reset_clears_only_matching_pick_without_live_forward(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A running fallback needs a metadata reset, not another terminal command."""
    session_id = await _create_pinned_session(client)
    forward = AsyncMock()
    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", forward)

    response = await client.post(
        f"/v1/sessions/{session_id}/model-override/reset",
        json={"expected_model_override": _REJECTED_PICK},
    )

    assert response.status_code == 200, response.text
    assert response.json() == {"reset": True}
    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.status_code == 200
    assert snapshot.json()["model_override"] is None
    assert snapshot.json()["reasoning_effort"] == "high"
    forward.assert_not_awaited()


@pytest.mark.parametrize("new_pick", [_NEW_PICK, None])
async def test_conditional_reset_preserves_a_newer_selection(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    new_pick: str | None,
) -> None:
    """Choosing another model or Default makes the original reset a no-op."""
    session_id = await _create_pinned_session(client)
    changed = await client.patch(
        f"/v1/sessions/{session_id}",
        json={"model_override": new_pick or "default", "silent": True},
    )
    assert changed.status_code == 200, changed.text
    forward = AsyncMock()
    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", forward)

    response = await client.post(
        f"/v1/sessions/{session_id}/model-override/reset",
        json={"expected_model_override": _REJECTED_PICK},
    )

    assert response.status_code == 200, response.text
    assert response.json() == {"reset": False}
    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.status_code == 200
    assert snapshot.json()["model_override"] == new_pick
    assert snapshot.json()["reasoning_effort"] == "high"
    forward.assert_not_awaited()


async def test_conditional_reset_rechecks_selection_after_route_snapshot(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A selection made after the route reads the session must also survive."""
    session_id = await _create_pinned_session(client)
    original = SqlAlchemyConversationStore.clear_model_override_if_matches

    def clear_after_model_change(
        store: SqlAlchemyConversationStore,
        conversation_id: str,
        expected_model_override: str,
    ) -> bool:
        store.update_conversation(conversation_id, model_override=_NEW_PICK)
        return original(store, conversation_id, expected_model_override)

    monkeypatch.setattr(
        SqlAlchemyConversationStore, "clear_model_override_if_matches", clear_after_model_change
    )

    response = await client.post(
        f"/v1/sessions/{session_id}/model-override/reset",
        json={"expected_model_override": _REJECTED_PICK},
    )

    assert response.status_code == 200, response.text
    assert response.json() == {"reset": False}
    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.status_code == 200
    assert snapshot.json()["model_override"] == _NEW_PICK


@pytest.mark.parametrize(
    ("body", "expected_status"),
    [
        ({}, 422),
        ({"expected_model_override": None}, 422),
        ({"expected_model_override": ""}, 422),
        ({"expected_model_override": "   "}, 400),
        ({"expected_model_override": "a b"}, 400),
        ({"expected_model_override": "a" * 257}, 400),
        ({"expected_model_override": _REJECTED_PICK, "model_override": "default"}, 422),
    ],
)
async def test_conditional_reset_rejects_invalid_preconditions_without_mutation(
    client: httpx.AsyncClient,
    body: dict[str, Any],
    expected_status: int,
) -> None:
    """A missing or malformed expected pick must never become an unconditional reset."""
    session_id = await _create_pinned_session(client)

    response = await client.post(f"/v1/sessions/{session_id}/model-override/reset", json=body)

    assert response.status_code == expected_status, response.text
    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.status_code == 200
    assert snapshot.json()["model_override"] == _REJECTED_PICK


@pytest.mark.parametrize("exists", [False, True])
async def test_conditional_reset_requires_an_existing_agent_bound_session(
    client: httpx.AsyncClient,
    db_uri: str,
    exists: bool,
) -> None:
    """Missing rows and unbound conversations are not sessions to reset."""
    store = SqlAlchemyConversationStore(db_uri)
    session_id = "c3a813be1af44216b2ad6e3c6290a72"
    if exists:
        session_id = store.create_conversation().id
        store.update_conversation(session_id, model_override=_REJECTED_PICK)

    response = await client.post(
        f"/v1/sessions/{session_id}/model-override/reset",
        json={"expected_model_override": _REJECTED_PICK},
    )

    assert response.status_code == 404, response.text
    if exists:
        conversation = store.get_conversation(session_id)
        assert conversation is not None
        assert conversation.model_override == _REJECTED_PICK


async def _pick_model(client: httpx.AsyncClient, session_id: str, model: str) -> None:
    response = await client.patch(f"/v1/sessions/{session_id}", json={"model_override": model})
    assert response.status_code == 200, response.text


async def _report_model(client: httpx.AsyncClient, session_id: str, model: str) -> None:
    response = await client.post(
        f"/v1/sessions/{session_id}/events",
        json={"type": "external_model_change", "data": {"model": model}},
    )
    assert response.status_code == 202, response.text


async def test_reset_of_rejected_pick_clears_its_expectation(client: httpx.AsyncClient) -> None:
    """Catches a retired pick leaving an expectation that ignores the fallback's report."""
    session_id = await _create_pinned_session(client)
    await _pick_model(client, session_id, _NEW_PICK)
    reset = await client.post(
        f"/v1/sessions/{session_id}/model-override/reset",
        json={"expected_model_override": _NEW_PICK},
    )
    assert reset.json() == {"reset": True}

    await _report_model(client, session_id, "claude-sonnet-4-6")

    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.json()["model_override"] == "claude-sonnet-4-6"


async def test_delayed_matching_report_cannot_clear_a_newer_expectation(
    client: httpx.AsyncClient, db_uri: str
) -> None:
    """Catches a report deciding from a stale snapshot and deleting a newer pick's expectation."""
    session_id = await _create_pinned_session(client)
    store = SqlAlchemyConversationStore(db_uri)
    await _pick_model(client, session_id, "claude-opus-4-8")
    stale_snapshot = store.get_conversation(session_id)
    assert stale_snapshot is not None
    await _pick_model(client, session_id, "claude-haiku-4-5")

    await _persist_external_model_change(
        session_id,
        stale_snapshot,
        SessionEventInput(type="external_model_change", data={"model": "claude-opus-4-8"}),
        store,
    )
    await _report_model(client, session_id, "claude-sonnet-4-6")

    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.json()["model_override"] == "claude-haiku-4-5"


@pytest.mark.parametrize("silent_value", ["default", "claude-haiku-4-5"])
async def test_silent_model_write_clears_the_pending_expectation(
    client: httpx.AsyncClient, silent_value: str
) -> None:
    """Catches a silent write leaving an old pick's expectation to block the harness's report."""
    session_id = await _create_pinned_session(client)
    await _pick_model(client, session_id, "claude-opus-4-8")
    silent = await client.patch(
        f"/v1/sessions/{session_id}", json={"model_override": silent_value, "silent": True}
    )
    assert silent.status_code == 200, silent.text

    await _report_model(client, session_id, "claude-sonnet-4-6")

    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.json()["model_override"] == "claude-sonnet-4-6"


async def test_repeating_a_user_pick_keeps_its_expectation(client: httpx.AsyncClient) -> None:
    """Catches a same-value user PATCH dropping the guard so a replayed old report reverts it."""
    session_id = await _create_pinned_session(client)
    await _pick_model(client, session_id, "claude-opus-4-8")
    await _pick_model(client, session_id, "claude-opus-4-8")

    await _report_model(client, session_id, "claude-sonnet-4-6")

    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.json()["model_override"] == "claude-opus-4-8"


async def test_confirmed_codex_model_with_refused_effort_is_a_503_keeping_only_the_model(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Catches a refused effort fallback (500, empty body) being reported as a full 200."""
    agent = await create_test_agent(client)
    created = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "labels": {"omnigent.wrapper": "codex-native-ui"},
            "model_override": "gpt-5.4",
            "reasoning_effort": "xhigh",
        },
    )
    assert created.status_code == 201, created.text
    session_id = created.json()["id"]

    async def forward(_session_id: str, _router: Any, event: dict[str, Any], **_: Any) -> Any:
        # An older runner applies the model alone, then fails the separate effort step.
        status = 200 if event["type"] == "model_change" else 500
        return routes_core._RunnerForwardResult(status_code=status, body="{}")

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", forward)
    response = await client.patch(
        f"/v1/sessions/{session_id}",
        json={"model_override": "gpt-6-sol", "reasoning_effort": "max"},
    )

    assert response.status_code == 503, response.text
    error = response.json()["error"]
    assert error["code"] == "runner_unavailable"
    assert "reasoning effort" in error["message"]
    assert "model and reasoning effort" not in error["message"]
    snapshot = (await client.get(f"/v1/sessions/{session_id}")).json()
    assert snapshot["model_override"] == "gpt-6-sol"
    assert snapshot["reasoning_effort"] == "xhigh"


async def test_stale_relay_usage_model_is_not_persisted_while_another_pick_is_expected(
    client: httpx.AsyncClient, db_uri: str
) -> None:
    """Catches a late SDK usage report of the old model overwriting `reported_model` mid-pick."""
    from omnigent.server.routes._sessions.orchestration import _persist_relay_reported_model

    session_id = await _create_pinned_session(client)
    store = SqlAlchemyConversationStore(db_uri)
    await _pick_model(client, session_id, "claude-haiku-4-5")

    stale = await _persist_relay_reported_model(
        {"usage": {"model": "claude-sonnet-4-6"}}, session_id, store
    )

    assert stale is not None
    persisted = store.get_conversation(session_id)
    assert persisted is not None
    assert persisted.reported_model is None
    assert persisted.model_override == "claude-haiku-4-5"

    await _persist_relay_reported_model(
        {"usage": {"model": "claude-haiku-4-5"}}, session_id, store
    )
    persisted = store.get_conversation(session_id)
    assert persisted is not None and persisted.reported_model == "claude-haiku-4-5"
    # The matching report retired the expectation without touching the user's override.
    await _persist_relay_reported_model(
        {"usage": {"model": "claude-sonnet-4-6"}}, session_id, store
    )
    persisted = store.get_conversation(session_id)
    assert persisted is not None and persisted.reported_model == "claude-sonnet-4-6"


@pytest.mark.parametrize("runner_body", ["{}", '{"error": "codex_native_model_refused"}'])
async def test_refused_hostless_codex_model_change_is_a_503_that_restores_the_pick(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch, runner_body: str
) -> None:
    """Catches a runner 500 on a hostless Codex PATCH answering 200 with the pick kept."""
    agent = await create_test_agent(client)
    created = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "labels": {"omnigent.wrapper": "codex-native-ui"},
            "model_override": "gpt-5.4",
        },
    )
    assert created.status_code == 201, created.text
    session_id = created.json()["id"]

    async def refuse(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return routes_core._RunnerForwardResult(status_code=500, body=runner_body)

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", refuse)
    response = await client.patch(
        f"/v1/sessions/{session_id}", json={"model_override": "gpt-6-sol"}
    )

    assert response.status_code == 503, response.text
    store = SqlAlchemyConversationStore(db_uri)
    persisted = store.get_conversation(session_id)
    assert persisted is not None and persisted.model_override == "gpt-5.4"
    # The refused pick left no expectation behind to block the terminal's own report.
    await _report_model(client, session_id, "claude-sonnet-4-6")
    persisted = store.get_conversation(session_id)
    assert persisted is not None and persisted.model_override == "claude-sonnet-4-6"
