"""Conditional fallback bookkeeping must not erase a newer model selection."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from omnigent.server.routes._sessions.helpers import (
    _persist_external_model_change,
    _RunnerForwardResult,
)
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
        return _RunnerForwardResult(status_code=status, body="{}")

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
        return _RunnerForwardResult(status_code=500, body=runner_body)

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


async def test_explicit_pick_equal_to_last_reported_model_sets_the_expectation(
    client: httpx.AsyncClient,
) -> None:
    """Catches a same-value PATCH recording no expectation so a replayed old report wins."""
    session_id = await _create_pinned_session(client)
    await _report_model(client, session_id, "claude-haiku-4-5")
    await _pick_model(client, session_id, "claude-haiku-4-5")

    await _report_model(client, session_id, "claude-sonnet-4-6")

    snapshot = await client.get(f"/v1/sessions/{session_id}")
    assert snapshot.json()["model_override"] == "claude-haiku-4-5"


_PINNED_REFUSALS = {
    "flat": {"error": "session_account_pinned", "detail": "slot 2 now holds another account"},
    "nested": {
        "error": {"code": "session_account_pinned", "message": "slot 2 now holds another account"}
    },
}


async def _create_native_session(client: httpx.AsyncClient, wrapper: str) -> str:
    agent = await create_test_agent(client)
    created = await client.post(
        "/v1/sessions",
        json={
            "agent_id": agent["id"],
            "labels": {"omnigent.wrapper": wrapper},
            "model_override": "claude-sonnet-4-6" if wrapper.startswith("claude") else "gpt-5.4",
            "reasoning_effort": "low",
        },
    )
    assert created.status_code == 201, created.text
    return created.json()["id"]


@pytest.mark.parametrize("shape", sorted(_PINNED_REFUSALS))
@pytest.mark.parametrize("wrapper", ["claude-code-native-ui", "codex-native-ui"])
@pytest.mark.parametrize("field", ["model_override", "reasoning_effort"])
async def test_patch_refused_by_a_pinned_account_is_a_409_that_persists_nothing(
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
    shape: str,
    wrapper: str,
    field: str,
) -> None:
    """Catches the runner's pinned-account 409 becoming a 200 (Claude) or 503 (Codex)."""
    session_id = await _create_native_session(client, wrapper)
    store = SqlAlchemyConversationStore(db_uri)
    before = store.get_conversation(session_id)
    assert before is not None

    async def refuse(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return _RunnerForwardResult(status_code=409, body=json.dumps(_PINNED_REFUSALS[shape]))

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", refuse)
    new_value = "claude-opus-4-8" if field == "model_override" else "high"
    if field == "model_override" and wrapper.startswith("codex"):
        new_value = "gpt-6-sol"
    response = await client.patch(f"/v1/sessions/{session_id}", json={field: new_value})

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "session_account_pinned"
    after = store.get_conversation(session_id)
    assert after is not None
    assert after.model_override == before.model_override
    assert after.reasoning_effort == before.reasoning_effort
    # The refused pick left no expectation behind to block the terminal's own report.
    await _report_model(client, session_id, "claude-haiku-4-5")
    after = store.get_conversation(session_id)
    assert after is not None and after.model_override == "claude-haiku-4-5"


@pytest.mark.parametrize("field", ["model_override", "reasoning_effort"])
async def test_hostless_claude_patch_refused_with_a_runner_500_restores_the_previous_value(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    """Catches a runner 500 on a hostless Claude PATCH answering 200 with the new value kept."""
    session_id = await _create_native_session(client, "claude-code-native-ui")
    store = SqlAlchemyConversationStore(db_uri)
    before = store.get_conversation(session_id)
    assert before is not None

    async def refuse(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return _RunnerForwardResult(status_code=500, body="{}")

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", refuse)
    new_value = "claude-opus-4-8" if field == "model_override" else "high"
    response = await client.patch(f"/v1/sessions/{session_id}", json={field: new_value})

    assert response.status_code >= 400, response.text
    after = store.get_conversation(session_id)
    assert after is not None
    assert after.model_override == before.model_override
    assert after.reasoning_effort == before.reasoning_effort


async def test_non_user_write_of_an_equal_model_retires_the_expectation(
    client: httpx.AsyncClient, db_uri: str
) -> None:
    """Catches a fallback re-writing the same model leaving a stale expectation behind."""
    session_id = await _create_pinned_session(client)
    store = SqlAlchemyConversationStore(db_uri)
    await _pick_model(client, session_id, "claude-opus-4-8")

    store.update_conversation(session_id, model_override="claude-opus-4-8")
    await _report_model(client, session_id, "claude-sonnet-4-6")

    persisted = store.get_conversation(session_id)
    assert persisted is not None and persisted.model_override == "claude-sonnet-4-6"


async def test_pending_model_pick_is_not_the_sessions_model_until_the_runner_confirms(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Catches GET/list showing a pick the runner has not confirmed (and may still refuse)."""
    session_id = await _create_native_session(client, "claude-code-native-ui")
    forwarding = asyncio.Event()
    confirm = asyncio.Event()

    async def held(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        forwarding.set()
        await confirm.wait()
        return _RunnerForwardResult(status_code=204, body="")

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", held)
    pending = asyncio.create_task(
        client.patch(f"/v1/sessions/{session_id}", json={"model_override": "claude-opus-4-8"})
    )
    try:
        await asyncio.wait_for(forwarding.wait(), timeout=5)
        during = await client.get(f"/v1/sessions/{session_id}")
        listed = await client.get("/v1/sessions")
    finally:
        confirm.set()
    response = await asyncio.wait_for(pending, timeout=5)

    assert response.status_code == 200, response.text
    assert during.json()["model_override"] == "claude-sonnet-4-6"
    assert [row["model_override"] for row in listed.json()["data"] if row["id"] == session_id] == [
        "claude-sonnet-4-6"
    ]
    after = await client.get(f"/v1/sessions/{session_id}")
    assert after.json()["model_override"] == "claude-opus-4-8"


@pytest.mark.parametrize("field", ["model_override", "reasoning_effort"])
async def test_non_native_patch_with_a_runner_500_is_an_error_that_keeps_the_previous_value(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    """Catches an SDK-harness PATCH answering 200 and keeping the pick after a runner 500."""
    session_id = await _create_pinned_session(client)
    store = SqlAlchemyConversationStore(db_uri)
    before = store.get_conversation(session_id)
    assert before is not None

    async def refuse(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return _RunnerForwardResult(status_code=500, body="{}")

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", refuse)
    response = await client.patch(
        f"/v1/sessions/{session_id}",
        json={field: "claude-opus-4-8" if field == "model_override" else "low"},
    )

    assert response.status_code == 503, response.text
    after = store.get_conversation(session_id)
    assert after is not None
    assert (after.model_override, after.reasoning_effort) == (
        before.model_override,
        before.reasoning_effort,
    )


@pytest.mark.parametrize("shape", sorted(_PINNED_REFUSALS))
async def test_claude_model_and_effort_pinned_refusal_on_the_model_rolls_back_both(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch, shape: str
) -> None:
    """Catches an acknowledged effort staying stored after the model pick got the pin 409."""
    session_id = await _create_native_session(client, "claude-code-native-ui")
    store = SqlAlchemyConversationStore(db_uri)
    before = store.get_conversation(session_id)
    assert before is not None
    forwarded: list[str] = []

    async def forward(_session_id: str, _router: Any, event: dict[str, Any], **_: Any) -> Any:
        forwarded.append(event["type"])
        if event["type"] == "effort_change":
            return _RunnerForwardResult(status_code=204, body="")
        return _RunnerForwardResult(status_code=409, body=json.dumps(_PINNED_REFUSALS[shape]))

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", forward)
    response = await client.patch(
        f"/v1/sessions/{session_id}",
        json={"model_override": "claude-opus-4-8", "reasoning_effort": "high"},
    )

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "session_account_pinned"
    assert forwarded == ["effort_change", "model_change"]
    after = store.get_conversation(session_id)
    assert after is not None
    assert (after.model_override, after.reasoning_effort) == ("claude-sonnet-4-6", "low")


async def test_refused_pick_after_an_accepted_one_retires_the_expectation_not_the_override(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Catches an accepted pick's expectation outliving a later refusal and hiding a CLI /model."""
    session_id = await _create_native_session(client, "claude-code-native-ui")
    store = SqlAlchemyConversationStore(db_uri)
    answers = iter([204, 500])

    async def forward(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return _RunnerForwardResult(status_code=next(answers), body="{}")

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", forward)
    accepted = await client.patch(
        f"/v1/sessions/{session_id}", json={"model_override": "claude-opus-4-8"}
    )
    refused = await client.patch(
        f"/v1/sessions/{session_id}", json={"model_override": "claude-haiku-4-5"}
    )
    assert (accepted.status_code, refused.status_code) == (200, 503)
    mid = store.get_conversation(session_id)
    assert mid is not None and mid.model_override == "claude-opus-4-8"

    await _report_model(client, session_id, "claude-sonnet-4-6")

    after = store.get_conversation(session_id)
    assert after is not None and after.model_override == "claude-sonnet-4-6"


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (503, "{}"),
        (504, json.dumps({"error": "codex_native_settings_update_timeout"})),
    ],
    ids=["runner-503", "codex-timeout-504"],
)
@pytest.mark.parametrize(
    ("wrapper", "field", "new_value"),
    [
        ("claude-code-native-ui", "model_override", "claude-opus-4-8"),
        ("claude-code-native-ui", "reasoning_effort", "high"),
        ("codex-native-ui", "model_override", "gpt-6-sol"),
        ("codex-native-ui", "reasoning_effort", "high"),
        (None, "model_override", "claude-opus-4-8"),
        (None, "reasoning_effort", "low"),
    ],
)
async def test_only_a_2xx_confirms_a_live_change_whatever_the_harness(
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    body: str,
    wrapper: str | None,
    field: str,
    new_value: str,
) -> None:
    """Catches a 503 or a Codex timeout 504 answering 200 and persisting the pick."""
    session_id = (
        await _create_native_session(client, wrapper)
        if wrapper is not None
        else await _create_pinned_session(client)
    )
    store = SqlAlchemyConversationStore(db_uri)
    before = store.get_conversation(session_id)
    assert before is not None

    async def answer(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return _RunnerForwardResult(status_code=status, body=body)

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", answer)
    response = await client.patch(f"/v1/sessions/{session_id}", json={field: new_value})

    assert response.status_code == 503, response.text
    after = store.get_conversation(session_id)
    assert after is not None
    assert (after.model_override, after.reasoning_effort) == (
        before.model_override,
        before.reasoning_effort,
    )


@pytest.mark.parametrize("shape", sorted(_PINNED_REFUSALS))
async def test_codex_model_confirmed_then_effort_pinned_refuses_the_whole_request(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch, shape: str
) -> None:
    """Catches the 409 on the effort step leaving the model a 200 already switched in storage."""
    session_id = await _create_native_session(client, "codex-native-ui")
    store = SqlAlchemyConversationStore(db_uri)
    before = store.get_conversation(session_id)
    assert before is not None

    async def forward(_session_id: str, _router: Any, event: dict[str, Any], **_: Any) -> Any:
        if event["type"] == "model_change":
            # An older runner applies the model alone, then needs the separate effort step.
            return _RunnerForwardResult(status_code=200, body="{}")
        return _RunnerForwardResult(status_code=409, body=json.dumps(_PINNED_REFUSALS[shape]))

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", forward)
    response = await client.patch(
        f"/v1/sessions/{session_id}",
        json={"model_override": "gpt-6-sol", "reasoning_effort": "high"},
    )

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "session_account_pinned"
    after = store.get_conversation(session_id)
    assert after is not None
    assert (after.model_override, after.reasoning_effort) == (
        before.model_override,
        before.reasoning_effort,
    )


async def test_an_older_confirmation_cannot_overwrite_a_newer_silent_model_write(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    R1c: a silent model write is ordered like any pick, so a slower live PATCH cannot undo it.

    Catches the silent write carrying no ticket, so the older request's confirmation
    (taken before it, confirmed after it) replaced the newer model with the older one.
    """
    session_id = await _create_native_session(client, "claude-code-native-ui")
    store = SqlAlchemyConversationStore(db_uri)
    forwarding = asyncio.Event()
    confirm = asyncio.Event()

    async def held(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        forwarding.set()
        await confirm.wait()
        return _RunnerForwardResult(status_code=204, body="{}")

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", held)
    older = asyncio.create_task(
        client.patch(f"/v1/sessions/{session_id}", json={"model_override": "claude-opus-4-8"})
    )
    try:
        await asyncio.wait_for(forwarding.wait(), timeout=5.0)
        silent = await client.patch(
            f"/v1/sessions/{session_id}",
            json={"model_override": "claude-haiku-4-5", "silent": True},
        )
        assert silent.status_code == 200, silent.text
    finally:
        confirm.set()
    assert (await asyncio.wait_for(older, timeout=5.0)).status_code == 200

    after = store.get_conversation(session_id)
    assert after is not None and after.model_override == "claude-haiku-4-5"


@pytest.mark.parametrize("shape", sorted(_PINNED_REFUSALS))
async def test_a_patch_refused_by_a_pinned_account_commits_nothing_not_even_the_title(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch, shape: str
) -> None:
    """Catches the 409 PATCH leaving its title (written before the runner answered) behind."""
    session_id = await _create_native_session(client, "claude-code-native-ui")
    store = SqlAlchemyConversationStore(db_uri)
    before = store.get_conversation(session_id)
    assert before is not None

    async def refuse(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return _RunnerForwardResult(status_code=409, body=json.dumps(_PINNED_REFUSALS[shape]))

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", refuse)
    response = await client.patch(
        f"/v1/sessions/{session_id}",
        json={"model_override": "claude-opus-4-8", "title": "changed"},
    )

    assert response.status_code == 409, response.text
    after = store.get_conversation(session_id)
    assert after is not None
    assert (after.title, after.model_override) == (before.title, before.model_override)


async def test_a_confirmed_patch_still_saves_its_title_with_the_model(
    client: httpx.AsyncClient, db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pins the other side: deferring the title until the runner answers must still save it."""
    session_id = await _create_native_session(client, "claude-code-native-ui")
    store = SqlAlchemyConversationStore(db_uri)

    async def confirm(_session_id: str, _router: Any, _event: dict[str, Any], **_: Any) -> Any:
        return _RunnerForwardResult(status_code=204, body="{}")

    monkeypatch.setattr(routes_core, "_forward_session_change_to_runner", confirm)
    response = await client.patch(
        f"/v1/sessions/{session_id}",
        json={"model_override": "claude-opus-4-8", "title": "changed"},
    )

    assert response.status_code == 200, response.text
    assert response.json()["title"] == "changed"
    after = store.get_conversation(session_id)
    assert after is not None
    assert (after.title, after.model_override) == ("changed", "claude-opus-4-8")
