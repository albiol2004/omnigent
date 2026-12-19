"""Every route that forwards to a runner turns its pinned-account refusal into the same 409."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.server.routes._sessions.helpers import (
    _forward_session_change_to_runner_impl,
    _stop_session_via_runner_impl,
)
from tests.server.helpers import create_test_agent
from tests.server.integration._session_continuation import resolve_harness_as

pytestmark = pytest.mark.asyncio

_PINNED_REFUSALS = [
    pytest.param({"error": "session_account_pinned", "detail": "moved"}, id="flat"),
    pytest.param({"error": {"code": "session_account_pinned", "message": "moved"}}, id="nested"),
]


def _runner_refusing_every_event(refusal: dict[str, Any]) -> httpx.AsyncClient:
    """A runner that answers every forwarded control event with the pinned 409."""

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(409, json=refusal)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="http://runner")


@pytest.mark.parametrize("refusal", _PINNED_REFUSALS)
@pytest.mark.parametrize(
    "event",
    [
        {"type": "stop_session"},
        {"type": "clear", "data": {}},
        {"type": "compact", "data": {}},
        {"type": "rotate_claude_account", "data": {"slot": 2}},
    ],
    ids=lambda event: event["type"],
)
async def test_event_routes_answer_a_runner_pinned_refusal_with_the_409(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    refusal: dict[str, Any],
    event: dict[str, Any],
) -> None:
    """Catches a route turning the runner's pinned-account 409 into a 500 or 503."""
    from omnigent.runtime import set_runner_client

    resolve_harness_as(monkeypatch, "claude-native")
    runner = _runner_refusing_every_event(refusal)
    set_runner_client(runner)
    try:
        agent = await create_test_agent(client)
        created = await client.post("/v1/sessions", json={"agent_id": agent["id"]})
        assert created.status_code == 201, created.text
        response = await client.post(f"/v1/sessions/{created.json()['id']}/events", json=event)
    finally:
        await runner.aclose()
        set_runner_client(None)

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "session_account_pinned"


@pytest.mark.parametrize("refusal", _PINNED_REFUSALS)
@pytest.mark.parametrize(
    "event_type", ["external_session_status", "goal_get", "model_change", "effort_change"]
)
async def test_every_forwarded_event_type_maps_the_pinned_refusal(
    monkeypatch: pytest.MonkeyPatch, refusal: dict[str, Any], event_type: str
) -> None:
    """Catches a forwarder returning the 409 for each caller to translate (or forget to)."""
    from omnigent.runtime import set_runner_client

    runner = _runner_refusing_every_event(refusal)
    set_runner_client(runner)
    try:
        with pytest.raises(OmnigentError) as caught:
            await _forward_session_change_to_runner_impl("conv_x", None, {"type": event_type})
    finally:
        await runner.aclose()
        set_runner_client(None)

    assert caught.value.code == ErrorCode.SESSION_ACCOUNT_PINNED


@pytest.mark.parametrize("refusal", _PINNED_REFUSALS)
async def test_stop_forward_maps_the_pinned_refusal(
    monkeypatch: pytest.MonkeyPatch, refusal: dict[str, Any]
) -> None:
    """Catches the stop forward reporting a pinned refusal as a generic 503."""
    from omnigent.runtime import set_runner_client

    runner = _runner_refusing_every_event(refusal)
    set_runner_client(runner)
    try:
        with pytest.raises(OmnigentError) as caught:
            await _stop_session_via_runner_impl("conv_x", None)
    finally:
        await runner.aclose()
        set_runner_client(None)

    assert caught.value.code == ErrorCode.SESSION_ACCOUNT_PINNED


async def test_best_effort_events_ignore_a_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    """Catches a fire-and-forget interrupt failing the caller's own request."""
    from omnigent.runtime import set_runner_client

    runner = _runner_refusing_every_event({"error": "session_account_pinned"})
    set_runner_client(runner)
    try:
        answer = await _forward_session_change_to_runner_impl(
            "conv_x", None, {"type": "interrupt"}
        )
    finally:
        await runner.aclose()
        set_runner_client(None)

    assert answer is not None and answer.status_code == 409


@pytest.mark.parametrize("refusal", _PINNED_REFUSALS)
async def test_rebind_init_refused_by_a_pinned_account_is_a_409_that_undoes_the_rebind(
    client: httpx.AsyncClient,
    db_uri: str,
    monkeypatch: pytest.MonkeyPatch,
    refusal: dict[str, Any],
) -> None:
    """Catches a PATCH runner rebind ignoring the runner's pinned-account 409 on session init."""
    from omnigent.server.routes import sessions as sessions_module
    from omnigent.stores.conversation_store.sqlalchemy_store import SqlAlchemyConversationStore

    runner = _runner_refusing_every_event(refusal)

    async def get_runner_client(*_args: Any, **_kwargs: Any) -> httpx.AsyncClient:
        return runner

    monkeypatch.setattr(
        sessions_module, "_registered_runner_id", lambda _router, raw, **_: raw.strip()
    )
    monkeypatch.setattr(sessions_module, "_get_runner_client", get_runner_client)
    agent = await create_test_agent(client)
    created = await client.post("/v1/sessions", json={"agent_id": agent["id"]})
    assert created.status_code == 201, created.text
    session_id = created.json()["id"]
    store = SqlAlchemyConversationStore(db_uri)
    store.set_runner_id(session_id, "runner_before")
    try:
        response = await client.patch(
            f"/v1/sessions/{session_id}", json={"runner_id": "runner_after"}
        )
    finally:
        await runner.aclose()

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "session_account_pinned"
    saved = store.get_conversation(session_id)
    assert saved is not None and saved.runner_id == "runner_before"


@pytest.mark.parametrize("refusal", _PINNED_REFUSALS)
async def test_get_session_resources_answers_a_runner_pinned_refusal_with_the_409(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch, refusal: dict[str, Any]
) -> None:
    """Catches the resource GET proxies flattening the pinned-account 409 into a 502."""
    from omnigent.runtime import set_runner_client

    resolve_harness_as(monkeypatch, "claude-native")
    runner = _runner_refusing_every_event(refusal)
    set_runner_client(runner)
    try:
        agent = await create_test_agent(client)
        created = await client.post("/v1/sessions", json={"agent_id": agent["id"]})
        assert created.status_code == 201, created.text
        session_id = created.json()["id"]
        listed = await client.get(f"/v1/sessions/{session_id}/resources")
        environment = await client.get(f"/v1/sessions/{session_id}/resources/environments")
    finally:
        await runner.aclose()
        set_runner_client(None)

    for response in (listed, environment):
        assert response.status_code == 409, response.text
        assert response.json()["error"]["code"] == "session_account_pinned"


@pytest.mark.parametrize("refusal", _PINNED_REFUSALS)
@pytest.mark.parametrize(
    "event",
    [
        {"type": "interrupt"},
        {"type": "function_call_output", "data": {"call_id": "call_1", "output": "done"}},
    ],
    ids=lambda event: event["type"],
)
async def test_bound_runner_pinned_refusal_on_interrupt_and_tool_result_is_the_409(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    refusal: dict[str, Any],
    event: dict[str, Any],
) -> None:
    """Catches the event handler answering 202 (interrupt) or 200 after a pinned 409."""
    from omnigent.server.routes.sessions import routes_events

    runner = _runner_refusing_every_event(refusal)

    async def bound_runner(*_args: Any, **_kwargs: Any) -> httpx.AsyncClient:
        return runner

    monkeypatch.setattr(routes_events, "_get_runner_client", bound_runner)
    try:
        agent = await create_test_agent(client)
        created = await client.post("/v1/sessions", json={"agent_id": agent["id"]})
        assert created.status_code == 201, created.text
        response = await client.post(f"/v1/sessions/{created.json()['id']}/events", json=event)
    finally:
        await runner.aclose()

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "session_account_pinned"
