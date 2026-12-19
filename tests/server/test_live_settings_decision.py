"""What a live model/effort change persists for each way a runner can answer.

Exercises ``forward_staged_settings`` with scripted runner answers so the Codex
combined/partial/legacy cases are covered without a live Codex bridge.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from omnigent.errors import ErrorCode
from omnigent.server.routes._sessions.helpers import _RunnerForwardResult
from omnigent.server.routes._sessions.live_settings import (
    SettingsContext,
    StagedSettings,
    forward_staged_settings,
)

pytestmark = pytest.mark.asyncio

_PINNED = json.dumps({"error": {"code": "session_account_pinned", "message": "moved"}})


def _answer(status: int, body: object = None) -> _RunnerForwardResult:
    return _RunnerForwardResult(status_code=status, body=json.dumps(body or {}))


def _context(
    answers: list[Any], sent: list[dict[str, Any]], *, codex: bool, native: bool = True
) -> SettingsContext:
    async def forward(_sid: str, _router: Any, event: dict[str, Any], **_: Any) -> Any:
        sent.append(event)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def surface_failure(_sid: str, _model: str | None, answer: Any) -> bool:
        return answer is not None and not 200 <= answer.status_code < 300

    return SettingsContext(
        session_id="conv_x",
        runner_router=None,
        forward=forward,
        surface_failure=surface_failure,
        codex_native=codex,
        native_terminal=native,
        antigravity_native=False,
        wake_for_model_change=False,
        bound_inference_profile=False,
        timeout_s=1.0,
    )


_BOTH = StagedSettings(
    model="m2", model_requested=True, effort="high", effort_requested=True, effort_changed=True
)


async def test_codex_combined_confirmation_persists_both_in_one_event() -> None:
    """Catches the combined event being split or its confirmation lost."""
    sent: list[dict[str, Any]] = []
    decision = await forward_staged_settings(
        _context([_answer(200, {"codex_settings_applied": True})], sent, codex=True), _BOTH
    )
    assert [event["type"] for event in sent] == ["model_change"]
    assert (decision.persist_model, decision.persist_effort, decision.error) == (True, True, None)


async def test_codex_confirmed_model_with_refused_effort_keeps_only_the_model() -> None:
    """Catches a refused effort rolling back (or re-applying) a model the runner already took."""
    decision = await forward_staged_settings(
        _context([_answer(200), _answer(500)], [], codex=True), _BOTH
    )
    assert (decision.persist_model, decision.persist_effort) == (True, False)
    assert decision.error is not None and decision.error.code == ErrorCode.RUNNER_UNAVAILABLE
    assert "model and reasoning effort" not in str(decision.error)


async def test_codex_refused_combined_event_persists_nothing() -> None:
    """Catches a refused combined change leaving the staged pick stored."""
    decision = await forward_staged_settings(
        _context([_answer(503, {"rollback_on_refusal": True})], [], codex=True), _BOTH
    )
    assert (decision.persist_model, decision.persist_effort) == (False, False)
    assert decision.error is not None


async def test_codex_timeout_is_unconfirmed_so_the_pick_is_kept_for_the_next_turn() -> None:
    """Catches an unconfirmed update (Codex may still apply it) being rolled back."""
    timeout = _answer(504, {"error": "codex_native_settings_update_timeout"})
    decision = await forward_staged_settings(_context([timeout], [], codex=True), _BOTH)
    assert (decision.persist_model, decision.persist_effort, decision.error) == (True, True, None)


async def test_pinned_refusal_on_the_model_event_drops_an_effort_the_pane_acknowledged() -> None:
    """Catches the effort surviving a pinned-account 409 on the model pick."""
    answers = [_answer(204), _RunnerForwardResult(status_code=409, body=_PINNED)]
    decision = await forward_staged_settings(_context(answers, [], codex=False), _BOTH)
    assert (decision.persist_model, decision.persist_effort) == (False, False)
    assert decision.error is not None
    assert decision.error.code == ErrorCode.SESSION_ACCOUNT_PINNED


async def test_ordinary_model_refusal_keeps_the_effort_its_own_event_confirmed() -> None:
    """Pins the documented rule: a field stands when the event that carried it was confirmed."""
    decision = await forward_staged_settings(
        _context([_answer(204), _answer(500)], [], codex=False), _BOTH
    )
    assert (decision.persist_model, decision.persist_effort) == (False, True)
    assert decision.error is not None


async def test_non_native_runner_500_refuses_the_model() -> None:
    """Catches an SDK-harness 500 being treated as a benign dropped forward."""
    only_model = StagedSettings(
        model="m2", model_requested=True, effort=None, effort_requested=False, effort_changed=False
    )
    decision = await forward_staged_settings(
        _context([_answer(500)], [], codex=False, native=False), only_model
    )
    assert decision.persist_model is False and decision.error is not None


@pytest.mark.parametrize("answer", [None, _answer(503)], ids=["no-runner", "transient"])
async def test_no_live_runner_stores_the_pick_as_the_next_launch_preference(
    answer: Any,
) -> None:
    """Catches the preference being refused when no live runner could disagree with it."""
    only_model = StagedSettings(
        model="m2", model_requested=True, effort=None, effort_requested=False, effort_changed=False
    )
    decision = await forward_staged_settings(
        _context([answer], [], codex=False, native=False), only_model
    )
    assert (decision.persist_model, decision.error) == (True, None)
