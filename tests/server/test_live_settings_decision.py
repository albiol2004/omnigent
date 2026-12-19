"""What a live model/effort change persists for each way a runner can answer.

Exercises ``forward_staged_settings`` with scripted runner answers so the Codex
combined/partial/legacy cases are covered without a live Codex bridge.
"""

from __future__ import annotations

import dataclasses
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
from omnigent.server.routes._sessions.runner_outcome import runner_transport_failed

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


async def test_codex_timeout_is_not_a_confirmation() -> None:
    """Catches a Codex settings timeout 504 persisting the pick (only a 2xx confirms)."""
    timeout = _answer(504, {"error": "codex_native_settings_update_timeout"})
    decision = await forward_staged_settings(_context([timeout], [], codex=True), _BOTH)
    assert (decision.persist_model, decision.persist_effort) == (False, False)
    assert decision.error is not None and decision.error.code == ErrorCode.RUNNER_UNAVAILABLE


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


@pytest.mark.parametrize("status", [500, 503])
async def test_non_native_runner_failure_refuses_the_model(status: int) -> None:
    """Catches an SDK-harness 500 or 503 being treated as a benign dropped forward."""
    only_model = StagedSettings(
        model="m2", model_requested=True, effort=None, effort_requested=False, effort_changed=False
    )
    decision = await forward_staged_settings(
        _context([_answer(status)], [], codex=False, native=False), only_model
    )
    assert decision.persist_model is False and decision.error is not None


@pytest.mark.parametrize(
    "answer", [None, _answer(404), _answer(410)], ids=["no-runner", "404", "410"]
)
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


_EFFORT_ONLY = StagedSettings(
    model=None, model_requested=False, effort="high", effort_requested=True, effort_changed=True
)


@pytest.mark.parametrize("codex", [True, False], ids=["codex", "claude"])
@pytest.mark.parametrize("status", [500, 503])
async def test_effort_only_runner_failure_is_an_error_that_stores_no_effort(
    codex: bool, status: int
) -> None:
    """Catches a live runner's 5xx on an effort change answering 200 with the pick kept."""
    decision = await forward_staged_settings(
        _context([_answer(status)], [], codex=codex), _EFFORT_ONLY
    )
    assert decision.persist_effort is False
    assert decision.error is not None and decision.error.code == ErrorCode.RUNNER_UNAVAILABLE


async def test_effort_lost_mid_request_is_an_error_but_no_runner_is_a_saved_preference() -> None:
    """Catches a dropped connection being treated like an offline session (effort kept)."""

    def lost_context() -> SettingsContext:
        context = _context([None], [], codex=False)
        real_forward = context.forward

        async def forward(*args: Any, **kwargs: Any) -> Any:
            runner_transport_failed.set(True)
            return await real_forward(*args, **kwargs)

        return dataclasses.replace(context, forward=forward)

    lost = await forward_staged_settings(lost_context(), _EFFORT_ONLY)
    assert lost.persist_effort is False and lost.error is not None

    runner_transport_failed.set(False)
    offline = await forward_staged_settings(_context([None], [], codex=False), _EFFORT_ONLY)
    assert (offline.persist_effort, offline.error) == (True, None)


async def test_codex_model_confirmed_then_effort_fallback_lost_keeps_model_and_old_effort() -> (
    None
):
    """Catches the model-200 then disconnected-effort sequence saving both and answering 200."""
    context = _context([_answer(200), None], [], codex=True)
    real_forward = context.forward

    async def forward(*args: Any, **kwargs: Any) -> Any:
        answer = await real_forward(*args, **kwargs)
        if answer is None:
            runner_transport_failed.set(True)
        return answer

    decision = await forward_staged_settings(dataclasses.replace(context, forward=forward), _BOTH)
    assert (decision.persist_model, decision.persist_effort) == (True, False)
    assert decision.error is not None and decision.error.code == ErrorCode.RUNNER_UNAVAILABLE


@pytest.mark.parametrize(
    ("codex", "error"),
    [(True, "codex_native_settings_update_failed"), (False, "claude_native_effort_failed")],
)
async def test_a_503_effort_failure_names_no_exemption_and_stores_nothing(
    codex: bool, error: str
) -> None:
    """
    R2: only a 2xx confirms a live change, so a runner 503 that names its own failure
    (a detached pane, an older Codex runner) is an error and the effort is not stored.
    """
    refused = _answer(503, {"error": error})
    decision = await forward_staged_settings(_context([refused], [], codex=codex), _EFFORT_ONLY)
    assert decision.persist_effort is False
    assert decision.error is not None and decision.error.code == ErrorCode.RUNNER_UNAVAILABLE


async def test_the_effort_the_terminal_reported_applying_replaces_the_requested_one() -> None:
    """Catches `minimal` being stored after the runner applied (and reported) `low`."""
    change = _FakeLiveChange()
    context = _context([_answer(204)], [], codex=True)

    async def forward(*args: Any, **kwargs: Any) -> Any:
        change.record_reported_effort("low")
        return _answer(204)

    decision = await forward_staged_settings(
        dataclasses.replace(context, forward=forward, live_change=change), _EFFORT_ONLY
    )
    assert decision.persist_effort and decision.reported_effort == ("low",)


async def test_refused_model_retires_its_expectation_but_a_pinned_refusal_stores_nothing() -> None:
    """Catches a refused pick leaving its expectation to block the terminal's next report."""
    only_model = StagedSettings(
        model="m2", model_requested=True, effort=None, effort_requested=False, effort_changed=False
    )
    refused = await forward_staged_settings(_context([_answer(500)], [], codex=False), only_model)
    assert refused.retire_model_expectation is True
    pinned = await forward_staged_settings(
        _context([_RunnerForwardResult(status_code=409, body=_PINNED)], [], codex=False),
        only_model,
    )
    assert pinned.retire_model_expectation is False


class _FakeLiveChange:
    """Stands in for the per-session change object that collects the reported effort."""

    def __init__(self) -> None:
        self.reported: tuple[str | None] | None = None
        self.collecting = False

    def collect_reported_effort(self) -> None:
        self.collecting = True

    def record_reported_effort(self, effort: str | None) -> None:
        if self.collecting:
            self.reported = (effort,)

    def take_reported_effort(self) -> tuple[str | None] | None:
        self.collecting = False
        return self.reported


async def test_sdk_effort_503_is_an_error_that_stores_no_effort() -> None:
    """Catches an SDK session's runner 503 on an effort change answering 200 with it kept."""
    decision = await forward_staged_settings(
        _context([_answer(503)], [], codex=False, native=False), _EFFORT_ONLY
    )
    assert decision.persist_effort is False and decision.error is not None


async def test_codex_model_confirmed_then_effort_pinned_refuses_the_whole_request() -> None:
    """Catches the model an older Codex runner confirmed staying stored after the effort 409."""
    answers = [_answer(200), _RunnerForwardResult(status_code=409, body=_PINNED)]
    decision = await forward_staged_settings(_context(answers, [], codex=True), _BOTH)
    assert (decision.persist_model, decision.persist_effort) == (False, False)
    assert decision.error is not None
    assert decision.error.code == ErrorCode.SESSION_ACCOUNT_PINNED
    assert decision.retire_model_expectation is False


@pytest.mark.parametrize("native", [True, False])
async def test_a_lost_model_event_on_a_connected_runner_stores_nothing(native: bool) -> None:
    """
    R2: a connected runner that dropped a hostless model PATCH mid-request is an error.

    Catches the lost event (``None`` answer) being judged as "no runner bound" and the
    unconfirmed model stored and returned as 200.
    """
    only_model = StagedSettings(
        model="m2", model_requested=True, effort=None, effort_requested=False, effort_changed=False
    )
    context = _context([None], [], codex=False, native=native)
    real_forward = context.forward

    async def forward(*args: Any, **kwargs: Any) -> Any:
        answer = await real_forward(*args, **kwargs)
        runner_transport_failed.set(True)
        return answer

    decision = await forward_staged_settings(
        dataclasses.replace(context, forward=forward), only_model
    )
    assert decision.persist_model is False
    assert decision.error is not None and decision.error.code == ErrorCode.RUNNER_UNAVAILABLE


async def test_no_runner_bound_still_stores_the_model_as_the_next_launch_preference() -> None:
    """Pins the other side of R2: nobody answering (no transport loss) is not a failure."""
    only_model = StagedSettings(
        model="m2", model_requested=True, effort=None, effort_requested=False, effort_changed=False
    )
    runner_transport_failed.set(False)
    decision = await forward_staged_settings(_context([None], [], codex=False), only_model)
    assert decision.persist_model is True and decision.error is None
