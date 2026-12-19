"""
The one path for a live model and/or reasoning-effort change on a session.

A PATCH stages the requested values and forwards them to the runner; only what the
runner confirmed is then persisted, in a single write together with the model
expectation. Nothing is stored before the runner answers, so there is nothing to
roll back and ``GET``/list can only show confirmed values.

Persistence rule (the same on every route and harness):

* A field is persisted only when the runner confirmed the event that carried it with a 2xx.
  Nothing else confirms: not a 5xx, not a Codex settings-update timeout (it may still apply,
  but this server cannot say so; the error is returned and the previous value stays).
  When one event carries both (Codex combined ``model_change``, Antigravity), the
  fields stand or fall together, except a Codex model confirmed with a refused effort,
  which keeps the model and drops only the effort (503 with an effort-only message).
* A pinned-account 409 on any event refuses the whole request: the session's account
  identity moved, so nothing that request staged is trusted or stored, not even a model an
  earlier event of the same request got a 2xx for (Codex model 200, then effort 409).
* No runner bound: the pick is stored as the next launch's preference; no live runner
  disagreed. A model pick also does so on a 404/410 (the session or pane is gone).
* An effort event a live runner refused, answered 5xx, or lost mid-request stores no effort
  and returns an error, so the previous effort stays.
* Any other refusal, a pinned-account 409 or an unsupported model: nothing the
  request staged is stored and the matching error is returned.
* The effort stored is the one the terminal reported applying during the forward (Codex
  resolves ``minimal`` to ``low``, ``default`` to the model's level), else the staged one.
* A refused model pick (not a pinned refusal) also retires the model expectation, so a
  later harness report is judged afresh; the stored override is left as it was.
* Every request carries a ticket taken before the runner is asked
  (``conversation_store.next_pick_ticket``). The settle write orders overlapping requests by
  it: a refusal ends only an older pick's expectation, and a confirmation older than a newer
  pick (settled or still awaiting its report) changes nothing of the model.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Callable
from typing import Any

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.server.routes._sessions.runner_outcome import (
    RunnerOutcome,
    classify_runner_answer,
    reply_payload,
    runner_failure,
    runner_transport_failed,
)

CODEX_SETTINGS_RESTORED_MESSAGE = (
    "The terminal did not apply the model and reasoning effort changes. "
    "The previous selections have been restored."
)
_EFFORT_NOT_APPLIED_MESSAGE = (
    "The terminal did not apply the reasoning effort change. Please try again."
)
_MODEL_NOT_APPLIED_MESSAGE = (
    "The terminal did not apply the model change. "
    "Please check the current selection and try again."
)

_PANE_UNAVAILABLE_ERROR = "claude_native_effort_failed"

ForwardFn = Callable[..., Awaitable[Any]]
SurfaceFailureFn = Callable[[str, str | None, Any], Awaitable[bool]]


def runner_reply_field(answer: Any, key: str) -> object:
    """Return *key* from a runner's JSON reply, or ``None`` when it has none."""
    payload = reply_payload(answer) if answer is not None else None
    return payload.get(key) if isinstance(payload, dict) else None


def codex_update_timed_out(answer: Any) -> bool:
    """Whether Codex timed out on a settings update; it may still apply, but is not confirmed."""
    return runner_reply_field(answer, "error") == "codex_native_settings_update_timeout"


def unsupported_model_detail(answer: Any) -> str | None:
    """Return the runner's reason when the terminal has no way to select the requested model."""
    if answer is None or runner_reply_field(answer, "error") != "claude_native_model_unsupported":
        return None
    detail = runner_reply_field(answer, "detail")
    return detail if isinstance(detail, str) and detail else "This terminal cannot use that model."


@dataclasses.dataclass(frozen=True)
class StagedSettings:
    """What a PATCH asks for; none of it is stored until the runner confirms."""

    model: str | None
    """Requested override; ``None`` when clearing it."""
    model_requested: bool
    """A live model pick or clear was requested."""
    effort: str | None
    """Requested effort; ``None`` when clearing it."""
    effort_requested: bool
    """An effort pick or clear was requested."""
    effort_changed: bool
    """The requested effort differs from the stored one."""

    @property
    def any(self) -> bool:
        """Whether the request changes a live setting at all."""
        return self.model_requested or self.effort_requested


@dataclasses.dataclass(frozen=True)
class SettingsContext:
    """Session facts the decision depends on."""

    session_id: str
    runner_router: Any
    forward: ForwardFn
    surface_failure: SurfaceFailureFn
    codex_native: bool
    native_terminal: bool
    antigravity_native: bool
    wake_for_model_change: bool
    bound_inference_profile: bool
    timeout_s: float
    live_change: Any = None
    """Per-session change object that collects the effort the terminal reports applying."""


@dataclasses.dataclass
class SettingsDecision:
    """What to store once the runner has answered, and the error to return afterwards."""

    persist_model: bool
    persist_effort: bool
    error: OmnigentError | None = None
    note_model_change: bool = False
    reported_effort: tuple[str | None] | None = None
    """Effort the terminal reported applying while forwarding; stored over the staged one."""
    retire_model_expectation: bool = False
    """A refused model pick leaves no pending expectation behind."""

    def refuse(self, error: OmnigentError, *, model: bool, effort: bool) -> SettingsDecision:
        """Drop the refused fields and carry the error."""
        refused_model = self.persist_model and model
        self.persist_model = self.persist_model and not model
        self.persist_effort = self.persist_effort and not effort
        self.error = error
        # A pinned refusal persists nothing at all; any other refused pick retires its expectation.
        self.retire_model_expectation = refused_model and (
            error.code != ErrorCode.SESSION_ACCOUNT_PINNED
        )
        return self


async def _forward(
    ctx: SettingsContext, event: dict[str, object]
) -> tuple[Any, RunnerOutcome, OmnigentError | None]:
    """
    Forward one event and classify the answer.

    A pinned-account refusal comes back as an error. So does an effort event whose connected
    runner was lost mid-request; a lost model event stays a ``None`` answer, which the model
    path judges against the harness.
    """
    runner_transport_failed.set(False)
    try:
        answer = await ctx.forward(
            ctx.session_id, ctx.runner_router, event, timeout_s=ctx.timeout_s
        )
    except OmnigentError as exc:
        if exc.code == ErrorCode.SESSION_ACCOUNT_PINNED:
            return None, RunnerOutcome.PINNED, exc
        raise
    outcome = classify_runner_answer(answer)
    if outcome is RunnerOutcome.PINNED:
        return answer, outcome, runner_failure(answer, message="")
    if (
        outcome is RunnerOutcome.UNREACHABLE
        and event["type"] == "effort_change"
        and runner_transport_failed.get()
    ):
        return (
            answer,
            outcome,
            OmnigentError(_EFFORT_NOT_APPLIED_MESSAGE, code=ErrorCode.RUNNER_UNAVAILABLE),
        )
    return answer, outcome, None


def _effort_unconfirmed(
    ctx: SettingsContext,
    answer: Any,
    outcome: RunnerOutcome,
    lost: OmnigentError | None,
    *,
    tolerate_legacy: bool = False,
) -> bool:
    """Whether a live runner failed an effort event (refused, 5xx, or lost) rather than took it."""
    if lost is not None:
        return True
    if outcome in (RunnerOutcome.CONFIRMED, RunnerOutcome.UNREACHABLE):
        return False
    if outcome is RunnerOutcome.TRANSIENT and not ctx.native_terminal:
        # An SDK session or pane that is gone re-reads the stored effort at its next turn.
        return False
    if runner_reply_field(answer, "error") == _PANE_UNAVAILABLE_ERROR:
        # The runner itself reporting a detached pane: the next launch re-reads the stored effort.
        return False
    # An older Codex runner names its own failure without the rollback acknowledgement and has
    # kept the effort for its next turn, so the server keeps it too.
    legacy_kept = (
        tolerate_legacy
        and ctx.codex_native
        and runner_reply_field(answer, "error") == "codex_native_settings_update_failed"
        and runner_reply_field(answer, "rollback_on_refusal") is not True
    )
    return not legacy_kept


def _wire_negotiation(ctx: SettingsContext) -> dict[str, object]:
    # This server restores nothing the runner saved, so a refusal is neither stored nor waited out.
    return {"rollback_on_refusal": True, "cold_start_settings": True} if ctx.codex_native else {}


async def forward_staged_settings(
    ctx: SettingsContext, staged: StagedSettings
) -> SettingsDecision:
    """
    Forward *staged* to the runner and decide which fields to persist.

    :param ctx: Session facts and the runner-forward / failure-notice hooks.
    :param staged: The requested values.
    :returns: The fields to store and, when the change failed, the error to raise after.
    """
    change = ctx.live_change
    if change is not None:
        change.collect_reported_effort()
    try:
        decision = await _decide(ctx, staged)
    finally:
        reported = change.take_reported_effort() if change is not None else None
    if decision.persist_effort:
        decision.reported_effort = reported
    return decision


async def _decide(ctx: SettingsContext, staged: StagedSettings) -> SettingsDecision:
    decision = SettingsDecision(
        persist_model=staged.model_requested, persist_effort=staged.effort_requested
    )
    negotiation = _wire_negotiation(ctx)
    effort_event_sent = staged.effort_requested and (
        staged.effort_changed or (staged.model_requested and ctx.codex_native)
    )
    # One Codex ``model_change`` carries the effort too, only when an effort is sent at all.
    combined = bool(
        effort_event_sent and staged.model_requested and staged.model and ctx.codex_native
    )
    model_answer: Any = None
    model_outcome = RunnerOutcome.UNREACHABLE
    model_forwarded = False

    if effort_event_sent:
        effort_event: dict[str, object] = {
            "type": "effort_change",
            "effort": staged.effort,
            **negotiation,
        }
        event = (
            {
                "type": "model_change",
                "model": staged.model,
                "effort": staged.effort,
                **negotiation,
            }
            if combined
            else effort_event
        )
        answer, outcome, failure = await _forward(ctx, event)
        if combined:
            model_answer, model_outcome, model_forwarded = answer, outcome, True
        if outcome is RunnerOutcome.PINNED:
            assert failure is not None
            return decision.refuse(failure, model=True, effort=True)
        model_applied = combined and outcome is RunnerOutcome.CONFIRMED
        if model_applied and runner_reply_field(answer, "codex_settings_applied") is not True:
            # Older runners apply only the model; reset the effort against it.
            answer, outcome, failure = await _forward(ctx, effort_event)
            if outcome is RunnerOutcome.PINNED:
                # The pin refuses the request as a whole: the model this answer did not say it
                # applied is not kept either.
                assert failure is not None
                return decision.refuse(failure, model=True, effort=True)
            if outcome is RunnerOutcome.UNREACHABLE:
                # The confirmed model stands; the effort reset never reached a runner.
                failure = failure or OmnigentError(
                    _EFFORT_NOT_APPLIED_MESSAGE, code=ErrorCode.RUNNER_UNAVAILABLE
                )
        judged_effort_event = model_applied or not combined
        if judged_effort_event and _effort_unconfirmed(
            ctx, answer, outcome, failure, tolerate_legacy=not combined
        ):
            if ctx.codex_native:
                # The confirmed model stays; only the effort is dropped.
                drop_model = staged.model_requested and not model_applied
                message = (
                    CODEX_SETTINGS_RESTORED_MESSAGE if drop_model else _EFFORT_NOT_APPLIED_MESSAGE
                )
                return decision.refuse(
                    OmnigentError(message, code=ErrorCode.RUNNER_UNAVAILABLE),
                    model=drop_model,
                    effort=True,
                )
            return decision.refuse(
                runner_failure(answer, message=_EFFORT_NOT_APPLIED_MESSAGE),
                model=True,
                effort=True,
            )
        if combined and not model_applied and _effort_unconfirmed(ctx, answer, outcome, failure):
            # The combined event was refused: neither field was applied.
            return decision.refuse(
                OmnigentError(CODEX_SETTINGS_RESTORED_MESSAGE, code=ErrorCode.RUNNER_UNAVAILABLE),
                model=True,
                effort=True,
            )

    if not staged.model_requested:
        return decision

    if not model_forwarded:
        model_event: dict[str, object] = {
            "type": "model_change",
            "model": staged.model,
            **negotiation,
        }
        if ctx.antigravity_native and staged.effort_requested:
            model_event["effort"] = staged.effort
        model_answer, model_outcome, pinned = await _forward(ctx, model_event)
        if pinned is not None:
            return decision.refuse(pinned, model=True, effort=True)

    # Fields that rode in the refused model event were not applied either; an effort the
    # runner confirmed in its own earlier event stands.
    effort_rode_along = combined or (ctx.antigravity_native and staged.effort_requested)

    if not ctx.native_terminal:
        if model_outcome is RunnerOutcome.REFUSED:
            return decision.refuse(
                runner_failure(
                    model_answer,
                    message=(
                        "The runner did not apply the model change "
                        f"(status {model_answer.status_code}). Please try again."
                    ),
                ),
                model=True,
                effort=effort_rode_along,
            )
        decision.note_model_change = True
        return decision

    # Neither a lost request nor a refusal confirms a model switch; only a 2xx does. A Codex
    # timeout is refused like the rest, without a notice: it may still apply on its own.
    unsupported = unsupported_model_detail(model_answer)
    timed_out = model_answer is not None and codex_update_timed_out(model_answer)
    forward_failed = unsupported is None and (
        timed_out or await ctx.surface_failure(ctx.session_id, staged.model, model_answer)
    )
    if (
        unsupported is not None
        or (ctx.wake_for_model_change and (model_answer is None or forward_failed))
        or (forward_failed and ctx.codex_native)
        or (forward_failed and ctx.bound_inference_profile)
        or (forward_failed and model_outcome is RunnerOutcome.REFUSED)
    ):
        if unsupported is not None:
            error = OmnigentError(unsupported, code=ErrorCode.INVALID_INPUT)
        elif combined:
            error = OmnigentError(
                CODEX_SETTINGS_RESTORED_MESSAGE, code=ErrorCode.RUNNER_UNAVAILABLE
            )
        else:
            error = OmnigentError(_MODEL_NOT_APPLIED_MESSAGE, code=ErrorCode.RUNNER_UNAVAILABLE)
        return decision.refuse(error, model=True, effort=effort_rode_along)
    return decision
