"""
The one path for a live model and/or reasoning-effort change on a session.

A PATCH stages the requested values and forwards them to the runner; only what the
runner confirmed is then persisted, in a single write together with the model
expectation. Nothing is stored before the runner answers, so there is nothing to
roll back and ``GET``/list can only show confirmed values.

Persistence rule (the same on every route and harness):

* A field is persisted when the runner confirmed the event that carried it (2xx).
  When one event carries both (Codex combined ``model_change``, Antigravity), the
  fields stand or fall together, except a Codex model confirmed with a refused effort,
  which keeps the model and drops only the effort (503 with an effort-only message).
* A pinned-account 409 on any event refuses the whole request: the session's account
  identity moved, so nothing that request staged is trusted or stored.
* No runner answered, or a transient 404/410/503: the pick is stored as the next
  launch's preference, exactly as before; a live runner never disagreed.
* Any other refusal, a pinned-account 409 or an unsupported model: nothing the
  request staged is stored and the matching error is returned.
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

ForwardFn = Callable[..., Awaitable[Any]]
SurfaceFailureFn = Callable[[str, str | None, Any], Awaitable[bool]]


def runner_reply_field(answer: Any, key: str) -> object:
    """Return *key* from a runner's JSON reply, or ``None`` when it has none."""
    payload = reply_payload(answer) if answer is not None else None
    return payload.get(key) if isinstance(payload, dict) else None


def codex_update_unconfirmed(answer: Any) -> bool:
    """Whether Codex timed out before confirming a settings update it may still apply."""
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


@dataclasses.dataclass
class SettingsDecision:
    """What to store once the runner has answered, and the error to return afterwards."""

    persist_model: bool
    persist_effort: bool
    error: OmnigentError | None = None
    note_model_change: bool = False

    def refuse(self, error: OmnigentError, *, model: bool, effort: bool) -> SettingsDecision:
        """Drop the refused fields and carry the error."""
        self.persist_model = self.persist_model and not model
        self.persist_effort = self.persist_effort and not effort
        self.error = error
        return self


async def _forward(
    ctx: SettingsContext, event: dict[str, object]
) -> tuple[Any, RunnerOutcome, OmnigentError | None]:
    """Forward one event; a pinned-account refusal comes back as an outcome, not a raise."""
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
    return answer, outcome, None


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
    decision = SettingsDecision(
        persist_model=staged.model_requested, persist_effort=staged.effort_requested
    )
    negotiation = _wire_negotiation(ctx)
    combined = bool(staged.model_requested and staged.model and ctx.codex_native)
    model_answer: Any = None
    model_outcome = RunnerOutcome.UNREACHABLE
    model_forwarded = False

    if staged.effort_requested and (
        staged.effort_changed or (staged.model_requested and ctx.codex_native)
    ):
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
        answer, outcome, pinned = await _forward(ctx, event)
        model_applied = combined and outcome is RunnerOutcome.CONFIRMED
        if combined:
            model_answer, model_outcome, model_forwarded = answer, outcome, True
        if pinned is not None:
            return decision.refuse(pinned, model=True, effort=True)
        if outcome is RunnerOutcome.REFUSED and not ctx.codex_native:
            return decision.refuse(
                runner_failure(answer, message=_EFFORT_NOT_APPLIED_MESSAGE),
                model=True,
                effort=True,
            )
        if model_applied and runner_reply_field(answer, "codex_settings_applied") is not True:
            # Older runners apply only the model; reset the effort against it.
            answer, outcome, pinned = await _forward(ctx, effort_event)
            if pinned is not None:
                return decision.refuse(pinned, model=False, effort=True)
        if ctx.codex_native and answer is not None and outcome is not RunnerOutcome.CONFIRMED:
            refused_effort = (
                not codex_update_unconfirmed(answer)
                and outcome is not RunnerOutcome.UNREACHABLE
                and (
                    (combined and not model_applied)
                    # The confirmed model stays; only the refused effort is dropped.
                    or model_applied
                    or runner_reply_field(answer, "rollback_on_refusal") is True
                )
            )
            if refused_effort:
                drop_model = staged.model_requested and not model_applied
                return decision.refuse(
                    OmnigentError(
                        CODEX_SETTINGS_RESTORED_MESSAGE
                        if drop_model
                        else _EFFORT_NOT_APPLIED_MESSAGE,
                        code=ErrorCode.RUNNER_UNAVAILABLE,
                    ),
                    model=drop_model,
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

    # Neither a lost request nor a refusal confirms a model switch, but an unconfirmed
    # Codex update may still apply; the next turn re-applies it.
    unconfirmed = model_answer is not None and codex_update_unconfirmed(model_answer)
    unsupported = unsupported_model_detail(model_answer)
    forward_failed = (
        unsupported is None
        and not unconfirmed
        and await ctx.surface_failure(ctx.session_id, staged.model, model_answer)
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
