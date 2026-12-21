"""
The one place a runner's answer becomes an HTTP error or a settings decision.

Every server route that forwards to a runner reaches this module through the
forwarders in ``helpers.py``/``orchestration.py`` (``_forward_session_change_to_runner``,
``_stop_session_via_runner``, ``_forward_event_to_runner``, session init and terminal
ensure), so a runner's ``session_account_pinned`` refusal, a runner 5xx and an
unreachable runner are mapped the same way on every route. A guard test
(``tests/server/test_runner_error_mapper_guard.py``) fails when a new forwarding
function bypasses it.
"""

from __future__ import annotations

import contextvars
import enum
import json
from typing import Any, Final

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.server.runner_session_init import pinned_account_refusal

#: Fire-and-forget control events: a runner refusal must never fail the caller's request.
BEST_EFFORT_EVENT_TYPES: Final[frozenset[str]] = frozenset(
    {
        "interrupt",
        "btw_dismiss",
        "factory_input_receipt",
        "cost_approval_popup",
        "policy_blocked_notice",
    }
)


#: The runner no longer has the session or pane; nothing it could refuse is left to refuse.
_SESSION_GONE_STATUSES: Final[frozenset[int]] = frozenset({404, 410})

#: Set by the session-change forwarder when a connected runner's transport failed mid-request
#: (as opposed to no runner being bound), so a settings change can tell the two apart.
runner_transport_failed: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "runner_transport_failed", default=False
)


class RunnerOutcome(enum.Enum):
    """How a runner answered a forwarded request."""

    CONFIRMED = "confirmed"
    """A 2xx answer: the runner took the request."""
    UNREACHABLE = "unreachable"
    """No runner answered (none connected, or the transport failed)."""
    TRANSIENT = "transient"
    """404/410: the pane or session is gone; a later launch re-reads the row. A 503 is not."""
    PINNED = "pinned"
    """409 ``session_account_pinned``: the pinned Claude account moved."""
    REFUSED = "refused"
    """Any other 4xx/5xx: the runner took nothing."""


def reply_payload(answer: Any) -> object:
    """Decoded JSON body of a forward result or ``httpx`` response, ``None`` when not JSON."""
    raw = getattr(answer, "body", None)
    if raw is None:
        raw = getattr(answer, "text", None)
    if not isinstance(raw, str | bytes):
        return None
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def pinned_refusal_detail(answer: Any) -> str | None:
    """Detail of a ``session_account_pinned`` refusal (flat or nested shape), else ``None``."""
    if answer is None:
        return None
    return pinned_account_refusal(answer.status_code, reply_payload(answer))


def classify_runner_answer(answer: Any) -> RunnerOutcome:
    """
    Classify a runner's answer.

    :param answer: ``_RunnerForwardResult``, ``httpx.Response`` or ``None`` (no runner answered).
    :returns: The outcome class every route and the settings path decide from.
    """
    if answer is None:
        return RunnerOutcome.UNREACHABLE
    status = answer.status_code
    if 200 <= status < 300:
        return RunnerOutcome.CONFIRMED
    if pinned_refusal_detail(answer) is not None:
        return RunnerOutcome.PINNED
    if status in _SESSION_GONE_STATUSES:
        return RunnerOutcome.TRANSIENT
    return RunnerOutcome.REFUSED


def runner_failure(
    answer: Any,
    *,
    message: str,
    code: str = ErrorCode.RUNNER_UNAVAILABLE,
) -> OmnigentError:
    """
    Map a failed runner answer to the error the route returns.

    A pinned-account refusal always becomes 409 ``session_account_pinned`` with the
    runner's own message; any other failure becomes ``code`` with ``message``. Never
    returns a success: callers raise the result.

    :param answer: The failed answer (``None`` when no runner answered).
    :param message: Message for every failure other than the pin refusal.
    :param code: Code for every failure other than the pin refusal.
    :returns: The error to raise.
    """
    detail = pinned_refusal_detail(answer)
    if detail is not None:
        return OmnigentError(detail, code=ErrorCode.SESSION_ACCOUNT_PINNED)
    return OmnigentError(message, code=code)


def raise_if_pinned(answer: Any) -> None:
    """
    Raise 409 ``session_account_pinned`` when *answer* carries that refusal.

    Called by every forwarder before it hands the answer back, so no route sees the
    refusal as a status it has to remember to translate.

    :raises OmnigentError: ``SESSION_ACCOUNT_PINNED`` for either runner shape.
    """
    detail = pinned_refusal_detail(answer)
    if detail is not None:
        raise OmnigentError(detail, code=ErrorCode.SESSION_ACCOUNT_PINNED)


def raise_for_runner_answer(
    answer: Any,
    *,
    action: str,
    tolerate_unreachable: bool = False,
    tolerated_statuses: frozenset[int] = frozenset(),
) -> None:
    """
    Raise the mapped error unless the runner took the request.

    :param answer: The runner's answer, ``None`` when none answered.
    :param action: What was attempted, e.g. ``"stop the session"``, for the message.
    :param tolerate_unreachable: ``True`` when no runner is an acceptable no-op.
    :param tolerated_statuses: Non-2xx statuses this caller treats as success.
    :raises OmnigentError: 409 for a pin refusal, 503 ``runner_unavailable`` otherwise.
    """
    outcome = classify_runner_answer(answer)
    if outcome is RunnerOutcome.CONFIRMED:
        return
    if outcome is RunnerOutcome.UNREACHABLE:
        if tolerate_unreachable:
            return
        raise OmnigentError(
            f"Could not reach the runner to {action}.", code=ErrorCode.RUNNER_UNAVAILABLE
        )
    if outcome is not RunnerOutcome.PINNED and answer.status_code in tolerated_statuses:
        return
    raise runner_failure(
        answer,
        message=f"The runner could not {action} (status {answer.status_code}).",
    )
