"""Delivery-ambiguity classification and shared retry loop for native-forwarder
event POSTs.

The claude-native, codex-native, and antigravity-native forwarders mirror
transcript items into AP as ``external_conversation_item`` POSTs. Producers
that include a stable ``source_id`` receive store-level idempotency; legacy
payloads without one still use random item ids, so an ambiguous retry can
append a duplicate bubble visible only in the web UI.

:func:`post_may_have_been_delivered` is the shared classifier all forwarders
use to decide whether a failed POST is safe to retry.

:func:`post_session_event_with_retry` is the shared retry loop extracted from
the codex/antigravity forwarders so a single implementation is maintained.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import random
import re
import time
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote, unquote

import httpx

from omnigent.native._native_forwarder_health import (
    note_post_success as note_native_post_success,
)
from omnigent.native._native_forwarder_health import (
    record_post_failure as record_native_post_failure,
)
from omnigent.native.failure_telemetry import normalize_failure_context
from omnigent.util.backoff import retry_delay
from omnigent.util.session_lifecycle import is_session_closed

_logger = logging.getLogger(__name__)

# HTTP status codes that trigger an authoritative session-existence check
# before evicting a session poller. A single 404 or 409 is never treated as
# terminal proof on its own.
SESSION_GONE_CANDIDATE_STATUS_CODES: frozenset[int] = frozenset({404, 409})
POLLER_RETRY_BASE_S = 1.0
POLLER_RETRY_MAX_S = 30.0
_SESSION_CONFIRM_PARAMS: dict[str, str] = {
    "include_items": "false",
    "include_liveness": "false",
    "include_live_status": "false",
    "include_usage": "false",
}
_MOVED_ERROR_CODES: frozenset[str] = frozenset(
    {"moved", "session_moved", "runner_not_bound", "session_not_bound"}
)
_MOVED_MESSAGE_PHRASES: tuple[str, ...] = (
    "not bound to this runner",
    "bound to another runner",
    "moved to another runner",
    "owned by another runner",
    "another runner owns",
)
_SESSION_EVENTS_URL_RE = re.compile(r"/v1/sessions/([^/?#]+)/events(?:\?|$)")


@dataclass(frozen=True)
class SessionTerminalEvidence:
    """Authoritative verdict on whether a session is permanently gone or moved.

    ``confirmed`` is ``True`` only when authoritative evidence proves the
    session should be evicted: ``GET /v1/sessions/{id}`` returned 404
    (deleted), the session snapshot is archived or closed, or the broker
    response/snapshot confirms another runner owns it.
    """

    confirmed: bool
    reason: str | None = None
    status_code: int | None = None


class SessionDeliveryTerminalError(httpx.HTTPStatusError):
    """Raised when authoritative broker evidence confirms a session is gone or moved."""

    def __init__(
        self,
        message: str,
        *,
        session_id: str,
        request: httpx.Request,
        response: httpx.Response,
        reason: str | None = None,
    ) -> None:
        super().__init__(message, request=request, response=response)
        self.session_id = session_id
        self.status_code = response.status_code
        self.reason = reason


def is_session_gone_candidate_status(status_code: int | None) -> bool:
    """Return whether *status_code* warrants an authoritative session-state check."""
    return status_code in SESSION_GONE_CANDIDATE_STATUS_CODES


def response_indicates_session_moved(response: httpx.Response | None) -> bool:
    """Return whether *response* explicitly says another runner owns the session."""
    if response is None:
        return False
    moved_header = (response.headers.get("x-omnigent-session-moved") or "").strip().lower()
    if moved_header in {"1", "true", "yes"}:
        return True
    messages: list[str] = []
    parsed: object = None
    try:
        parsed = response.json()
    except Exception:  # noqa: BLE001 - non-JSON error bodies are inspected as text below
        parsed = None
    if isinstance(parsed, dict):
        if parsed.get("moved") is True:
            return True
        if str(parsed.get("status", "")).strip().lower() == "moved":
            return True
        if str(parsed.get("code", "")).strip().lower() in _MOVED_ERROR_CODES:
            return True
        if str(parsed.get("reason", "")).strip().lower() in _MOVED_ERROR_CODES:
            return True
        for key in ("error", "detail", "message"):
            value = parsed.get(key)
            if isinstance(value, dict):
                code = str(value.get("code", "")).strip().lower()
                if code in _MOVED_ERROR_CODES:
                    return True
                for nested_key in ("message", "detail", "reason"):
                    nested = value.get(nested_key)
                    if isinstance(nested, str) and nested:
                        messages.append(nested)
            elif isinstance(value, str) and value:
                if value.strip().lower() in _MOVED_ERROR_CODES:
                    return True
                messages.append(value)
    else:
        with contextlib.suppress(Exception):
            text = response.text
            if text:
                messages.append(text)
    for message in messages:
        lowered = message.lower()
        if "another server replica" in lowered or "cannot be moved" in lowered:
            continue
        if any(phrase in lowered for phrase in _MOVED_MESSAGE_PHRASES):
            return True
    return False


def is_session_gone_candidate_error(exc: BaseException) -> bool:
    """Return whether *exc* is a 404/409 or moved rejection needing confirmation."""
    if not isinstance(exc, httpx.HTTPStatusError):
        return False
    return is_session_gone_candidate_status(
        exc.response.status_code
    ) or response_indicates_session_moved(exc.response)


def snapshot_indicates_session_terminal(
    snapshot: Mapping[str, object],
    *,
    expected_runner_id: str | None = None,
) -> str | None:
    """Inspect a ``GET /v1/sessions/{id}`` JSON snapshot for terminal session state."""
    if snapshot.get("archived") is True:
        return "archived"
    if snapshot.get("closed") is True:
        return "closed"
    raw_status = snapshot.get("status")
    if isinstance(raw_status, str):
        normalized_status = raw_status.strip().lower()
        if normalized_status == "archived":
            return "archived"
        if normalized_status == "closed":
            return "closed"
    raw_labels = snapshot.get("labels")
    labels = (
        {k: v for k, v in raw_labels.items() if isinstance(k, str) and isinstance(v, str)}
        if isinstance(raw_labels, Mapping)
        else None
    )
    raw_title = snapshot.get("title")
    title = raw_title if isinstance(raw_title, str) else None
    if is_session_closed(labels, title):
        return "closed"
    if expected_runner_id:
        owner_runner = snapshot.get("runner_id")
        if isinstance(owner_runner, str) and owner_runner and owner_runner != expected_runner_id:
            return "moved"
    return None


def _session_id_from_events_url(url: str) -> str | None:
    match = _SESSION_EVENTS_URL_RE.search(url)
    if match is None:
        return None
    return unquote(match.group(1))


async def confirm_session_terminal(
    session_id: str,
    *,
    response: httpx.Response | None = None,
    exc: BaseException | None = None,
    client: httpx.AsyncClient | None = None,
    get: Callable[..., Awaitable[httpx.Response]] | None = None,
    get_session: Callable[[str], Awaitable[httpx.Response]] | None = None,
    expected_runner_id: str | None = None,
) -> SessionTerminalEvidence:
    """Confirm whether a session is authoritatively gone or moved before evicting.

    A single 404 or 409 from an event POST is never treated as proof by itself.
    Eviction is confirmed only when:
    - the broker's response explicitly says the session moved to another runner,
    - ``GET /v1/sessions/{session_id}`` returns HTTP 404 (deleted), or
    - the snapshot reports the session is archived, closed, or bound to another runner.

    Otherwise returns ``confirmed=False`` so the caller backs off (1-30 s jitter)
    and keeps retrying.
    """
    if isinstance(exc, SessionDeliveryTerminalError):
        return SessionTerminalEvidence(
            confirmed=True,
            reason=exc.reason or "confirmed",
            status_code=exc.status_code,
        )
    resp = response
    if resp is None and isinstance(exc, httpx.HTTPStatusError):
        resp = exc.response
    status_code = resp.status_code if resp is not None else None

    if response_indicates_session_moved(resp):
        return SessionTerminalEvidence(
            confirmed=True,
            reason="moved",
            status_code=status_code,
        )
    if not is_session_gone_candidate_status(status_code):
        return SessionTerminalEvidence(
            confirmed=False,
            reason=None,
            status_code=status_code,
        )

    probe_resp: httpx.Response | None = None
    try:
        if get_session is not None:
            probe_resp = await get_session(session_id)
        elif get is not None:
            probe_resp = await get(
                f"/v1/sessions/{quote(session_id, safe='')}",
                params=_SESSION_CONFIRM_PARAMS,
            )
        elif client is not None and callable(getattr(client, "get", None)):
            probe_resp = await client.get(
                f"/v1/sessions/{quote(session_id, safe='')}",
                params=_SESSION_CONFIRM_PARAMS,
            )
        else:
            return SessionTerminalEvidence(
                confirmed=False,
                reason="unconfirmed",
                status_code=status_code,
            )
    except Exception:  # noqa: BLE001 - failed probe must not evict a live session
        return SessionTerminalEvidence(
            confirmed=False,
            reason="probe_error",
            status_code=status_code,
        )

    if probe_resp.status_code == 404:
        return SessionTerminalEvidence(
            confirmed=True,
            reason="deleted",
            status_code=404,
        )
    if response_indicates_session_moved(probe_resp):
        return SessionTerminalEvidence(
            confirmed=True,
            reason="moved",
            status_code=probe_resp.status_code,
        )
    if probe_resp.is_success:
        try:
            body = probe_resp.json()
        except Exception:  # noqa: BLE001 - unparseable snapshot does not prove deletion
            return SessionTerminalEvidence(
                confirmed=False,
                reason="probe_unconfirmed",
                status_code=status_code,
            )
        if isinstance(body, Mapping):
            terminal_reason = snapshot_indicates_session_terminal(
                body,
                expected_runner_id=expected_runner_id,
            )
            if terminal_reason is not None:
                return SessionTerminalEvidence(
                    confirmed=True,
                    reason=terminal_reason,
                    status_code=status_code,
                )
        return SessionTerminalEvidence(
            confirmed=False,
            reason="live",
            status_code=status_code,
        )
    return SessionTerminalEvidence(
        confirmed=False,
        reason="probe_unconfirmed",
        status_code=status_code,
    )


def _retry_after_from_error(exc: BaseException | None) -> float | None:
    if not isinstance(exc, httpx.HTTPStatusError) or exc.response.status_code != 429:
        return None
    raw = exc.response.headers.get("retry-after")
    if not raw:
        return None
    try:
        parsed = float(raw)
    except ValueError:
        return None
    if not math.isfinite(parsed) or parsed <= 0:
        return None
    return parsed


def capped_jittered_backoff(
    attempts: int,
    *,
    base_seconds: float = POLLER_RETRY_BASE_S,
    max_seconds: float = POLLER_RETRY_MAX_S,
    retry_after_s: float | None = None,
    rng: random.Random | None = None,
) -> float:
    """Return a capped jittered backoff delay in ``[base_seconds, max_seconds]``."""
    delay = retry_delay(
        attempts,
        base_seconds=base_seconds,
        max_seconds=max_seconds,
        rng=rng,
    )
    if retry_after_s is not None and math.isfinite(retry_after_s) and retry_after_s > 0.0:
        return min(max_seconds, max(delay, retry_after_s))
    return delay


@dataclass(frozen=True)
class PollerFailureOutcome:
    """Classification and backoff outcome for one poller/publisher failure."""

    terminal: bool
    delay_s: float
    state_changed: bool
    status_code: int | None
    attempts: int
    reason: str | None = None


@dataclass
class _PollerSessionState:
    failures: int = 0
    next_attempt_at: float = 0.0
    in_retry_state: bool = False


class SessionPollerRetryGate:
    """Evict sessions after authoritative confirmation and gate retries with jittered backoff."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] | None = None,
        rng: random.Random | None = None,
        base_seconds: float = POLLER_RETRY_BASE_S,
        max_seconds: float = POLLER_RETRY_MAX_S,
        on_evict: Callable[[str, int], object] | None = None,
    ) -> None:
        self._clock = clock
        self._rng = rng
        self._base_seconds = base_seconds
        self._max_seconds = max_seconds
        self._on_evict = on_evict
        self._evicted: dict[str, int] = {}
        self._retry: dict[str, _PollerSessionState] = {}

    def _now(self) -> float:
        return self._clock() if self._clock is not None else time.monotonic()

    def is_evicted(self, session_id: str) -> bool:
        """Return whether *session_id* was authoritatively evicted."""
        return session_id in self._evicted

    def next_attempt_at(self, session_id: str) -> float:
        """Return the monotonic deadline for the next retry, or ``0.0`` when ready."""
        state = self._retry.get(session_id)
        return state.next_attempt_at if state is not None else 0.0

    def failures(self, session_id: str) -> int:
        """Return consecutive retryable failure count for *session_id*."""
        state = self._retry.get(session_id)
        return state.failures if state is not None else 0

    def should_skip(self, session_id: str) -> bool:
        """Return whether a poll attempt for *session_id* should be skipped right now."""
        if session_id in self._evicted:
            return True
        state = self._retry.get(session_id)
        return state is not None and self._now() < state.next_attempt_at

    def evict(self, session_id: str, status_code: int) -> bool:
        """Mark *session_id* terminally evicted; return ``True`` on the first transition."""
        first = session_id not in self._evicted
        self._evicted[session_id] = status_code
        self._retry.pop(session_id, None)
        if first and self._on_evict is not None:
            self._on_evict(session_id, status_code)
        return first

    def record_success(self, session_id: str) -> bool:
        """Clear retry state on success; return ``True`` if recovering from a retry state."""
        state = self._retry.pop(session_id, None)
        return bool(state is not None and state.in_retry_state)

    def record_failure(
        self,
        session_id: str,
        exc: BaseException | None = None,
        *,
        status_code: int | None = None,
        retry_after_s: float | None = None,
        confirmed_terminal: bool = False,
        terminal_reason: str | None = None,
    ) -> PollerFailureOutcome:
        """Record a failure: evict only when *confirmed_terminal*, else back off."""
        resolved_status = status_code
        if resolved_status is None and isinstance(exc, httpx.HTTPStatusError):
            resolved_status = exc.response.status_code
        if confirmed_terminal:
            evict_status = resolved_status if resolved_status is not None else 404
            first = self.evict(session_id, evict_status)
            return PollerFailureOutcome(
                terminal=True,
                delay_s=0.0,
                state_changed=first,
                status_code=evict_status,
                attempts=1,
                reason=terminal_reason,
            )
        state = self._retry.get(session_id)
        if state is None:
            state = _PollerSessionState()
            self._retry[session_id] = state
        state.failures += 1
        effective_retry_after = (
            retry_after_s if retry_after_s is not None else _retry_after_from_error(exc)
        )
        delay_s = capped_jittered_backoff(
            state.failures,
            base_seconds=self._base_seconds,
            max_seconds=self._max_seconds,
            retry_after_s=effective_retry_after,
            rng=self._rng,
        )
        state.next_attempt_at = self._now() + delay_s
        state_changed = not state.in_retry_state
        state.in_retry_state = True
        return PollerFailureOutcome(
            terminal=False,
            delay_s=delay_s,
            state_changed=state_changed,
            status_code=resolved_status,
            attempts=state.failures,
            reason=terminal_reason,
        )

    async def record_failure_with_confirmation(
        self,
        session_id: str,
        exc: BaseException | None = None,
        *,
        response: httpx.Response | None = None,
        client: httpx.AsyncClient | None = None,
        get: Callable[..., Awaitable[httpx.Response]] | None = None,
        get_session: Callable[[str], Awaitable[httpx.Response]] | None = None,
        expected_runner_id: str | None = None,
        retry_after_s: float | None = None,
    ) -> PollerFailureOutcome:
        """Confirm 404/409 authoritatively before evicting; otherwise apply backoff."""
        evidence = await confirm_session_terminal(
            session_id,
            response=response,
            exc=exc,
            client=client,
            get=get,
            get_session=get_session,
            expected_runner_id=expected_runner_id,
        )
        return self.record_failure(
            session_id,
            exc,
            status_code=evidence.status_code,
            retry_after_s=retry_after_s,
            confirmed_terminal=evidence.confirmed,
            terminal_reason=evidence.reason,
        )

    def clear(self, session_id: str) -> None:
        """Remove all eviction and retry state for *session_id*."""
        self._evicted.pop(session_id, None)
        self._retry.pop(session_id, None)


# Dead-letter sink for permanently-undeliverable forward payloads (#1120).
_DEAD_LETTER_FILE = "dead_letter.jsonl"
# At this size the file rotates to a single .1 backup (keep-newest); disk ~2x this.
_DEAD_LETTER_MAX_BYTES = 50 * 1024 * 1024  # 50 MB per session
_DEAD_LETTER_BACKUP_FILE = _DEAD_LETTER_FILE + ".1"


def append_dead_letter(
    bridge_dir: Path,
    *,
    session_id: str,
    event_type: str,
    payload: dict[str, object],
    reason: str,
    delivered_ambiguous: bool = False,
    http_status: int | None = None,
    transport_error: str | None = None,
) -> None:
    """
    Append one undeliverable forward payload to ``{bridge_dir}/dead_letter.jsonl`` (#1120).

    Write-only recovery artifact so a permanently-failed transcript/usage POST is
    recoverable on disk instead of silently lost. Conservative startup replay of the
    *proven-undelivered* records is layered on top (#1579) and reads the structured
    classification fields below to decide what is safe to re-POST.
    Best-effort: never raises (a dead-letter failure must not disrupt forwarding). When
    the file reaches :data:`_DEAD_LETTER_MAX_BYTES` it is rotated to a single ``.1``
    backup and a fresh file is started, so the most recent drops are kept (the oldest
    rotate out); disk stays bounded at ~2x the cap.

    :param bridge_dir: Native forwarder bridge directory the dead-letter file lives in.
    :param session_id: Omnigent conversation id the dropped event targeted,
        e.g. ``"conv_abc123"``.
    :param event_type: Session event type that was dropped, e.g.
        ``"external_conversation_item"``.
    :param payload: The event ``data`` payload that failed to deliver.
    :param reason: Short human-readable cause, e.g.
        ``"permanent HTTP failure after retries"``.
    :param delivered_ambiguous: Whether the failure was ambiguous (request sent,
        response lost), so the server may have committed the item. Replay is safe
        only when the payload carries a stable server-side ``source_id``.
    :param http_status: Final HTTP status code when the server responded, e.g.
        ``503`` or ``400``; ``None`` for a transport failure that saw no response.
    :param transport_error: Transport-error class name when the POST raised without a
        response, e.g. ``"ConnectError"``; ``None`` when the server responded.
    :returns: None.
    """
    try:
        path = bridge_dir / _DEAD_LETTER_FILE
        bridge_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        # Keep-newest: at the cap, rotate to a single .1 backup and start fresh.
        if path.exists() and path.stat().st_size >= _DEAD_LETTER_MAX_BYTES:
            path.replace(bridge_dir / _DEAD_LETTER_BACKUP_FILE)
            # Log session_id, not path (logging a bridge path trips CodeQL's
            # clear-text-sensitive-data heuristic; a bridge dir is not a secret).
            _logger.warning(
                "dead-letter file reached cap (%d bytes); rotated to %s and "
                "started fresh (oldest dead-lettered forwards dropped): session=%s",
                _DEAD_LETTER_MAX_BYTES,
                _DEAD_LETTER_BACKUP_FILE,
                session_id,
            )
        line = json.dumps(
            {
                "ts": time.time(),
                "session_id": session_id,
                "event_type": event_type,
                "reason": reason,
                "delivered_ambiguous": delivered_ambiguous,
                "http_status": http_status,
                "transport_error": transport_error,
                "payload": payload,
            }
        )
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except Exception as exc:  # noqa: BLE001 - dead-lettering must never disrupt forwarding.
        _logger.warning(
            "failed to dead-letter undeliverable forward: type=%s session=%s error=%r",
            event_type,
            session_id,
            exc,
        )


# Transport failures proving a POST never reached the server (no bytes
# sent) — safe to retry. See :func:`post_may_have_been_delivered`.
_DELIVERY_SAFE_RETRY_ERRORS = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.PoolTimeout,
)


def post_may_have_been_delivered(exc: httpx.HTTPError) -> bool:
    """
    Return whether a failed AP POST may have been delivered AND
    committed by the server despite the error — making a blind retry
    unsafe for non-idempotent events.

    - ``HTTPStatusError``: the server responded with a status. The
      events route returns 2xx only after the item is appended and the
      consume event is published, so any non-2xx means the item was not
      committed (4xx rejects at parse time; a 5xx fails before/at the
      append). No duplicate risk → safe to retry, so ``False``.
    - Connection-establishment / pool-acquire failures
      (:data:`_DELIVERY_SAFE_RETRY_ERRORS`): no bytes were sent → not
      delivered → safe to retry, so ``False``.
    - An unbound ``RequestError``: the failure occurred before httpx
      associated the exception with the outbound request (for example,
      an auth flow failed before yielding it). No bytes were sent → safe
      to retry, so ``False``.
    - Any other transport error (read/write timeout, read/write error,
      remote protocol error): the request was sent and we never saw a
      response, so the server may have processed it → ambiguous →
      ``True``.

    :param exc: HTTP exception raised while posting an AP event.
    :returns: ``True`` when a retry could duplicate a server-committed
        item; ``False`` when retrying is safe.
    """
    if isinstance(exc, httpx.HTTPStatusError):
        return False
    if isinstance(exc, _DELIVERY_SAFE_RETRY_ERRORS):
        return False
    try:
        _ = exc.request
    except RuntimeError:
        return False
    return True


async def post_external_session_status(
    client: httpx.AsyncClient,
    *,
    session_id: str,
    status: str,
    output: str | None = None,
    background_task_count: int | None = None,
    background_tasks: list[dict[str, object]] | None = None,
    response_id: str | None = None,
    failure_detail: str | None = None,
    failure_context: object = None,
    turn_completed: bool | None = None,
    on_terminal: Callable[[str, int], object] | None = None,
) -> None:
    """Post one ``external_session_status`` event to the Sessions API.

    The turn-end edge native forwarders use to drive session status and, for
    sub-agents, the parent-inbox wake. Shared by the claude-native and
    cursor-native forwarders so the event shape stays in one place.

    :param client: Omnigent HTTP client.
    :param session_id: Omnigent session/conversation id.
    :param status: Session status value, e.g. ``"idle"`` or ``"failed"``.
    :param output: Optional text attached to ``data``. On a ``"failed"`` edge
        the server surfaces it as ``last_task_error`` so the UI shows a detail
        instead of a bare "failed". ``None`` omits the field; an empty string
        explicitly reports a turn without output.
    :param background_task_count: Background tasks (shells) still running at the
        edge, forwarded so the UI can show "N background tasks still running".
        ``None`` omits the field (server leaves its sticky tally untouched) — the
        default for edges that know nothing about background shells.
    :param background_tasks: Per-shell detail backing that count (each a dict of
        ``id``/``type``/``status``/``description``/``command``), forwarded so the
        UI can name the individual shells. ``None`` omits the field — the default
        for edges with no detail; sent alongside a positive count by the
        claude-native ``Stop`` hook.
    :param response_id: Optional id of the assistant turn this status edge
        belongs to. When set, the server attaches it to the ``session.status``
        SSE event so ap-web can drive the bubble's streaming lifecycle — that's
        what makes native forwarded tool cards render LIVE (spinner + elapsed
        timer) rather than as static completed cards. ``None`` (the default)
        preserves status edges that don't map to a turn.
    :param failure_detail: Optional harness-reported reason for a ``"failed"``
        edge, e.g. ``"API Error: 500 Internal server error"``. Unlike
        ``output`` it keeps the harness-neutral failure code, and servers
        that predate it ignore it. Ignored when falsy.
    :param turn_completed: Whether this ``"idle"`` edge reports a turn the
        harness knows finished (e.g. Claude's ``Stop`` hook, which never fires
        on an interrupt). ``True`` lets the runner deliver a sub-agent
        ``completed`` as fact; ``None`` (the default) marks a quiescence-derived
        edge that cannot distinguish "finished" from "stopped early".
    :param failure_context: Optional bounded native error evidence, independent
        of display text. Older servers ignore this additive field.
    :raises httpx.HTTPError: If the Omnigent request fails or is rejected.
    """
    data: dict[str, object] = {"status": status}
    if output is not None:
        data["output"] = output
    if failure_detail:
        data["failure_detail"] = failure_detail
    if status == "failed" and (context := normalize_failure_context(failure_context)):
        data["failure_context"] = context
    if background_task_count is not None:
        data["background_task_count"] = background_task_count
    if background_tasks is not None:
        data["background_tasks"] = background_tasks
    if response_id is not None:
        data["response_id"] = response_id
    if turn_completed is not None:
        data["turn_completed"] = turn_completed
    resp = await client.post(
        f"/v1/sessions/{session_id}/events",
        json={"type": "external_session_status", "data": data},
    )
    if is_session_gone_candidate_status(resp.status_code) or response_indicates_session_moved(
        resp
    ):
        evidence = await confirm_session_terminal(
            session_id,
            response=resp,
            client=client,
        )
        if evidence.confirmed:
            evict_status = evidence.status_code or resp.status_code
            if on_terminal is not None:
                on_terminal(session_id, evict_status)
            raise SessionDeliveryTerminalError(
                f"Broker rejected session status for {session_id!r} with confirmed "
                f"terminal state ({evidence.reason}, HTTP {evict_status})",
                session_id=session_id,
                request=resp.request,
                response=resp,
                reason=evidence.reason,
            )
    resp.raise_for_status()


async def post_session_event_with_retry(
    *,
    client: httpx.AsyncClient,
    url: str,
    payload: dict[str, object],
    event_type: str,
    max_attempts: int,
    retry_status_codes: frozenset[int],
    sleep: Callable[[float], Coroutine[None, None, None]],
    retry_delay: Callable[[int], float],
    logger_name: str,
) -> httpx.Response | None:
    """
    POST a session event payload with bounded transient retries.

    Shared retry loop used by the antigravity (and optionally other)
    native forwarders. Conversation items persist with a random primary
    key and no server-side dedup, so an ambiguous transport failure
    (request sent, response lost) is NOT retried — a re-post would
    duplicate the item. Other event types are idempotent/transient and
    are retried.

    :param client: HTTP client for Omnigent event posts.
    :param url: Full request URL, e.g. ``"/v1/sessions/conv_x/events"``.
    :param payload: JSON payload to POST, e.g. ``{"type": ..., "data": ...}``.
    :param event_type: Session event type, e.g.
        ``"external_conversation_item"``. Used in log messages and to decide
        whether an ambiguous failure is safe to retry.
    :param max_attempts: Maximum POST attempts, e.g. ``3``.
    :param retry_status_codes: HTTP status codes to retry, e.g.
        ``frozenset({429, 500, 503})``.
    :param sleep: Async sleep coroutine (stubbable in tests).
    :param retry_delay: Callable ``attempt -> float`` returning the delay
        before the next attempt (one-based failed attempt number).
    :param logger_name: Logger name used for warning messages, e.g.
        ``"omnigent.harnesses.antigravity_native.reader"``.
    :returns: Final HTTP response, or ``None`` when all attempts raised
        transport errors (or after an ambiguous conversation-item failure).
    """
    log = logging.getLogger(logger_name)
    for attempt in range(1, max_attempts + 1):
        try:
            response = await client.post(url, json=payload)
        except httpx.HTTPError as exc:
            # Conversation items persist with a random primary key and no
            # server-side dedup, so an ambiguous failure (request sent,
            # response lost — the server may have committed it) must not
            # be retried: a re-post would duplicate the item.
            # Other event types are idempotent / transient, so retrying
            # them on the same errors is safe and preserves delivery.
            if event_type == "external_conversation_item" and post_may_have_been_delivered(exc):
                log.warning(
                    "skipping session event after an ambiguous transport "
                    "failure (may already be committed); not retrying to avoid "
                    "a duplicate: type=%s error=%r",
                    event_type,
                    exc,
                )
                return None
            if attempt >= max_attempts:
                log.warning(
                    "failed to post session event after retries: type=%s attempts=%s error=%r",
                    event_type,
                    max_attempts,
                    exc,
                )
                # Surface this connectivity failure to the harness idle-turn
                # watchdog so a stall caused by unreachable-server posts is
                # reported with its real cause, not a generic "wedged LLM"
                # reason.
                record_native_post_failure(event_type, exc)
                return None
            await sleep(retry_delay(attempt))
            continue
        # Reaching here means the POST got an HTTP response (no transport
        # error), proving the server is reachable — clear any stale
        # connectivity-failure record so the watchdog can't later misattribute
        # it to an unrelated stall.
        note_native_post_success()
        if response.status_code < 400:
            return response
        if is_session_gone_candidate_status(
            response.status_code
        ) or response_indicates_session_moved(response):
            resolved_session_id = _session_id_from_events_url(url)
            if resolved_session_id is not None:
                evidence = await confirm_session_terminal(
                    resolved_session_id,
                    response=response,
                    client=client,
                )
                if evidence.confirmed:
                    return response
            elif response_indicates_session_moved(response):
                return response
            if attempt >= max_attempts:
                return response
            await sleep(retry_delay(attempt))
            continue
        if response.status_code not in retry_status_codes:
            return response
        if attempt >= max_attempts:
            return response
        await sleep(retry_delay(attempt))
    return None


@dataclass(frozen=True)
class RepostResult:
    """
    Outcome of one dead-letter replay re-POST attempt (#1579).

    Returned by the forwarder-supplied ``repost`` callable so
    :func:`replay_dead_letters` can decide whether to drop the record or keep
    it, and refresh its classification when a retained record's safety changed
    (e.g. a proven-undelivered transport record that now fails *ambiguously*
    must never be auto-replayed again).

    :param delivered: ``True`` when the server accepted the re-POST (a sub-400
        response). The record is removed on success.
    :param delivered_ambiguous: ``True`` when the re-POST failed ambiguously
        (request sent, response lost), so the item may now be committed. The
        record is kept but reclassified so replay never touches it again.
    :param http_status: Final HTTP status code when the server responded, or
        ``None`` for a transport failure that saw no response. Used to refresh
        the retained record's classification.
    """

    delivered: bool
    delivered_ambiguous: bool = False
    http_status: int | None = None


def _dead_letter_record_replayable(
    record: object,
    *,
    retryable_status_codes: frozenset[int],
) -> bool:
    """
    Return whether a dead-letter record is safe to re-POST on startup (#1579).

    Proven-undelivered records are replayable: a transport failure that never
    reached the server, or a retryable status (e.g. ``503``) exhausted after
    bounded retries. Ambiguous conversation-item failures are also replayable
    when their payload carries a stable ``source_id`` because the server
    deduplicates the retry. Permanent rejections remain forensic only.

    Records written before classification was added (#1579) lack the
    ``delivered_ambiguous`` field; they are treated as unsafe (forensic only)
    so a pre-classification ambiguous drop is never replayed into a duplicate.

    :param record: One parsed dead-letter record, or any non-dict entry
        (malformed line) which is never replayable.
    :param retryable_status_codes: HTTP statuses the forwarder treats as
        transient/retryable, e.g. ``frozenset({429, 500, 503})``. A recorded
        status in this set is proven-undelivered-but-recoverable.
    :returns: ``True`` only for proven-undelivered records with the routing
        fields (``session_id``, ``event_type``, ``payload``) needed to re-POST.
    """
    if not isinstance(record, dict):
        return False
    session_id = record.get("session_id")
    event_type = record.get("event_type")
    if not (isinstance(session_id, str) and session_id):
        return False
    if not (isinstance(event_type, str) and event_type):
        return False
    if not isinstance(record.get("payload"), dict):
        return False
    if "delivered_ambiguous" not in record:
        return False
    if record.get("delivered_ambiguous"):
        payload = record.get("payload")
        source_id = payload.get("source_id") if isinstance(payload, dict) else None
        if not (
            event_type == "external_conversation_item"
            and isinstance(source_id, str)
            and bool(source_id.strip())
        ):
            return False
    http_status = record.get("http_status")
    if http_status is None:
        # Either the request was proven undelivered, or it was ambiguous but
        # carries a source id that makes the replay idempotent.
        return True
    # The server responded: only a retryable status is recoverable; a permanent
    # 4xx would just be rejected again.
    return http_status in retryable_status_codes


def _read_dead_letter_entries(path: Path) -> list[object] | None:
    """
    Read one dead-letter file into ordered entries, preserving malformed lines.

    :param path: Dead-letter file path (current or ``.1`` backup).
    :returns: Ordered entries — parsed ``dict`` records, or the raw ``str`` line
        for any line that failed to parse (kept verbatim so a rewrite never
        drops forensic data) — or ``None`` when the file does not exist.
    """
    if not path.exists():
        return None
    entries: list[object] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            entries.append(json.loads(stripped))
        except json.JSONDecodeError:
            entries.append(line)
    return entries


def _rewrite_dead_letter_entries(path: Path, entries: list[object]) -> None:
    """
    Atomically rewrite one dead-letter file with the retained entries (#1579).

    Writes a sibling ``.tmp`` then ``os.replace``-es it into place so a crash
    mid-rewrite never leaves a half-written file. An empty entry list removes
    the file.

    :param path: Dead-letter file path to rewrite.
    :param entries: Retained entries in original order (``dict`` records are
        re-serialized; raw ``str`` lines are written verbatim).
    :returns: None.
    """
    if not entries:
        with contextlib.suppress(FileNotFoundError):
            path.unlink()
        return
    lines = [entry if isinstance(entry, str) else json.dumps(entry) for entry in entries]
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    tmp.replace(path)


async def replay_dead_letters(
    bridge_dir: Path,
    *,
    repost: Callable[[dict[str, object]], Coroutine[None, None, RepostResult]],
    retryable_status_codes: frozenset[int],
    logger_name: str | None = None,
    max_records: int | None = None,
    deadline_seconds: float | None = None,
) -> int:
    """
    Re-POST proven-undelivered dead-lettered forwards on forwarder startup (#1579).

    Reads the ``.1`` backup first, then the current file, preserving append
    order, and re-POSTs only *proven-undelivered* records (see
    :func:`_dead_letter_record_replayable`) via the supplied ``repost``
    callable. A delivered record is removed; a still-failing one is retained,
    with its classification refreshed from the latest attempt so a record that
    now fails ambiguously (or is permanently rejected) is never auto-replayed
    again. Ambiguous and permanent-4xx records are left untouched as a forensic
    record.

    Bounded so a large dead-letter file or a slow/hung server cannot stall
    startup: at most ``max_records`` records are re-POSTed and the whole drain
    is abandoned once ``deadline_seconds`` elapses. Records left over by either
    bound are retained unchanged (deferred to a later startup) and logged — never
    silently dropped. The remaining latency lever, a short per-POST timeout and a
    single attempt, is the caller's responsibility (via ``repost``).

    Intended to run once at startup, before live forwarding begins, so no other
    writer races the dead-letter files for this ``bridge_dir``.

    :param bridge_dir: Native forwarder bridge directory holding the dead-letter
        files.
    :param repost: Async callable that re-POSTs one record's
        ``(session_id, event_type, payload)`` and returns a :class:`RepostResult`.
    :param retryable_status_codes: HTTP statuses the forwarder treats as
        transient/retryable, used to classify which recorded statuses are
        recoverable.
    :param logger_name: Optional logger name for the recovery summary line;
        defaults to this module's logger.
    :param max_records: Maximum number of records to re-POST this run, e.g.
        ``500``; ``None`` for no cap. Bounds the number of network POSTs (and
        thus startup latency) even against a healthy server.
    :param deadline_seconds: Wall-clock budget for the whole drain, e.g.
        ``30.0``; ``None`` for no deadline. Once exceeded, the remaining
        replayable records are deferred to a later startup.
    :returns: The number of records successfully replayed (and removed).
    """
    log = logging.getLogger(logger_name) if logger_name else _logger
    sources = [
        bridge_dir / _DEAD_LETTER_BACKUP_FILE,
        bridge_dir / _DEAD_LETTER_FILE,
    ]
    loaded: list[tuple[Path, list[object]]] = []
    any_replayable = False
    for path in sources:
        entries = _read_dead_letter_entries(path)
        if entries is None:
            continue
        loaded.append((path, entries))
        if any(
            _dead_letter_record_replayable(entry, retryable_status_codes=retryable_status_codes)
            for entry in entries
        ):
            any_replayable = True
    if not any_replayable:
        # Nothing recoverable — leave the forensic files untouched.
        return 0

    replayed = 0
    attempted = 0
    deferred = 0
    stop = False
    deadline = time.monotonic() + deadline_seconds if deadline_seconds is not None else None
    # ``loaded`` preserves the .1-then-current source order, so records replay
    # in the order they were originally dropped.
    for path, entries in loaded:
        retained: list[object] = []
        changed = False
        for entry in entries:
            if not _dead_letter_record_replayable(
                entry, retryable_status_codes=retryable_status_codes
            ):
                # Forensic record (ambiguous / permanent-4xx / malformed) — keep as is.
                retained.append(entry)
                continue
            if stop:
                deferred += 1
                retained.append(entry)
                continue
            over_records = max_records is not None and attempted >= max_records
            over_deadline = deadline is not None and time.monotonic() >= deadline
            if over_records or over_deadline:
                # Out of budget — defer this and every later replayable record
                # to the next startup rather than stall here.
                stop = True
                deferred += 1
                retained.append(entry)
                continue
            assert isinstance(entry, dict)  # narrowed by _dead_letter_record_replayable
            attempted += 1
            result = await repost(entry)
            if result.delivered:
                replayed += 1
                changed = True
                continue
            if (
                entry.get("delivered_ambiguous") != result.delivered_ambiguous
                or entry.get("http_status") != result.http_status
            ):
                entry = {
                    **entry,
                    "delivered_ambiguous": result.delivered_ambiguous,
                    "http_status": result.http_status,
                }
                changed = True
            retained.append(entry)
        if changed:
            _rewrite_dead_letter_entries(path, retained)
    if replayed:
        log.info(
            "replayed %d proven-undelivered dead-lettered forward(s) on startup",
            replayed,
        )
    if deferred:
        log.info(
            "deferred %d replayable dead-lettered forward(s) to a later startup "
            "(replay budget reached: max_records=%s deadline_seconds=%s)",
            deferred,
            max_records,
            deadline_seconds,
        )
    return replayed
