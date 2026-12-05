"""Pure pub-sub in-process live stream for real-time SSE delivery.

This module is a fan-out broadcaster keyed by ``conversation_id``.
Every active call to :func:`subscribe` owns its own bounded ephemeral
mailbox; :func:`publish` fans the event out to all mailboxes
currently subscribed to that conversation_id. A subscriber that falls
behind past the bound is disconnected so it can recover through
resume or the snapshot + live-tail reconnect contract.

Resume: while a conversation has stream state (from a subscriber, or
:func:`event_cursor`, and for ``_IDLE_RETENTION_S`` after the last
subscriber leaves), each delivered event gets an id ``"<epoch>:<seq>"``
and the event types whose policy is ``REPLAY`` (see
:data:`omnigent.server.schemas.SESSION_STREAM_RESUME_POLICY`) are kept in
a bounded ring. :func:`subscribe_frames` with ``after`` replays the ring
past that id, or emits one ``session.resync`` when it cannot. Events
published while a conversation has no stream state are not retained.

The first ``subscribe`` call lazily creates a subscriber slot, and the
last ``subscribe`` to exit removes the slot in its ``finally`` block.

Producer (workflow thread, sync):
    publish(conversation_id, event)  — thread-safe broadcast
    close(conversation_id)           — broadcasts end-of-stream
                                       to all active subscribers

Consumer (SSE endpoint, async):
    subscribe(conversation_id) -> AsyncIterator  — yields events
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import hashlib
import json
import logging
import math
import os
import re
import threading
import time
import uuid
from collections import OrderedDict, deque
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, NamedTuple

from omnigent.debug_logging import (
    audit_event_logger,
    debug_event,
    debug_sink_enabled,
    sse_event_logger,
    sse_logging_enabled,
)
from omnigent.errors import ErrorImpact, ErrorPhase
from omnigent.native.input_diagnostics import input_attributes
from omnigent.runtime import disconnect_outcome, inflight_text, pending_elicitations
from omnigent.server.schemas import StreamResumePolicy, stream_resume_policy
from omnigent.util.workspace_cache import WorkspaceScopedCache
from omnigent.util.workspace_context import current_workspace_id

_logger = logging.getLogger(__name__)

# A generous burst allowance that still bounds one stalled subscriber's memory.
_SUBSCRIBER_QUEUE_MAX_EVENTS = 1024

# Sentinel objects that signal terminal subscriber states.
_DONE = object()
_OVERFLOW = object()


class SubscriberOverflowError(RuntimeError):
    """Raised when a subscriber falls behind the bounded live-event queue."""


_lock = threading.Lock()


def _env_number(name: str, default: float) -> float:
    """Read a positive numeric override from the environment, else *default*."""
    try:
        value = float(os.environ.get(name, default))
    except ValueError:
        return default
    return value if value > 0 else default


# Resume ring bounds per conversation, and how long stream state outlives
# its last subscriber so a reconnect inside that window can resume. A retained
# event over the per-event cap becomes a gap marker (resync on resume). The
# total budget evicts the oldest idle states first.
_RING_MAX_EVENTS = int(_env_number("OMNIGENT_SESSION_STREAM_RING_EVENTS", 256))
_RING_MAX_BYTES = int(_env_number("OMNIGENT_SESSION_STREAM_RING_BYTES", 512 * 1024))
_RING_MAX_EVENT_BYTES = int(_env_number("OMNIGENT_SESSION_STREAM_EVENT_BYTES", 32 * 1024))
_TOTAL_MAX_BYTES = int(_env_number("OMNIGENT_SESSION_STREAM_TOTAL_BYTES", 64 * 1024 * 1024))
_IDLE_RETENTION_S = _env_number("OMNIGENT_SESSION_STREAM_RETENTION_S", 90.0)
_MAX_IDLE_STREAMS = int(_env_number("OMNIGENT_SESSION_STREAM_MAX_IDLE", 4096))

_EVENT_ID_RE = re.compile(r"^(?P<epoch>[0-9a-f]{16}):(?P<seq>[0-9]{1,18})$")


class StreamFrame(NamedTuple):
    """One stream event plus the SSE id a client resumes from.

    :param event_id: Stream position after this frame, e.g.
        ``"3f9c2a7b1d4e5f60:42"``. Synthetic frames (heartbeats, snapshots)
        repeat the current position. ``None`` only before a resync of a
        malformed cursor.
    :param event: The event dict, e.g. ``{"type": "session.status", ...}``.
    """

    event_id: str | None
    event: dict[str, Any]


class _RingEntry(NamedTuple):
    """A retained event; ``event is None`` marks a gap that forces resync."""

    seq: int
    event: dict[str, Any] | None
    size: int


class _StreamState:
    """Sequence counter and bounded replay ring for one conversation."""

    def __init__(self) -> None:
        # A fresh epoch per state, so a restart or expiry never reuses ids.
        self.epoch = uuid.uuid4().hex[:16]
        self.head = 0
        # Lowest ``after`` seq that can still be replayed exactly.
        self.floor = 0
        self.entries: deque[_RingEntry] = deque()
        self.bytes = 0
        self.subscribers = 0

    def event_id(self, seq: int) -> str:
        """Format a stream id for *seq* in this epoch."""
        return f"{self.epoch}:{seq}"

    def record(
        self,
        retained: dict[str, Any] | None,
        policy: StreamResumePolicy,
        size: int,
        max_events: int,
        max_bytes: int,
        max_event_bytes: int,
    ) -> str:
        """Assign the next seq and retain the event according to *policy*."""
        self.head += 1
        if policy is not StreamResumePolicy.SKIP:
            too_big = size > min(max_bytes, max_event_bytes)
            if retained is None or policy is StreamResumePolicy.RESYNC or too_big:
                entry = _RingEntry(self.head, None, 0)
            else:
                entry = _RingEntry(self.head, retained, size)
            self.entries.append(entry)
            self.bytes += entry.size
            while len(self.entries) > max_events or self.bytes > max_bytes:
                evicted = self.entries.popleft()
                self.bytes -= evicted.size
                self.floor = evicted.seq
        return self.event_id(self.head)

    def replay_after(self, after: str) -> tuple[list[StreamFrame], str | None]:
        """Return the frames after *after*, or a resync reason.

        Frames share the ring's event dicts; callers copy them outside ``_lock``.
        """
        match = _EVENT_ID_RE.match(after)
        if match is None:
            return [], "invalid"
        if match["epoch"] != self.epoch:
            return [], "epoch_changed"
        seq = int(match["seq"])
        if seq > self.head:
            return [], "ahead"
        if seq < self.floor:
            return [], "too_old"
        frames: list[StreamFrame] = []
        for entry in self.entries:
            if entry.seq <= seq:
                continue
            if entry.event is None:
                return [], "not_retained"
            frames.append(StreamFrame(self.event_id(entry.seq), entry.event))
        return frames, None


class _StreamRegistry:
    """Per-conversation stream state with idle expiry. Guarded by ``_lock``.

    Keys carry the workspace id explicitly, so one tenant can never read
    another's ring.
    """

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        ring_max_events: int = _RING_MAX_EVENTS,
        ring_max_bytes: int = _RING_MAX_BYTES,
        ring_max_event_bytes: int = _RING_MAX_EVENT_BYTES,
        total_max_bytes: int = _TOTAL_MAX_BYTES,
        retention_s: float = _IDLE_RETENTION_S,
        max_idle: int = _MAX_IDLE_STREAMS,
    ) -> None:
        self.clock = clock
        self.ring_max_events = max(1, ring_max_events)
        self.ring_max_bytes = ring_max_bytes
        self.ring_max_event_bytes = ring_max_event_bytes
        self.total_max_bytes = total_max_bytes
        self.retention_s = retention_s
        self.max_idle = max(1, max_idle)
        # Ring bytes of states without subscribers; only these can be evicted.
        self.idle_bytes = 0
        self._last_budget_warning: float | None = None
        self._states: dict[tuple[int, str], _StreamState] = {}
        # Idle keys in expiry order -> expiry time.
        self._idle: OrderedDict[tuple[int, str], float] = OrderedDict()

    def __len__(self) -> int:
        return len(self._states)

    def _drop(self, key: tuple[int, str]) -> None:
        self._idle.pop(key, None)
        state = self._states.pop(key, None)
        if state is not None and state.subscribers == 0:
            self.idle_bytes -= state.bytes

    def _sweep(self, keep: tuple[int, str] | None = None) -> None:
        """Evict expired idle states, then the oldest while over a bound.

        *keep* is the key being touched, acquired or recorded; it is never evicted.
        """
        now = self.clock()
        while self._idle:
            oldest = iter(self._idle.items())
            key, expires_at = next(oldest)
            if key == keep:
                following = next(oldest, None)
                if following is None:
                    return
                key, expires_at = following
            over_budget = self.idle_bytes > self.total_max_bytes
            if expires_at > now and len(self._idle) <= self.max_idle and not over_budget:
                return
            if over_budget and expires_at > now:
                self._warn_budget(now)
            self._drop(key)

    def _warn_budget(self, now: float) -> None:
        if self._last_budget_warning is not None and now - self._last_budget_warning < 60.0:
            return
        self._last_budget_warning = now
        _logger.warning(
            "session stream idle rings exceed %d bytes; evicting the oldest idle state",
            self.total_max_bytes,
        )

    def _mark_idle(self, key: tuple[int, str]) -> None:
        self._idle[key] = self.clock() + self.retention_s
        self._idle.move_to_end(key)

    def get(self, key: tuple[int, str]) -> _StreamState | None:
        """Return the live state for *key*, dropping other expired ones first."""
        self._sweep(keep=key)
        return self._states.get(key)

    def touch(self, key: tuple[int, str]) -> tuple[_StreamState, bool]:
        """Return *key*'s state and whether this call created it.

        Idle states restart their retention window.
        """
        state = self.get(key)
        created = state is None
        if state is None:
            state = self._states[key] = _StreamState()
        if state.subscribers == 0:
            self._mark_idle(key)
            self._sweep(keep=key)
        return state, created

    def record(
        self,
        key: tuple[int, str],
        state: _StreamState,
        retained: dict[str, Any] | None,
        policy: StreamResumePolicy,
        size: int,
    ) -> str:
        """Record one event on *key*'s *state*, keeping the idle byte total in step."""
        before = state.bytes
        event_id = state.record(
            retained,
            policy,
            size,
            self.ring_max_events,
            self.ring_max_bytes,
            self.ring_max_event_bytes,
        )
        if state.subscribers == 0:
            self.idle_bytes += state.bytes - before
            if self.idle_bytes > self.total_max_bytes:
                self._sweep(keep=key)
        return event_id

    def discard(self, key: tuple[int, str], epoch: str) -> None:
        """Drop *key*'s state if it is still the unwatched one with *epoch*."""
        state = self._states.get(key)
        if state is not None and state.epoch == epoch and state.subscribers == 0:
            self._drop(key)

    def acquire(self, key: tuple[int, str]) -> _StreamState:
        """Register one subscriber on *key*'s state, creating it if needed."""
        state, _created = self.touch(key)
        if state.subscribers == 0:
            self.idle_bytes -= state.bytes
        state.subscribers += 1
        self._idle.pop(key, None)
        return state

    def release(self, key: tuple[int, str], state: _StreamState) -> None:
        """Drop one subscriber; the last one starts the retention window."""
        if self._states.get(key) is not state:
            return
        state.subscribers -= 1
        if state.subscribers <= 0:
            state.subscribers = 0
            self.idle_bytes += state.bytes
            self._mark_idle(key)
            self._sweep(keep=key)


_registry = _StreamRegistry()


def _state_key(conversation_id: str) -> tuple[int, str]:
    """Namespace a conversation id by the active workspace."""
    return (current_workspace_id(), conversation_id)


def reset_for_tests(
    *,
    clock: Callable[[], float] = time.monotonic,
    ring_max_events: int = _RING_MAX_EVENTS,
    ring_max_bytes: int = _RING_MAX_BYTES,
    ring_max_event_bytes: int = _RING_MAX_EVENT_BYTES,
    total_max_bytes: int = _TOTAL_MAX_BYTES,
    retention_s: float = _IDLE_RETENTION_S,
    max_idle: int = _MAX_IDLE_STREAMS,
) -> None:
    """Drop all subscribers and stream state; optionally inject clock and bounds."""
    global _registry
    with _lock:
        _subscribers.clear()
        _registry = _StreamRegistry(
            clock=clock,
            ring_max_events=ring_max_events,
            ring_max_bytes=ring_max_bytes,
            ring_max_event_bytes=ring_max_event_bytes,
            total_max_bytes=total_max_bytes,
            retention_s=retention_s,
            max_idle=max_idle,
        )


def event_cursor(conversation_id: str) -> tuple[str, bool]:
    """
    Return the current stream head id, keeping state for a later resume.

    Read this BEFORE reading snapshot data: ``subscribe_frames(after=cursor)``
    then delivers every event published after this call, so the pair has no
    gap (it may repeat events already reflected in the snapshot).

    :param conversation_id: The conversation, e.g. ``"conv_abc123"``.
    :returns: The head id, e.g. ``"3f9c2a7b1d4e5f60:42"``, and whether this
        call created the stream state (pass the id to
        :func:`discard_event_cursor` if the read is then refused).
    """
    with _lock:
        state, created = _registry.touch(_state_key(conversation_id))
        return state.event_id(state.head), created


def discard_event_cursor(conversation_id: str, cursor: str) -> None:
    """
    Drop stream state that :func:`event_cursor` created for a refused read.

    Keeps state that a subscriber holds or that a later restart replaced, so
    unauthorized or unknown ids cannot crowd out legitimate idle states.

    :param conversation_id: The conversation, e.g. ``"conv_abc123"``.
    :param cursor: The id :func:`event_cursor` returned.
    """
    with _lock:
        _registry.discard(_state_key(conversation_id), cursor.split(":", 1)[0])


@dataclass(eq=False)
class _Subscriber:
    """A bounded mailbox shared by producer threads and one async consumer."""

    loop: asyncio.AbstractEventLoop
    pending: deque[StreamFrame | object] = field(default_factory=deque)
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    notified: bool = False
    overflowed: bool = False

    def enqueue(self, item: StreamFrame | object) -> None:
        """Append under ``_lock``; retain at most one loop wakeup per backlog."""
        if self.overflowed:
            return
        if len(self.pending) >= _SUBSCRIBER_QUEUE_MAX_EVENTS:
            self.pending.clear()
            self.pending.append(_OVERFLOW)
            self.overflowed = True
        else:
            self.pending.append(item)
        if not self.notified:
            self.loop.call_soon_threadsafe(self.ready.set)
            self.notified = True

    async def receive(self) -> StreamFrame | object:
        """Wait for a producer notification and consume the oldest item."""
        await self.ready.wait()
        with _lock:
            item = self.pending.popleft()
            if not self.pending:
                self.ready.clear()
                self.notified = False
            return item


_subscribers: WorkspaceScopedCache[str, set[_Subscriber]] = WorkspaceScopedCache()


def _schedule_delivery(
    conversation_id: str,
    subscriber: _Subscriber,
    item: StreamFrame | object,
) -> bool:
    """Schedule one delivery, dropping a slot whose loop has closed."""
    with _lock:
        return _schedule_delivery_locked(conversation_id, subscriber, item)


def _schedule_delivery_locked(
    conversation_id: str,
    subscriber: _Subscriber,
    item: StreamFrame | object,
) -> bool:
    """Schedule one delivery while holding ``_lock``.

    Seq assignment and enqueueing share one lock hold, so concurrent
    publishers reach every subscriber mailbox in id order.
    """
    # A slot removed after the caller's snapshot must not count as a recipient.
    subs = _subscribers.get(conversation_id)
    if subs is None or subscriber not in subs:
        return False
    try:
        if subscriber.loop.is_closed():
            raise RuntimeError("subscriber loop is closed")
        subscriber.enqueue(item)
    except RuntimeError:
        subs.discard(subscriber)
        if not subs:
            _subscribers.pop(conversation_id, None)
        return False
    return True


def _retained_copy(event: dict[str, Any]) -> tuple[dict[str, Any] | None, int]:
    """Copy *event* for the ring and estimate its wire size in bytes."""
    try:
        size = len(json.dumps(event, default=str))
    except (TypeError, ValueError):
        return None, 0
    return copy.deepcopy(event), size


# ── SSE-event debug logging (ZeroBus table and/or local file; see
# omnigent.debug_logging) ─────────────────────────────────────────────────────
# Frequent, low-signal events not worth a debug-log row.
_SSE_SKIP_TYPES = frozenset(
    {"session.terminal.activity", "session.heartbeat", "response.heartbeat"}
)
# Failure events logged at WARNING so the table's level column flags them.
_SSE_WARN_TYPES = frozenset(
    {"response.failed", "response.error", "turn.failed", "response.policy_denied"}
)
# Terminal SSE events → the turn's outcome. Emitted once per turn as a
# first-class ``turn_finished`` audit row (session-scoped), so turn success /
# failure is queryable without inferring it from the raw SSE stream.
_TURN_OUTCOME_BY_EVENT_TYPE = {
    "response.completed": "completed",
    "response.failed": "failed",
    "response.cancelled": "cancelled",
    "response.incomplete": "incomplete",
}
_FAILED_EVENT_SOURCES = ("llm", "execution", "tool", "harness")
# The authoritative progress-impact per turn outcome: this is where "the task
# actually stopped" is known, so it overrides any per-error code default (a
# nominally-transient retry that ultimately failed the turn lands here as
# blocking). ``completed`` carries no impact; ``cancelled`` is a user-initiated
# stop, not lost progress.
_TURN_OUTCOME_IMPACT = {
    "failed": ErrorImpact.BLOCKING,
    "incomplete": ErrorImpact.BLOCKING,
    "cancelled": ErrorImpact.BENIGN,
}
# Top-level event fields safe to log — stable identifiers, closed enums, and
# pure numerics only. Deliberately excludes human/LLM-authored free text
# (``reason`` — PolicyDeniedEvent's deny reason is LLM-generated and can quote
# the content it evaluated — and ``blocked_on``, a free-form "human phrase") and
# ``tool_name`` (author-defined for custom/MCP tools; ``call_id`` still
# correlates a call to its result without naming the tool), alongside the
# content fields dropped in _sse_safe_attributes.
_SSE_SAFE_KEYS = (
    "parent_session_id",
    "child_session_id",
    "agent_id",
    "status",
    "call_id",
    "message_id",
    "phase",
    "stage",
    "attempt",
    "max_attempts",
    "sequence_number",
    "index",
    "final",
    "model",
    "context_tokens",
    "context_window",
    "total_cost_usd",
)


def _sse_usage_attributes(event: dict[str, Any]) -> dict[str, object]:
    """Log numeric spend only, distinguishing response deltas from subtree totals."""
    if event.get("type") == "session.usage":
        by_model = event.get("usage_by_model")
        buckets = list(by_model.values()) if isinstance(by_model, dict) else []
        kind, scope = "cumulative", "session_subtree"
    elif event.get("type") == "response.completed":
        response = event.get("response")
        buckets = [response.get("usage")] if isinstance(response, dict) else []
        kind, scope = "delta", "response"
    else:
        return {}
    attrs: dict[str, Any] = {}
    for key in (
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
    ):
        values = [bucket.get(key) if isinstance(bucket, dict) else None for bucket in buckets]
        counts = [value for value in values if type(value) is int and value >= 0]
        # A model that reports only cost must not silently count as zero tokens.
        if counts and len(counts) == len(values):
            attrs[key] = sum(counts)
    # Session cost already has a top-level field; response cost is nested.
    if kind == "delta" and buckets and isinstance(buckets[0], dict):
        cost = buckets[0].get("cost_usd")
        if (
            isinstance(cost, (int, float))
            and not isinstance(cost, bool)
            and math.isfinite(cost)
            and cost >= 0
        ):
            attrs["cost_usd"] = cost
    if attrs or (kind == "cumulative" and event.get("total_cost_usd") is not None):
        attrs.update(usage_kind=kind, usage_scope=scope)
    return attrs


def _sse_safe_attributes(event: dict[str, Any]) -> dict[str, object]:
    """Extract only safe identifiers/dimensions from an SSE event.

    A strict whitelist: content and free-text fields (``delta`` text, tool
    ``arguments`` / outputs, message/reasoning ``data``, ``error.message``,
    human/LLM-authored ``reason`` / ``blocked_on``, and ``tool_name``) are never
    read, so no model response or user content reaches the debug table.
    """
    attrs: dict[str, object] = _sse_usage_attributes(event)
    for key in _SSE_SAFE_KEYS:
        value = event.get(key)
        if value is not None and not isinstance(value, (dict, list)):
            attrs[key] = value
    if event.get("type") in ("response.elicitation_request", "response.elicitation_resolved"):
        elicitation_id = event.get("elicitation_id")
        if isinstance(elicitation_id, str) and 0 < len(elicitation_id) <= 256:
            # Caller-defined ids can contain capabilities or text; retain only correlation.
            with contextlib.suppress(UnicodeEncodeError):
                attrs["elicitation_id_sha256"] = hashlib.sha256(
                    elicitation_id.encode("utf-8")
                ).hexdigest()
    if event.get("type") == "session.status":
        count = event.get("background_task_count")
        if isinstance(count, int) and not isinstance(count, bool) and count >= 0:
            attrs["background_task_count"] = count
    response = event.get("response")
    if isinstance(response, dict) and isinstance(response.get("id"), str):
        attrs["response_id"] = response["id"]
    elif isinstance(event.get("response_id"), str):
        attrs["response_id"] = event["response_id"]
    item = event.get("item")
    if isinstance(item, dict):
        nested_response_id = item.get("response_id")
        if (
            "response_id" not in attrs
            and isinstance(nested_response_id, str)
            and len(nested_response_id) <= 256
        ):
            attrs["response_id"] = nested_response_id
        if isinstance(item.get("id"), str):
            attrs["item_id"] = item["id"]
        if isinstance(item.get("type"), str):
            attrs["item_type"] = item["type"]
        # For error items capture code, level and source (all flat on the item
        # from to_api_dict()) so dashboards can exclude info-level notices from
        # error-rate metrics and group errors by cause and source.
        if item.get("type") == "error":
            if isinstance(item.get("level"), str):
                attrs["item_level"] = item["level"]
            code = item.get("code")
            if isinstance(code, str) and len(code) <= 64:
                attrs["item_code"] = code
            source = item.get("source")
            if isinstance(source, str) and len(source) <= 32:
                attrs["item_source"] = source
    if event.get("type") == "session.input.consumed":
        data = event.get("data")
        if isinstance(data, dict):
            for key in ("item_id", "cleared_pending_id"):
                value = data.get(key)
                if isinstance(value, str) and len(value) <= 256:
                    attrs[key] = value
    attrs.update(input_attributes(event))
    error = event.get("error")
    if not isinstance(error, dict) and isinstance(response, dict):
        error = response.get("error")
    if isinstance(error, dict):
        if error.get("code") is not None:
            attrs["error_code"] = error["code"]
        if error.get("source") is not None:
            attrs["error_source"] = error["source"]
    if event.get("type") == "response.failed" and event.get("source") in _FAILED_EVENT_SOURCES:
        attrs["error_source"] = event["source"]
    return attrs


def _log_sse_event(conversation_id: str, event: dict[str, Any]) -> None:
    """Mirror one emitted SSE event to the debug-log sinks (best-effort).

    No-op unless a sink is enabled (the ZeroBus table, the local file, or both).
    Logs the event name and safe ids only (never content); heartbeats /
    terminal-activity are skipped, and failure events go at WARNING. Never raises
    into :func:`publish`.
    """
    with contextlib.suppress(Exception):
        if not sse_logging_enabled():
            return
        event_type = event.get("type")
        if not isinstance(event_type, str) or event_type in _SSE_SKIP_TYPES:
            return
        level = logging.WARNING if event_type in _SSE_WARN_TYPES else logging.INFO
        extra = debug_event(event_type, session_id=conversation_id)
        extra["attributes"] = _sse_safe_attributes(event)
        sse_event_logger().log(level, "sse %s", event_type, extra=extra)
        # Turn-outcome audit rows are table-only: emit them only when the ZeroBus
        # sink is on, not merely when the file sink is (the audit logger has no
        # handler without the table, so an unguarded call would leak to root).
        if debug_sink_enabled():
            _log_turn_outcome(conversation_id, event_type, event)


def _log_turn_outcome(conversation_id: str, event_type: str, event: dict[str, Any]) -> None:
    """Emit a first-class ``turn_finished`` audit row on a terminal SSE event.

    One row per turn (terminal events fire once), carrying the outcome plus safe
    ids, so turn success/failure rate is a direct query rather than an inference
    over the raw stream. Table-only via the audit logger; caller already gated on
    :func:`debug_sink_enabled` and wrapped in ``suppress``.
    """
    outcome = _TURN_OUTCOME_BY_EVENT_TYPE.get(event_type)
    if outcome is None:
        return
    extra = debug_event("turn_finished", session_id=conversation_id, outcome=outcome)
    attributes = extra["attributes"]
    if isinstance(attributes, dict):
        response = event.get("response")
        if isinstance(response, dict) and isinstance(response.get("id"), str):
            attributes["response_id"] = response["id"]
        error = event.get("error")
        if not isinstance(error, dict) and isinstance(response, dict):
            error = response.get("error")
        if isinstance(error, dict) and error.get("code") is not None:
            attributes["error_code"] = str(error["code"])
        if event_type == "response.failed" and event.get("source") in _FAILED_EVENT_SOURCES:
            attributes["error_source"] = event["source"]
        impact = _TURN_OUTCOME_IMPACT.get(outcome)
        if impact is not None:
            attributes["error_impact"] = impact.value
            # A terminal turn outcome is, by definition, in the turn phase.
            attributes["error_phase"] = ErrorPhase.TURN.value
    level = logging.WARNING if outcome in ("failed", "incomplete") else logging.INFO
    audit_event_logger().log(level, "turn %s", outcome, extra=extra)


def publish(conversation_id: str, event: dict[str, Any]) -> int:
    """
    Broadcast an event to every active subscriber of the given
    conversation (called from sync workflow thread). The event
    payload is delivered verbatim; when the conversation has stream
    state, the event is assigned the next stream id (carried beside
    the payload, never inside it) and retained per its resume policy.
    Events published while the conversation has no stream state are
    not delivered or retained.

    :param conversation_id: The conversation to publish to,
        e.g. ``"conv_abc123"``.
    :param event: The event dict to publish, e.g.
        ``{"type": "response.output_text.delta",
        "delta": "Hello"}``. The ``"type"`` key SHOULD match the
        ``type`` ``Literal`` of one of the variants in
        :data:`omnigent.server.schemas.ServerStreamEvent`;
        the Omnigent route layer validates each emitted dict against
        the union before serializing, so an unmodelled event
        fails loud at the SSE boundary.
    :returns: The number of subscriber slots where delivery was
        successfully scheduled (``0`` when nothing was listening or the
        event was suppressed). A slow subscriber's queue may still overflow
        after dispatch, so a positive count is presence, not delivery.
        Callers that need a live listener — e.g. the browser action bridge —
        use this to fail fast instead of awaiting a response that can never
        arrive; most callers ignore it.
    """
    # Mirror the emitted event to the debug-log sinks (best-effort, no content,
    # no-op unless a sink is enabled). Done first so it captures every event the
    # server produces — including ones with no live subscriber.
    _log_sse_event(conversation_id, event)
    disconnect_outcome.observe_event(conversation_id, event)
    # Track reconnect state and centrally suppress or rewrite native deltas
    # before they reach subscribers.
    live_event = inflight_text.record_publish(conversation_id, event)
    # Side-channel: keep the cross-session pending-elicitations
    # index in step with the SSE stream. Only acts on
    # ``response.elicitation_request`` events; every other event
    # type is a single dict lookup and a return. A suppressed event is
    # always a text delta, never an elicitation, so this still runs.
    pending_elicitations.record_publish(conversation_id, event)
    if live_event is None:
        return 0
    key = _state_key(conversation_id)
    policy = stream_resume_policy(live_event.get("type"))
    retained: dict[str, Any] | None = None
    size = 0
    if policy is StreamResumePolicy.REPLAY:
        with _lock:
            has_state = _registry.get(key) is not None
        # Copy outside the lock; a state created meanwhile records a resync gap.
        if has_state:
            retained, size = _retained_copy(live_event)
    with _lock:
        state = _registry.get(key)
        event_id = None
        if state is not None:
            event_id = _registry.record(key, state, retained, policy, size)
        frame = StreamFrame(event_id, live_event)
        scheduled = 0
        for subscriber in list(_subscribers.get(conversation_id, ())):
            if _schedule_delivery_locked(conversation_id, subscriber, frame):
                scheduled += 1
    return scheduled


def has_subscribers(conversation_id: str) -> bool:
    """
    Return whether any live subscriber is currently registered for
    the given conversation.

    Because this stream has no buffer and no replay, an event
    published while this returns ``False`` is lost — callers can use
    that to fail fast instead of awaiting a response that can never
    arrive (e.g. a browser action dispatched to a session no renderer
    is watching).

    :param conversation_id: The conversation to check,
        e.g. ``"conv_abc123"``.
    :returns: ``True`` when at least one subscriber slot is registered.
    """
    with _lock:
        return bool(_subscribers.get(conversation_id))


def close(conversation_id: str) -> None:
    """
    Broadcast an end-of-stream sentinel to every active subscriber
    of the given conversation. Subscribers awaiting their queue
    will see the sentinel, exit their async-iteration loop, and
    cleanly tear down their entry. Idempotent and a no-op when no
    subscribers are connected.

    :param conversation_id: The conversation whose subscribers
        should be signalled, e.g. ``"conv_abc123"``.
    """
    with _lock:
        for subscriber in list(_subscribers.get(conversation_id, ())):
            _schedule_delivery_locked(conversation_id, subscriber, _DONE)


def shutdown_all() -> None:
    """Signal all active subscribers across every conversation to exit.

    Broadcasts the end-of-stream sentinel to every queued subscriber so
    SSE generators return at their next iteration without waiting for a
    heartbeat timeout or forced task cancellation. Called from the asyncio
    event loop (``ShutdownSignalingServer.shutdown`` in
    ``omnigent.server.graceful_shutdown``) before
    uvicorn's graceful-shutdown wait starts, so streams drain within the
    window rather than being force-cancelled. Sync callers should use
    :func:`close` per-conversation instead.
    """
    with _lock:
        # Shutdown spans every workspace and runs context-free, so sweep the
        # whole backing rather than the current workspace's slice.
        all_subs = [entry for subs in _subscribers.all_values() for entry in subs]
        for subscriber in all_subs:
            with contextlib.suppress(RuntimeError):
                subscriber.enqueue(_DONE)


async def subscribe_frames(
    conversation_id: str,
    *,
    after: str | None = None,
    heartbeat_interval_s: float | None = None,
    ready_event: dict[str, Any] | None = None,
    pre_ready_snapshot: Callable[[], Iterable[dict[str, Any]]] | None = None,
    on_subscribed: Callable[[], Awaitable[Iterable[dict[str, Any]]]] | None = None,
) -> AsyncGenerator[StreamFrame, None]:
    """
    Subscribe to live events for a conversation, with stream ids and resume.

    Creates a fresh bounded ephemeral mailbox for this subscriber, registers
    it under ``conversation_id``, and yields events as they arrive
    from :func:`publish`. Ends when :func:`close` broadcasts the
    end-of-stream sentinel or when the caller stops iterating
    (e.g. client disconnect cancels the generator). The
    ``finally`` block always unregisters this subscriber slot so
    a stale queue cannot keep accumulating events.

    If the subscriber falls more than
    :data:`_SUBSCRIBER_QUEUE_MAX_EVENTS` events behind, its queued backlog
    is replaced with an overflow signal and this iterator raises
    :class:`SubscriberOverflowError`. HTTP/SSE callers treat that as a
    dropped transport and reconnect through the persisted snapshot rather
    than retaining an unbounded in-memory backlog.

    Without *after*, events emitted before this call are NOT replayed.
    With *after*, the retained events after that id are yielded before
    the in-flight replay and the live tail, or one ``session.resync``
    frame follows the ready frame when exact replay is impossible.
    Multiple concurrent subscribers to the same
    conversation each see every event independently — there is
    no contention between them.

    Must be called from the asyncio event loop that the caller
    intends to iterate on; the sync producer side uses
    ``loop.call_soon_threadsafe`` to wake the consumer across threads. Events
    enter the bounded mailbox before that wakeup is scheduled, so a stalled
    event loop cannot retain an unbounded backlog of callbacks and payloads.

    :param conversation_id: The conversation to subscribe to,
        e.g. ``"conv_abc123"``.
    :param after: Stream id the client last applied, e.g.
        ``"3f9c2a7b1d4e5f60:42"`` (from SSE ``Last-Event-ID`` or the
        snapshot's ``event_cursor``). ``None`` starts at the current head.
    :param heartbeat_interval_s: When set, yield a synthetic
        ``{"type": "session.heartbeat"}`` dict whenever the queue
        has been idle for this many seconds. Heartbeats are
        generated locally inside this subscriber and never enter
        the publish path, so multiple subscribers each get their
        own independent cadence. ``None`` (default) preserves the
        pure event-driven shape used by harness-internal
        consumers that don't need keepalive.
    :param ready_event: Optional event yielded immediately after
        this subscriber's slot is registered, e.g.
        ``{"type": "session.heartbeat"}``. This gives HTTP/SSE
        clients a subscription acknowledgment before an expensive
        snapshot hook runs, while still registering the live-tail
        queue before any producer can publish a turn event.
    :param pre_ready_snapshot: Optional SYNC hook run once, immediately
        after slot registration and before any ``yield``/``await``. Its
        events are yielded ahead of the live tail. Unlike ``on_subscribed``
        this must be synchronous: it is the only place a dedup-sensitive
        snapshot can be read while still partitioning exactly against the
        live tail, because no ``publish`` can interleave before the first
        suspension. Use it for the in-flight assistant-text replay;
        reading that from ``on_subscribed`` (after ``yield ready_event``)
        double-renders deltas streamed in the gap. Best-effort:
        exceptions are swallowed so a failing snapshot never blocks the
        live tail. ``None`` skips it.
    :param on_subscribed: Optional async hook run once, right after this
        subscriber's slot is registered and before the first live event
        is awaited. Its returned event dicts are yielded as a
        snapshot-on-connect ahead of the live tail. Registering the slot
        first guarantees no delta is dropped between snapshot and tail.
        Best-effort: exceptions are swallowed so a slow/failing snapshot
        never blocks live delivery. ``None`` skips the snapshot.
    :returns: An async iterator of :class:`StreamFrame`. Each event is
        yielded verbatim as it was passed to :func:`publish`, plus
        synthetic heartbeat dicts when *heartbeat_interval_s* is set;
        synthetic frames repeat the current stream position.
    :raises SubscriberOverflowError: If this subscriber falls behind the
        bounded event queue.
    """
    entry = _Subscriber(asyncio.get_running_loop())
    key = _state_key(conversation_id)
    # Register the slot and read the ring in one lock hold: every event is
    # either replayed below or delivered to the mailbox, never both or neither.
    with _lock:
        _subscribers.setdefault(conversation_id, set()).add(entry)
        state = _registry.acquire(key)
        head_id = state.event_id(state.head)
        replay: list[StreamFrame] = []
        resync: dict[str, Any] | None = None
        position: str | None = head_id
        if after is not None:
            replay, reason = state.replay_after(after)
            # Until the resync frame lands, keep the client's cursor so a drop
            # before it repeats the resync instead of skipping it.
            position = after if _EVENT_ID_RE.match(after) else None
            if reason is not None:
                resync = {"type": "session.resync", "reason": reason, "event_cursor": head_id}
    # Ring entries are never mutated; copy them without holding the publish lock.
    replay = [StreamFrame(frame.event_id, copy.deepcopy(frame.event)) for frame in replay]
    # Read the pre-ready snapshot synchronously here — after slot
    # registration, before the ``yield`` below suspends. On the Omnigent event
    # loop (where the relay calls ``publish``) nothing runs in between, so
    # the snapshot and the live tail partition exactly: deltas before this
    # point are in the snapshot, deltas after are on ``queue``. Reading it
    # after ``yield ready_event`` instead lets the relay publish deltas
    # into BOTH, which render twice.
    try:
        pre_ready_events: list[dict[str, Any]] = (
            list(pre_ready_snapshot()) if pre_ready_snapshot is not None else []
        )
    except Exception:
        _logger.debug(
            "session_stream pre_ready_snapshot failed for %s",
            conversation_id,
            exc_info=True,
        )
        pre_ready_events = []
    try:
        if ready_event is not None:
            ready = (
                {**ready_event, "head": head_id}
                if ready_event.get("type") == "session.heartbeat"
                else ready_event
            )
            yield StreamFrame(position, ready)
        if resync is not None:
            position = head_id
            yield StreamFrame(position, resync)
        for replayed in replay:
            position = replayed.event_id
            yield replayed
        for pre_ready_event in pre_ready_events:
            yield StreamFrame(position, pre_ready_event)
        if on_subscribed is not None:
            # Gather the snapshot AFTER the slot is registered (above) so a
            # delta published during the gather lands on ``queue`` and is
            # yielded by the loop below — no missed events between snapshot
            # and live tail. Best-effort: a failing/slow hook must not block
            # the live tail.
            try:
                snapshot_events = await on_subscribed()
            except Exception:
                _logger.debug(
                    "session_stream on_subscribed snapshot failed for %s",
                    conversation_id,
                    exc_info=True,
                )
                snapshot_events = ()
            for snapshot_event in snapshot_events:
                yield StreamFrame(position, snapshot_event)
        if ready_event is not None and ready_event.get("type") == "session.heartbeat":
            # Advancing to the captured head also covers skipped ring events.
            position = head_id
            yield StreamFrame(position, {"type": "session.caught_up", "head": head_id})
        while True:
            if heartbeat_interval_s is None:
                item = await entry.receive()
            else:
                try:
                    item = await asyncio.wait_for(entry.receive(), timeout=heartbeat_interval_s)
                except TimeoutError:
                    # Queue was idle past the heartbeat deadline. Emit
                    # a synthetic keepalive. Its wire bytes give the
                    # route's ``request.is_disconnected()`` check and
                    # the client's SSE read-timeout something to fire
                    # against if the socket has gone half-open (e.g.
                    # after a laptop sleep).
                    yield StreamFrame(position, {"type": "session.heartbeat"})
                    continue
            if item is _DONE:
                return
            if item is _OVERFLOW:
                raise SubscriberOverflowError(
                    f"session stream subscriber for {conversation_id!r} "
                    f"exceeded {_SUBSCRIBER_QUEUE_MAX_EVENTS} queued events"
                )
            assert isinstance(item, StreamFrame)
            if item.event_id is not None:
                position = item.event_id
            yield StreamFrame(position, item.event)
    finally:
        with _lock:
            subs = _subscribers.get(conversation_id)
            if subs is not None:
                subs.discard(entry)
                if not subs:
                    _subscribers.pop(conversation_id, None)
            _registry.release(key, state)


async def subscribe(
    conversation_id: str,
    *,
    heartbeat_interval_s: float | None = None,
    ready_event: dict[str, Any] | None = None,
    pre_ready_snapshot: Callable[[], Iterable[dict[str, Any]]] | None = None,
    on_subscribed: Callable[[], Awaitable[Iterable[dict[str, Any]]]] | None = None,
) -> AsyncIterator[dict[str, Any]]:
    """
    Subscribe to live events as bare dicts; see :func:`subscribe_frames`.

    :param conversation_id: The conversation, e.g. ``"conv_abc123"``.
    :param heartbeat_interval_s: Idle keepalive interval, or ``None``.
    :param ready_event: Event yielded right after slot registration.
    :param pre_ready_snapshot: Sync snapshot hook run at registration.
    :param on_subscribed: Async snapshot hook run before the live tail.
    :returns: An async iterator of event dicts.
    :raises SubscriberOverflowError: If this subscriber falls behind.
    """
    async with contextlib.aclosing(
        subscribe_frames(
            conversation_id,
            heartbeat_interval_s=heartbeat_interval_s,
            ready_event=ready_event,
            pre_ready_snapshot=pre_ready_snapshot,
            on_subscribed=on_subscribed,
        )
    ) as frames:
        async for frame in frames:
            yield frame.event
