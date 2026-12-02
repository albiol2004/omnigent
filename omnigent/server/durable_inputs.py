"""Durable delivery state for web messages sent to native-terminal sessions.

:mod:`omnigent.runtime.pending_inputs` matches a forwarded message to its
transcript mirror in memory. This service keeps the same messages in
:class:`~omnigent.stores.native_pending_input_store.NativePendingInputStore`.

Contract: ``undelivered`` means the message will never arrive and the sender
may send the text again, so it is recorded only on proof of non-delivery:

* the session was deleted, or its archive stop ran, before any evidence of
  delivery;
* the agent reported that it refused the message before running it;
* the transcript recorded a later message ahead of it (the drain's skip).

``unconfirmed`` means delivery can be proven neither way:

* a mirror drained by position may have been the message's own (the row is
  flagged ``uncertain``, which also survives a restart), or the message was
  queued when the person pressed Stop;
* the session has been idle for ``max_queued_age_s`` with no evidence of
  delivery in its history. Idle time starts at the latest of the message's
  queue time, this process's start or the session's restore (so server
  downtime never counts), and the session's last history activity; a session
  whose turn is running never expires.

Before a deleted, stopped or idle session settles a row, recent history is
checked for the delivered item (its ``stable_id``, or the same text the drain
would match); found, the row is settled ``delivered`` instead. A delivery
proven after either settlement corrects it once (``corrected_at``).

Restore and matching ride the session's replica affinity, as the in-memory
queue does. Expiry reads history and the session row, which every replica
shares, and runs under the session's mirror lock; a mirror on another replica
that still proves delivery afterwards corrects the row.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import time
import weakref
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

from omnigent.db.db_models import current_workspace_id, workspace_scope
from omnigent.entities.conversation import Conversation, ErrorData, MessageData
from omnigent.errors import ErrorCode, OmnigentError
from omnigent.native.input_diagnostics import log_input_event
from omnigent.runtime import pending_inputs
from omnigent.stores.conversation_store import PENDING_INPUT_RESPONSE_ID, ConversationStore
from omnigent.stores.native_pending_input_store import (
    NativePendingInput,
    NativePendingInputStore,
    NotDeliveredStatus,
)

_logger = logging.getLogger(__name__)

# Idle time after which a message with no evidence of delivery is unconfirmed.
DEFAULT_MAX_QUEUED_AGE_S = 30 * 60.0
# Settled rows stay readable this long, then are pruned.
DEFAULT_RETENTION_S = 7 * 24 * 3600.0
DEFAULT_SWEEP_INTERVAL_S = 60.0
_MAX_QUEUED_AGE_ENV = "OMNIGENT_NATIVE_INPUT_MAX_QUEUED_S"
_RETENTION_ENV = "OMNIGENT_NATIVE_INPUT_RETENTION_S"
# Bounds the per-process restore bookkeeping; clearing it only costs a re-read.
_MAX_RESTORED_SESSIONS = 50_000
# Recent user messages (and error items) searched for evidence of delivery.
_EVIDENCE_SCAN_ITEMS = 50
_SWEEP_PAGE = 500
# A session in one of these live states may still deliver what it holds.
_BUSY_STATUSES = frozenset({"running", "waiting"})
# Error codes of the history pairs that record a message as not delivered.
UNDELIVERED_ERROR_CODE = "native_input_undelivered"
UNCONFIRMED_ERROR_CODE = "native_input_unconfirmed"
_UNDELIVERED_ERROR_CODES = frozenset(
    {
        "native_prompt_not_recorded",
        "kiro_native_prompt_not_recorded",
        UNDELIVERED_ERROR_CODE,
        UNCONFIRMED_ERROR_CODE,
    }
)

ARCHIVED_REASON = "Session was archived and stopped before the message could be delivered."
DELETED_REASON = "Session was deleted before the message could be delivered."
REJECTED_REASON = "The agent refused the message before running it."
UNCONFIRMED_REASON = "Omnigent couldn't confirm whether the agent received this message."


def _idle_reason(max_queued_age_s: float) -> str:
    minutes = max(1, round(max_queued_age_s / 60))
    return (
        f"The session was idle for {minutes} minute{'s' if minutes != 1 else ''} and "
        "Omnigent couldn't confirm whether the agent received this message."
    )


def _content_key(content: Any) -> str:
    return json.dumps(content, sort_keys=True, separators=(",", ":"))


def _drained(session_id: str, row: NativePendingInput) -> pending_inputs.DrainedInput:
    return pending_inputs.DrainedInput(
        pending_id=pending_inputs.make_pending_id(session_id, row.stable_id),
        content=row.content,
        created_by=row.created_by,
        stable_id=row.stable_id,
        background_titles_enabled=row.background_titles_enabled,
        durable=True,
    )


@dataclass(frozen=True)
class Admission:
    """
    What the native send path does with a message carrying a ``stable_id``.

    :ivar action: ``"forward"`` (this request owns the send), ``"queued"`` (an
        earlier send of the same message is in flight; answer with
        ``pending_id``), ``"delivered"`` (already delivered; answer without
        forwarding) or ``"untracked"`` (a different body reusing a settled id;
        forward it without durable tracking, as before ids were recorded).
    """

    action: Literal["forward", "queued", "delivered", "untracked"]
    pending_id: str | None = None


class DurableNativeInputs:
    """Persist, restore, settle and expire native pending inputs."""

    def __init__(
        self,
        store: NativePendingInputStore,
        conversations: ConversationStore,
        *,
        clock: Callable[[], float] = time.time,
        max_queued_age_s: float = DEFAULT_MAX_QUEUED_AGE_S,
        retention_s: float = DEFAULT_RETENTION_S,
        sweep_interval_s: float = DEFAULT_SWEEP_INTERVAL_S,
    ) -> None:
        """
        :param clock: Wall-clock seconds; tests replace it on the app's service.
        :param max_queued_age_s: Idle time after which an unproven message is undelivered.
        :param retention_s: How long settled rows stay readable.
        :param sweep_interval_s: Delay between background sweeps.
        """
        self.store = store
        self.conversations = conversations
        self.clock = clock
        self.max_queued_age_s = max_queued_age_s
        self.retention_s = retention_s
        self.sweep_interval_s = sweep_interval_s
        self._started_ms: int | None = None
        self._restored: dict[tuple[int, str], int] = {}
        self._restore_locks: dict[tuple[int, str], asyncio.Lock] = {}

    @classmethod
    def from_environment(
        cls, store: NativePendingInputStore, conversations: ConversationStore
    ) -> DurableNativeInputs:
        """Build the service with limits overridable by environment variables."""

        def seconds(name: str, default: float) -> float:
            raw = os.environ.get(name)
            try:
                value = float(raw) if raw else default
            except ValueError:
                _logger.warning("Ignoring invalid %s=%r", name, raw)
                return default
            return value if value > 0 else default

        return cls(
            store,
            conversations,
            max_queued_age_s=seconds(_MAX_QUEUED_AGE_ENV, DEFAULT_MAX_QUEUED_AGE_S),
            retention_s=seconds(_RETENTION_ENV, DEFAULT_RETENTION_S),
        )

    def _now_ms(self) -> int:
        now = int(self.clock() * 1000)
        if self._started_ms is None:
            # Idle time never counts from before this process served the session.
            self._started_ms = now
        return now

    # ── Send path ────────────────────────────────────────────────

    async def admit(
        self,
        session_id: str,
        stable_id: str,
        content: list[dict[str, Any]],
        *,
        created_by: str | None,
        background_titles_enabled: bool,
    ) -> Admission:
        """
        Claim the right to forward ``stable_id`` to the agent.

        :raises OmnigentError: ``CONFLICT`` when a different message is still
            queued under the id, or the same message settled undelivered or
            unconfirmed (the person decides whether to send it again).
        """
        row, created = await asyncio.to_thread(
            self.store.insert_queued,
            session_id,
            stable_id,
            content,
            created_by=created_by,
            background_titles_enabled=background_titles_enabled,
            now_ms=self._now_ms(),
        )
        if created:
            return Admission("forward")
        same_body = _content_key(row.content) == _content_key(content)
        if row.status == "queued":
            if not same_body:
                raise OmnigentError(
                    "A different message is still waiting under this id. Send it with a new id.",
                    code=ErrorCode.CONFLICT,
                )
            return Admission("queued", pending_inputs.make_pending_id(session_id, stable_id))
        if not same_body:
            return Admission("untracked")
        if row.status == "delivered":
            return Admission("delivered")
        outcome = "was not delivered" if row.status == "undelivered" else "is unconfirmed"
        raise OmnigentError(
            f"This message {outcome}: {row.reason or 'no reason recorded'} "
            "To send it anyway, send it again as a new message.",
            code=ErrorCode.CONFLICT,
        )

    async def discard(self, session_id: str, stable_id: str) -> None:
        """Forget a send the agent definitely did not receive."""
        await self._best_effort(self.store.discard, session_id, stable_id)

    # ── Restore ──────────────────────────────────────────────────

    async def ensure_restored(self, session_id: str) -> None:
        """
        Put a session's queued rows back into the in-memory queue once per process.

        Runs before anything consults the queue for the session, so a mirror or
        a resend after a restart finds the entry. Nothing is forwarded again.
        Rows of a deleted session are settled instead.
        """
        key = (current_workspace_id(), session_id)
        if key in self._restored:
            return
        lock = self._restore_locks.setdefault(key, asyncio.Lock())
        async with lock:
            if key in self._restored:
                return
            try:
                rows = await asyncio.to_thread(self.store.list_queued, session_id)
                if rows:
                    conv = await asyncio.to_thread(self.conversations.get_conversation, session_id)
                    if conv is None:
                        await self._settle_lost(session_id, None, rows, DELETED_REASON, proof=True)
                    else:
                        for row in rows:
                            pending_inputs.record(
                                session_id,
                                row.content,
                                created_by=row.created_by,
                                stable_id=row.stable_id,
                                background_titles_enabled=row.background_titles_enabled,
                                durable=True,
                                uncertain=row.uncertain,
                            )
            except Exception:
                _logger.exception("Could not restore queued inputs for session %s", session_id)
                return
            finally:
                self._restore_locks.pop(key, None)
            if len(self._restored) >= _MAX_RESTORED_SESSIONS:
                self._restored.clear()
            self._restored[key] = self._now_ms()

    # ── Settlement ───────────────────────────────────────────────

    async def settle_delivered(self, session_id: str, stable_id: str) -> None:
        """Record that the transcript delivered ``stable_id``."""
        try:
            outcome = await asyncio.to_thread(
                self.store.settle_delivered, session_id, stable_id, now_ms=self._now_ms()
            )
        except Exception:
            _logger.exception("Durable pending-input write failed")
            return
        if outcome == "corrected":
            log_input_event(
                _logger,
                "native_input_late_delivery",
                session_id=session_id,
                attributes={"input_stable_id": stable_id},
            )

    async def settle_not_delivered(
        self,
        session_id: str,
        stable_id: str,
        status: NotDeliveredStatus,
        reason: str,
    ) -> None:
        """Settle ``stable_id`` ``undelivered`` (on proof) or ``unconfirmed``."""
        await self._best_effort(
            self.store.settle_not_delivered,
            session_id,
            stable_id,
            status=status,
            reason=reason,
            now_ms=self._now_ms(),
        )

    async def mark_uncertain(self, session_id: str, stable_ids: list[str]) -> None:
        """Keep the in-memory uncertainty of queued messages on their rows."""
        await self._best_effort(self.store.mark_uncertain, session_id, stable_ids)

    async def session_stopped(self, session_id: str, reason: str) -> None:
        """Settle a session's queued messages once its agent was stopped for good."""
        from omnigent.server.routes._sessions.orchestration import _native_mirror_lock

        try:
            async with _native_mirror_lock(session_id):
                rows = await asyncio.to_thread(self.store.list_queued, session_id)
                if not rows:
                    return
                conv = await asyncio.to_thread(self.conversations.get_conversation, session_id)
                await self._settle_lost(session_id, conv, rows, reason, proof=True)
        except Exception:
            _logger.exception("Could not settle queued inputs of session %s", session_id)

    async def sessions_deleted(self, session_ids: list[str]) -> None:
        """Settle every queued message of deleted sessions with one write."""
        await self._best_effort(
            self.store.settle_sessions_gone,
            session_ids,
            reason=DELETED_REASON,
            unconfirmed_reason=UNCONFIRMED_REASON,
            now_ms=self._now_ms(),
        )
        for session_id in session_ids:
            for pending_id in pending_inputs.pending_ids(session_id):
                pending_inputs.resolve(session_id, pending_id)

    async def _settle_lost(
        self,
        session_id: str,
        conv: Conversation | None,
        rows: list[NativePendingInput],
        reason: str,
        *,
        proof: bool,
    ) -> None:
        """
        Settle rows with no delivery evidence, and show them in history.

        :param proof: ``reason`` proves non-delivery: rows become
            ``undelivered``, except uncertain ones, which become ``unconfirmed``.
            Otherwise every row becomes ``unconfirmed`` with ``reason``.
        """
        delivered = await self._delivered_in_history(session_id, rows) if conv else set()
        settled: dict[tuple[NotDeliveredStatus, str], list[NativePendingInput]] = {}
        for row in rows:
            if row.stable_id in delivered:
                await self.settle_delivered(session_id, row.stable_id)
                continue
            status: NotDeliveredStatus = (
                "undelivered" if proof and not row.uncertain else "unconfirmed"
            )
            # An uncertain row under proof of loss still may have been mirrored.
            row_reason = reason if status == "undelivered" or not proof else UNCONFIRMED_REASON
            won = await asyncio.to_thread(
                self.store.settle_not_delivered,
                session_id,
                row.stable_id,
                status=status,
                reason=row_reason,
                now_ms=self._now_ms(),
            )
            if won:
                settled.setdefault((status, row_reason), []).append(row)
        for row in rows:
            pending_inputs.resolve(
                session_id, pending_inputs.make_pending_id(session_id, row.stable_id)
            )
        if conv is None:
            return
        from omnigent.server.routes._sessions.orchestration import (
            _persist_undelivered_native_inputs,
        )

        for (status, row_reason), lost in settled.items():
            await _persist_undelivered_native_inputs(
                session_id,
                conv,
                self.conversations,
                [_drained(session_id, row) for row in lost],
                row_reason,
                code=UNDELIVERED_ERROR_CODE if status == "undelivered" else UNCONFIRMED_ERROR_CODE,
            )

    async def _delivered_in_history(
        self, session_id: str, rows: list[NativePendingInput]
    ) -> set[str]:
        """
        Return the stable ids among ``rows`` that recent history proves delivered.

        Proof is a user message carrying the id, or an unclaimed user message
        sent no earlier than the row whose text the drain would have matched.
        Messages history records as not delivered never count.
        """
        from omnigent.server.routes._sessions.helpers import _message_text

        # Both reads ride the (conversation, type, position) index.
        recent_messages = await asyncio.to_thread(
            self.conversations.list_items,
            session_id,
            limit=_EVIDENCE_SCAN_ITEMS,
            order="desc",
            type="message",
        )
        recent_errors = await asyncio.to_thread(
            self.conversations.list_items,
            session_id,
            limit=_EVIDENCE_SCAN_ITEMS,
            order="desc",
            type="error",
        )
        lost_turns = {
            item.response_id
            for item in recent_errors.data
            if isinstance(item.data, ErrorData) and item.data.code in _UNDELIVERED_ERROR_CODES
        }
        messages: list[tuple[str, int, MessageData]] = [
            (item.id, item.created_at, item.data)
            for item in reversed(recent_messages.data)
            if isinstance(item.data, MessageData)
            and item.data.role == "user"
            and not item.data.is_meta
            and item.response_id not in lost_turns
        ]
        claimed = {data.client_stable_id for _, _, data in messages}
        proven = {row.stable_id for row in rows if row.stable_id in claimed}
        used: set[str] = set()
        for row in sorted(rows, key=lambda candidate: candidate.created_at_ms):
            if row.stable_id in proven:
                continue
            for item_id, created_at, data in messages:
                if (
                    item_id not in used
                    and data.client_stable_id is None
                    and created_at * 1000 >= row.created_at_ms - 1000
                    and pending_inputs.content_matches_mirror(
                        row.content, _message_text(data.content) or ""
                    )
                ):
                    used.add(item_id)
                    proven.add(row.stable_id)
                    break
        return proven

    async def _best_effort(self, operation: Callable[..., Any], *args: Any, **kwargs: Any) -> None:
        # The in-memory queue still works when the durable write fails.
        try:
            await asyncio.to_thread(operation, *args, **kwargs)
        except Exception:
            _logger.exception("Durable pending-input write failed")

    # ── Read ─────────────────────────────────────────────────────

    async def status(self, session_id: str, stable_id: str) -> dict[str, Any] | None:
        """
        Return ``{"stable_id", "status", "updated_at"[, "reason"]}`` or ``None``.

        A queued row is first settled if its session's state already decides
        it, so a reader never waits for the background sweep. An id without a
        row costs one indexed lookup: a managed startup input is the history
        item of that id; anything else (never sent, refused before sending, or
        pruned after retention) is ``None``.
        """
        row = await asyncio.to_thread(self.store.get, session_id, stable_id)
        if row is not None and row.status == "queued":
            await self._expire_session(session_id, [row.stable_id])
            row = await asyncio.to_thread(self.store.get, session_id, stable_id)
        if row is None:
            return await status_from_history(self.conversations, session_id, stable_id)
        result: dict[str, Any] = {
            "stable_id": stable_id,
            "status": row.status,
            "updated_at": row.updated_at_ms // 1000,
        }
        if row.status in ("undelivered", "unconfirmed") and row.reason:
            result["reason"] = row.reason
        return result

    # ── Expiry and retention ─────────────────────────────────────

    async def sweep(self) -> None:
        """Settle queued rows their session state decides, then prune past retention."""
        now_ms = self._now_ms()
        # Idle time is at most the time since queueing, so younger rows cannot be due.
        queued_before = now_ms - int(self.max_queued_age_s * 1000)
        after: tuple[int, int, str, str] | None = None
        while True:
            keys = await asyncio.to_thread(
                self.store.list_queued_since,
                queued_before_ms=queued_before,
                after=after,
                limit=_SWEEP_PAGE,
            )
            groups: dict[tuple[int, str], list[str]] = {}
            for key in keys:
                groups.setdefault((key.workspace_id, key.session_id), []).append(key.stable_id)
            for (workspace_id, session_id), stable_ids in groups.items():
                with workspace_scope(workspace_id):
                    await self._expire_session(session_id, stable_ids)
            if len(keys) < _SWEEP_PAGE:
                break
            last = keys[-1]
            after = (last.queued_at_ms, last.workspace_id, last.session_id, last.stable_id)
        await asyncio.to_thread(
            self.store.prune_settled,
            settled_before_ms=now_ms - int(self.retention_s * 1000),
        )

    async def _expire_session(self, session_id: str, stable_ids: list[str]) -> None:
        """Settle the given queued rows of one session if its state decides them."""
        from omnigent.server.routes._sessions.orchestration import _native_mirror_lock

        try:
            # A mirror being persisted holds this lock, so it settles its own entry first.
            async with _native_mirror_lock(session_id):
                rows: list[NativePendingInput] = []
                for stable_id in stable_ids:
                    row = await asyncio.to_thread(self.store.get, session_id, stable_id)
                    if row is not None and row.status == "queued":
                        rows.append(row)
                if not rows:
                    return
                conv = await asyncio.to_thread(self.conversations.get_conversation, session_id)
                if conv is None:
                    await self._settle_lost(session_id, None, rows, DELETED_REASON, proof=True)
                    return
                # Archive alone proves nothing: Undo keeps the agent running.
                idle = self._idle_past_max_age(session_id, conv, rows)
                if idle:
                    await self._settle_lost(
                        session_id, conv, idle, _idle_reason(self.max_queued_age_s), proof=False
                    )
        except Exception:
            _logger.exception("Could not expire queued inputs of session %s", session_id)

    def _idle_past_max_age(
        self, session_id: str, conv: Conversation, rows: list[NativePendingInput]
    ) -> list[NativePendingInput]:
        """Return the rows whose session has been idle for the max age since they queued."""
        if conv.live_status in _BUSY_STATUSES:
            return []
        now_ms = self._now_ms()
        active_since = max(
            self._started_ms or now_ms,
            self._restored.get((current_workspace_id(), session_id), 0),
            conv.updated_at * 1000,
        )
        max_age_ms = int(self.max_queued_age_s * 1000)
        return [row for row in rows if now_ms - max(row.created_at_ms, active_since) >= max_age_ms]

    async def run(self) -> None:
        """Sweep forever at ``sweep_interval_s``; cancelled on shutdown."""
        self._now_ms()
        while True:
            await asyncio.sleep(self.sweep_interval_s)
            try:
                await self.sweep()
            except Exception:
                _logger.exception("Native pending-input sweep failed")


async def status_from_history(
    conversations: ConversationStore, session_id: str, stable_id: str
) -> dict[str, Any] | None:
    """Derive an input's status from the history item whose id is ``stable_id``, if any."""
    item = await asyncio.to_thread(conversations.get_item, session_id, stable_id)
    if item is None or item.type not in ("message", "slash_command"):
        return None
    result: dict[str, Any] = {"stable_id": stable_id, "updated_at": item.created_at}
    if item.response_id != PENDING_INPUT_RESPONSE_ID:
        result["status"] = "delivered"
    elif item.status == "failed":
        result["status"] = "undelivered"
        result["reason"] = "The message is saved but could not be delivered."
    else:
        result["status"] = "queued"
    return result


# One service per conversation store, so code holding only the store finds it.
# custom-lint: disable-next=workspace-scoped-cache -- keyed by store object, holds no tenant data
_by_store: weakref.WeakKeyDictionary[ConversationStore, DurableNativeInputs] = (
    weakref.WeakKeyDictionary()
)


def install(service: DurableNativeInputs) -> None:
    """Make ``service`` the durable state for its conversation store."""
    _by_store[service.conversations] = service


def uninstall(service: DurableNativeInputs) -> None:
    """Remove ``service`` if it is still the one installed for its store."""
    with contextlib.suppress(KeyError):
        if _by_store[service.conversations] is service:
            del _by_store[service.conversations]


def for_store(conversations: ConversationStore | None) -> DurableNativeInputs | None:
    """Return the durable service for ``conversations``, or ``None`` when not durable."""
    if conversations is None:
        return None
    try:
        return _by_store.get(conversations)
    except TypeError:
        # Unhashable test doubles are never durable.
        return None
