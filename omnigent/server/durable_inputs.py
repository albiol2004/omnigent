"""Durable delivery state for web messages sent to native-terminal sessions.

:mod:`omnigent.runtime.pending_inputs` matches a forwarded message to its
transcript mirror in memory. This service keeps the same messages in
:class:`~omnigent.stores.native_pending_input_store.NativePendingInputStore`
so that:

* a ``stable_id`` is forwarded to the agent at most once, even across a server
  restart: only the request that inserts the queued row forwards it;
* after a restart a session's queued rows are put back into the in-memory
  queue (without forwarding them again) the first time the session is touched,
  so their mirror still settles them;
* every row ends ``delivered`` or ``undelivered`` (terminal, with a reason)
  and is never dropped silently: a session that is archived or deleted, or a
  message no mirror settles within ``max_queued_age_s``, is recorded as
  undelivered in the row and in the session history;
* settled rows are pruned after ``retention_s``.

Like the in-memory queue, restore and matching ride the session's replica
affinity; the row itself is shared, and its compare-and-set transitions keep
replicas from settling one message twice.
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
from omnigent.entities.conversation import Conversation
from omnigent.errors import ErrorCode, OmnigentError
from omnigent.runtime import pending_inputs
from omnigent.stores.conversation_store import PENDING_INPUT_RESPONSE_ID, ConversationStore
from omnigent.stores.native_pending_input_store import (
    NativePendingInput,
    NativePendingInputStore,
)

_logger = logging.getLogger(__name__)

# A message no transcript mirror settles within this window is undelivered.
# Native TUIs queue messages behind a running turn, so this must outlast a long turn.
DEFAULT_MAX_QUEUED_AGE_S = 30 * 60.0
# Settled rows stay readable this long, then are pruned.
DEFAULT_RETENTION_S = 7 * 24 * 3600.0
DEFAULT_SWEEP_INTERVAL_S = 60.0
_MAX_QUEUED_AGE_ENV = "OMNIGENT_NATIVE_INPUT_MAX_QUEUED_S"
_RETENTION_ENV = "OMNIGENT_NATIVE_INPUT_RETENTION_S"
# Bounds the per-process "already restored" set; clearing it only costs a re-read.
_MAX_RESTORED_SESSIONS = 50_000

ARCHIVED_REASON = "Session was archived before the message could be delivered."
DELETED_REASON = "Session was deleted before the message could be delivered."
CLEARED_REASON = "The session was cleared before the message could be delivered."
INTERRUPTED_REASON = "The message was cancelled when the turn was stopped."
UNCONFIRMED_REASON = (
    "The agent's transcript never confirmed this message, so it may not have been delivered."
)
REJECTED_REASON = "The agent could not accept the message."


def _expired_reason(max_queued_age_s: float) -> str:
    minutes = max(1, round(max_queued_age_s / 60))
    return (
        f"The agent did not pick up the message within {minutes} "
        f"minute{'s' if minutes != 1 else ''}, so it was not delivered."
    )


def _gone_reason(conv: Conversation | None) -> str | None:
    if conv is None:
        return DELETED_REASON
    if conv.archived:
        return ARCHIVED_REASON
    return None


def _content_key(content: Any) -> str:
    return json.dumps(content, sort_keys=True, separators=(",", ":"))


@dataclass(frozen=True)
class Admission:
    """
    What the native send path does with a message carrying a ``stable_id``.

    :ivar action: ``"forward"`` (this request owns the send), ``"queued"`` (an
        earlier send of the same id is in flight; answer with ``pending_id``),
        ``"delivered"`` (already delivered; answer with the item id) or
        ``"untracked"`` (a different body reusing a settled id; forward it
        without durable tracking, as before ids were recorded).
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
        :param clock: Wall-clock seconds; injected by tests.
        :param max_queued_age_s: Age after which a queued message is undelivered.
        :param retention_s: How long settled rows stay readable.
        :param sweep_interval_s: Delay between background sweeps.
        """
        self.store = store
        self.conversations = conversations
        self.clock = clock
        self.max_queued_age_s = max_queued_age_s
        self.retention_s = retention_s
        self.sweep_interval_s = sweep_interval_s
        self._restored: set[tuple[int, str]] = set()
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
        return int(self.clock() * 1000)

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

        :raises OmnigentError: ``CONFLICT`` when the same message was already
            recorded as undelivered; that outcome is final.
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
        if row.status == "queued":
            return Admission("queued", pending_inputs.make_pending_id(session_id, stable_id))
        if _content_key(row.content) != _content_key(content):
            return Admission("untracked")
        if row.status == "delivered":
            return Admission("delivered")
        raise OmnigentError(
            f"This message was not delivered: {row.reason or 'no reason recorded'} "
            "Send it again as a new message.",
            code=ErrorCode.CONFLICT,
        )

    async def discard(self, session_id: str, stable_id: str) -> None:
        """Forget a send the server refused before it reached the agent."""
        await self._best_effort(self.store.discard, session_id, stable_id)

    # ── Restore ──────────────────────────────────────────────────

    async def ensure_restored(self, session_id: str) -> None:
        """
        Put a session's queued rows back into the in-memory queue once per process.

        Runs before anything consults the queue for the session, so a mirror or
        a resend after a restart finds the entry. Rows of an archived or
        deleted session are settled undelivered instead.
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
                    reason = _gone_reason(conv)
                    if reason is not None:
                        await self._settle_lost(session_id, conv, rows, reason)
                    else:
                        for row in rows:
                            pending_inputs.record(
                                session_id,
                                row.content,
                                created_by=row.created_by,
                                stable_id=row.stable_id,
                                background_titles_enabled=row.background_titles_enabled,
                            )
            except Exception:
                _logger.exception("Could not restore queued inputs for session %s", session_id)
                return
            finally:
                self._restore_locks.pop(key, None)
            if len(self._restored) >= _MAX_RESTORED_SESSIONS:
                self._restored.clear()
            self._restored.add(key)

    # ── Settlement ───────────────────────────────────────────────

    async def settle_delivered(self, session_id: str, stable_id: str) -> None:
        """Record that the transcript mirrored ``stable_id``."""
        await self._best_effort(
            self.store.settle, session_id, stable_id, "delivered", now_ms=self._now_ms()
        )

    async def settle_undelivered(self, session_id: str, stable_id: str, reason: str) -> None:
        """Record that ``stable_id`` will not be delivered; its history is the caller's."""
        await self._best_effort(
            self.store.settle,
            session_id,
            stable_id,
            "undelivered",
            now_ms=self._now_ms(),
            reason=reason,
        )

    async def settle_session_queued(self, session_id: str, reason: str) -> None:
        """Settle every queued message of a session undelivered, without history items."""
        try:
            rows = await asyncio.to_thread(self.store.list_queued, session_id)
        except Exception:
            _logger.exception("Could not read queued inputs for session %s", session_id)
            return
        for row in rows:
            await self.settle_undelivered(session_id, row.stable_id, reason)

    async def _settle_lost(
        self,
        session_id: str,
        conv: Conversation | None,
        rows: list[NativePendingInput],
        reason: str,
    ) -> None:
        """Settle rows undelivered and, when the session still exists, show them in history."""
        settled: list[NativePendingInput] = []
        for row in rows:
            won = await asyncio.to_thread(
                self.store.settle,
                session_id,
                row.stable_id,
                "undelivered",
                now_ms=self._now_ms(),
                reason=reason,
            )
            if won:
                pending_inputs.resolve(
                    session_id, pending_inputs.make_pending_id(session_id, row.stable_id)
                )
                settled.append(row)
        if settled and conv is not None:
            from omnigent.server.routes._sessions.orchestration import (
                _persist_undelivered_native_inputs,
            )

            await _persist_undelivered_native_inputs(
                session_id,
                conv,
                self.conversations,
                [
                    pending_inputs.DrainedInput(
                        pending_id=pending_inputs.make_pending_id(session_id, row.stable_id),
                        content=row.content,
                        created_by=row.created_by,
                        stable_id=row.stable_id,
                        background_titles_enabled=row.background_titles_enabled,
                    )
                    for row in settled
                ],
                reason,
            )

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

        Falls back to the session history for ids without a row (managed
        startup inputs, or rows pruned after retention).
        """
        row = await asyncio.to_thread(self.store.get, session_id, stable_id)
        if row is not None:
            result: dict[str, Any] = {
                "stable_id": stable_id,
                "status": row.status,
                "updated_at": row.updated_at_ms // 1000,
            }
            if row.status == "undelivered" and row.reason:
                result["reason"] = row.reason
            return result
        return await status_from_history(self.conversations, session_id, stable_id)

    # ── Expiry and retention ─────────────────────────────────────

    async def sweep(self) -> None:
        """Settle lost queued rows, then prune settled rows past retention."""
        now_ms = self._now_ms()
        expired_before = now_ms - int(self.max_queued_age_s * 1000)
        after: tuple[int, int, str, str] | None = None
        while True:
            rows = await asyncio.to_thread(self.store.list_all_queued, after=after)
            groups: dict[tuple[int, str], list[NativePendingInput]] = {}
            for row in rows:
                groups.setdefault((row.workspace_id, row.session_id), []).append(row)
            for (workspace_id, session_id), group in groups.items():
                with workspace_scope(workspace_id):
                    try:
                        await self._sweep_session(session_id, group, expired_before)
                    except Exception:
                        _logger.exception("Could not expire queued inputs for %s", session_id)
            if len(rows) < 500:
                break
            last = rows[-1]
            after = (last.updated_at_ms, last.workspace_id, last.session_id, last.stable_id)
        settled_before = now_ms - int(self.retention_s * 1000)
        while (
            await asyncio.to_thread(self.store.prune_settled, settled_before_ms=settled_before)
            >= 1000
        ):
            pass

    async def _sweep_session(
        self, session_id: str, rows: list[NativePendingInput], expired_before_ms: int
    ) -> None:
        from omnigent.server.routes._sessions.orchestration import _native_mirror_lock

        # A mirror being persisted holds this lock, so it settles its own entry first.
        async with _native_mirror_lock(session_id):
            conv = await asyncio.to_thread(self.conversations.get_conversation, session_id)
            reason = _gone_reason(conv)
            if reason is None:
                rows = [row for row in rows if row.created_at_ms <= expired_before_ms]
                reason = _expired_reason(self.max_queued_age_s)
            if rows:
                await self._settle_lost(session_id, conv, rows, reason)

    async def run(self) -> None:
        """Sweep forever at ``sweep_interval_s``; cancelled on shutdown."""
        while True:
            try:
                await self.sweep()
            except Exception:
                _logger.exception("Native pending-input sweep failed")
            await asyncio.sleep(self.sweep_interval_s)


async def status_from_history(
    conversations: ConversationStore, session_id: str, stable_id: str
) -> dict[str, Any] | None:
    """Derive an input's status from the persisted item with its id, if any."""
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
