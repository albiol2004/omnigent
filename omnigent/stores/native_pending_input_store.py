"""Durable record of web messages queued for native-terminal sessions.

The in-process queue in :mod:`omnigent.runtime.pending_inputs` is lost on a
server restart. Each message sent with a client ``stable_id`` also gets a row
here, keyed by ``(session, stable_id)``: it is what a restart restores, the
gate that keeps one ``stable_id`` from being forwarded twice, and the final
delivery outcome clients read back. Rows move from ``queued`` to
``delivered``, ``undelivered`` (proven not delivered) or ``unconfirmed``
(delivery cannot be proven either way); the only later change is a proven late
delivery (``undelivered`` or ``unconfirmed`` to ``delivered``). Settled rows
are pruned after a retention window.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Literal, NamedTuple

from sqlalchemy import case, delete, literal, select, tuple_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from omnigent.db.db_models import SqlNativePendingInput, current_workspace_id
from omnigent.db.enum_codecs import (
    decode_native_pending_input_status,
    encode_native_pending_input_status,
)
from omnigent.db.utils import (
    get_or_create_engine,
    make_named_managed_session_maker,
    run_write_transaction,
)

PendingInputStatus = Literal["queued", "delivered", "undelivered", "unconfirmed"]
NotDeliveredStatus = Literal["undelivered", "unconfirmed"]

# Matches the column width; longer reasons are truncated, never rejected.
MAX_REASON_CHARS = 512

_QUEUED = encode_native_pending_input_status("queued")
_DELIVERED = encode_native_pending_input_status("delivered")
_UNDELIVERED = encode_native_pending_input_status("undelivered")
_UNCONFIRMED = encode_native_pending_input_status("unconfirmed")
_TERMINAL = (_DELIVERED, _UNDELIVERED, _UNCONFIRMED)


class QueuedKey(NamedTuple):
    """Key of one queued input, as the sweep pages them."""

    queued_at_ms: int
    workspace_id: int
    session_id: str
    stable_id: str


@dataclass(frozen=True)
class NativePendingInput:
    """
    One durable native pending input.

    :ivar session_id: Session the message was sent to.
    :ivar stable_id: The web client's 32-hex message id.
    :ivar status: ``"queued"``, ``"delivered"``, ``"undelivered"`` or ``"unconfirmed"``.
    :ivar content: Message content blocks as sent.
    :ivar created_by: Authenticated sender, or ``None``.
    :ivar background_titles_enabled: The sender's background-title preference.
    :ivar reason: Why the message was not (or not provably) delivered, or ``None``.
    :ivar created_at_ms: Epoch milliseconds when it was queued.
    :ivar updated_at_ms: Epoch milliseconds of the last status change.
    :ivar workspace_id: Workspace owning the row.
    :ivar corrected_at_ms: When a row settled without delivery was proven
        delivered, or ``None``.
    :ivar uncertain: A positional drain may already have mirrored it, so it
        can never be proven undelivered.
    """

    session_id: str
    stable_id: str
    status: PendingInputStatus
    content: list[dict[str, Any]]
    created_by: str | None
    background_titles_enabled: bool
    reason: str | None
    created_at_ms: int
    updated_at_ms: int
    workspace_id: int
    corrected_at_ms: int | None = None
    uncertain: bool = False


def _to_entity(row: SqlNativePendingInput) -> NativePendingInput:
    content = json.loads(row.content)
    return NativePendingInput(
        session_id=row.conversation_id,
        stable_id=row.stable_id,
        status=decode_native_pending_input_status(row.status),  # type: ignore[arg-type]
        content=content if isinstance(content, list) else [],
        created_by=row.created_by,
        background_titles_enabled=bool(row.background_titles_enabled),
        reason=row.reason,
        created_at_ms=row.created_at,
        updated_at_ms=row.updated_at,
        workspace_id=row.workspace_id,
        corrected_at_ms=row.corrected_at,
        uncertain=bool(row.uncertain),
    )


class NativePendingInputStore:
    """SQLAlchemy store for :class:`NativePendingInput` rows."""

    def __init__(self, storage_location: str) -> None:
        """
        :param storage_location: SQLAlchemy URI of the Omnigent database,
            e.g. ``"sqlite:///omnigent.db"``.
        """
        engine = get_or_create_engine(storage_location)
        self._session = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.native_pending_input_store"
        )
        self._session_immediate = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.native_pending_input_store", immediate=True
        )

    def _key(self, session_id: str, stable_id: str) -> tuple[int, str, str]:
        return (current_workspace_id(), session_id, stable_id)

    def get(self, session_id: str, stable_id: str) -> NativePendingInput | None:
        """Return the input sent to ``session_id`` under ``stable_id``, or ``None``."""
        with self._session("get_pending_input") as session:
            row = session.get(SqlNativePendingInput, self._key(session_id, stable_id))
            return _to_entity(row) if row is not None else None

    def insert_queued(
        self,
        session_id: str,
        stable_id: str,
        content: list[dict[str, Any]],
        *,
        created_by: str | None,
        background_titles_enabled: bool,
        now_ms: int,
    ) -> tuple[NativePendingInput, bool]:
        """
        Queue an input unless its ``stable_id`` is already recorded.

        :returns: The stored row and whether this call created it. Only the
            creating caller may forward the message to the agent.
        """

        def write(session: Session) -> tuple[NativePendingInput, bool]:
            existing = session.get(SqlNativePendingInput, self._key(session_id, stable_id))
            if existing is not None:
                return _to_entity(existing), False
            row = SqlNativePendingInput(
                workspace_id=current_workspace_id(),
                conversation_id=session_id,
                stable_id=stable_id,
                status=_QUEUED,
                content=json.dumps(content),
                created_by=created_by,
                background_titles_enabled=background_titles_enabled,
                created_at=now_ms,
                updated_at=now_ms,
            )
            session.add(row)
            session.flush()
            return _to_entity(row), True

        try:
            return run_write_transaction(self._session_immediate, "queue_pending_input", write)
        except IntegrityError:
            # A concurrent send of the same stable_id won the insert.
            existing = self.get(session_id, stable_id)
            if existing is None:
                raise
            return existing, False

    def settle_delivered(
        self, session_id: str, stable_id: str, *, now_ms: int
    ) -> Literal["delivered", "corrected"] | None:
        """
        Record that the transcript delivered ``stable_id``.

        :returns: ``"delivered"`` from queued, ``"corrected"`` when a row settled
            undelivered or unconfirmed is proven delivered after all (the only
            transition out of a settled state), or ``None`` when nothing changed.
        """

        def write(session: Session) -> Literal["delivered", "corrected"] | None:
            row = session.get(SqlNativePendingInput, self._key(session_id, stable_id))
            if row is None or row.status == _DELIVERED:
                return None
            corrected = row.status in (_UNDELIVERED, _UNCONFIRMED)
            row.status = _DELIVERED
            row.updated_at = now_ms
            if corrected:
                row.corrected_at = now_ms
            return "corrected" if corrected else "delivered"

        return run_write_transaction(self._session_immediate, "settle_input_delivered", write)

    def settle_not_delivered(
        self,
        session_id: str,
        stable_id: str,
        *,
        status: NotDeliveredStatus,
        reason: str,
        now_ms: int,
    ) -> bool:
        """
        Settle a queued input as proven ``undelivered`` or as ``unconfirmed``.

        The caller decides from the row's ``uncertain`` flag; this is a plain
        compare-and-set from ``queued``.

        :returns: Whether this call made the transition; ``False`` when the row
            is missing or already settled.
        """
        code = encode_native_pending_input_status(status)

        def write(session: Session) -> bool:
            result = session.execute(
                update(SqlNativePendingInput)
                .where(
                    SqlNativePendingInput.workspace_id == current_workspace_id(),
                    SqlNativePendingInput.conversation_id == session_id,
                    SqlNativePendingInput.stable_id == stable_id,
                    SqlNativePendingInput.status == _QUEUED,
                )
                .values(status=code, reason=reason[:MAX_REASON_CHARS], updated_at=now_ms)
            )
            return bool(getattr(result, "rowcount", 0))

        return run_write_transaction(self._session_immediate, "settle_input_not_delivered", write)

    def settle_sessions_gone(
        self, session_ids: list[str], *, reason: str, unconfirmed_reason: str, now_ms: int
    ) -> int:
        """
        Settle every queued input of deleted sessions in one statement.

        Uncertain rows become ``unconfirmed`` with ``unconfirmed_reason``; the
        rest ``undelivered`` with ``reason``.

        :returns: How many rows were settled.
        """
        if not session_ids:
            return 0

        def write(session: Session) -> int:
            uncertain = SqlNativePendingInput.uncertain
            result = session.execute(
                update(SqlNativePendingInput)
                .where(
                    SqlNativePendingInput.workspace_id == current_workspace_id(),
                    SqlNativePendingInput.conversation_id.in_(session_ids),
                    SqlNativePendingInput.status == _QUEUED,
                )
                .values(
                    status=case((uncertain, _UNCONFIRMED), else_=_UNDELIVERED),
                    reason=case(
                        (uncertain, unconfirmed_reason[:MAX_REASON_CHARS]),
                        else_=reason[:MAX_REASON_CHARS],
                    ),
                    updated_at=now_ms,
                )
            )
            return int(getattr(result, "rowcount", 0) or 0)

        return run_write_transaction(
            self._session_immediate, "settle_deleted_session_inputs", write
        )

    def mark_uncertain(self, session_id: str, stable_ids: list[str]) -> None:
        """
        Flag queued inputs whose mirror a positional drain may already have taken.

        ``updated_at`` is left alone: for a queued row it is the queue time.
        """
        if not stable_ids:
            return

        def write(session: Session) -> None:
            session.execute(
                update(SqlNativePendingInput)
                .where(
                    SqlNativePendingInput.workspace_id == current_workspace_id(),
                    SqlNativePendingInput.conversation_id == session_id,
                    SqlNativePendingInput.stable_id.in_(stable_ids),
                    SqlNativePendingInput.status == _QUEUED,
                )
                .values(uncertain=True)
            )

        run_write_transaction(self._session_immediate, "mark_inputs_uncertain", write)

    def discard(self, session_id: str, stable_id: str) -> bool:
        """Delete a still-queued input whose send was refused before it reached the agent."""

        def write(session: Session) -> bool:
            result = session.execute(
                delete(SqlNativePendingInput).where(
                    SqlNativePendingInput.workspace_id == current_workspace_id(),
                    SqlNativePendingInput.conversation_id == session_id,
                    SqlNativePendingInput.stable_id == stable_id,
                    SqlNativePendingInput.status == _QUEUED,
                )
            )
            return bool(getattr(result, "rowcount", 0))

        return run_write_transaction(self._session_immediate, "discard_pending_input", write)

    def list_queued(self, session_id: str, *, limit: int = 256) -> list[NativePendingInput]:
        """Return a session's queued inputs, oldest first."""
        with self._session("list_session_queued_inputs") as session:
            rows = session.scalars(
                select(SqlNativePendingInput)
                .where(
                    SqlNativePendingInput.workspace_id == current_workspace_id(),
                    SqlNativePendingInput.conversation_id == session_id,
                    SqlNativePendingInput.status == _QUEUED,
                )
                .order_by(SqlNativePendingInput.created_at, SqlNativePendingInput.stable_id)
                .limit(limit)
            )
            return [_to_entity(row) for row in rows]

    def list_queued_since(
        self,
        *,
        queued_before_ms: int,
        after: tuple[int, int, str, str] | None = None,
        limit: int = 500,
    ) -> list[QueuedKey]:
        """
        Page the keys of inputs queued before a cutoff, across every workspace.

        Reads key columns only, so the periodic sweep never loads content.

        :param after: The last key of the previous page, or ``None`` to start.
        """
        columns = (
            SqlNativePendingInput.updated_at,
            SqlNativePendingInput.workspace_id,
            SqlNativePendingInput.conversation_id,
            SqlNativePendingInput.stable_id,
        )
        query = select(*columns).where(
            SqlNativePendingInput.status == _QUEUED,
            # A queued row is never updated, so updated_at is its queue time.
            SqlNativePendingInput.updated_at < queued_before_ms,
        )
        if after is not None:
            bounds = [
                literal(value, column.type) for column, value in zip(columns, after, strict=True)
            ]
            query = query.where(tuple_(*columns) > tuple_(*bounds))
        with self._session("list_due_queued_inputs") as session:
            return [
                QueuedKey(*row)
                for row in session.execute(query.order_by(*columns).limit(limit)).all()
            ]

    def prune_settled(self, *, settled_before_ms: int) -> int:
        """
        Delete settled rows last changed before the cutoff.

        :returns: How many rows were deleted.
        """

        def write(session: Session) -> int:
            result = session.execute(
                delete(SqlNativePendingInput).where(
                    SqlNativePendingInput.status.in_(_TERMINAL),
                    SqlNativePendingInput.updated_at < settled_before_ms,
                )
            )
            return int(getattr(result, "rowcount", 0) or 0)

        return run_write_transaction(self._session_immediate, "prune_settled_inputs", write)
