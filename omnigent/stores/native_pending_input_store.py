"""Durable record of web messages queued for native-terminal sessions.

The in-process queue in :mod:`omnigent.runtime.pending_inputs` is lost on a
server restart. Each message sent with a client ``stable_id`` also gets a row
here, keyed by ``(session, stable_id)``: it is what a restart restores, the
gate that keeps one ``stable_id`` from being forwarded twice, and the final
delivery outcome clients read back. Rows move from ``queued`` to exactly one
terminal status (``delivered`` or ``undelivered``) by compare-and-set, and
terminal rows are pruned after a retention window.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Literal

from sqlalchemy import and_, delete, or_, select, update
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

PendingInputStatus = Literal["queued", "delivered", "undelivered"]

# Matches the column width; longer reasons are truncated, never rejected.
MAX_REASON_CHARS = 512

_QUEUED = encode_native_pending_input_status("queued")
_TERMINAL = (
    encode_native_pending_input_status("delivered"),
    encode_native_pending_input_status("undelivered"),
)


@dataclass(frozen=True)
class NativePendingInput:
    """
    One durable native pending input.

    :ivar session_id: Session the message was sent to.
    :ivar stable_id: The web client's 32-hex message id.
    :ivar status: ``"queued"``, ``"delivered"`` or ``"undelivered"``.
    :ivar content: Message content blocks as sent.
    :ivar created_by: Authenticated sender, or ``None``.
    :ivar background_titles_enabled: The sender's background-title preference.
    :ivar reason: Why the message was not delivered, or ``None``.
    :ivar created_at_ms: Epoch milliseconds when it was queued.
    :ivar updated_at_ms: Epoch milliseconds of the last status change.
    :ivar workspace_id: Workspace owning the row.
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

    def settle(
        self,
        session_id: str,
        stable_id: str,
        status: Literal["delivered", "undelivered"],
        *,
        now_ms: int,
        reason: str | None = None,
    ) -> bool:
        """
        Move a queued input to a terminal status.

        :returns: Whether this call made the transition; ``False`` when the row
            is missing or already terminal, which never changes again.
        """

        def write(session: Session) -> bool:
            result = session.execute(
                update(SqlNativePendingInput)
                .where(
                    SqlNativePendingInput.workspace_id == current_workspace_id(),
                    SqlNativePendingInput.conversation_id == session_id,
                    SqlNativePendingInput.stable_id == stable_id,
                    SqlNativePendingInput.status == _QUEUED,
                )
                .values(
                    status=encode_native_pending_input_status(status),
                    reason=reason[:MAX_REASON_CHARS] if reason else None,
                    updated_at=now_ms,
                )
            )
            return bool(getattr(result, "rowcount", 0))

        return run_write_transaction(self._session_immediate, "settle_pending_input", write)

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

    def list_all_queued(
        self, *, after: tuple[int, int, str, str] | None = None, limit: int = 500
    ) -> list[NativePendingInput]:
        """
        Page queued inputs across every workspace, for the expiry sweep.

        :param after: The ``(updated_at, workspace_id, session_id, stable_id)``
            of the last row of the previous page, or ``None`` to start.
        """
        query = select(SqlNativePendingInput).where(SqlNativePendingInput.status == _QUEUED)
        if after is not None:
            updated_at, workspace_id, session_id, stable_id = after
            query = query.where(
                or_(
                    SqlNativePendingInput.updated_at > updated_at,
                    and_(
                        SqlNativePendingInput.updated_at == updated_at,
                        or_(
                            SqlNativePendingInput.workspace_id > workspace_id,
                            and_(
                                SqlNativePendingInput.workspace_id == workspace_id,
                                or_(
                                    SqlNativePendingInput.conversation_id > session_id,
                                    and_(
                                        SqlNativePendingInput.conversation_id == session_id,
                                        SqlNativePendingInput.stable_id > stable_id,
                                    ),
                                ),
                            ),
                        ),
                    ),
                )
            )
        with self._session("list_queued_inputs_for_expiry") as session:
            rows = session.scalars(
                query.order_by(
                    SqlNativePendingInput.updated_at,
                    SqlNativePendingInput.workspace_id,
                    SqlNativePendingInput.conversation_id,
                    SqlNativePendingInput.stable_id,
                ).limit(limit)
            )
            return [_to_entity(row) for row in rows]

    def prune_settled(self, *, settled_before_ms: int, limit: int = 1000) -> int:
        """
        Delete delivered and undelivered rows last changed before the cutoff.

        :returns: How many rows were deleted (at most ``limit``).
        """

        def write(session: Session) -> int:
            keys: Iterable[Any] = session.execute(
                select(
                    SqlNativePendingInput.workspace_id,
                    SqlNativePendingInput.conversation_id,
                    SqlNativePendingInput.stable_id,
                )
                .where(
                    SqlNativePendingInput.status.in_(_TERMINAL),
                    SqlNativePendingInput.updated_at < settled_before_ms,
                )
                .limit(limit)
            ).all()
            deleted = 0
            for workspace_id, session_id, stable_id in keys:
                result = session.execute(
                    delete(SqlNativePendingInput).where(
                        SqlNativePendingInput.workspace_id == workspace_id,
                        SqlNativePendingInput.conversation_id == session_id,
                        SqlNativePendingInput.stable_id == stable_id,
                        SqlNativePendingInput.status.in_(_TERMINAL),
                    )
                )
                deleted += int(getattr(result, "rowcount", 0) or 0)
            return deleted

        return run_write_transaction(self._session_immediate, "prune_settled_inputs", write)
