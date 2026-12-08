"""Store of the worktree-config changes sessions propose to their owner."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any, cast

from sqlalchemy import CursorResult, desc, func, select, update
from sqlalchemy.orm import Session

from omnigent.db.db_models import (
    SqlConversation,
    SqlWorktreeConfigProposal,
    current_workspace_id,
    normalize_uuid,
)
from omnigent.db.utils import (
    get_or_create_engine,
    make_named_managed_session_maker,
    now_epoch,
    run_write_transaction,
)

_SCOPE_CODES = {"shared": 1, "personal": 2}
_STATUS_CODES = {"pending": 1, "confirmed": 2, "dismissed": 3, "stale": 4}
_SCOPES = {code: name for name, code in _SCOPE_CODES.items()}
_STATUSES = {code: name for name, code in _STATUS_CODES.items()}
_LIST_LIMIT = 200


class TooManyPendingProposalsError(Exception):
    """The session already has the most pending proposals it may have."""


@dataclass(frozen=True)
class WorktreeConfigProposal:
    """One stored proposal; ``session_id`` is the root session."""

    id: str
    session_id: str
    owner_id: str
    host_id: str
    repo_root: str
    repo_key: str
    scope: str
    branch: str | None
    ops: list[dict[str, Any]]
    base_sha256: str | None
    status: str
    result_sha: str | None
    created_by: str
    requested_by_message: str | None
    via_agent: bool
    created_at: int
    resolved_at: int | None


def _to_entity(row: SqlWorktreeConfigProposal) -> WorktreeConfigProposal:
    return WorktreeConfigProposal(
        id=row.id,
        session_id=row.session_id,
        owner_id=row.owner_id,
        host_id=row.host_id,
        repo_root=row.repo_root,
        repo_key=row.repo_key,
        scope=_SCOPES[row.scope],
        branch=row.branch,
        ops=json.loads(row.ops),
        base_sha256=row.base_sha256,
        status=_STATUSES[row.status],
        result_sha=row.result_sha,
        created_by=row.created_by,
        requested_by_message=row.requested_by_message,
        via_agent=bool(row.via_agent),
        created_at=row.created_at,
        resolved_at=row.resolved_at,
    )


class WorktreeConfigProposalStore:
    """SQLAlchemy-backed proposal rows."""

    def __init__(self, storage_location: str) -> None:
        """:param storage_location: SQLAlchemy database URI."""
        engine = get_or_create_engine(storage_location)
        self._session = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.worktree_config_proposal_store"
        )
        self._session_immediate = make_named_managed_session_maker(
            engine,
            query_name_prefix="omnigent.worktree_config_proposal_store",
            immediate=True,
        )

    def create(
        self,
        *,
        session_id: str,
        owner_id: str,
        host_id: str,
        repo_root: str,
        repo_key: str,
        scope: str,
        branch: str | None,
        ops: list[dict[str, Any]],
        base_sha256: str | None,
        created_by: str,
        via_agent: bool,
        requested_by_message: str | None,
        max_pending: int,
    ) -> WorktreeConfigProposal:
        """Add a pending proposal.

        :raises TooManyPendingProposalsError: If the session has ``max_pending`` already.
        """

        def write(session: Session) -> WorktreeConfigProposal:
            # SQLite serializes on ``immediate``; Postgres and MySQL need the root row
            # locked so concurrent proposals cannot both pass the count.
            session.get(
                SqlConversation, (current_workspace_id(), session_id), with_for_update=True
            )
            pending = session.scalar(
                select(func.count())
                .select_from(SqlWorktreeConfigProposal)
                .where(
                    SqlWorktreeConfigProposal.workspace_id == current_workspace_id(),
                    SqlWorktreeConfigProposal.session_id == session_id,
                    SqlWorktreeConfigProposal.status == _STATUS_CODES["pending"],
                )
            )
            if (pending or 0) >= max_pending:
                raise TooManyPendingProposalsError
            row = SqlWorktreeConfigProposal(
                id=uuid.uuid4().hex,
                session_id=session_id,
                owner_id=owner_id,
                host_id=host_id,
                repo_root=repo_root,
                repo_key=repo_key,
                scope=_SCOPE_CODES[scope],
                branch=branch,
                ops=json.dumps(ops, ensure_ascii=False),
                base_sha256=base_sha256,
                status=_STATUS_CODES["pending"],
                created_by=created_by,
                requested_by_message=requested_by_message,
                via_agent=via_agent,
                created_at=now_epoch(),
            )
            session.add(row)
            session.flush()
            return _to_entity(row)

        return run_write_transaction(self._session_immediate, "create_proposal", write)

    def get(self, proposal_id: str) -> WorktreeConfigProposal | None:
        """Return the proposal, or ``None`` (also for a malformed id)."""
        key = normalize_uuid(proposal_id)
        if key is None:
            return None
        with self._session("get_proposal") as session:
            row = session.get(SqlWorktreeConfigProposal, (current_workspace_id(), key))
            return _to_entity(row) if row is not None else None

    def list_proposals(
        self,
        *,
        owner_id: str | None = None,
        session_id: str | None = None,
        status: str | None = None,
        host_id: str | None = None,
        repo_root: str | None = None,
    ) -> list[WorktreeConfigProposal]:
        """Newest first, filtered by every argument given."""
        model = SqlWorktreeConfigProposal
        query = select(model).where(model.workspace_id == current_workspace_id())
        if owner_id is not None:
            query = query.where(model.owner_id == owner_id)
        if session_id is not None:
            query = query.where(model.session_id == session_id)
        if status is not None:
            query = query.where(model.status == _STATUS_CODES[status])
        if host_id is not None:
            query = query.where(model.host_id == host_id)
        if repo_root is not None:
            query = query.where(model.repo_root == repo_root)
        query = query.order_by(desc(model.created_at), desc(model.id)).limit(_LIST_LIMIT)
        with self._session("list_proposals") as session:
            return [_to_entity(row) for row in session.scalars(query)]

    def resolve(self, proposal_id: str, *, status: str, result_sha: str | None) -> bool:
        """Move a pending proposal to ``status``; ``False`` if it is no longer pending."""
        model = SqlWorktreeConfigProposal

        def write(session: Session) -> bool:
            result = session.execute(
                update(model)
                .where(
                    model.workspace_id == current_workspace_id(),
                    model.id == proposal_id,
                    model.status == _STATUS_CODES["pending"],
                )
                .values(
                    status=_STATUS_CODES[status],
                    result_sha=result_sha,
                    resolved_at=now_epoch(),
                )
            )
            return cast("CursorResult[Any]", result).rowcount == 1

        return run_write_transaction(self._session_immediate, "resolve_proposal", write)
