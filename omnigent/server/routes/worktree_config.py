"""Worktree-config proposals: sessions propose changes, only the owner resolves them."""

from __future__ import annotations

import asyncio
import json
import tomllib
from dataclasses import asdict
from typing import Any, Literal

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field

from omnigent.entities import Conversation, MessageData
from omnigent.errors import ErrorCode, OmnigentError
from omnigent.harnesses.claude_native import PEER_MESSAGE_WAKE_TEXT
from omnigent.host.frames import CAP_REPO_HOOK_READS, CAP_REPO_REQUESTS
from omnigent.server.auth import LEVEL_OWNER, RESERVED_USER_LOCAL, AuthProvider
from omnigent.server.host_registry import HostConnection, HostRegistry
from omnigent.server.routes._auth_helpers import (
    is_agent_request,
    require_access,
    require_user,
    require_user_principal,
)
from omnigent.server.routes._content_type import require_json_content_type
from omnigent.server.routes._host_worktree import (
    RepoRequestFailedError,
    WorktreeHostUnavailableError,
    WorktreeProxyError,
    repo_request_on_host,
)
from omnigent.server.routes._origin import require_trusted_origin
from omnigent.server.routes.sessions import (
    _session_active_response_cache,
    announce_worktree_config_changed,
)
from omnigent.server.scheduled.fire import UNATTENDED_RUN_NOTE
from omnigent.stores import ConversationStore
from omnigent.stores.permission_store import PermissionStore
from omnigent.stores.worktree_config_proposal_store import (
    TooManyPendingProposalsError,
    WorktreeConfigProposal,
    WorktreeConfigProposalStore,
)
from omnigent.worktree_config_ops import (
    MAX_PENDING_PER_SESSION,
    summarize_worktree_ops,
    worktree_op_errors,
)

_PERSONAL_NOTE = (
    "Only the shared .suite/worktree.toml is shown. The owner's personal layer "
    "lives in the hub and is not included."
)


_AGENT_OUTPUT_TYPES = frozenset(
    {"function_call", "function_call_output", "reasoning", "native_tool"}
)


class WorktreeConfigProposalBody(BaseModel):
    """A proposed change. Host and repository always come from the session."""

    scope: Literal["shared", "personal"]
    branch: str | None = Field(default=None, min_length=1, max_length=255)
    ops: list[dict[str, Any]]


class WorktreeConfigResolveBody(BaseModel):
    """The owner's decision on a pending proposal."""

    status: Literal["confirmed", "dismissed", "stale"]
    result_sha: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


def _proposal_response(
    proposal: WorktreeConfigProposal, store: ConversationStore
) -> dict[str, Any]:
    # An agent's ``created_by`` is ``<name>:<conversation id>``.
    proposer_id = proposal.created_by.rpartition(":")[2] if proposal.via_agent else None
    proposer = store.get_conversation(proposer_id) if proposer_id else None
    return {
        **asdict(proposal),
        "summary": summarize_worktree_ops(proposal.ops),
        "proposed_by_session_id": proposer_id,
        "parent_session_id": proposer.parent_conversation_id if proposer else None,
    }


def _requesting_message_id(
    store: ConversationStore, conversation: Conversation, active_response_id: str | None
) -> str | None:
    """Id of the user's message behind the current turn; ``None`` unless that is certain."""
    # A sub-agent's input comes from its parent, which stored items do not record.
    if conversation.kind == "sub_agent":
        return None
    # A user message and its turn have different response ids, so the turn is
    # bound by the agent's output since the message: more than one id means
    # a later turn started without a new message.
    turn_ids = {active_response_id} if active_response_id else set()
    for item in store.list_items(conversation.id, limit=500, order="desc").data:
        data = item.data
        if item.type == "slash_command":
            return None
        if item.type in _AGENT_OUTPUT_TYPES or (
            isinstance(data, MessageData) and data.role == "assistant"
        ):
            turn_ids.add(item.response_id)
            if len(turn_ids) > 1:
                return None
        elif isinstance(data, MessageData):
            # Notices and relayed messages carry the same authorship fields as a
            # user's send, so only their marker or text tells them apart.
            text = "\n".join(str(block.get("text") or "") for block in data.content).strip()
            not_asked = (
                data.is_meta
                or text.startswith(("[System: ", "[Message from session "))
                or text == PEER_MESSAGE_WAKE_TEXT
                or text.endswith(UNATTENDED_RUN_NOTE)
            )
            return None if not_asked else item.id
    return None


def _parsed_toml(content: str) -> dict[str, Any]:
    """``{"parsed": ...}``, or ``{"parse_error": ...}`` for a file that has no JSON form."""
    try:
        parsed = tomllib.loads(content)
        return {"parsed": json.loads(json.dumps(parsed, default=str, allow_nan=False))}
    except (ValueError, RecursionError) as exc:
        return {"parse_error": str(exc)[:500]}


def create_worktree_config_router(
    store: WorktreeConfigProposalStore,
    conversation_store: ConversationStore,
    host_registry: HostRegistry,
    *,
    auth_provider: AuthProvider | None = None,
    permission_store: PermissionStore | None = None,
) -> APIRouter:
    """Build the proposal routes, mounted with ``prefix="/v1"``."""
    router = APIRouter()
    write_guards = [Depends(require_json_content_type), Depends(require_trusted_origin)]

    async def _session(request: Request, session_id: str) -> tuple[Conversation, str | None]:
        """The calling session and user. The runner acts as the session owner."""
        user_id = require_user(request, auth_provider)
        await require_access(
            user_id, session_id, LEVEL_OWNER, permission_store, conversation_store
        )
        conversation = await asyncio.to_thread(conversation_store.get_conversation, session_id)
        if conversation is None:
            raise OmnigentError("Conversation not found", code=ErrorCode.NOT_FOUND)
        return conversation, user_id

    def _owner_of(root_id: str, user_id: str | None) -> str:
        if permission_store is not None:
            for grant in permission_store.list_for_sessions([root_id]).get(root_id, []):
                if grant.level == LEVEL_OWNER:
                    return grant.user_id
        return user_id or RESERVED_USER_LOCAL

    def _bound_repo(conversation: Conversation) -> tuple[str, str]:
        """``(host_id, workspace)`` of the session, or of the nearest parent that has one."""
        current: Conversation | None = conversation
        for _ in range(32):
            if current is None:
                break
            if current.host_id and current.workspace:
                return current.host_id, current.workspace
            parent_id = current.parent_conversation_id
            current = conversation_store.get_conversation(parent_id) if parent_id else None
        raise OmnigentError(
            "This session has no repository on a connected host",
            code=ErrorCode.INVALID_INPUT,
        )

    async def _host_read(
        conn: HostConnection, op: str, path: str, capability: str
    ) -> dict[str, Any]:
        try:
            return await repo_request_on_host(
                host_registry=host_registry,
                host_conn=conn,
                op=op,
                params={"path": path},
                capability=capability,
                feature="repo config reads",
            )
        except WorktreeHostUnavailableError as exc:
            raise OmnigentError(exc.message, code=ErrorCode.CONFLICT) from exc
        except (RepoRequestFailedError, WorktreeProxyError) as exc:
            raise OmnigentError(str(exc), code=ErrorCode.INVALID_INPUT) from exc

    async def _read_repo(
        conversation: Conversation,
    ) -> tuple[str, HostConnection, dict[str, Any], str]:
        """``(host_id, connection, shared config, repo_key)`` of the session's repo."""
        host_id, workspace = await asyncio.to_thread(_bound_repo, conversation)
        conn = host_registry.get(host_id)
        if conn is None:
            raise OmnigentError("The session's host is offline", code=ErrorCode.CONFLICT)
        shared = await _host_read(conn, "repo_config_read", workspace, CAP_REPO_REQUESTS)
        key = None
        if CAP_REPO_HOOK_READS in conn.hello.capabilities:
            remote = await _host_read(conn, "repo_remote_read", workspace, CAP_REPO_HOOK_READS)
            key = remote.get("remote_key")
        # Older hosts keep the owner/repo case; the hub wants the whole key lowercase.
        repo_key = key.lower() if key else f"local:{host_id}/{shared['repo_root']}"
        return host_id, conn, shared, repo_key

    async def _responses(proposals: list[WorktreeConfigProposal]) -> list[dict[str, Any]]:
        return await asyncio.to_thread(
            lambda: [_proposal_response(item, conversation_store) for item in proposals]
        )

    def _announce(proposal: WorktreeConfigProposal) -> None:
        announce_worktree_config_changed(
            proposal.owner_id if auth_provider is not None else None,
            proposal_id=proposal.id,
            session_id=proposal.session_id,
            status=proposal.status,
        )

    @router.get("/sessions/{session_id}/worktree-config")
    async def get_session_worktree_config(request: Request, session_id: str) -> dict[str, Any]:
        """
        Read the session repo's shared config, committed hooks and proposals.

        :raises OmnigentError: 404 unknown session, 400 no repository, 409 host offline.
        """
        conversation, _user_id = await _session(request, session_id)
        host_id, conn, shared, repo_key = await _read_repo(conversation)
        if shared.get("content") is not None:
            shared = {**shared, **_parsed_toml(shared["content"])}
        try:
            hooks: dict[str, Any] = await _host_read(
                conn, "repo_native_hooks_read", shared["repo_root"], CAP_REPO_HOOK_READS
            )
        except OmnigentError as exc:
            hooks = {"error": exc.message}
        proposals = await asyncio.to_thread(
            store.list_proposals, session_id=conversation.root_conversation_id
        )
        return {
            "host_id": host_id,
            "repo_root": shared["repo_root"],
            "repo_key": repo_key,
            "shared": shared,
            "repo_hooks": hooks,
            "proposals": await _responses(proposals),
            "personal": _PERSONAL_NOTE,
        }

    @router.post(
        "/sessions/{session_id}/worktree-config/proposals",
        status_code=201,
        dependencies=write_guards,
    )
    async def create_worktree_config_proposal(
        request: Request, session_id: str, body: WorktreeConfigProposalBody
    ) -> dict[str, Any]:
        """
        Store a pending change for the owner to confirm; nothing is written to the repo.

        ``via_agent`` comes from the agent request headers; a headerless caller
        counts as the user.

        :raises OmnigentError: 400 invalid ops or too many pending, 404 unknown
            session, 409 host offline.
        """
        conversation, user_id = await _session(request, session_id)
        if errors := worktree_op_errors(body.ops):
            raise OmnigentError("; ".join(errors[:10]), code=ErrorCode.INVALID_INPUT)
        host_id, _conn, shared, repo_key = await _read_repo(conversation)
        from_agent = is_agent_request(request)
        root_id = conversation.root_conversation_id
        owner_id = await asyncio.to_thread(_owner_of, root_id, user_id)
        created_by = (
            f"{conversation.sub_agent_name or 'agent'}:{conversation.id}"
            if from_agent
            else user_id or RESERVED_USER_LOCAL
        )
        # Read from the transcript, never from the body: an agent cannot claim user intent.
        requested_by_message = (
            await asyncio.to_thread(
                _requesting_message_id,
                conversation_store,
                conversation,
                _session_active_response_cache.get(conversation.id),
            )
            if from_agent
            else None
        )
        try:
            proposal = await asyncio.to_thread(
                store.create,
                session_id=root_id,
                owner_id=owner_id,
                host_id=host_id,
                repo_root=shared["repo_root"],
                repo_key=repo_key,
                scope=body.scope,
                branch=body.branch,
                ops=body.ops,
                base_sha256=shared.get("sha256") if body.scope == "shared" else None,
                created_by=created_by,
                via_agent=from_agent,
                requested_by_message=requested_by_message,
                max_pending=MAX_PENDING_PER_SESSION,
            )
        except TooManyPendingProposalsError as exc:
            raise OmnigentError(
                f"This session already has {MAX_PENDING_PER_SESSION} pending proposals; "
                "wait for the owner to resolve them",
                code=ErrorCode.INVALID_INPUT,
            ) from exc
        _announce(proposal)
        return {**(await _responses([proposal]))[0], "proposal_id": proposal.id}

    @router.get("/sessions/{session_id}/worktree-config/proposals/{proposal_id}")
    async def get_session_worktree_config_proposal(
        request: Request, session_id: str, proposal_id: str
    ) -> dict[str, Any]:
        """
        Read one proposal made in this session's tree.

        :raises OmnigentError: 404 unknown session or proposal.
        """
        conversation, _user_id = await _session(request, session_id)
        proposal = await asyncio.to_thread(store.get, proposal_id)
        if proposal is None or proposal.session_id != conversation.root_conversation_id:
            raise OmnigentError("Proposal not found", code=ErrorCode.NOT_FOUND)
        return (await _responses([proposal]))[0]

    @router.get("/worktree-config/proposals")
    async def list_worktree_config_proposals(
        request: Request,
        status: Literal["pending", "confirmed", "dismissed", "stale"] | None = Query(None),
        host_id: str | None = Query(None),
        repo_root: str | None = Query(None),
    ) -> dict[str, Any]:
        """
        List proposals of sessions the caller owns, newest first (at most 200).

        :raises OmnigentError: 403 ``approval_requires_user`` for an agent or runner.
        """
        user_id = require_user(request, auth_provider)
        require_user_principal(request)
        proposals = await asyncio.to_thread(
            store.list_proposals,
            owner_id=user_id or RESERVED_USER_LOCAL,
            status=status,
            host_id=host_id,
            repo_root=repo_root,
        )
        return {"data": await _responses(proposals)}

    @router.post("/worktree-config/proposals/{proposal_id}/resolve", dependencies=write_guards)
    async def resolve_worktree_config_proposal(
        request: Request, proposal_id: str, body: WorktreeConfigResolveBody
    ) -> dict[str, Any]:
        """
        Record the owner's decision on a pending proposal.

        :raises OmnigentError: 403 ``approval_requires_user`` for an agent or runner,
            404 unknown or another user's proposal, 409 already resolved.
        """
        user_id = require_user(request, auth_provider)
        require_user_principal(request)
        proposal = await asyncio.to_thread(store.get, proposal_id)
        if proposal is None or proposal.owner_id != (user_id or RESERVED_USER_LOCAL):
            raise OmnigentError("Proposal not found", code=ErrorCode.NOT_FOUND)
        if not await asyncio.to_thread(
            store.resolve, proposal.id, status=body.status, result_sha=body.result_sha
        ):
            raise OmnigentError("Proposal is already resolved", code=ErrorCode.CONFLICT)
        resolved = await asyncio.to_thread(store.get, proposal.id)
        assert resolved is not None
        _announce(resolved)
        return (await _responses([resolved]))[0]

    return router
