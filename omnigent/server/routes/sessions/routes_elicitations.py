"""Elicitation routes: resolve and get elicitations."""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import (
    APIRouter,
    Request,
)

from omnigent.errors import OmnigentError
from omnigent.runner.routing import RunnerRouter
from omnigent.runtime import (
    pending_elicitations,
)
from omnigent.runtime.policies.approval import _ELICITATION_MODE
from omnigent.server._elicitation_registry import (
    _harness_elicitation_owners,
    _harness_elicitation_registry,
    _harness_parked_elicitations,
    _harness_pre_resolved_elicitations,
    _ParkedHarnessElicitation,
    _PreResolvedHarnessElicitation,
)
from omnigent.server.auth import (
    LEVEL_EDIT,
    LEVEL_READ,
    AuthProvider,
)
from omnigent.server.routes._auth_helpers import (
    _require_access_and_level_sync,
)
from omnigent.server.routes._auth_helpers import (
    get_user_id as _get_user_id,
)
from omnigent.server.routes._auth_helpers import (
    require_access_and_level as _require_access_and_level,
)
from omnigent.server.routes._auth_helpers import (
    require_user as _require_user,
)
from omnigent.server.routes._errors import session_not_found as _session_not_found
from omnigent.server.routes._sessions.common import (
    _logger,
    get_server_runner_router,
    set_server_runner_router,
)
from omnigent.server.routes._sessions.helpers import (
    _apply_pending_policy_ask_writes,
)
from omnigent.server.routes._sessions.orchestration import (
    _resolve_elicitation,
)
from omnigent.server.schemas import (
    ElicitationResult,
)
from omnigent.stores import AgentStore, ConversationStore
from omnigent.stores.permission_store import PermissionStore
from omnigent.util.session_lifecycle import title_without_closed_marker

# Level needed to view or answer an elicitation. Elicitations carry
# collaborative prompts (``AskUserQuestion``, plan review, MCP forms) as
# well as policy ASK gates, and the in-band ``approval`` session event
# resolves the same elicitations at the events route's edit bar — so the
# two paths must stay at the same level. Raising it to owner is a product
# decision that needs a "waiting for the owner" UI state first.
ELICITATION_RESOLVE_LEVEL: int = LEVEL_EDIT


def _pending_events_by_owner() -> dict[str, list[dict[str, Any]]]:
    """
    Group every outstanding elicitation event by the session that owns it.

    Reads only the in-memory :mod:`omnigent.runtime.pending_elicitations`
    index. A child (sub-agent) prompt is mirrored into each ancestor's
    index entry with ``params.target_session_id`` naming the child; here it
    is attributed back to that child, so the same prompt is never listed
    twice and is never hidden under an ancestor that only holds a copy.
    The owner's own copy wins over a mirror when both exist.

    :returns: Mapping of owning session id to its pending events, e.g.
        ``{"conv_child123": [{"type": "response.elicitation_request", ...}]}``.
        Events keep the shape ``GET /v1/sessions/{id}`` reports in
        ``pending_elicitations``.
    """
    own: dict[str, dict[str, dict[str, Any]]] = {}
    mirrors: dict[str, dict[str, dict[str, Any]]] = {}
    for index_session_id in pending_elicitations.pending_session_ids():
        for position, event in enumerate(pending_elicitations.snapshot_for(index_session_id)):
            params = event.get("params")
            target = params.get("target_session_id") if isinstance(params, dict) else None
            owner_id = target if isinstance(target, str) and target else index_session_id
            elicitation_id = event.get("elicitation_id")
            event_key = (
                elicitation_id
                if isinstance(elicitation_id, str)
                else f"{index_session_id}:{position}"
            )
            bucket = own if owner_id == index_session_id else mirrors
            bucket.setdefault(owner_id, {}).setdefault(event_key, event)
    grouped: dict[str, list[dict[str, Any]]] = {}
    for owner_id in [*own, *(owner for owner in mirrors if owner not in own)]:
        events = {**mirrors.get(owner_id, {}), **own.get(owner_id, {})}
        grouped[owner_id] = list(events.values())
    return grouped


def register_elicitations_routes(
    router: APIRouter,
    *,
    conversation_store: ConversationStore,
    agent_store: AgentStore,
    runner_router: RunnerRouter | None = None,
    auth_provider: AuthProvider | None = None,
    permission_store: PermissionStore | None = None,
) -> None:
    """Register the elicitations routes on router."""

    def _visible_pending_sessions(user_id: str | None) -> list[dict[str, Any]]:
        """
        Build the ``GET /elicitations/pending`` rows the caller may see.

        Cost is bounded by the number of sessions with a pending prompt
        (a handful), never by the total session count: it takes one batched
        conversation read, then per pending session one access check plus a
        walk up its parent chain. No list scan, no item reads.

        :param user_id: Authenticated caller, or ``None`` when auth is off.
        :returns: One row per visible owning session, newest ``updated_at``
            first.
        """
        grouped = _pending_events_by_owner()
        if not grouped:
            return []
        conversations = conversation_store.get_conversations(list(grouped))
        rows: list[dict[str, Any]] = []
        for owner_id, events in grouped.items():
            conv = conversations.get(owner_id)
            # An id the store no longer knows (deleted session with a stale
            # index entry) or an archived one is dropped, like the session list.
            if conv is None or conv.archived:
                continue
            try:
                # Same READ bar as GET /v1/sessions/{id}; sub-agents delegate
                # to their parent chain, so a viewer of the parent sees them.
                _require_access_and_level_sync(
                    user_id, owner_id, LEVEL_READ, permission_store, conversation_store
                )
            except OmnigentError:
                continue
            root = conv
            seen = {conv.id}
            while root.parent_conversation_id is not None:
                parent = conversation_store.get_conversation(root.parent_conversation_id)
                if parent is None or parent.id in seen:
                    break
                seen.add(parent.id)
                root = parent
            rows.append(
                {
                    "session_id": conv.id,
                    "title": title_without_closed_marker(conv.title),
                    "agent_id": conv.agent_id,
                    "updated_at": conv.updated_at,
                    "parent_session_id": conv.parent_conversation_id,
                    "root_session_id": root.id,
                    "pending_elicitations": events,
                }
            )
        rows.sort(key=lambda row: (-row["updated_at"], row["session_id"]))
        return rows

    @router.get(
        "/elicitations/pending",
        # Internal elicitation flow — hidden from the public API reference,
        # like the sibling elicitation routes.
        include_in_schema=False,
        response_model=None,
    )
    async def list_pending_elicitations(request: Request) -> dict[str, Any]:
        """
        List the sessions that currently have outstanding elicitations.

        A cheap discovery endpoint for approval relays: it reads only the
        in-memory :mod:`omnigent.runtime.pending_elicitations` index and
        never scans sessions or loads transcripts, so its cost does not grow
        with the number of sessions. Prompts raised by sub-agent sessions are
        listed under the sub-agent that owns them (``session_id``), with
        ``parent_session_id`` / ``root_session_id`` to find the top-level
        session; resolve them at
        ``POST /v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve``.
        Visibility matches ``GET /v1/sessions``: only sessions the caller can
        read, archived sessions omitted.

        :param request: The inbound request, used for identity extraction.
        :returns: ``{"object": "list", "data": [...]}`` where each row has
            ``session_id``, ``title``, ``agent_id``, ``updated_at``,
            ``parent_session_id``, ``root_session_id`` and
            ``pending_elicitations`` (the same event dicts a session snapshot
            reports). Empty ``data`` when nothing is pending.
        :raises OmnigentError: 401 when auth is enabled and the caller is
            unauthenticated.
        """
        user_id = _require_user(request, auth_provider)
        rows = await asyncio.to_thread(_visible_pending_sessions, user_id)
        return {"object": "list", "data": rows}

    @router.post(
        "/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
        # Internal elicitation flow — hidden from the public API reference.
        include_in_schema=False,
        status_code=202,
        # response_model=None: the body is a small acknowledgement
        # dict, not a domain model.
        response_model=None,
    )
    async def resolve_elicitation(
        request: Request,
        session_id: str,
        elicitation_id: str,
        body: ElicitationResult,
    ) -> dict[str, bool]:
        """
        Resolve an outstanding elicitation by its URL (URL-based
        elicitation).

        The dedicated, RESTful counterpart to delivering a verdict
        via the ``type == "approval"`` event on
        ``POST /v1/sessions/{id}/events``. An elicitation request
        published in ``mode == "url"`` carries this endpoint's path
        as its ``params.url``; the client hits it directly with the
        MCP :class:`ElicitationResult` body instead of POSTing a
        generic approval event. The verdict routes through the
        shared :func:`_resolve_elicitation`, so resolution semantics
        are identical to the event path.

        The ``elicitation_id`` is taken from the URL rather than the
        body, so the unguessable id (``secrets.token_hex(16)``) is
        the capability scoping the resolution — combined with the
        :data:`ELICITATION_RESOLVE_LEVEL` gate below (edit, not owner:
        any collaborator who can drive the agent may answer it) and
        the server-side ownership check inside
        :func:`_resolve_elicitation`.

        :param request: The inbound request, used for identity
            extraction.
        :param session_id: Session/conversation identifier,
            e.g. ``"conv_abc123"``.
        :param elicitation_id: Correlation id of the elicitation to
            resolve, e.g. ``"elicit_abc123"``. Taken from the URL
            path, not the body.
        :param body: The MCP-shaped verdict — ``action``
            (``"accept"`` / ``"decline"`` / ``"cancel"``) plus
            optional form ``content``.
        :returns: ``{"queued": False}`` — resolution is synchronous
            and persists no conversation item.
        :raises OmnigentError: 404 if no session exists.
        """
        user_id = _get_user_id(request, auth_provider)
        access = await _require_access_and_level(
            user_id, session_id, ELICITATION_RESOLVE_LEVEL, permission_store, conversation_store
        )
        conv = access.conversation
        if conv is None:
            conv = await asyncio.to_thread(conversation_store.get_conversation, session_id)
            if conv is None:
                raise _session_not_found()
        _resolve_data = {"elicitation_id": elicitation_id, **body.model_dump(exclude_none=True)}
        await _resolve_elicitation(session_id, _resolve_data, runner_router, conversation_store)
        # Apply any policy writes deferred by the relay tool-call ASK gate
        # (e.g. a cost-budget checkpoint) now that the verdict is in.
        await _apply_pending_policy_ask_writes(
            session_id, conv, conversation_store, agent_store, _resolve_data
        )
        return {"queued": False}

    @router.get(
        "/sessions/{session_id}/elicitations/{elicitation_id}",
        # Internal elicitation flow — hidden from the public API reference.
        include_in_schema=False,
        response_model=None,
    )
    async def get_elicitation(
        request: Request,
        session_id: str,
        elicitation_id: str,
    ) -> dict[str, Any]:
        """
        Return the state of a pending elicitation as JSON.

        Used by the frontend's standalone approval page
        (``/approve/:sessionId/:elicitationId``) to fetch the
        elicitation prompt and render approve/reject controls.
        The payload is read from the in-memory
        :mod:`omnigent.runtime.pending_elicitations` index — no
        database persistence required.

        :param request: The inbound request, used for identity
            extraction.
        :param session_id: Session/conversation identifier,
            e.g. ``"conv_abc123"``.
        :param elicitation_id: Correlation id of the elicitation,
            e.g. ``"elicit_abc123"``.
        :returns: JSON with ``status`` (``"pending"`` or
            ``"resolved"``), and when pending: ``message``,
            ``phase``, ``policy_name``, ``content_preview``. Native requests
            may include ``resolution`` (``"unanswered"`` or ``"confirmed"``)
            after clearing; absence alone does not prove native confirmation.
        :raises OmnigentError: 404 if the session does not exist.
        """
        user_id = _get_user_id(request, auth_provider)
        access = await _require_access_and_level(
            user_id, session_id, ELICITATION_RESOLVE_LEVEL, permission_store, conversation_store
        )
        if access.conversation is None:
            conv = await asyncio.to_thread(conversation_store.get_conversation, session_id)
            if conv is None:
                raise _session_not_found()

        found = pending_elicitations.lookup(elicitation_id, conversation_id=session_id)
        if found is None:
            resolution = pending_elicitations.native_resolution_for(session_id, elicitation_id)
            return {"status": "resolved", **({"resolution": resolution} if resolution else {})}

        _conv_id, event = found
        params_value = event.get("params")
        params = params_value if isinstance(params_value, dict) else {}
        if params.get("target_session_id") not in (None, session_id):
            return {"status": "resolved"}
        return {
            "status": "pending",
            "message": params.get("message", "Approval required"),
            "phase": params.get("phase", ""),
            "policy_name": params.get("policy_name", ""),
            "content_preview": params.get("content_preview", ""),
            **{
                key: params[key]
                for key in ("native_delivery", "permission_directories", "file_edit")
                if key in params
            },
        }
