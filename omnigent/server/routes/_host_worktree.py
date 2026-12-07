"""
Server-side proxies for the host git-worktree tunnel frames.

Like ``_workspace_validation._ask_host_stat``: enqueue a
``host.create_worktree`` / ``host.remove_worktree`` frame, register a
future on the host connection, and await the result with a timeout. The
host (not the server) runs git. See designs/SESSION_GIT_WORKTREE.md.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import secrets
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath, PureWindowsPath

from omnigent.host.frames import (
    CAP_REPO_REQUESTS,
    CAP_WORKTREE_CREATE_BUDGET,
    CAP_WORKTREE_SETUP,
    HostCreateWorktreeFrame,
    HostListWorktreesFrame,
    HostRemoveWorktreeFrame,
    HostRepoRequestFrame,
    HostWorktreeRemovalRisksFrame,
    encode_host_frame,
)
from omnigent.host.git_worktree import WORKTREE_CREATE_BUDGET_S
from omnigent.server.host_registry import HostConnection, HostRegistry

_logger = logging.getLogger(__name__)

# Above the host's own git timeout (120 s) so the host's specific error
# surfaces instead of a generic server-side timeout.
_WORKTREE_TIMEOUT_S: float = 150.0

# A successful create ends within the host's budget plus at most one trailing
# metadata command; outwait that rather than strand a late success.
_WORKTREE_CREATE_TIMEOUT_S: float = WORKTREE_CREATE_BUDGET_S + _WORKTREE_TIMEOUT_S


WORKTREE_ROOT_LABEL_KEY = "omnigent.git.worktree_root_sha256"


def worktree_root_fingerprint(path: str) -> str:
    """Identify a canonical host root within the 256-character label limit.

    :param path: Canonical absolute worktree root returned by the host.
    :returns: Stable digest, normalizing Windows casing and separators.
    """
    if PureWindowsPath(path).is_absolute():
        path = path.replace("\\", "/").lower()
    return hashlib.sha256(path.rstrip("/").encode()).hexdigest()


def recorded_worktree_root(workspace: str, fingerprint: str | None) -> str | None:
    """Recover the recorded root from canonical workspace ancestors.

    :param workspace: Stored canonical session directory on the host.
    :param fingerprint: Recorded root digest, absent for legacy root sessions.
    :returns: Matching root, or None when the directory belongs to another worktree.
    """
    if fingerprint is None:
        return workspace
    path = (
        PureWindowsPath(workspace)
        if PureWindowsPath(workspace).is_absolute()
        else PurePosixPath(workspace)
    )
    return next(
        (
            str(parent)
            for parent in (path, *path.parents)
            if worktree_root_fingerprint(str(parent)) == fingerprint
        ),
        None,
    )


class WorktreeProxyError(Exception):
    """
    Raised when the host reports a worktree operation failure.

    These are typically user-correctable input problems (branch
    already exists, not a git repo, bad base ref), so the route layer
    maps this to ``INVALID_INPUT`` (400).

    :param message: Human-readable error suitable for the API
        response body, e.g.
        ``"worktree creation failed: branch already exists"``.
    """

    def __init__(self, message: str) -> None:
        """
        Initialize with the user-facing error message.

        :param message: Error string surfaced to the API caller.
        """
        super().__init__(message)
        self.message = message


class WorktreeUnsavedError(WorktreeProxyError):
    """The host refused removal because work is at risk."""

    def __init__(self, risks: dict[str, object]) -> None:
        super().__init__("unsaved work")
        self.risks = risks


class WorktreeHostUnavailableError(WorktreeProxyError):
    """
    Raised when the host can't be reached for a worktree operation.

    Connection loss or no reply within the timeout — an infrastructure
    condition, not user input. The route layer maps this to
    ``CONFLICT`` (409). Subclasses :class:`WorktreeProxyError` so
    best-effort callers that catch the base type still catch it.
    """


class WorktreeBranchRemovalError(WorktreeProxyError):
    """The worktree was removed but its branch could not be deleted."""


@dataclass
class CreatedWorktree:
    """
    Result of a successful host worktree creation.

    :param worktree_path: Absolute path of the created worktree
        directory on the host, e.g.
        ``"/Users/alice/myrepo-worktrees/feature-login"``. Used for rollback.
    :param branch: The branch checked out in the worktree, e.g.
        ``"feature/login"``.
    :param workspace: Selected directory relocated into the new worktree.
        ``None`` for results from older hosts.
    :param setup_report: What the host's ``copy`` / ``setup`` steps did; ``None``
        when neither was requested.
    """

    worktree_path: str
    branch: str
    workspace: str | None = None
    setup_report: dict[str, object] | None = None


async def _await_host_worktree_result(
    *,
    host_registry: HostRegistry,
    host_conn: HostConnection,
    pending: dict[str, asyncio.Future[dict[str, object]]],
    request_id: str,
    frame: str,
    op: str,
    timeout: float,
    older_host_hint: bool = True,
    on_late_result: Callable[[dict[str, object]], None] | None = None,
) -> dict[str, object]:
    """
    Send a worktree frame and await its matching result over the tunnel.

    Shared plumbing for the create/remove proxies: register a future on
    ``pending`` keyed by ``request_id``, enqueue ``frame``, await the
    reply, and clean up on every path.

    :param host_registry: Registry used to enqueue the outbound frame.
    :param host_conn: Live host connection.
    :param pending: The connection's pending-future map for this op
        (``pending_create_worktrees`` or ``pending_remove_worktrees``).
    :param request_id: Correlation id already embedded in ``frame``.
    :param frame: Encoded host frame to send.
    :param op: Short label for error messages, e.g.
        ``"worktree creation"``.
    :param timeout: Seconds to wait for the host's reply.
    :param older_host_hint: Suggest an outdated host on timeout. ``False``
        when the host already advertised support for this request.
    :param on_late_result: Called with the host's reply if it arrives after
        this wait was given up (timeout or cancellation).
    :returns: The host's result dict (``status`` plus op-specific
        fields).
    :raises WorktreeHostUnavailableError: On connection loss or no
        reply within ``timeout``.
    """
    future: asyncio.Future[dict[str, object]] = asyncio.get_running_loop().create_future()
    pending[request_id] = future
    abandoned = False
    try:
        try:
            host_registry.send_text(host_conn, frame)
            # The registry fails the future when the tunnel drops, so a dead
            # host surfaces at once instead of waiting out the bound.
            return await asyncio.wait_for(future, timeout=timeout)
        except ConnectionError as exc:
            raise WorktreeHostUnavailableError(
                f"host '{host_conn.host_id}' connection lost during {op}"
            ) from exc
        except TimeoutError as exc:
            abandoned = True
            hint = (
                " (it may be running an older version that does not support worktrees)"
                if older_host_hint
                else ""
            )
            raise WorktreeHostUnavailableError(
                f"host '{host_conn.host_id}' did not respond to {op} within {timeout:.0f}s{hint}"
            ) from exc
        except asyncio.CancelledError:
            abandoned = True
            raise
    finally:
        pending.pop(request_id, None)
        if abandoned and on_late_result is not None:
            _watch_for_late_result(pending, request_id, on_late_result)


def _watch_for_late_result(
    pending: dict[str, asyncio.Future[dict[str, object]]],
    request_id: str,
    on_late_result: Callable[[dict[str, object]], None],
) -> None:
    """Keep ``request_id`` pending so the tunnel still delivers a late reply."""

    def deliver(late: asyncio.Future[dict[str, object]]) -> None:
        # A dropped tunnel fails the future; there is then nothing to deliver.
        if not late.cancelled() and late.exception() is None:
            on_late_result(late.result())

    late: asyncio.Future[dict[str, object]] = asyncio.get_running_loop().create_future()
    late.add_done_callback(deliver)
    pending[request_id] = late


def _remove_abandoned_worktree(
    host_registry: HostRegistry,
    host_conn: HostConnection,
    result: dict[str, object],
    *,
    delete_branch: bool,
) -> None:
    """Ask the host to remove a worktree whose create nobody is waiting for any more."""
    worktree_path = result.get("worktree_path")
    branch = result.get("branch")
    if result.get("status") != "ok" or not isinstance(worktree_path, str):
        return
    _logger.warning(
        "Removing worktree %s: host %s created it after the request was given up",
        worktree_path,
        host_conn.host_id,
    )
    frame = encode_host_frame(
        HostRemoveWorktreeFrame(
            request_id=secrets.token_hex(8),
            worktree_path=worktree_path,
            branch=branch if isinstance(branch, str) else None,
            delete_branch=delete_branch,
            # Just created by this request, so no user work; the guard would keep it as unpushed.
            force=True,
        )
    )
    try:
        host_registry.send_text(host_conn, frame)
    except ConnectionError:
        _logger.warning("Could not remove abandoned worktree %s", worktree_path, exc_info=True)


async def create_worktree_on_host(
    *,
    host_registry: HostRegistry,
    host_conn: HostConnection,
    repo_path: str,
    branch_name: str,
    base_branch: str | None,
    existing_branch: bool = False,
    copy: Sequence[str] = (),
    setup: str | None = None,
    setup_timeout_s: float | None = None,
    setup_env: dict[str, str] | None = None,
) -> CreatedWorktree:
    """
    Send a ``host.create_worktree`` frame and await the result.

    :param host_registry: Server-side registry; used to enqueue the
        outbound frame on the host's send queue.
    :param host_conn: Live host connection to create the worktree on.
    :param repo_path: Absolute path inside the source repo on the
        host — the canonical picked directory, e.g.
        ``"/Users/alice/myrepo"``.
    :param branch_name: New branch to create, e.g. ``"feature/login"``.
    :param base_branch: Optional base ref, e.g. ``"main"``. ``None``
        branches from the repo's current ``HEAD``.
    :param existing_branch: When ``True``, the host checks out the
        pre-existing ``branch_name`` into a fresh worktree (the
        deleted-worktree recreate path) instead of creating a branch.
    :param copy: Globs of files the host copies from the main checkout into the
        new worktree.
    :param setup: Shell script the host runs in the new worktree after ``copy``.
    :param setup_timeout_s: Seconds ``setup`` may run; the wait for the host's
        reply grows by this much.
    :param setup_env: Extra environment variables for ``setup`` (secrets).
    :returns: The created worktree's path and branch.
    :raises WorktreeHostUnavailableError: If the host connection drops
        or doesn't respond within :data:`_WORKTREE_CREATE_TIMEOUT_S`
        (:data:`_WORKTREE_TIMEOUT_S` for a host that does not advertise
        ``CAP_WORKTREE_CREATE_BUDGET``), or the host is too old to run
        ``copy`` / ``setup`` (it would skip them silently).
    :raises WorktreeProxyError: If the host reports a worktree failure.
    """
    wants_setup = bool(copy) or setup is not None
    if wants_setup and CAP_WORKTREE_SETUP not in host_conn.hello.capabilities:
        raise WorktreeHostUnavailableError(
            f"host '{host_conn.host_id}' is too old to copy files or run a setup script "
            "when creating a worktree; update omnigent on the host and reconnect it, "
            "or create the session without copy/setup"
        )
    request_id = secrets.token_hex(8)
    frame = encode_host_frame(
        HostCreateWorktreeFrame(
            request_id=request_id,
            repo_path=repo_path,
            branch_name=branch_name,
            base_branch=base_branch,
            existing_branch=existing_branch,
            timeout_s=WORKTREE_CREATE_BUDGET_S,
            copy=tuple(copy),
            setup=setup,
            setup_timeout_s=setup_timeout_s,
            setup_env=setup_env,
        )
    )
    # Older hosts ignore timeout_s, and some never answer a create at all.
    budgeted_host = CAP_WORKTREE_CREATE_BUDGET in host_conn.hello.capabilities
    result = await _await_host_worktree_result(
        host_registry=host_registry,
        host_conn=host_conn,
        pending=host_conn.pending_create_worktrees,
        request_id=request_id,
        frame=frame,
        op="worktree creation",
        timeout=(_WORKTREE_CREATE_TIMEOUT_S if budgeted_host else _WORKTREE_TIMEOUT_S)
        + (setup_timeout_s or 0)
        + (_WORKTREE_TIMEOUT_S if wants_setup else 0),
        older_host_hint=not budgeted_host,
        on_late_result=lambda late: _remove_abandoned_worktree(
            host_registry, host_conn, late, delete_branch=not existing_branch
        ),
    )
    if result.get("status") != "ok":
        raise WorktreeProxyError(
            f"worktree creation failed: {result.get('error') or 'host reported no detail'}"
        )
    worktree_path = result.get("worktree_path")
    branch = result.get("branch")
    if not isinstance(worktree_path, str) or not isinstance(branch, str):
        raise WorktreeProxyError("host returned an incomplete worktree result")
    workspace = result.get("workspace")
    report = result.get("setup_report")
    return CreatedWorktree(
        worktree_path=worktree_path,
        branch=branch,
        workspace=workspace if isinstance(workspace, str) else None,
        setup_report=report if isinstance(report, dict) else None,
    )


async def worktree_removal_risks_on_host(
    *, host_registry: HostRegistry, host_conn: HostConnection, worktree_path: str
) -> dict[str, object]:
    """Ask the host to inspect work without sending a destructive request."""
    request_id = secrets.token_hex(8)
    result = await _await_host_worktree_result(
        host_registry=host_registry,
        host_conn=host_conn,
        pending=host_conn.pending_remove_worktrees,
        request_id=request_id,
        frame=encode_host_frame(HostWorktreeRemovalRisksFrame(request_id, worktree_path)),
        op="worktree safety check",
        timeout=_WORKTREE_TIMEOUT_S,
    )
    if result.get("status") != "ok":
        raise WorktreeProxyError(f"worktree safety check failed: {result.get('error')}")
    try:
        risks = json.loads(str(result.get("error")))
        if not isinstance(risks, dict) or not all(
            type(risks.get(key)) is int and risks[key] >= 0 for key in ("dirty", "unpushed")
        ):
            raise ValueError("invalid risk counts")
        return risks
    except (ValueError, TypeError) as exc:
        raise WorktreeProxyError("invalid worktree safety response") from exc


async def remove_worktree_on_host(
    *,
    host_registry: HostRegistry,
    host_conn: HostConnection,
    worktree_path: str,
    branch: str | None,
    delete_branch: bool,
    force: bool = True,
) -> None:
    """
    Send a ``host.remove_worktree`` frame and await the result.

    :param host_registry: Server-side registry; used to enqueue the
        outbound frame on the host's send queue.
    :param host_conn: Live host connection that owns the worktree.
    :param worktree_path: Absolute path of the worktree to remove on
        the host, e.g. ``"/Users/alice/myrepo-worktrees/feature-login"``.
    :param branch: Branch to delete when ``delete_branch`` is
        ``True``, e.g. ``"feature/login"``. ``None`` skips branch
        deletion.
    :param delete_branch: When ``True``, delete ``branch`` after
        removing the worktree directory.
    :raises WorktreeHostUnavailableError: If the host connection drops
        or doesn't respond within :data:`_WORKTREE_TIMEOUT_S`.
    :raises WorktreeProxyError: If the host reports a removal failure.
    """
    request_id = secrets.token_hex(8)
    frame = encode_host_frame(
        HostRemoveWorktreeFrame(
            request_id=request_id,
            worktree_path=worktree_path,
            branch=branch,
            delete_branch=delete_branch,
            force=force,
        )
    )
    result = await _await_host_worktree_result(
        host_registry=host_registry,
        host_conn=host_conn,
        pending=host_conn.pending_remove_worktrees,
        request_id=request_id,
        frame=frame,
        op="worktree removal",
        timeout=_WORKTREE_TIMEOUT_S,
    )
    if result.get("status") == "skipped":
        try:
            risks = json.loads(str(result.get("error")))
            if not isinstance(risks, dict) or not all(
                type(risks.get(key)) is int and risks[key] >= 0 for key in ("dirty", "unpushed")
            ):
                raise ValueError("invalid risks")
        except (ValueError, TypeError) as exc:
            raise WorktreeProxyError("invalid skipped removal response") from exc
        raise WorktreeUnsavedError(risks)
    if result.get("status") != "ok":
        error_type = (
            WorktreeBranchRemovalError
            if result.get("worktree_removed") is True
            else WorktreeProxyError
        )
        raise error_type(
            f"worktree removal failed: {result.get('error') or 'host reported no detail'}"
        )


async def list_worktrees_on_host(
    *,
    host_registry: HostRegistry,
    host_conn: HostConnection,
    repo_path: str,
    for_cleanup: bool = False,
    with_status: bool = False,
) -> list[dict[str, object]]:
    """
    Send a ``host.list_worktrees`` frame and await the result.

    :param host_registry: Server-side registry; used to enqueue the
        outbound frame on the host's send queue.
    :param host_conn: Live host connection to list worktrees on.
    :param repo_path: Absolute path inside the source repo on the
        host — the canonical picked directory, e.g.
        ``"/Users/alice/myrepo"``.
    :param for_cleanup: Recover a canonical workspace without following replacement symlinks.
    :param with_status: Request optional per-worktree git status.
    :returns: One dict per worktree with keys ``path``, ``branch``,
        ``is_main``, ``detached``, and optional ``updated_at``
        (main first).
    :raises WorktreeHostUnavailableError: If the host connection drops
        or doesn't respond within :data:`_WORKTREE_TIMEOUT_S`.
    :raises WorktreeProxyError: If the host reports a listing failure.
    """
    request_id = secrets.token_hex(8)
    frame = encode_host_frame(
        HostListWorktreesFrame(
            request_id=request_id,
            repo_path=repo_path,
            for_cleanup=for_cleanup,
            with_status=with_status,
        )
    )
    result = await _await_host_worktree_result(
        host_registry=host_registry,
        host_conn=host_conn,
        pending=host_conn.pending_list_worktrees,
        request_id=request_id,
        frame=frame,
        op="worktree listing",
        timeout=_WORKTREE_TIMEOUT_S,
    )
    if result.get("status") != "ok":
        raise WorktreeProxyError(
            f"worktree listing failed: {result.get('error') or 'host reported no detail'}"
        )
    worktrees = result.get("worktrees")
    if not isinstance(worktrees, list):
        raise WorktreeProxyError("host returned an incomplete worktree list")
    return [
        {
            **tree,
            "status_state": (
                tree.get("status_state", "unsupported") if with_status else "not_requested"
            ),
        }
        for tree in worktrees
    ]


class RepoRequestFailedError(WorktreeProxyError):
    """
    The host rejected a repo request (branch list / repo config).

    :param message: Host-reported reason.
    :param code: ``"invalid"``, ``"conflict"`` or ``"unprocessable"``.
    :param current_sha256: Current config digest accompanying a ``"conflict"``.
    """

    def __init__(self, message: str, *, code: str, current_sha256: str | None) -> None:
        """
        Initialize with the host's classified failure.

        :param message: Host-reported reason.
        :param code: Failure class.
        :param current_sha256: Current config digest, if any.
        """
        super().__init__(message)
        self.code = code
        self.current_sha256 = current_sha256


async def repo_request_on_host(
    *,
    host_registry: HostRegistry,
    host_conn: HostConnection,
    op: str,
    params: dict[str, object],
    capability: str = CAP_REPO_REQUESTS,
    feature: str = "branch lists or repo config",
) -> dict[str, object]:
    """
    Send a ``host.repo_request`` frame and await the result.

    :param host_registry: Registry used to enqueue the outbound frame.
    :param host_conn: Live host connection.
    :param op: ``"branches"``, ``"repo_config_read"`` or ``"repo_config_write"``.
    :param params: Operation arguments (``path`` plus op-specific fields).
    :param capability: Host capability the op needs, e.g. ``CAP_REPO_HOOK_READS``.
    :param feature: What an older host lacks, for the refusal message.
    :returns: The host's result payload.
    :raises WorktreeHostUnavailableError: If the host is offline, does not
        advertise ``capability`` (an older daemon would drop the frame or not
        know the op), or does not answer in time.
    :raises RepoRequestFailedError: If the host reports a failure.
    """
    if capability not in host_conn.hello.capabilities:
        raise WorktreeHostUnavailableError(
            f"host '{host_conn.hello.name}' runs omnigent {host_conn.hello.version}, which "
            f"does not support {feature}; update omnigent on the host and retry"
        )
    request_id = secrets.token_hex(8)
    frame = encode_host_frame(HostRepoRequestFrame(request_id=request_id, op=op, params=params))
    result = await _await_host_worktree_result(
        host_registry=host_registry,
        host_conn=host_conn,
        pending=host_conn.pending_repo_requests,
        request_id=request_id,
        frame=frame,
        op=op.replace("_", " "),
        timeout=_WORKTREE_TIMEOUT_S,
        older_host_hint=False,
    )
    if result.get("status") != "ok":
        code = result.get("code")
        sha = result.get("current_sha256")
        raise RepoRequestFailedError(
            str(result.get("error") or "host reported no detail"),
            code=code if isinstance(code, str) else "invalid",
            current_sha256=sha if isinstance(sha, str) else None,
        )
    data = result.get("data")
    if not isinstance(data, dict):
        raise WorktreeProxyError("host returned an incomplete repo result")
    return data
