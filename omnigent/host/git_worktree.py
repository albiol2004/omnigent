"""Host-side git worktree operations for session-start worktrees.

Runs ``git`` (via argv lists, never a shell) on the host in response to
``host.create_worktree`` / ``host.remove_worktree`` frames. Branch names
are validated against git ref-format rules before reaching argv. See
designs/SESSION_GIT_WORKTREE.md.
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import secrets
import shutil
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from contextvars import ContextVar, Token
from dataclasses import dataclass, replace
from pathlib import Path

_logger = logging.getLogger(__name__)

# Bound every git command so a wedged git cannot pin its worker thread
# (and the orphan-reaper pause) forever. Metadata commands finish well
# within this on any repository.
_GIT_TIMEOUT_S: float = 120.0

# One listing's git calls share this deadline, kept well under the server's 150 s
# wait. Status collection gets what the setup calls leave, up to its own cap.
_LIST_BUDGET_S: float = 110.0
_STATUS_BUDGET_S: float = 60.0
_STATUS_CALL_TIMEOUT_S: float = 15.0
_STATUS_CACHE_TTL_S: float = 30.0
_MAX_CONCURRENT_STATUS_SCANS: int = 4
_UNTRACKED_FILE_COUNT_LIMIT: int = 1000

# Total time one create may spend. Fetching and populating a worktree scale
# with repository size, so a large monorepo can legitimately take many minutes.
WORKTREE_CREATE_BUDGET_S: float = 3600.0

# Share of a create budget (at most _GIT_TIMEOUT_S) held back for rolling back a
# failed pinned checkout, so even the failure reply arrives within the budget.
_ROLLBACK_RESERVE_FRACTION: float = 0.25

# Decode error handler for the git calls of the cleanup path; ``None`` is strict.
_GIT_DECODE_ERRORS: ContextVar[str | None] = ContextVar("_GIT_DECODE_ERRORS", default=None)

# When True, git commands run at low CPU/IO priority with GIT_OPTIONAL_LOCKS=0.
_LOW_PRIORITY_GIT: ContextVar[bool] = ContextVar("_LOW_PRIORITY_GIT", default=False)


def _detect_low_priority_prefix() -> tuple[str, ...]:
    """Return argv prefix to lower CPU/IO priority for background status scans."""
    if os.name == "nt":
        return ()
    prefix: list[str] = []
    ionice = shutil.which("ionice")
    true_bin = shutil.which("true")
    if ionice is not None and true_bin is not None:
        try:
            probe = subprocess.run(
                [ionice, "-c", "3", true_bin],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=2,
                check=False,
            )
            if probe.returncode == 0:
                prefix.extend((ionice, "-c", "3"))
        except (OSError, subprocess.SubprocessError):
            pass
    nice = shutil.which("nice")
    if nice is not None:
        prefix.extend((nice, "-n", "19"))
    return tuple(prefix)


_LOW_PRIORITY_PREFIX: tuple[str, ...] = _detect_low_priority_prefix()

_STATUS_SEMAPHORE = threading.BoundedSemaphore(_MAX_CONCURRENT_STATUS_SCANS)
_STATUS_CACHE_LOCK = threading.Lock()
_INFLIGHT_LOCK = threading.Lock()


@dataclass(frozen=True)
class _StatusFields:
    ahead: int | None
    behind: int | None
    upstream: str | None
    upstream_kind: str | None
    dirty: int | None
    last_commit_subject: str | None
    status_state: str


@dataclass(frozen=True)
class _CachedStatus:
    fingerprint: tuple[object, ...]
    fetched_at: float
    fields: _StatusFields


class _InflightRepoScan:
    def __init__(self) -> None:
        self.done = threading.Event()
        self.results: dict[str, WorktreeInfo] = {}


_STATUS_CACHE: dict[str, _CachedStatus] = {}
_INFLIGHT_REPO_SCANS: dict[str, _InflightRepoScan] = {}

# Sibling of a worktree where it is held while its removal is checked.
_QUARANTINE_DIR_NAME = ".omnigent-quarantine"

# ``(deadline, budget_s)`` of the create running in this context. Every git
# command it runs, metadata included, is cut off at that time.monotonic() deadline.
_CREATE_DEADLINE: ContextVar[tuple[float, float] | None] = ContextVar(
    "_CREATE_DEADLINE", default=None
)

# Max directory-collision suffixes (``-2`` .. ``-N``) before giving up.
_MAX_DIR_COLLISION_SUFFIX: int = 50

# Chars git refuses in a ref: space, control chars, ``~^:?*[\``, DEL.
# (``..``, leading ``-``/``.``, ``/`` edges, ``.lock``, ``@{`` are
# checked separately.)
_INVALID_BRANCH_CHARS = re.compile(r"[\x00-\x20~^:?*\[\\\x7f]")


class WorktreeError(Exception):
    """Raised when a git worktree operation fails.

    The message is user-facing and surfaced verbatim in the
    ``host.*_worktree_result`` frame's ``error`` field.

    :param message: Human-readable failure reason, e.g.
        ``"not a git repository: /tmp/x"``.
    """

    def __init__(self, message: str) -> None:
        """Initialize with the user-facing error message.

        :param message: Error string surfaced to the API caller.
        """
        super().__init__(message)
        self.message = message


class WorktreeBranchDeletionError(WorktreeError):
    """The worktree was removed, but branch deletion failed."""


class WorktreeNotRootError(WorktreeError):
    """The path is inside a work tree but is not its root (a subdirectory or a symlink)."""


def validate_branch_name(name: str) -> None:
    """Validate a git branch name against ``git check-ref-format`` rules.

    :param name: Proposed branch name, e.g. ``"feature/login"``.
    :raises WorktreeError: If the name is empty or violates any
        ref-format rule. The message names the specific violation.
    """
    if not name:
        raise WorktreeError("branch name must not be empty")
    if name.startswith("-"):
        raise WorktreeError(f"branch name must not start with '-': {name!r}")
    if name.startswith("/") or name.endswith("/"):
        raise WorktreeError(f"branch name must not start or end with '/': {name!r}")
    if name.endswith("."):
        raise WorktreeError(f"branch name must not end with '.': {name!r}")
    if any(part.endswith(".lock") for part in name.split("/")):
        raise WorktreeError(f"branch name path components must not end with '.lock': {name!r}")
    if ".." in name:
        raise WorktreeError(f"branch name must not contain '..': {name!r}")
    if "//" in name:
        raise WorktreeError(f"branch name must not contain '//': {name!r}")
    if "@{" in name:
        raise WorktreeError(f"branch name must not contain '@{{': {name!r}")
    if name == "@":
        raise WorktreeError("branch name must not be '@'")
    if _INVALID_BRANCH_CHARS.search(name):
        raise WorktreeError(
            f"branch name {name!r} contains an invalid character; spaces, "
            f"control characters, and any of ~ ^ : ? * [ \\ are not allowed"
        )
    # No path component may start with '.' (e.g. ".hidden" or "a/.b").
    if any(part.startswith(".") for part in name.split("/")):
        raise WorktreeError(f"branch name path components must not start with '.': {name!r}")


def _sanitize_dirname(branch_name: str) -> str:
    """Derive a single-segment directory name from a branch name.

    Slashes collapse to ``-`` so the worktree lives in one directory.

    :param branch_name: Validated branch name, e.g. ``"feature/login"``.
    :returns: Filesystem-safe single segment, e.g. ``"feature-login"``.
    """
    return branch_name.strip("/").replace("/", "-")


def _git_command_and_env(args: list[str]) -> tuple[list[str], dict[str, str]]:
    """Build argv and environment for a git call, honoring low-priority context."""
    low_priority = _LOW_PRIORITY_GIT.get()
    # Keep failure diagnostics stable for repository classification, and
    # fail a credential prompt at once instead of holding the create budget.
    env = {**os.environ, "LC_ALL": "C", "GIT_TERMINAL_PROMPT": "0"}
    if low_priority:
        # Read-only status scans must not refresh or lock the index.
        env["GIT_OPTIONAL_LOCKS"] = "0"
    cmd = [*(_LOW_PRIORITY_PREFIX if low_priority else ()), "git", *args]
    return cmd, env


def _exec_git(
    args: list[str], *, cwd: str, timeout: float, lossy_utf8: bool = False
) -> subprocess.CompletedProcess[str]:
    """Spawn one git command, killing it after ``timeout`` seconds.

    :param args: Git argv *after* ``git``, e.g. ``["rev-parse", "--show-toplevel"]``.
    :param cwd: Working directory to run git in.
    :param timeout: Seconds to allow before killing git.
    :param lossy_utf8: Decode as UTF-8 with replacement instead of the strict locale default.
    :returns: The completed process with captured text stdout/stderr.
    :raises FileNotFoundError: If git is not installed.
    :raises subprocess.TimeoutExpired: If the command exceeds ``timeout``.
    """
    cmd, env = _git_command_and_env(args)
    return subprocess.run(
        cmd,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding="utf-8" if lossy_utf8 else None,
        errors="replace" if lossy_utf8 else _GIT_DECODE_ERRORS.get(),
        timeout=timeout,
        check=False,
    )


def _run_git(
    args: list[str],
    *,
    cwd: str,
    timeout: float | None = None,
    lossy_utf8: bool = False,
) -> subprocess.CompletedProcess[str]:
    """Run a git command, returning the completed process.

    Inside :func:`create_worktree`, the command is also cut off when the
    create's deadline arrives, and that is reported as the budget running out.

    :param args: Git argv *after* ``git``, e.g.
        ``["rev-parse", "--show-toplevel"]``. Passed as a list so no
        shell parsing occurs.
    :param cwd: Working directory to run git in, e.g.
        ``"/Users/alice/myrepo"``.
    :param timeout: Seconds to allow before killing git. Defaults to
        :data:`_GIT_TIMEOUT_S`.
    :param lossy_utf8: Passed to :func:`_exec_git`.
    :returns: The completed process with captured text stdout/stderr.
    :raises WorktreeError: If git is not installed, the command
        exceeds ``timeout``, or the create's deadline passes.
    """
    bound = _GIT_TIMEOUT_S if timeout is None else timeout
    create_deadline = _CREATE_DEADLINE.get()
    cut_by_deadline = False
    if create_deadline is not None:
        remaining = _time_left(*create_deadline)
        if remaining < bound:
            bound, cut_by_deadline = remaining, True
    try:
        return _exec_git(args, cwd=cwd, timeout=bound, lossy_utf8=lossy_utf8)
    except FileNotFoundError as exc:
        raise WorktreeError("git is not installed on the host") from exc
    except subprocess.TimeoutExpired as exc:
        if create_deadline is not None and cut_by_deadline:
            raise WorktreeError(
                f"worktree creation timed out after {create_deadline[1]:.0f}s"
            ) from exc
        raise WorktreeError(f"git command timed out after {bound:.0f}s") from exc


def _run_git_within_budget(
    args: list[str], *, cwd: str, deadline: float, budget_s: float
) -> subprocess.CompletedProcess[str]:
    """Run a size-scaling git command with what is left of a create budget.

    :param args: Git argv *after* ``git``, e.g. ``["fetch"]``.
    :param cwd: Working directory to run git in.
    :param deadline: :func:`time.monotonic` value at which the budget ends.
    :param budget_s: The whole budget, named in the timeout error.
    :returns: The completed process with captured text stdout/stderr.
    :raises WorktreeError: If git is not installed, or the budget runs out
        before or during the command.
    """
    try:
        return _run_git(args, cwd=cwd, timeout=_time_left(deadline, budget_s))
    except WorktreeError as exc:
        if isinstance(exc.__cause__, subprocess.TimeoutExpired):
            raise WorktreeError(f"worktree creation timed out after {budget_s:.0f}s") from exc
        raise


def _time_left(deadline: float, budget_s: float) -> float:
    """Return what is left of a create budget.

    :param deadline: :func:`time.monotonic` value at which the budget ends.
    :param budget_s: The whole budget, named in the timeout error.
    :returns: Seconds remaining, always positive.
    :raises WorktreeError: If the budget is already spent.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise WorktreeError(f"worktree creation timed out after {budget_s:.0f}s")
    return remaining


def _rollback_timeout(deadline: float, cap: float | None) -> float:
    """Bound one rollback command by what is left before the create deadline.

    :param deadline: :func:`time.monotonic` value by which the create must reply.
    :param cap: The command's own bound, e.g. :data:`_GIT_TIMEOUT_S`; ``None``
        lets a size-scaling command use all the remaining time.
    :returns: Seconds the command may run.
    :raises WorktreeError: If no time is left for the command.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise WorktreeError("no time left to roll back the worktree")
    return remaining if cap is None else min(cap, remaining)


def _git_error(label: str, result: subprocess.CompletedProcess[str]) -> WorktreeError:
    """Build a WorktreeError from a failed git command.

    Includes the exit code (always present) and stderr when non-empty,
    so no invented "unknown error" fallback is needed.

    :param label: What failed, e.g. ``"git worktree add failed"``.
    :param result: The completed process with a non-zero return code.
    :returns: A :class:`WorktreeError` with code + stderr detail.
    """
    detail = result.stderr.strip()
    suffix = f": {detail}" if detail else ""
    return WorktreeError(f"{label} (exit {result.returncode}){suffix}")


def _list_timeout(deadline: float, cap: float) -> float:
    """Bound one listing command by its cap and the listing's remaining time.

    :param deadline: :func:`time.monotonic` value by which the listing must reply.
    :param cap: The command's own bound.
    :returns: Seconds the command may run.
    :raises WorktreeError: If no time is left for the command.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise WorktreeError("worktree listing ran out of time")
    return min(cap, remaining)


def _main_work_tree(
    repo_path: str, *, deadline: float | None = None, lossy_utf8: bool = False
) -> str:
    """Resolve the MAIN work tree for any path inside a git repo.

    ``git worktree list --porcelain`` enumerates every work tree of the
    repository; its first entry is always the main one (the checkout all
    linked worktrees share). Run from ``repo_path``, this resolves the
    same main work tree whether the user picked the main checkout, a
    subdirectory, or a *linked worktree* — so a new worktree is always
    created as a sibling of the MAIN repo (e.g.
    ``…/myrepo-worktrees/<branch>``) rather than nested inside a worktree
    the session happened to start in (which ``rev-parse --show-toplevel``
    would produce: ``…/myrepo-worktrees/feature-worktrees/<branch>``).

    :param repo_path: Absolute path inside a git repository — the
        directory the user picked, e.g.
        ``"/Users/alice/myrepo-worktrees/feature"``.
    :param deadline: Listing deadline bounding the git call, if any.
    :param lossy_utf8: Passed to :func:`_exec_git`.
    :returns: Absolute path of the main work tree, e.g.
        ``"/Users/alice/myrepo"``.
    :raises WorktreeError: If ``repo_path`` is not a directory or not
        inside a git work tree, or the git command fails.
    """
    if not Path(repo_path).is_dir():
        raise WorktreeError(f"path is not a directory: {repo_path}")
    result = _run_git(
        ["worktree", "list", "--porcelain"],
        cwd=repo_path,
        timeout=None if deadline is None else _list_timeout(deadline, _GIT_TIMEOUT_S),
        lossy_utf8=lossy_utf8,
    )
    if result.returncode != 0:
        if any(
            line.startswith("fatal: not a git repository") for line in result.stderr.splitlines()
        ):
            raise WorktreeError(f"not a git repository: {repo_path}")
        raise _git_error("git worktree list failed", result)
    for line in result.stdout.splitlines():
        # Porcelain format: the first record's ``worktree <path>`` line is
        # the main work tree; linked worktrees follow.
        if line.startswith("worktree "):
            return line[len("worktree ") :].strip()
    raise WorktreeError(f"could not resolve main work tree for {repo_path}")


@dataclass
class WorktreeInfo:
    """One entry from ``git worktree list``.

    :param path: Absolute worktree directory, e.g.
        ``"/Users/alice/myrepo-worktrees/feature-login"``.
    :param branch: Checked-out branch without the ``refs/heads/``
        prefix, e.g. ``"feature/login"``. ``None`` when the worktree
        is in detached-HEAD state.
    :param is_main: ``True`` for the repository's main work tree (the
        first ``git worktree list`` record), ``False`` for linked
        worktrees.
    :param detached: ``True`` when the worktree has a detached HEAD
        (no branch checked out).
    :param updated_at: Unix epoch seconds of the checked-out HEAD commit, or
        ``None`` when the commit timestamp cannot be resolved.
    """

    path: str
    branch: str | None
    is_main: bool
    detached: bool
    updated_at: int | None = None
    ahead: int | None = None
    behind: int | None = None
    upstream: str | None = None
    upstream_kind: str | None = None
    dirty: int | None = None
    last_commit_subject: str | None = None
    status_state: str = "not_requested"


def _is_registered_checkout(tree: WorktreeInfo, rev_parse_output: str, common_dir: str) -> bool:
    """Check that ``tree.path`` still holds the checkout this repository registered.

    :param rev_parse_output: ``--show-toplevel --git-common-dir --git-dir`` lines.
    :param common_dir: Real path of the listed repository's common git directory.
    """
    lines = rev_parse_output.splitlines()
    if len(lines) != 3:
        return False
    # git prints the common and git directories relative to its cwd.
    top, common, git_dir = (os.path.realpath(os.path.join(tree.path, line)) for line in lines)
    if top != os.path.realpath(tree.path) or common != common_dir:
        return False
    if tree.is_main:
        return git_dir == common_dir
    if os.path.dirname(git_dir) != os.path.join(common_dir, "worktrees"):
        return False
    # The entry's ``gitdir`` file names the ``.git`` of the checkout it belongs to.
    registered = Path(git_dir, "gitdir").read_text(errors="surrogateescape").rstrip("\n")
    return os.path.dirname(os.path.realpath(os.path.join(git_dir, registered))) == top


def _stat_sig(path: str) -> tuple[int, int, int] | None:
    try:
        st = os.stat(path)
    except OSError:
        return None
    return (st.st_mtime_ns, st.st_size, st.st_ino)


def _read_small_text(path: str) -> str | None:
    try:
        return Path(path).read_text(encoding="utf-8", errors="surrogateescape").strip()
    except OSError:
        return None


def _resolve_worktree_git_dir(worktree_path: str) -> str | None:
    dot_git = os.path.join(worktree_path, ".git")
    try:
        if os.path.isdir(dot_git):
            return os.path.realpath(dot_git)
        if os.path.isfile(dot_git):
            raw = _read_small_text(dot_git)
            if raw is None or not raw.startswith("gitdir:"):
                return None
            target = raw[len("gitdir:") :].strip()
            return os.path.realpath(os.path.join(worktree_path, target))
    except OSError:
        return None
    return None


def _worktree_status_fingerprint(tree: WorktreeInfo, common_dir: str) -> tuple[object, ...] | None:
    git_dir = _resolve_worktree_git_dir(tree.path)
    if git_dir is None:
        return None
    head_raw = _read_small_text(os.path.join(git_dir, "HEAD"))
    if head_raw is None:
        return None
    head_ref_target: str | None = None
    if head_raw.startswith("ref:"):
        ref_name = head_raw[len("ref:") :].strip()
        head_ref_target = _read_small_text(os.path.join(git_dir, ref_name))
        if head_ref_target is None:
            head_ref_target = _read_small_text(os.path.join(common_dir, ref_name))
    return (
        common_dir,
        git_dir,
        tree.is_main,
        tree.branch,
        tree.detached,
        head_raw,
        head_ref_target,
        _stat_sig(os.path.join(common_dir, "packed-refs")),
        _stat_sig(os.path.join(common_dir, "config")),
        _stat_sig(os.path.join(git_dir, "index")),
        _stat_sig(tree.path),
    )


def _apply_status_fields(tree: WorktreeInfo, fields: _StatusFields) -> WorktreeInfo:
    return replace(
        tree,
        ahead=fields.ahead,
        behind=fields.behind,
        upstream=fields.upstream,
        upstream_kind=fields.upstream_kind,
        dirty=fields.dirty,
        last_commit_subject=fields.last_commit_subject,
        status_state=fields.status_state,
    )


def _extract_status_fields(tree: WorktreeInfo) -> _StatusFields:
    return _StatusFields(
        ahead=tree.ahead,
        behind=tree.behind,
        upstream=tree.upstream,
        upstream_kind=tree.upstream_kind,
        dirty=tree.dirty,
        last_commit_subject=tree.last_commit_subject,
        status_state=tree.status_state,
    )


def _get_cached_status(
    cache_key: str, fingerprint: tuple[object, ...] | None
) -> _StatusFields | None:
    if fingerprint is None:
        return None
    now = time.monotonic()
    with _STATUS_CACHE_LOCK:
        entry = _STATUS_CACHE.get(cache_key)
        if entry is None:
            return None
        age = now - entry.fetched_at
        if entry.fingerprint != fingerprint or age < 0 or age >= _STATUS_CACHE_TTL_S:
            return None
        return entry.fields


def _store_cached_status(
    cache_key: str, fingerprint: tuple[object, ...] | None, fields: _StatusFields
) -> None:
    if fingerprint is None or fields.status_state != "ready":
        return
    now = time.monotonic()
    with _STATUS_CACHE_LOCK:
        if len(_STATUS_CACHE) > 256:
            expired = [
                key
                for key, entry in _STATUS_CACHE.items()
                if (now - entry.fetched_at) < 0 or (now - entry.fetched_at) >= _STATUS_CACHE_TTL_S
            ]
            for key in expired:
                del _STATUS_CACHE[key]
        _STATUS_CACHE[cache_key] = _CachedStatus(
            fingerprint=fingerprint, fetched_at=now, fields=fields
        )


def _has_untracked_directory(untracked_lines: list[str]) -> bool:
    """Return True if any porcelain-v2 ``? `` entry is a collapsed directory."""
    for line in untracked_lines:
        path = line[2:]
        if path.endswith("/") or (len(path) >= 2 and path.startswith('"') and path.endswith('/"')):
            return True
    return False


def _count_untracked_files(cwd: str, *, deadline: float, limit: int | None = None) -> int | None:
    """Count untracked, unignored files up to ``limit`` without buffering all paths."""
    cap = _UNTRACKED_FILE_COUNT_LIMIT if limit is None else limit
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise WorktreeError("worktree status budget exhausted")
    timeout = min(_STATUS_CALL_TIMEOUT_S, remaining)
    cmd, env = _git_command_and_env(["ls-files", "--others", "--exclude-standard", "-z"])
    timed_out = threading.Event()
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )

    def kill_on_timeout() -> None:
        timed_out.set()
        with contextlib.suppress(OSError):
            proc.kill()

    timer = threading.Timer(timeout, kill_on_timeout)
    timer.daemon = True
    timer.start()
    count = 0
    capped = False
    try:
        assert proc.stdout is not None
        while True:
            chunk = proc.stdout.read(8192)
            if not chunk:
                break
            count += chunk.count(b"\0")
            if count >= cap:
                count = cap
                capped = True
                break
    finally:
        timer.cancel()
        if proc.stdout is not None:
            proc.stdout.close()
        if capped and proc.poll() is None:
            with contextlib.suppress(OSError):
                proc.kill()
        proc.wait()
    if timed_out.is_set():
        raise WorktreeError(f"git command timed out after {timeout:.0f}s")
    if capped:
        return count
    if proc.returncode != 0:
        return None
    return count


def _populate_worktree_status(
    tree: WorktreeInfo, deadline: float, common_dir: str
) -> WorktreeInfo:
    """Collect status in a private copy, bounded by the listing deadline."""
    token: Token[bool] | None = None
    acquired = False
    try:
        cache_key = os.path.realpath(tree.path)
        fingerprint = _worktree_status_fingerprint(tree, common_dir)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return tree
        cached = _get_cached_status(cache_key, fingerprint)
        if cached is not None:
            return _apply_status_fields(tree, cached)

        if not _STATUS_SEMAPHORE.acquire(timeout=remaining):
            return tree
        acquired = True
        token = _LOW_PRIORITY_GIT.set(True)
        # Re-check after waiting for a slot in case another scan just filled it.
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return tree
        cached = _get_cached_status(cache_key, fingerprint)
        if cached is not None:
            return _apply_status_fields(tree, cached)

        result_tree = replace(tree)

        def run(args: list[str]) -> subprocess.CompletedProcess[str]:
            remaining_inner = deadline - time.monotonic()
            if remaining_inner <= 0:
                raise WorktreeError("worktree status budget exhausted")
            return _run_git(
                ["-c", "i18n.logOutputEncoding=UTF-8", *args],
                cwd=tree.path,
                timeout=min(_STATUS_CALL_TIMEOUT_S, remaining_inner),
                lossy_utf8=True,
            )

        identity = run(["rev-parse", "--show-toplevel", "--git-common-dir", "--git-dir"])
        if identity.returncode != 0 or not _is_registered_checkout(
            tree, identity.stdout, common_dir
        ):
            return tree
        result = run(["status", "--porcelain=v2", "--branch", "--untracked-files=normal"])
        if result.returncode != 0:
            return tree
        lines = result.stdout.splitlines()
        tracked_dirty = sum(line.startswith(("1 ", "2 ", "u ")) for line in lines)
        untracked_lines = [line for line in lines if line.startswith("? ")]
        if _has_untracked_directory(untracked_lines):
            untracked_count = _count_untracked_files(tree.path, deadline=deadline)
            if untracked_count is None:
                return tree
        else:
            untracked_count = len(untracked_lines)
        result_tree.dirty = tracked_dirty + untracked_count
        for line in lines:
            if line.startswith("# branch.upstream "):
                result_tree.upstream = line[len("# branch.upstream ") :]
                result_tree.upstream_kind = "tracking"
            elif line.startswith("# branch.ab "):
                match = re.fullmatch(r"# branch\.ab \+(\d+) -(\d+)", line)
                if match:
                    result_tree.ahead, result_tree.behind = map(int, match.groups())
        if result_tree.upstream is None:
            for base, ref in (
                ("origin/HEAD", "refs/remotes/origin/HEAD"),
                ("origin/main", "refs/remotes/origin/main"),
                ("main", "refs/heads/main"),
            ):
                probe = run(["rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"])
                if probe.returncode == 0:
                    result_tree.upstream, result_tree.upstream_kind = base, "base"
                    counts = run(["rev-list", "--left-right", "--count", f"{ref}...HEAD"])
                    if counts.returncode == 0:
                        parts = counts.stdout.split()
                        if len(parts) == 2 and all(part.isdigit() for part in parts):
                            result_tree.behind, result_tree.ahead = map(int, parts)
                    break
        subject = run(["log", "-1", "--format=%s"])
        if subject.returncode == 0:
            result_tree.last_commit_subject = subject.stdout.rstrip("\n")
        result_tree.status_state = "ready"
        _store_cached_status(cache_key, fingerprint, _extract_status_fields(result_tree))
        return result_tree
    except Exception:
        _logger.debug("Could not collect worktree status for %s", tree.path, exc_info=True)
        return tree
    finally:
        if token is not None:
            _LOW_PRIORITY_GIT.reset(token)
        if acquired:
            _STATUS_SEMAPHORE.release()


def _commit_updated_ats(
    repo_root: str, heads: list[str | None], *, deadline: float, lossy_utf8: bool
) -> dict[str, int]:
    """Return checked-out commit timestamps with one bounded local git call."""
    unique_heads = list(dict.fromkeys(head for head in heads if head is not None))
    if not unique_heads:
        return {}
    try:
        result = _run_git(
            ["log", "--no-walk=unsorted", "--format=%H%x00%ct", *unique_heads, "--"],
            cwd=repo_root,
            timeout=_list_timeout(deadline, _GIT_TIMEOUT_S),
            lossy_utf8=lossy_utf8,
        )
    except WorktreeError:
        # Timestamps are optional: running out of time must not lose the list.
        _logger.debug("Could not read worktree commit times in %s", repo_root, exc_info=True)
        return {}
    if result.returncode != 0:
        return {}
    timestamps: dict[str, int] = {}
    for line in result.stdout.splitlines():
        head, separator, raw_timestamp = line.partition("\0")
        if separator == "":
            continue
        try:
            timestamps[head] = int(raw_timestamp)
        except ValueError:
            continue
    return timestamps


def list_worktrees(
    *, repo_path: str, for_cleanup: bool = False, with_status: bool = False
) -> list[WorktreeInfo]:
    """List the git worktrees of the repository containing ``repo_path``.

    All git calls share one :data:`_LIST_BUDGET_S` deadline.

    Resolves the main work tree first (so a linked worktree resolves the
    same list as the main checkout), then parses
    ``git worktree list --porcelain``. The first record is always the
    main work tree; the rest are linked worktrees.

    :param repo_path: Absolute path inside a git repository — the
        directory the user picked, e.g. ``"/Users/alice/myrepo"``.
        If removed or replaced by a file, resolve from a surviving parent.
    :param for_cleanup: Recover a stored canonical workspace without following
        replacement symlinks. The caller must verify the recorded cleanup root.
    :param with_status: Include per-worktree divergence, changes, and commit subject.
    :returns: One :class:`WorktreeInfo` per worktree, main first.
    :raises WorktreeError: If ``repo_path`` is not a directory or not
        inside a git work tree, or if ``git worktree list`` fails or times out.
    """
    # Another worktree's non-UTF-8 branch name must not fail a cleanup listing.
    token = _GIT_DECODE_ERRORS.set("replace" if for_cleanup else None)
    try:
        return _list_worktrees(
            repo_path=repo_path, for_cleanup=for_cleanup, with_status=with_status
        )
    finally:
        _GIT_DECODE_ERRORS.reset(token)


def _list_worktrees(*, repo_path: str, for_cleanup: bool, with_status: bool) -> list[WorktreeInfo]:
    deadline = time.monotonic() + _LIST_BUDGET_S
    search_path = Path(repo_path)
    # Picker paths may use symlinks; stored cleanup paths were already canonicalized.
    if for_cleanup:
        for ancestor in reversed((search_path, *search_path.parents)):
            if ancestor.is_symlink():
                search_path = ancestor.parent
                break
    while not search_path.is_dir() and search_path.parent != search_path:
        search_path = search_path.parent
    # Only a status listing decodes lossily; create's lookup stays strict.
    repo_root = _main_work_tree(str(search_path), deadline=deadline, lossy_utf8=with_status)
    result = _run_git(
        ["worktree", "list", "--porcelain"],
        cwd=repo_root,
        timeout=_list_timeout(deadline, _GIT_TIMEOUT_S),
        lossy_utf8=with_status,
    )
    if result.returncode != 0:
        raise _git_error("git worktree list failed", result)

    records: list[tuple[str, str | None, bool, str | None]] = []
    path: str | None = None
    branch: str | None = None
    head: str | None = None
    detached = False
    for line in result.stdout.splitlines():
        if line.startswith("worktree "):
            path = line[len("worktree ") :].strip()
            branch = None
            head = None
            detached = False
        elif line.startswith("HEAD "):
            head = line[len("HEAD ") :].strip()
        elif line.startswith("branch "):
            ref = line[len("branch ") :].strip()
            branch = ref[len("refs/heads/") :] if ref.startswith("refs/heads/") else ref
        elif line == "detached":
            detached = True
        elif line == "" and path is not None:
            # Blank line terminates a record.
            records.append((path, branch, detached, head))
            path = None
    # The porcelain output may omit a trailing blank line for the last record.
    if path is not None:
        records.append((path, branch, detached, head))
    updated_ats = _commit_updated_ats(
        repo_root,
        [record[3] for record in records],
        deadline=deadline,
        lossy_utf8=with_status,
    )
    trees = [
        WorktreeInfo(
            path=worktree_path,
            branch=worktree_branch,
            is_main=index == 0,
            detached=worktree_detached,
            updated_at=updated_ats.get(worktree_head) if worktree_head is not None else None,
        )
        for index, (worktree_path, worktree_branch, worktree_detached, worktree_head) in enumerate(
            records
        )
    ]
    if with_status:
        for tree in trees:
            tree.status_state = "error"
        _add_worktree_statuses(trees, repo_root=repo_root, deadline=deadline)
    return trees


def _add_worktree_statuses(trees: list[WorktreeInfo], *, repo_root: str, deadline: float) -> None:
    """Fill in status for the trees that finish before the budget runs out.

    :param trees: Listed worktrees, updated in place.
    :param repo_root: Main work tree of the listed repository.
    :param deadline: The listing's overall deadline.
    """
    try:
        common = _run_git(
            ["rev-parse", "--git-common-dir"],
            cwd=repo_root,
            timeout=_list_timeout(deadline, _STATUS_CALL_TIMEOUT_S),
            lossy_utf8=True,
        )
    except WorktreeError:
        _logger.debug("Could not resolve the git directory of %s", repo_root, exc_info=True)
        return
    budget = min(_STATUS_BUDGET_S, deadline - time.monotonic())
    if common.returncode != 0 or budget <= 0:
        return
    common_dir = os.path.realpath(os.path.join(repo_root, common.stdout.rstrip("\n")))

    # Coalesce concurrent listings of the same repository into one scan.
    with _INFLIGHT_LOCK:
        flight = _INFLIGHT_REPO_SCANS.get(common_dir)
        is_leader = flight is None
        if is_leader:
            flight = _InflightRepoScan()
            _INFLIGHT_REPO_SCANS[common_dir] = flight
    assert flight is not None

    if not is_leader:
        if not flight.done.wait(timeout=budget):
            return
        for index, tree in enumerate(trees):
            scanned = flight.results.get(os.path.realpath(tree.path))
            if scanned is not None and scanned.status_state == "ready":
                trees[index] = _apply_status_fields(tree, _extract_status_fields(scanned))
        return

    try:
        # Run fingerprint lookups inside workers so a slow filesystem check stays within deadline.
        status_deadline = time.monotonic() + budget
        executor = ThreadPoolExecutor(max_workers=_MAX_CONCURRENT_STATUS_SCANS)
        try:
            futures = {
                executor.submit(
                    _populate_worktree_status, tree, status_deadline, common_dir
                ): index
                for index, tree in enumerate(trees)
            }
            done, _ = wait(futures, timeout=budget)
            for future in done:
                try:
                    updated = future.result()
                    index = futures[future]
                    trees[index] = updated
                    if updated.status_state == "ready":
                        flight.results[os.path.realpath(updated.path)] = updated
                except Exception:
                    _logger.debug("Could not collect worktree status", exc_info=True)
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
    finally:
        with _INFLIGHT_LOCK:
            if _INFLIGHT_REPO_SCANS.get(common_dir) is flight:
                del _INFLIGHT_REPO_SCANS[common_dir]
        flight.done.set()


def _local_branch_exists(repo_root: str, branch_name: str) -> bool:
    """Return whether a local branch already exists in the repo.

    :param repo_root: Absolute repo work-tree root, e.g.
        ``"/Users/alice/myrepo"``.
    :param branch_name: Branch name to check, e.g. ``"feature/login"``.
    :returns: ``True`` if ``refs/heads/<branch_name>`` resolves.
    """
    return (
        _run_git(
            ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch_name}"],
            cwd=repo_root,
        ).returncode
        == 0
    )


def _resolve_worktree_path(repo_root: str, branch_name: str) -> Path:
    """Compute a collision-free sibling worktree directory path.

    Places the worktree at
    ``<parent-of-repo-root>/<repo-name>-worktrees/<sanitized-branch>``,
    appending a numeric suffix if that path already exists on disk.

    :param repo_root: Absolute repo work-tree root, e.g.
        ``"/Users/alice/myrepo"``.
    :param branch_name: Validated branch name, e.g.
        ``"feature/login"``.
    :returns: A path that does not yet exist, e.g.
        ``Path("/Users/alice/myrepo-worktrees/feature-login")``.
    :raises WorktreeError: If no free path is found within
        :data:`_MAX_DIR_COLLISION_SUFFIX` attempts.
    """
    root = Path(repo_root)
    base_dir = root.parent / f"{root.name}-worktrees"
    dirname = _sanitize_dirname(branch_name)
    candidate = base_dir / dirname
    if not candidate.exists():
        return candidate
    for suffix in range(2, _MAX_DIR_COLLISION_SUFFIX + 1):
        candidate = base_dir / f"{dirname}-{suffix}"
        if not candidate.exists():
            return candidate
    raise WorktreeError(
        f"could not find a free worktree directory under {base_dir} "
        f"after {_MAX_DIR_COLLISION_SUFFIX} attempts"
    )


def _ensure_base_resolvable(
    repo_root: str, base_branch: str, *, deadline: float, budget_s: float
) -> None:
    """Make ``base_branch`` resolvable, fetching once if needed.

    If the base ref doesn't resolve locally (e.g. a remote-tracking
    branch not yet fetched), attempt a single ``git fetch`` and
    re-check. A fetch failure (offline) is not fatal on its own — the
    subsequent re-check produces the user-facing error.

    :param repo_root: Absolute repo work-tree root, e.g.
        ``"/Users/alice/myrepo"``.
    :param base_branch: Base ref the user requested, e.g. ``"main"``
        or ``"origin/main"``.
    :param deadline: :func:`time.monotonic` end of the create budget,
        which bounds the size-scaling ``git fetch``.
    :param budget_s: The whole create budget, named in a timeout error.
    :raises WorktreeError: If the base ref cannot be resolved even
        after a fetch attempt.
    """
    # --end-of-options forces git to treat the user-supplied base_branch as a
    # rev, never an option, so a value like "--exec-path" can't inject a git
    # flag (argv-only, no shell). Note: a bare "--" would not work here — git
    # rev-parse treats args after "--" as pathspecs, not revs.
    if (
        _run_git(
            ["rev-parse", "--verify", "--quiet", "--end-of-options", base_branch], cwd=repo_root
        ).returncode
        == 0
    ):
        return
    # Best-effort fetch from the default remote, then re-verify.
    _run_git_within_budget(["fetch"], cwd=repo_root, deadline=deadline, budget_s=budget_s)
    if (
        _run_git(
            ["rev-parse", "--verify", "--quiet", "--end-of-options", base_branch], cwd=repo_root
        ).returncode
        != 0
    ):
        raise WorktreeError(f"base branch does not exist: {base_branch}")


@dataclass
class CreatedWorktree:
    """Result of a successful worktree creation.

    :param worktree_path: Absolute path of the created worktree
        directory, e.g.
        ``"/Users/alice/myrepo-worktrees/feature-login"``.
    :param branch: The branch checked out in the worktree, e.g.
        ``"feature/login"``.
    :param workspace: Selected directory relocated into the new worktree.
    """

    worktree_path: str
    branch: str
    workspace: str


def create_worktree(
    *,
    repo_path: str,
    branch_name: str,
    base_branch: str | None = None,
    existing_branch: bool = False,
    timeout_s: float | None = None,
) -> CreatedWorktree:
    """Create a git worktree with a new — or existing — branch checked out.

    Resolves the repo root, picks a collision-free sibling directory,
    and runs ``git worktree add -b`` (fetching once if ``base_branch``
    isn't locally resolvable). With ``existing_branch`` the branch must
    already exist and not be checked out in any live worktree; stale
    registrations (a worktree whose directory was deleted from disk)
    are pruned first, and the branch is checked out without ``-b`` —
    the recreate path for a deleted worktree.

    :param repo_path: Absolute path inside the source repo — the
        directory the user picked, e.g. ``"/Users/alice/myrepo"``.
    :param branch_name: New branch to create and check out, e.g.
        ``"feature/login"``. With ``existing_branch``, the pre-existing
        branch to check out instead.
    :param base_branch: Optional base ref, e.g. ``"main"``. ``None``
        branches from the repo's current ``HEAD``. Invalid with
        ``existing_branch`` (an existing branch has no base to fork).
    :param existing_branch: When ``True``, check out the pre-existing
        ``branch_name`` into a fresh worktree instead of creating a new
        branch.
    :param timeout_s: Seconds the whole create may take. Fetch,
        ``worktree add`` and ``checkout`` share what remains of it;
        metadata commands keep their own short bound within it. When a failed
        pinned checkout may need rolling back, those commands stop early
        so the rollback also finishes within ``timeout_s``. ``None`` uses
        :data:`WORKTREE_CREATE_BUDGET_S`.
    :returns: The worktree root, branch, and relocated selected directory.
    :raises WorktreeError: If the branch name is invalid, the path is
        not a git repo, the base ref can't be resolved, or
        ``git worktree add`` fails (e.g. the branch already exists in
        create mode, is missing or still checked out in
        existing-branch mode).
    """
    budget_s = WORKTREE_CREATE_BUDGET_S if timeout_s is None else timeout_s
    deadline = time.monotonic() + budget_s
    token = _CREATE_DEADLINE.set((deadline, budget_s))
    try:
        return _create_worktree(
            repo_path=repo_path,
            branch_name=branch_name,
            base_branch=base_branch,
            existing_branch=existing_branch,
            deadline=deadline,
            budget_s=budget_s,
        )
    finally:
        _CREATE_DEADLINE.reset(token)


def _create_worktree(
    *,
    repo_path: str,
    branch_name: str,
    base_branch: str | None,
    existing_branch: bool,
    deadline: float,
    budget_s: float,
) -> CreatedWorktree:
    """Do :func:`create_worktree`'s work against its deadline.

    :param deadline: :func:`time.monotonic` value by which the create must return.
    :param budget_s: The whole budget, named in a timeout error.
    """
    validate_branch_name(branch_name)
    if existing_branch and base_branch is not None:
        raise WorktreeError("base_branch cannot be set when checking out an existing branch")
    # Always create the worktree off the MAIN work tree, even when
    # ``repo_path`` is itself a linked worktree (e.g. the fork-resume
    # picker prefilled a worktree as the source). Otherwise the new
    # worktree would nest under the picked worktree
    # (``…/feature-worktrees/<branch>``); resolving to the main repo keeps
    # all worktrees as siblings (``…/myrepo-worktrees/<branch>``).
    repo_root = _main_work_tree(repo_path)
    prefix = _run_git(["rev-parse", "--show-prefix"], cwd=repo_path)
    if prefix.returncode != 0:
        raise _git_error("could not resolve selected repository directory", prefix)
    relative_directory = prefix.stdout.rstrip("\n")
    if existing_branch:
        if not _local_branch_exists(repo_root, branch_name):
            raise WorktreeError(
                f"branch {branch_name!r} does not exist; cannot recreate its worktree"
            )
        # A deleted worktree directory leaves a stale registration that
        # keeps the branch "in use" — prune it so the add below can
        # check the branch out again. Prune only drops registrations
        # whose directories are gone; live worktrees are untouched.
        _run_git(["worktree", "prune"], cwd=repo_root)
        live = next(
            (wt for wt in list_worktrees(repo_path=repo_root) if wt.branch == branch_name),
            None,
        )
        if live is not None:
            raise WorktreeError(
                f"branch {branch_name!r} is already checked out at {live.path}; "
                "remove that worktree first or choose a different branch name"
            )
    # Friendly pre-check before git's raw "branch already exists" error.
    # We don't reuse the existing worktree: two sessions sharing one
    # working tree would clobber each other (designs/SESSION_GIT_WORKTREE.md).
    elif _local_branch_exists(repo_root, branch_name):
        raise WorktreeError(
            f"a branch named {branch_name!r} already exists; choose a different branch name"
        )
    # A pinned checkout (see below) is rolled back if it fails, inside the same budget.
    work_deadline = deadline
    if relative_directory:
        work_deadline -= min(_GIT_TIMEOUT_S, budget_s * _ROLLBACK_RESERVE_FRACTION)
        _CREATE_DEADLINE.set((work_deadline, budget_s))
    if base_branch is not None:
        _ensure_base_resolvable(repo_path, base_branch, deadline=work_deadline, budget_s=budget_s)
    validated_commit: str | None = None
    if relative_directory:
        revision = f"refs/heads/{branch_name}" if existing_branch else (base_branch or "HEAD")
        resolved = _run_git(
            ["rev-parse", "--verify", "--end-of-options", f"{revision}^{{commit}}"], cwd=repo_path
        )
        if resolved.returncode != 0:
            raise _git_error("could not resolve worktree revision", resolved)
        validated_commit = resolved.stdout.strip()
        directory = _run_git(
            ["cat-file", "-t", f"{validated_commit}:{relative_directory.rstrip('/')}"],
            cwd=repo_root,
        )
        if directory.returncode != 0:
            raise WorktreeError(
                f"selected directory {relative_directory!r} does not exist in {revision!r}; "
                "choose another directory or base branch"
            )
        if directory.stdout.strip() != "tree":
            raise WorktreeError(
                f"selected path {relative_directory!r} is not a directory in {revision!r}; "
                "choose another directory or base branch"
            )
    worktree_path = _resolve_worktree_path(repo_root, branch_name)
    worktree_path.parent.mkdir(parents=True, exist_ok=True)

    if existing_branch:
        # --end-of-options: treat the branch as a rev, never a git flag
        # (argv-only, no shell). No ``-b`` — the branch already exists.
        add_args = ["worktree", "add", str(worktree_path), "--end-of-options", branch_name]
    else:
        add_args = ["worktree", "add", "-b", branch_name, str(worktree_path)]
        if validated_commit is not None:
            # Let Git set up tracking from the requested ref before checking out the pinned commit.
            add_args.insert(2, "--no-checkout")
        if base_branch is not None:
            add_args += ["--end-of-options", base_branch]
    # Resolve HEAD in the selected checkout; placement still uses the main repository.
    result = _run_git_within_budget(
        add_args, cwd=repo_path, deadline=work_deadline, budget_s=budget_s
    )
    if result.returncode != 0:
        raise _git_error("git worktree add failed", result)
    if validated_commit is not None:
        try:
            if existing_branch:
                checked_out = _run_git(["rev-parse", "--verify", "HEAD"], cwd=str(worktree_path))
                if checked_out.returncode != 0:
                    raise _git_error("could not verify worktree revision", checked_out)
                if checked_out.stdout.strip() != validated_commit:
                    raise WorktreeError(
                        f"branch {branch_name!r} changed during worktree creation; retry"
                    )
            else:
                # This request owns the new branch and its not-yet-populated checkout.
                checkout = _run_git_within_budget(
                    ["checkout", "--force", "-B", branch_name, validated_commit],
                    cwd=str(worktree_path),
                    deadline=work_deadline,
                    budget_s=budget_s,
                )
                if checkout.returncode != 0:
                    raise _git_error("could not check out validated worktree revision", checkout)
        except WorktreeError:
            # The rollback may use the reserve kept back from the work above.
            _CREATE_DEADLINE.set((deadline, budget_s))
            try:
                remove_worktree(
                    worktree_path=str(worktree_path),
                    branch=branch_name,
                    delete_branch=not existing_branch,
                    deadline=deadline,
                )
            except WorktreeError:
                _logger.warning("Could not roll back worktree %s", worktree_path, exc_info=True)
            raise
    return CreatedWorktree(
        worktree_path=str(worktree_path),
        branch=branch_name,
        workspace=str(worktree_path / relative_directory),
    )


def _main_repo_for_worktree(worktree_path: str, *, timeout: float | None = None) -> str:
    """Find the main repository work tree for a linked worktree.

    Uses ``git rev-parse --git-common-dir`` (which points at the
    shared ``.git`` of the main work tree) and returns that directory's
    parent. Run from inside the worktree so the relative result
    resolves correctly.

    :param worktree_path: Absolute path of a linked worktree, e.g.
        ``"/Users/alice/myrepo-worktrees/feature-login"``.
    :param timeout: Bound for the git call; ``None`` uses :data:`_GIT_TIMEOUT_S`.
    :returns: Absolute path of the main repo work tree, e.g.
        ``"/Users/alice/myrepo"``.
    :raises WorktreeError: If ``worktree_path`` is missing or not part
        of a git repository.
    """
    if not Path(worktree_path).exists():
        raise WorktreeError(f"worktree path does not exist: {worktree_path}")
    result = _run_git(["rev-parse", "--git-common-dir"], cwd=worktree_path, timeout=timeout)
    if result.returncode != 0:
        raise WorktreeError(f"not a git worktree: {worktree_path}")
    common_dir = Path(result.stdout.strip())
    if not common_dir.is_absolute():
        common_dir = (Path(worktree_path) / common_dir).resolve()
    return str(common_dir.parent)


def _git_output(cwd: str, *args: str) -> str:
    """Return a git command's stdout, raising :class:`WorktreeError` on failure."""
    result = _run_git(list(args), cwd=cwd, timeout=_GIT_TIMEOUT_S)
    if result.returncode != 0:
        raise _git_error("could not inspect worktree", result)
    return result.stdout


def _hidden_edit_count(worktree_path: str) -> int:
    """Count assume-unchanged/skip-worktree files that differ from the index."""
    # Paths are passed back to git, so their raw bytes must survive decoding.
    token = _GIT_DECODE_ERRORS.set("surrogateescape")
    try:
        flagged = {
            entry[2:]: entry[0]
            for entry in _git_output(worktree_path, "ls-files", "-v", "-z").split("\0")
            if entry and (entry[0].islower() or entry[0] == "S")
        }
        if not flagged:
            return 0
        count = 0
        for entry in _git_output(worktree_path, "ls-files", "-s", "-z").split("\0"):
            metadata, _, name = entry.partition("\t")
            if name not in flagged:
                continue
            mode, blob, _stage = metadata.split()
            path = Path(worktree_path) / name
            if not os.path.lexists(path):
                # A skip-worktree file is normally absent (sparse checkout).
                count += flagged[name].upper() != "S"
            elif mode == "120000" and path.is_symlink():
                count += os.readlink(path) != _git_output(worktree_path, "cat-file", "blob", blob)
            elif mode.startswith("100") and path.is_file() and not path.is_symlink():
                count += _git_output(worktree_path, "hash-object", "--", name).strip() != blob
            else:
                count += 1
        return count
    finally:
        _GIT_DECODE_ERRORS.reset(token)


def _commits_lost_with_worktree(worktree_path: str) -> set[str]:
    """Return commits only this worktree's HEAD reflog still reaches."""
    logged = list(
        dict.fromkeys(_git_output(worktree_path, "rev-list", "--walk-reflogs", "HEAD").split())
    )
    # Per-worktree refs are deleted with the worktree, so they do not keep a commit.
    other_refs = [
        "--exclude=refs/worktree/*",
        "--exclude=refs/bisect/*",
        "--exclude=refs/rewritten/*",
        "--glob=refs/*",
    ]
    lost: set[str] = set()
    for start in range(0, len(logged), 1000):
        chunk = logged[start : start + 1000]
        lost.update(_git_output(worktree_path, "rev-list", *chunk, "--not", *other_refs).split())
    return lost


def worktree_removal_risks(worktree_path: str) -> dict[str, int | str | None]:
    """Count the changes and commits that removing a worktree could lose.

    ``unpushed`` covers HEAD's commits absent from remote refs, plus commits
    that only the worktree's HEAD reflog still reaches.
    """
    token = _GIT_DECODE_ERRORS.set("replace")
    try:
        status = _git_output(
            worktree_path,
            "-c",
            "status.showUntrackedFiles=all",
            "status",
            "--porcelain",
            "--untracked-files=all",
            "--ignored=no",
        )
        unpushed = set(
            _git_output(worktree_path, "rev-list", "HEAD", "--not", "--remotes").split()
        )
        branch = _git_output(worktree_path, "rev-parse", "--abbrev-ref", "HEAD").strip()
        return {
            "dirty": len(status.splitlines()) + _hidden_edit_count(worktree_path),
            "unpushed": len(unpushed | _commits_lost_with_worktree(worktree_path)),
            "branch": None if branch == "HEAD" else branch,
        }
    finally:
        _GIT_DECODE_ERRORS.reset(token)


def _resolve_removable_worktree(
    worktree_path: str, *, deadline: float | None = None
) -> tuple[str, str]:
    """Return ``(main_repo, root)`` after checking the path is a worktree root."""

    def bound() -> float | None:
        return None if deadline is None else _rollback_timeout(deadline, _GIT_TIMEOUT_S)

    if not Path(worktree_path).exists():
        raise WorktreeError(f"worktree path does not exist: {worktree_path}")
    if not Path(worktree_path).is_dir():
        raise WorktreeError(f"worktree path is not a directory: {worktree_path}")
    main_repo = _main_repo_for_worktree(worktree_path, timeout=bound())
    root = _run_git(["rev-parse", "--show-toplevel"], cwd=worktree_path, timeout=bound())
    if root.returncode != 0:
        raise _git_error("could not resolve worktree root", root)
    if os.path.normcase(root.stdout.strip()) != os.path.normcase(os.path.abspath(worktree_path)):
        raise WorktreeNotRootError(f"path is not the expected worktree root: {worktree_path}")
    return main_repo, root.stdout.strip()


def _delete_branch(main_repo: str, branch: str, flag: str, *, timeout: float | None) -> None:
    """Delete ``branch``, reporting that its worktree is already gone on failure."""
    try:
        result = _run_git(
            ["branch", flag, "--end-of-options", branch], cwd=main_repo, timeout=timeout
        )
        if result.returncode != 0:
            raise _git_error("git branch deletion failed", result)
    except WorktreeError as exc:
        raise WorktreeBranchDeletionError(exc.message) from exc


def _safe_branch_delete_flag(main_repo: str, branch: str, worktree_path: str) -> str | None:
    """Pick how ``branch`` can be deleted without losing commits.

    :returns: ``"-d"`` when git would accept it, ``"-D"`` when git would refuse
        but a remote ref holds every commit, ``None`` when neither is true.
    :raises WorktreeError: If the branch is missing or checked out elsewhere.
    """
    ref = f"refs/heads/{branch}"
    if not _local_branch_exists(main_repo, branch):
        raise WorktreeError(f"git branch deletion failed: no local branch {branch!r}")
    holder = _git_output(main_repo, "for-each-ref", "--format=%(worktreepath)", ref).strip()
    if holder and os.path.realpath(holder) != os.path.realpath(worktree_path):
        raise WorktreeError(f"git branch deletion failed: {branch!r} is checked out at {holder}")
    upstream = _run_git(
        ["rev-parse", "--verify", "--quiet", f"{branch}@{{upstream}}"], cwd=main_repo
    )
    target = upstream.stdout.strip() if upstream.returncode == 0 else "HEAD"
    if _run_git(["merge-base", "--is-ancestor", ref, target], cwd=main_repo).returncode == 0:
        return "-d"
    if _git_output(main_repo, "rev-list", "--count", ref, "--not", "--remotes").strip() == "0":
        return "-D"
    return None


def _restore_quarantined_worktree(main_repo: str, quarantine: str, root: str) -> None:
    """Move a quarantined worktree back, never into or over new content."""
    try:
        if os.path.lexists(root):
            os.rmdir(root)  # Succeeds only for an empty directory.
        result = _run_git(["worktree", "move", quarantine, root], cwd=main_repo)
        if result.returncode != 0:
            raise _git_error("git worktree move failed", result)
    except (OSError, WorktreeError) as exc:
        raise WorktreeError(f"worktree kept at {quarantine}; could not restore {root}") from exc


def remove_worktree_if_safe(
    *,
    worktree_path: str,
    branch: str | None = None,
    delete_branch: bool = False,
) -> dict[str, int | str | None] | None:
    """Remove a worktree only if nothing would be lost.

    The directory is first renamed aside so nothing can write to its path
    between the risk check and the removal.

    :param worktree_path: Canonical absolute root of the worktree.
    :param branch: Branch to delete when ``delete_branch`` is ``True``.
    :param delete_branch: Delete ``branch`` if that cannot lose commits.
    :returns: ``None`` once removed, or the risk counts when the worktree and
        branch were kept.
    :raises WorktreeError: If git fails; the message names the quarantine path
        when the worktree could not be moved back.
    """
    token = _GIT_DECODE_ERRORS.set("replace")
    try:
        main_repo, root = _resolve_removable_worktree(worktree_path)
        quarantine_parent = Path(root).parent / _QUARANTINE_DIR_NAME
        quarantine_parent.mkdir(exist_ok=True)
        quarantine = str(quarantine_parent / f"{Path(root).name}-{secrets.token_hex(8)}")
        moved = _run_git(["worktree", "move", root, quarantine], cwd=main_repo)
        if moved.returncode != 0:
            raise _git_error("could not quarantine worktree", moved)
        removed = False
        flag: str | None = None
        try:
            risks = worktree_removal_risks(quarantine)
            if risks["dirty"] or risks["unpushed"]:
                return risks
            if delete_branch and branch is not None:
                flag = _safe_branch_delete_flag(main_repo, branch, quarantine)
                if flag is None:
                    count = _git_output(
                        main_repo,
                        "rev-list",
                        "--count",
                        f"refs/heads/{branch}",
                        "--not",
                        "--remotes",
                    )
                    return {"dirty": 0, "unpushed": int(count), "branch": branch}
            result = _run_git(
                ["-c", "status.showUntrackedFiles=all", "worktree", "remove", quarantine],
                cwd=main_repo,
            )
            if result.returncode != 0:
                risks = worktree_removal_risks(quarantine)
                if risks["dirty"] or risks["unpushed"]:
                    return risks
                raise _git_error("git worktree remove failed", result)
            removed = True
        finally:
            if not removed:
                _restore_quarantined_worktree(main_repo, quarantine, root)
        if flag is not None and branch is not None:
            _delete_branch(main_repo, branch, flag, timeout=_GIT_TIMEOUT_S)
        return None
    finally:
        _GIT_DECODE_ERRORS.reset(token)


def remove_worktree(
    *,
    worktree_path: str,
    branch: str | None = None,
    delete_branch: bool = False,
    deadline: float | None = None,
) -> None:
    """Forcibly remove a git worktree and optionally delete its branch.

    Removes the directory with ``--force``, then (if requested) deletes the
    branch with ``-D``, in that order since git refuses to delete a branch
    still checked out in a linked worktree. ``git worktree remove`` refuses
    to remove the main work tree. Use :func:`remove_worktree_if_safe` when
    unsaved work must be preserved.

    :param worktree_path: Canonical absolute root of the worktree to remove,
        e.g. ``"/Users/alice/myrepo-worktrees/feature-login"``.
    :param branch: Branch to delete when ``delete_branch`` is
        ``True``, e.g. ``"feature/login"``. ``None`` skips branch
        deletion.
    :param delete_branch: Delete ``branch`` after removing the worktree.
    :param deadline: :func:`time.monotonic` value by which a create's
        rollback must finish. ``git worktree remove`` may then use all the
        remaining time, which can outlast the metadata bound on a large
        worktree, and every other command keeps its own bound within it.
        ``None`` gives each command :data:`_GIT_TIMEOUT_S`.
    :raises WorktreeError: If the branch name or worktree path is invalid,
        a git command fails, or ``deadline`` passes.
    """

    def bound(cap: float | None) -> float | None:
        return None if deadline is None else _rollback_timeout(deadline, cap)

    if delete_branch and branch is not None:
        validate_branch_name(branch)

    token = _GIT_DECODE_ERRORS.set("replace")
    try:
        main_repo, root = _resolve_removable_worktree(worktree_path, deadline=deadline)
        remove_result = _run_git(
            ["worktree", "remove", "--force", "--", root], cwd=main_repo, timeout=bound(None)
        )
        if remove_result.returncode != 0:
            raise _git_error("git worktree remove failed", remove_result)
        if delete_branch and branch is not None:
            _delete_branch(main_repo, branch, "-D", timeout=bound(_GIT_TIMEOUT_S))
    finally:
        _GIT_DECODE_ERRORS.reset(token)
