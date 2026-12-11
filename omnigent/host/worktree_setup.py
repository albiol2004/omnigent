"""Copy files into, and run a setup script in, a freshly created git worktree.

Runs on the host after ``git worktree add``. The caller removes the worktree
when :func:`copy_into_worktree` or :func:`run_setup_script` raises. The same
runner executes a session's archive script before its worktree is removed.
"""

from __future__ import annotations

import contextlib
import glob
import os
import shutil
import signal
import subprocess
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any

from omnigent.host.git_worktree import (
    CreatedWorktree,
    WorktreeError,
    WorktreeNotRootError,
    _main_work_tree,
    _resolve_removable_worktree,
    remove_worktree,
)
from omnigent.inner._proc import kill_tree
from omnigent.session_env import MAX_ENV_VALUE_BYTES, usable_session_env

if TYPE_CHECKING:
    from omnigent.host.frames import HostCreateWorktreeFrame, HostRunArchiveScriptFrame

MAX_COPY_PATTERNS = 50
MAX_COPY_PATTERN_CHARS = 512
MAX_COPY_FILES = 1000
MAX_COPY_BYTES = 50 * 1024 * 1024
MAX_SETUP_BYTES = 64 * 1024
DEFAULT_SETUP_TIMEOUT_S = 300
MAX_SETUP_TIMEOUT_S = 1800
OUTPUT_TAIL_BYTES = 64 * 1024
# Shortest env value worth masking in script output.
_MIN_REDACTED_VALUE_CHARS = 4


class WorktreeSetupError(Exception):
    """A copy or setup step failed; ``message`` is safe to show the caller."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


@dataclass
class CopyResult:
    """Files copied into the worktree.

    :param copied: Repository-relative POSIX paths, sorted.
    :param skipped: Matches left alone (outside the repo, symlink escapes, existing files).
    """

    copied: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)


@dataclass
class SetupResult:
    """How the setup script ended.

    :param exit_code: Process exit code; ``None`` when it timed out.
    :param timed_out: Whether it was killed for exceeding its timeout.
    :param duration_s: Wall time.
    :param output_tail: Last :data:`OUTPUT_TAIL_BYTES` of combined stdout/stderr.
    """

    exit_code: int | None
    timed_out: bool
    duration_s: float
    output_tail: str


def copy_pattern_errors(patterns: Sequence[str]) -> list[str]:
    """Validate ``copy`` patterns without touching the filesystem.

    :param patterns: Globs relative to the repository root, e.g. ``[".env*"]``.
    :returns: One message per problem; empty when valid.
    """
    errors: list[str] = []
    if len(patterns) > MAX_COPY_PATTERNS:
        errors.append(f"copy may hold at most {MAX_COPY_PATTERNS} patterns")
    for pattern in patterns:
        parts = pattern.replace("\\", "/").split("/")
        if not pattern.strip() or len(pattern) > MAX_COPY_PATTERN_CHARS or "\x00" in pattern:
            errors.append("copy patterns must be 1-512 characters")
        elif (
            pattern.startswith(("/", "~"))
            or ".." in parts
            or (len(pattern) > 1 and pattern[1] == ":")
        ):
            errors.append(
                "copy patterns must be relative to the repository root and stay inside it"
            )
    return errors


def copy_into_worktree(
    repo_root: Path,
    worktree: Path,
    patterns: Sequence[str],
    *,
    max_files: int = MAX_COPY_FILES,
    max_bytes: int = MAX_COPY_BYTES,
) -> CopyResult:
    """Copy files matching ``patterns`` from the main checkout into the worktree.

    Only regular files whose real path stays inside ``repo_root`` are copied
    (a symlink to a file inside the repo is copied as a regular file). ``.git``
    is never read, directories are skipped, and a destination that already
    exists (a tracked file) is left alone.

    :param repo_root: Main checkout root.
    :param worktree: New worktree root.
    :param patterns: Globs relative to ``repo_root``; ``**`` recurses.
    :param max_files: Refuse when more files match.
    :param max_bytes: Refuse when the matches total more bytes.
    :returns: What was copied and what was skipped.
    :raises WorktreeSetupError: When a cap is exceeded or a copy fails.
    """
    real_root = repo_root.resolve()
    real_worktree = worktree.resolve()
    result = CopyResult()
    selected: dict[str, Path] = {}
    total_bytes = 0
    for pattern in patterns:
        for match in sorted(
            glob.glob(pattern, root_dir=repo_root, recursive=True, include_hidden=True)
        ):
            relative = Path(match)
            if relative.is_absolute() or ".git" in relative.parts:
                result.skipped.append(match)
                continue
            source = repo_root / relative
            resolved = source.resolve()
            if (
                not resolved.is_relative_to(real_root)
                or ".git" in resolved.relative_to(real_root).parts
            ):
                result.skipped.append(match)
                continue
            if not resolved.is_file():
                # A directory (or a dangling link): only files named by the pattern are copied.
                continue
            key = relative.as_posix()
            if key in selected:
                continue
            if (real_worktree / relative).exists() or (real_worktree / relative).is_symlink():
                result.skipped.append(match)
                continue
            if len(selected) + 1 > max_files:
                raise WorktreeSetupError(f"copy matches more than {max_files} files")
            total_bytes += resolved.stat().st_size
            if total_bytes > max_bytes:
                raise WorktreeSetupError(
                    f"copy matches more than {max_bytes // (1024 * 1024)} MiB"
                )
            selected[key] = resolved
    for key, resolved in selected.items():
        destination = worktree / key
        try:
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(resolved, destination)
        except OSError as exc:
            raise WorktreeSetupError(f"could not copy {key}: {exc.strerror or exc}") from exc
        result.copied.append(key)
    result.copied.sort()
    return result


def _redacted_tail(output: IO[bytes], env: Mapping[str, str]) -> str:
    """Last :data:`OUTPUT_TAIL_BYTES` of ``output`` with session env values masked.

    Masks before trimming: the window reaches one maximum value length further
    back, so a value cut by the tail boundary is still recognised.
    """
    size = output.seek(0, os.SEEK_END)
    output.seek(max(0, size - OUTPUT_TAIL_BYTES - MAX_ENV_VALUE_BYTES))
    window = output.read(OUTPUT_TAIL_BYTES + MAX_ENV_VALUE_BYTES)
    spans: list[tuple[int, int]] = []
    for value in env.values():
        needle = value.encode()
        if len(value) < _MIN_REDACTED_VALUE_CHARS:
            continue
        found = window.find(needle)
        while found >= 0:
            spans.append((found, found + len(needle)))
            found = window.find(needle, found + 1)
    position = max(0, len(window) - OUTPUT_TAIL_BYTES)
    pieces: list[bytes] = []
    for start, end in sorted(spans):
        if end <= position:
            continue
        if start >= position:
            pieces += [window[position:start], b"***"]
        elif not pieces:
            pieces.append(b"***")
        position = end
    pieces.append(window[position:])
    return b"".join(pieces).decode("utf-8", errors="replace")


def _kill_process_group(process: subprocess.Popen[bytes]) -> None:
    """Kill the script and everything it started."""
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL)
        else:  # pragma: no cover — hosts run setup scripts through /bin/sh
            process.kill()
    except (ProcessLookupError, PermissionError):
        pass


def run_setup_script(
    script: str,
    *,
    cwd: Path,
    env: Mapping[str, str],
    timeout_s: float,
    session_env: Mapping[str, str] | None = None,
    wait_for_exit: Callable[[subprocess.Popen[bytes], float], object] = subprocess.Popen.wait,
) -> SetupResult:
    """Run ``script`` with ``/bin/sh -c`` in ``cwd`` and capture its output.

    Output goes to an unlinked temp file, not a pipe, so a child that left the
    process group and kept stdout open cannot block the return. The group is
    killed after the script ends; on timeout, so are its live descendants.

    :param script: Shell script text.
    :param cwd: The new worktree.
    :param env: Complete environment for the script.
    :param timeout_s: Seconds before the script is killed.
    :param session_env: Values to mask in the captured output.
    :param wait_for_exit: Waits up to ``timeout_s`` and raises
        :class:`subprocess.TimeoutExpired`; tests choose when the timeout fires.
    :returns: Exit code (``None`` on timeout), duration and output tail.
    """
    started = time.monotonic()
    timed_out = False
    with tempfile.TemporaryFile() as output:
        process = subprocess.Popen(
            ["/bin/sh", "-c", script],
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            wait_for_exit(process, timeout_s)
        except subprocess.TimeoutExpired:
            timed_out = True
            # While the shell lives, this also reaches children that called setsid.
            kill_tree(process)
        _kill_process_group(process)
        process.wait()
        output_tail = (
            "Output withheld because the session has secrets."
            if session_env
            else _redacted_tail(output, {})
        )
    return SetupResult(
        exit_code=None if timed_out else process.returncode,
        timed_out=timed_out,
        duration_s=round(time.monotonic() - started, 3),
        output_tail=output_tail,
    )


def prepare_new_worktree(
    *,
    frame: HostCreateWorktreeFrame,
    created: CreatedWorktree,
    host_environment: Mapping[str, str],
) -> dict[str, Any]:
    """Run a create frame's ``copy`` then ``setup``; remove the worktree on failure.

    :param frame: The create request, carrying ``copy`` / ``setup`` / ``setup_env``.
    :param created: The worktree ``git worktree add`` just made.
    :param host_environment: The host's environment, inherited by the script.
    :returns: The ``setup_report`` result field.
    :raises WorktreeSetupError: A step failed; the new worktree and its branch are gone.
    """
    try:
        return _prepare(frame, created, host_environment)
    except BaseException:
        with contextlib.suppress(WorktreeError):
            remove_worktree(
                worktree_path=created.worktree_path,
                branch=created.branch,
                delete_branch=not frame.existing_branch,
            )
        raise


def _prepare(
    frame: HostCreateWorktreeFrame,
    created: CreatedWorktree,
    host_environment: Mapping[str, str],
) -> dict[str, Any]:
    repo_root = Path(_main_work_tree(frame.repo_path))
    worktree = Path(created.worktree_path)
    report: dict[str, Any] = {"copied": [], "setup_ran": False}
    if frame.copy:
        report["copied"] = copy_into_worktree(
            repo_root, worktree, frame.copy, max_files=MAX_COPY_FILES, max_bytes=MAX_COPY_BYTES
        ).copied
    if frame.setup is None:
        return report
    session_env = usable_session_env(frame.setup_env)
    env = _script_env(
        host_environment,
        session_env,
        root=str(repo_root),
        worktree=str(worktree),
        branch=created.branch,
        base_branch=frame.base_branch,
    )
    timeout_s = frame.setup_timeout_s or DEFAULT_SETUP_TIMEOUT_S
    outcome = run_setup_script(
        frame.setup, cwd=worktree, env=env, timeout_s=timeout_s, session_env=session_env
    )
    tail = outcome.output_tail.strip()
    suffix = f"\n{tail}" if tail else ""
    if outcome.timed_out:
        raise WorktreeSetupError(f"worktree setup script timed out after {timeout_s:g}s{suffix}")
    if outcome.exit_code != 0:
        raise WorktreeSetupError(
            f"worktree setup script failed with exit code {outcome.exit_code}{suffix}"
        )
    report.update(
        setup_ran=True,
        setup_duration_s=outcome.duration_s,
    )
    if session_env:
        report["setup_output_note"] = outcome.output_tail
    else:
        report["setup_output_tail"] = outcome.output_tail
    return report


def _script_env(
    host_environment: Mapping[str, str],
    session_env: Mapping[str, str],
    *,
    root: str,
    worktree: str,
    branch: str,
    base_branch: str | None,
) -> dict[str, str]:
    """Environment of a setup or archive script: host, session, then ``OMNIGENT_*``."""
    return {
        **host_environment,
        **session_env,
        "OMNIGENT_ROOT_PATH": root,
        "OMNIGENT_WORKTREE_PATH": worktree,
        "OMNIGENT_BRANCH": branch,
        "OMNIGENT_BASE_BRANCH": base_branch or "",
    }


def run_archive_script(
    *,
    frame: HostRunArchiveScriptFrame,
    host_environment: Mapping[str, str],
) -> dict[str, Any]:
    """Run a session's archive script in its worktree; a failing script is reported, not raised.

    :param frame: The request, carrying the script, worktree root, branch and session env.
    :param host_environment: The host's environment, inherited by the script.
    :returns: ``{"status": "ok"|"failed"|"timeout"|"skipped", "exit_code"?,
        "output_tail"?, "reason"?}``.
    """
    worktree = Path(frame.worktree_path)
    if not worktree.is_dir():
        return {"status": "skipped", "reason": "worktree_missing"}
    # Same checks as removal: only a linked worktree's own root, never the
    # main checkout, a subdirectory or a symlink to a worktree.
    try:
        root, worktree_root = _resolve_removable_worktree(frame.worktree_path)
    except WorktreeNotRootError:
        return {"status": "skipped", "reason": "not_worktree_root"}
    except WorktreeError:
        return {"status": "skipped", "reason": "not_a_worktree"}
    if os.path.realpath(root) == os.path.realpath(worktree_root):
        return {"status": "skipped", "reason": "not_a_worktree"}
    session_env = usable_session_env(frame.env)
    env = _script_env(
        host_environment,
        session_env,
        root=root,
        worktree=str(worktree),
        branch=frame.branch or "",
        base_branch=frame.base_branch,
    )
    outcome = run_setup_script(
        frame.script,
        cwd=worktree,
        env=env,
        timeout_s=frame.timeout_s or DEFAULT_SETUP_TIMEOUT_S,
        session_env=session_env,
    )
    result: dict[str, Any] = {
        "status": "timeout"
        if outcome.timed_out
        else ("ok" if outcome.exit_code == 0 else "failed")
    }
    if not outcome.timed_out:
        result["exit_code"] = outcome.exit_code
    result["reason" if session_env else "output_tail"] = outcome.output_tail
    return result
