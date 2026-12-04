"""Copy files into, and run a setup script in, a freshly created git worktree.

Runs on the host after ``git worktree add``. The caller removes the worktree
when :func:`copy_into_worktree` or :func:`run_setup_script` raises.
"""

from __future__ import annotations

import collections
import contextlib
import glob
import os
import shutil
import signal
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from omnigent.host.git_worktree import (
    CreatedWorktree,
    WorktreeError,
    _main_work_tree,
    remove_worktree,
)
from omnigent.session_env import usable_session_env

if TYPE_CHECKING:
    from omnigent.host.frames import HostCreateWorktreeFrame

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


def _redact(text: str, env: Mapping[str, str]) -> str:
    """Mask session env values in script output."""
    for value in sorted(env.values(), key=len, reverse=True):
        if len(value) >= _MIN_REDACTED_VALUE_CHARS:
            text = text.replace(value, "***")
    return text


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
) -> SetupResult:
    """Run ``script`` with ``/bin/sh -c`` in ``cwd`` and capture its output.

    The script runs in its own process group; on timeout or after it exits the
    whole group is killed, so a backgrounded child cannot outlive the create.

    :param script: Shell script text.
    :param cwd: The new worktree.
    :param env: Complete environment for the script.
    :param timeout_s: Seconds before the group is killed.
    :param session_env: Values to mask in the captured output.
    :returns: Exit code (``None`` on timeout), duration and output tail.
    """
    tail: collections.deque[bytes] = collections.deque()
    tail_bytes = 0
    started = time.monotonic()
    process = subprocess.Popen(
        ["/bin/sh", "-c", script],
        cwd=cwd,
        env=dict(env),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )

    def read_output() -> None:
        nonlocal tail_bytes
        assert process.stdout is not None
        while chunk := process.stdout.read(8192):
            tail.append(chunk)
            tail_bytes += len(chunk)
            while tail_bytes - len(tail[0]) >= OUTPUT_TAIL_BYTES:
                tail_bytes -= len(tail.popleft())

    reader = threading.Thread(target=read_output, daemon=True, name="worktree-setup-output")
    reader.start()
    timed_out = False
    try:
        process.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        timed_out = True
        _kill_process_group(process)
        process.wait()
    # A grandchild that kept the pipe open past the script is killed with the group.
    if not timed_out:
        _kill_process_group(process)
    reader.join()
    output = b"".join(tail)[-OUTPUT_TAIL_BYTES:].decode("utf-8", errors="replace")
    return SetupResult(
        exit_code=None if timed_out else process.returncode,
        timed_out=timed_out,
        duration_s=round(time.monotonic() - started, 3),
        output_tail=_redact(output, session_env or {}),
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
    env = {
        **host_environment,
        **session_env,
        "OMNIGENT_ROOT_PATH": str(repo_root),
        "OMNIGENT_WORKTREE_PATH": str(worktree),
        "OMNIGENT_BRANCH": created.branch,
        "OMNIGENT_BASE_BRANCH": frame.base_branch or "",
    }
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
        setup_output_tail=outcome.output_tail,
    )
    return report
