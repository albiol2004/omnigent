"""Copy and setup steps of a new worktree, against real git repos.

Drives ``prepare_new_worktree`` the way the host's ``host.create_worktree``
handler does: a real ``git worktree add`` first, then the frame's ``copy`` and
``setup``. No test sleeps: the timeout cases block on a FIFO that never gets a
writer, and the test expires the timeout once the script signals it is ready.
"""

from __future__ import annotations

import contextlib
import functools
import os
import select
import shutil
import signal
import subprocess
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from omnigent.host import worktree_setup
from omnigent.host.frames import HostCreateWorktreeFrame, HostRunArchiveScriptFrame
from omnigent.host.git_worktree import CreatedWorktree, create_worktree
from omnigent.host.worktree_setup import (
    OUTPUT_TAIL_BYTES,
    SetupResult,
    WorktreeSetupError,
    copy_into_worktree,
    copy_pattern_errors,
    prepare_new_worktree,
    run_archive_script,
    run_setup_script,
)
from tests.host.test_git_worktree import _git

_SECRET = "s3cr3t-value-xyz"


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    """One-commit repo with a tracked README, at a resolved path."""
    repo = (tmp_path / "myrepo").resolve()
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    (repo / "README.md").write_text("hi")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "init")
    return repo


def _frame(repo: Path, **fields: Any) -> HostCreateWorktreeFrame:
    return HostCreateWorktreeFrame(
        request_id="r1", repo_path=str(repo), branch_name="feature/setup", **fields
    )


def _new_worktree(repo: Path) -> tuple[HostCreateWorktreeFrame, Path]:
    frame = _frame(repo)
    created = create_worktree(repo_path=str(repo), branch_name=frame.branch_name)
    return frame, Path(created.worktree_path)


def _branches(repo: Path) -> list[str]:
    import subprocess

    out = subprocess.run(
        ["git", "branch", "--format=%(refname:short)"],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    )
    return out.stdout.split()


def test_copy_brings_gitignored_files_and_skips_escapes(git_repo: Path, tmp_path: Path) -> None:
    """A copy pattern copies gitignored files but never follows a link out of the repo.

    Catches a copy that dereferences a symlink pointing outside the checkout
    (exfiltrating e.g. ``~/.ssh`` into the worktree), links instead of copying,
    or reads ``.git``.
    """
    (git_repo / ".gitignore").write_text(".env*\nconfig/local.toml\n")
    _git(git_repo, "add", ".gitignore")
    _git(git_repo, "commit", "-q", "-m", "ignore")
    (git_repo / ".env").write_text("A=1")
    (git_repo / ".env.local").write_text("B=2")
    (git_repo / "config").mkdir()
    (git_repo / "config" / "local.toml").write_text("x=1")
    outside = tmp_path / "outside-secret"
    outside.write_text("nope")
    (git_repo / ".env.escape").symlink_to(outside)
    (git_repo / "config" / "dir-link").symlink_to(tmp_path)
    _, worktree = _new_worktree(git_repo)

    result = copy_into_worktree(
        git_repo, worktree, [".env*", "config/local.toml", "config", "config/dir-link/*", ".git/*"]
    )

    assert result.copied == [".env", ".env.local", "config/local.toml"]
    assert (worktree / ".env").read_text() == "A=1"
    assert not (worktree / ".env").is_symlink()
    assert not (worktree / ".env.escape").exists()
    assert not (worktree / "config" / "dir-link").exists()
    assert ".env.escape" in result.skipped


def test_copy_respects_the_file_cap_and_copies_nothing(git_repo: Path) -> None:
    """Exceeding the cap fails the whole copy instead of leaving a half-populated tree."""
    for index in range(3):
        (git_repo / f"extra{index}.env").write_text("x")
    _, worktree = _new_worktree(git_repo)

    with pytest.raises(WorktreeSetupError, match="more than 2 files"):
        copy_into_worktree(git_repo, worktree, ["*.env"], max_files=2)
    assert not list(worktree.glob("*.env"))
    with pytest.raises(WorktreeSetupError, match="MiB"):
        copy_into_worktree(git_repo, worktree, ["*.env"], max_bytes=1)


def test_copy_never_overwrites_a_tracked_file(git_repo: Path) -> None:
    """A pattern that matches a tracked file leaves the worktree's own copy alone."""
    (git_repo / "README.md").write_text("edited in the main checkout")
    _, worktree = _new_worktree(git_repo)

    result = copy_into_worktree(git_repo, worktree, ["README.md"])

    assert result.copied == []
    assert (worktree / "README.md").read_text() == "hi"


@pytest.mark.parametrize("pattern", ["/etc/passwd", "../x", "a/../../x", "~/x", "C:/x", ""])
def test_copy_pattern_validation_rejects_paths_outside_the_repo(pattern: str) -> None:
    """Absolute, parent-relative and empty patterns are refused before any host work."""
    assert copy_pattern_errors([pattern])


def test_setup_runs_in_the_worktree_with_session_and_omnigent_env(git_repo: Path) -> None:
    """The script sees cwd=worktree, the session env and the OMNIGENT_* paths; success is reported.

    Catches a script run in the main checkout, or one missing the documented
    variables.
    """
    frame, worktree = _new_worktree(git_repo)
    frame.setup = (
        'echo "$OMNIGENT_BRANCH|$OMNIGENT_BASE_BRANCH|$OMNIGENT_ROOT_PATH|'
        '$OMNIGENT_WORKTREE_PATH|$MY_FLAG" > marker; pwd >> marker'
    )
    frame.base_branch = "main"
    frame.setup_env = {"MY_FLAG": "on"}
    frame.copy = ()

    report = prepare_new_worktree(
        frame=frame,
        created=CreatedWorktree(str(worktree), "feature/setup", str(worktree)),
        host_environment=os.environ,
    )

    branch, base, root, wt, flag = (worktree / "marker").read_text().splitlines()[0].split("|")
    assert (branch, base, flag) == ("feature/setup", "main", "on")
    assert Path(root) == git_repo and Path(wt) == worktree
    assert (worktree / "marker").read_text().splitlines()[1] == str(worktree.resolve())
    assert report["setup_ran"] is True
    assert report["copied"] == []
    assert "setup_duration_s" in report


def test_failed_setup_removes_the_worktree_and_reports_exit_code_and_output(
    git_repo: Path,
) -> None:
    """A non-zero exit rolls the worktree and its new branch back and carries the output tail.

    Catches a failed setup that leaves a half-initialised worktree behind, or
    one that hides why it failed. Env values echoed by the script are masked.
    """
    frame, worktree = _new_worktree(git_repo)
    frame.setup = f"echo building; echo {_SECRET}; echo oops >&2; exit 3"
    frame.setup_env = {"TOKEN": _SECRET}
    created = CreatedWorktree(str(worktree), "feature/setup", str(worktree))

    with pytest.raises(WorktreeSetupError) as failure:
        prepare_new_worktree(frame=frame, created=created, host_environment=os.environ)

    message = failure.value.message
    assert "exit code 3" in message
    assert "withheld" in message.lower()
    assert "building" not in message and "oops" not in message
    assert _SECRET not in message
    assert not worktree.exists()
    assert "feature/setup" not in _branches(git_repo)


def _await_handshake(armed: Path, process: subprocess.Popen[bytes]) -> None:
    """Read the script's handshake; fail, not block, if the shell exits or stalls first."""
    fifo = os.open(armed, os.O_RDONLY | os.O_NONBLOCK)
    shell = os.pidfd_open(process.pid)
    try:
        ready = select.select([fifo, shell], [], [], 30)[0]
        if fifo in ready and os.read(fifo, 64):
            return
        if shell in ready:
            reason = "the shell exited"
        else:
            reason = "the pipe hit EOF" if fifo in ready else "30s passed"
        # run_setup_script only cleans up after TimeoutExpired.
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        raise AssertionError(f"setup script never signalled {armed.name!r}: {reason}")
    finally:
        os.close(shell)
        os.close(fifo)


def _time_out_once_armed(armed: Path) -> Callable[[subprocess.Popen[bytes], float], object]:
    """A ``wait_for_exit`` that expires when the script writes to ``armed``, not by the clock."""

    def wait_for_exit(process: subprocess.Popen[bytes], timeout_s: float) -> None:
        _await_handshake(armed, process)
        raise subprocess.TimeoutExpired(process.args, timeout_s)

    return wait_for_exit


def _assert_exits(pid: int) -> None:
    """SIGKILL lands asynchronously, so wait for the exit instead of sampling the status."""
    try:
        pidfd = os.pidfd_open(pid)
    except ProcessLookupError:
        return
    try:
        assert select.select([pidfd], [], [], 60)[0], f"process {pid} was left running"
    finally:
        os.close(pidfd)


@pytest.mark.skipif(not hasattr(os, "pidfd_open"), reason="needs pidfd")
def test_setup_timeout_kills_the_whole_process_group(
    git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hung script is killed with the children it started, and the worktree is rolled back.

    Catches a timeout that kills only the shell and leaves a backgrounded
    child running (and the create hanging on its open pipe).
    """
    frame, worktree = _new_worktree(git_repo)
    fifo = tmp_path / "never-written"
    pid_file = tmp_path / "child.pid"
    armed = tmp_path / "armed"
    os.mkfifo(fifo)
    os.mkfifo(armed)
    frame.setup = (
        f'(read x < "{fifo}") & echo $! > "{pid_file}"; echo go > "{armed}"; read y < "{fifo}"'
    )
    monkeypatch.setattr(
        worktree_setup,
        "run_setup_script",
        functools.partial(run_setup_script, wait_for_exit=_time_out_once_armed(armed)),
    )
    frame.setup_timeout_s = 0.5
    created = CreatedWorktree(str(worktree), "feature/setup", str(worktree))

    try:
        with pytest.raises(WorktreeSetupError, match=r"timed out after 0\.5s"):
            prepare_new_worktree(frame=frame, created=created, host_environment=os.environ)
        _assert_exits(int(pid_file.read_text()))
    finally:
        with contextlib.suppress(FileNotFoundError, ProcessLookupError, ValueError):
            os.kill(int(pid_file.read_text()), signal.SIGKILL)

    assert not worktree.exists()


@pytest.mark.skipif(
    shutil.which("setsid") is None or not hasattr(os, "pidfd_open"),
    reason="needs setsid and pidfd",
)
def test_setup_returns_even_when_a_daemonised_child_keeps_stdout_open(tmp_path: Path) -> None:
    """Children that left the process group cannot block the timeout report.

    Catches output captured through a pipe and read to EOF: a ``setsid`` child
    holds it open, so the call never returns and the worktree is never removed.
    """
    for name in ("hang", "ready", "armed"):
        os.mkfifo(tmp_path / name)
    # Each child records its pid, signals readiness, then blocks holding stdout.
    child = "sh -c 'echo $$ > \"$0.pid\"; echo up > ready; read x < hang'"
    script = (
        f"echo started; setsid {child} attached & read r < ready; "
        f"(setsid {child} daemon &); read r < ready; echo go > armed; read y < hang"
    )
    results: list[SetupResult] = []
    errors: list[BaseException] = []

    def run() -> None:
        try:
            results.append(
                run_setup_script(
                    script,
                    cwd=tmp_path,
                    env=os.environ,
                    timeout_s=1,
                    wait_for_exit=_time_out_once_armed(tmp_path / "armed"),
                )
            )
        except BaseException as exc:  # re-raised on the test thread
            errors.append(exc)

    runner = threading.Thread(target=run, daemon=True)
    try:
        runner.start()
        runner.join(60)  # safety net only: a regression hangs forever
        if errors:
            raise errors[0]
        assert results, "run_setup_script did not return after its timeout"
        assert results[0].timed_out and results[0].exit_code is None
        assert "started" in results[0].output_tail
        _assert_exits(int((tmp_path / "attached.pid").read_text()))
    finally:
        # The daemonised child is beyond the script's reach; the test owns it.
        for pid_file in tmp_path.glob("*.pid"):
            with contextlib.suppress(ProcessLookupError, ValueError):
                os.kill(int(pid_file.read_text()), signal.SIGKILL)


def test_setup_output_tail_masks_a_value_cut_by_the_tail_boundary(tmp_path: Path) -> None:
    """A secret straddling the start of the kept tail leaves no fragment behind.

    Catches masking applied after trimming, which no longer sees the whole value.
    """
    after = OUTPUT_TAIL_BYTES - 5
    result = run_setup_script(
        f'printf "%s" "$TOKEN"; head -c {after} /dev/zero | tr "\\0" .',
        cwd=tmp_path,
        env={**os.environ, "TOKEN": _SECRET},
        timeout_s=30,
        session_env={"TOKEN": _SECRET},
    )

    assert "withheld" in result.output_tail.lower()
    assert _SECRET not in result.output_tail


def test_copy_failure_also_rolls_back(git_repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A copy cap failure removes the new worktree like a setup failure does."""
    (git_repo / "a.env").write_text("1")
    (git_repo / "b.env").write_text("2")
    frame, worktree = _new_worktree(git_repo)
    frame.copy = ("*.env",)
    created = CreatedWorktree(str(worktree), "feature/setup", str(worktree))

    monkeypatch.setattr("omnigent.host.worktree_setup.MAX_COPY_FILES", 1)

    with pytest.raises(WorktreeSetupError, match="more than 1 files"):
        prepare_new_worktree(frame=frame, created=created, host_environment=os.environ)
    assert not worktree.exists()


def test_archive_script_skips_a_missing_worktree(tmp_path: Path) -> None:
    """A deleted worktree folder is reported as skipped, not run in some other directory."""
    report = run_archive_script(
        frame=HostRunArchiveScriptFrame("r", str(tmp_path / "gone"), "touch ran"),
        host_environment=os.environ,
    )
    assert report == {"status": "skipped", "reason": "worktree_missing"}


@pytest.mark.skipif(not hasattr(os, "pidfd_open"), reason="needs pidfd")
def test_archive_script_timeout_kills_the_process_group_and_keeps_the_worktree(
    git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hung archive script is killed with its children and reported as a timeout.

    Catches a timeout that raises (blocking the archive) or leaves a child running.
    The worktree stays: removing it is the archive's job, after the script.
    """
    _frame_unused, worktree = _new_worktree(git_repo)
    fifo = tmp_path / "never-written"
    pid_file = tmp_path / "child.pid"
    armed = tmp_path / "armed"
    os.mkfifo(fifo)
    os.mkfifo(armed)
    monkeypatch.setattr(
        worktree_setup,
        "run_setup_script",
        functools.partial(run_setup_script, wait_for_exit=_time_out_once_armed(armed)),
    )
    script = (
        f'(read x < "{fifo}") & echo $! > "{pid_file}"; echo {_SECRET}; '
        f'echo go > "{armed}"; read y < "{fifo}"'
    )
    try:
        report = run_archive_script(
            frame=HostRunArchiveScriptFrame(
                "r", str(worktree), script, timeout_s=0.5, env={"TOKEN": _SECRET}
            ),
            host_environment=os.environ,
        )
        _assert_exits(int(pid_file.read_text()))
    finally:
        with contextlib.suppress(FileNotFoundError, ProcessLookupError, ValueError):
            os.kill(int(pid_file.read_text()), signal.SIGKILL)
    assert report["status"] == "timeout"
    assert "output_tail" not in report
    assert _SECRET not in str(report) and "withheld" in report["reason"].lower()
    assert worktree.is_dir()


@pytest.mark.parametrize(
    ("target", "reason"),
    [
        ("main_checkout", "not_a_worktree"),
        ("worktree_subdir", "not_worktree_root"),
        ("worktree_symlink", "not_worktree_root"),
    ],
)
def test_archive_script_runs_only_in_a_linked_worktree_root(
    git_repo: Path, tmp_path: Path, target: str, reason: str
) -> None:
    """Catches an archive script (e.g. ``git clean -fdx``) running in the user's main checkout.

    A session without a recorded worktree root may point at the main checkout,
    a subdirectory of a worktree, or a symlink to one; none of them may run it.
    """
    _frame_unused, worktree = _new_worktree(git_repo)
    subdir = worktree / "sub"
    subdir.mkdir()
    symlink = tmp_path / "link-to-worktree"
    symlink.symlink_to(worktree)
    path = {"main_checkout": git_repo, "worktree_subdir": subdir, "worktree_symlink": symlink}[
        target
    ]
    marker = tmp_path / "ran"
    report = run_archive_script(
        frame=HostRunArchiveScriptFrame("r", str(path), f'touch "{marker}"'),
        host_environment=os.environ,
    )
    assert report == {"status": "skipped", "reason": reason}
    assert not marker.exists()


def test_script_output_is_withheld_for_short_session_secret(tmp_path: Path) -> None:
    """Short session secrets must not appear in script results."""
    result = run_setup_script(
        'echo "$PIN"',
        cwd=tmp_path,
        env={**os.environ, "PIN": "123"},
        timeout_s=30,
        session_env={"PIN": "123"},
    )
    assert "123" not in result.output_tail
    assert "withheld" in result.output_tail.lower()
