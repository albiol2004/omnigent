"""Tests for host-side git worktree operations.

Exercises ``omnigent.host.git_worktree`` against real ``git`` in a
temp repository — the operations run actual ``git worktree add`` /
``remove`` / ``branch -D`` so a regression in argv construction, repo-
root resolution, or removal ordering fails loud here.
"""

from __future__ import annotations

import subprocess
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

import omnigent.host.git_worktree as git_worktree_module
from omnigent.host.frames import HostRemoveWorktreeFrame
from omnigent.host.git_worktree import (
    CreatedWorktree,
    WorktreeError,
    create_worktree,
    list_worktrees,
    remove_worktree,
    remove_worktree_if_safe,
    validate_branch_name,
)
from tests.host.test_connect import _make_host_process

# Deterministic identity + config so the tests don't depend on the
# developer's global git config (user.name / init.defaultBranch).
_GIT_ENV = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
}


def _git(repo: Path, *args: str) -> None:
    """Run a git command in ``repo``, raising on failure.

    :param repo: Repository directory to run in.
    :param args: Git arguments after ``git``, e.g. ``("add", ".")``.
    """
    import os

    subprocess.run(
        ["git", *args],
        cwd=repo,
        env={**os.environ, **_GIT_ENV},
        check=True,
        capture_output=True,
    )


def _current_branch(path: Path) -> str:
    """Return the checked-out branch name at ``path``.

    :param path: A work tree (main or linked worktree) directory.
    :returns: Branch name, e.g. ``"feature/login"``.
    """
    import os

    return subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=path,
        env={**os.environ, **_GIT_ENV},
        capture_output=True,
        text=True,
    ).stdout.strip()


def _rev_parse(path: Path, ref: str = "HEAD") -> str:
    """Return the commit sha that ``ref`` resolves to at ``path``.

    :param path: A work tree directory.
    :param ref: Ref to resolve, e.g. ``"HEAD"`` or ``"develop"``.
    :returns: The 40-char commit sha.
    """
    import os

    return subprocess.run(
        ["git", "rev-parse", ref],
        cwd=path,
        env={**os.environ, **_GIT_ENV},
        capture_output=True,
        text=True,
    ).stdout.strip()


def _branch_exists(repo: Path, branch: str) -> bool:
    """Return whether ``branch`` exists in ``repo``.

    :param repo: Repository directory.
    :param branch: Branch name to check, e.g. ``"feature/login"``.
    :returns: ``True`` if the local branch exists.
    """
    import os

    out = subprocess.run(
        ["git", "branch", "--list", branch],
        cwd=repo,
        env={**os.environ, **_GIT_ENV},
        capture_output=True,
        text=True,
    ).stdout.strip()
    return out != ""


def _worktree_count(repo: Path) -> int:
    """Return how many worktrees are registered for ``repo``.

    :param repo: Repository directory.
    :returns: Worktree count, where ``1`` means only the main work
        tree exists (no linked worktree was added).
    """
    import os

    out = subprocess.run(
        ["git", "worktree", "list", "--porcelain"],
        cwd=repo,
        env={**os.environ, **_GIT_ENV},
        capture_output=True,
        text=True,
    ).stdout
    # --porcelain emits one "worktree <path>" line per worktree.
    return out.count("worktree ")


@pytest.fixture()
def git_repo(tmp_path: Path) -> Iterator[Path]:
    """Create a one-commit git repo and yield its resolved root.

    :returns: Iterator yielding the repo root path (realpath, so it
        matches what ``git rev-parse --show-toplevel`` returns).
    """
    # Resolve so comparisons match git's realpath output (macOS
    # /tmp -> /private/tmp).
    repo = (tmp_path / "myrepo").resolve()
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    (repo / "README.md").write_text("hi")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "init")
    yield repo


@pytest.mark.parametrize("base_branch", [None, "main", "master"])
def test_create_worktree_places_sibling_of_repo_root(
    git_repo: Path, base_branch: str | None
) -> None:
    """A new worktree lands at ``<repo>-worktrees/<branch>`` with the branch checked out."""
    if base_branch == "master":
        _git(git_repo, "branch", "-m", "master")
    created = create_worktree(
        repo_path=str(git_repo), branch_name="feature/login", base_branch=base_branch
    )
    expected = git_repo.parent / "myrepo-worktrees" / "feature-login"
    # Path proves the sibling layout + slash->dash dir sanitization;
    # a regression in _resolve_worktree_path would change this.
    assert created.worktree_path == str(expected)
    assert created.workspace == str(expected)
    assert Path(created.worktree_path).is_dir()
    # The branch is actually checked out in the worktree (not just the dir made).
    assert _current_branch(Path(created.worktree_path)) == "feature/login"
    assert _rev_parse(Path(created.worktree_path)) == _rev_parse(git_repo)
    assert isinstance(created, CreatedWorktree)


@pytest.mark.parametrize("linked", [False, True])
def test_create_worktree_resolves_repo_root_from_subdir(git_repo: Path, linked: bool) -> None:
    """Preserve a nested workspace from either the main checkout or a linked worktree."""
    relative = Path("packages") / "my app"
    sub = git_repo / relative
    sub.mkdir(parents=True)
    (sub / "README.md").write_text("nested project")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-qm", "add nested project")
    if linked:
        first = create_worktree(repo_path=str(git_repo), branch_name="first")
        sub = Path(first.worktree_path) / relative
    created = create_worktree(repo_path=str(sub), branch_name="wip")
    # Worktree placement stays anchored at the main repository.
    assert created.worktree_path == str(git_repo.parent / "myrepo-worktrees" / "wip")
    assert created.workspace == str(Path(created.worktree_path) / relative)
    assert (Path(created.workspace) / "README.md").read_text() == "nested project"
    assert _current_branch(Path(created.workspace)) == "wip"

    with pytest.raises(WorktreeError, match="expected worktree root"):
        remove_worktree(worktree_path=created.workspace, branch="wip", delete_branch=True)
    remove_worktree(worktree_path=created.worktree_path, branch="wip", delete_branch=True)
    assert not Path(created.worktree_path).exists()
    assert not _branch_exists(git_repo, "wip")


@pytest.mark.parametrize("existing_branch", [False, True])
@pytest.mark.parametrize("base_path_kind", ["missing", "file"])
def test_create_worktree_missing_subdir_leaves_no_worktree(
    git_repo: Path, existing_branch: bool, base_path_kind: str
) -> None:
    """A directory missing from the target revision fails before creating a worktree."""
    sub = git_repo / "new-project"
    if base_path_kind == "file":
        sub.write_text("a file in the old revision")
        _git(git_repo, "add", ".")
        _git(git_repo, "commit", "-qm", "add file")
    _git(git_repo, "branch", "old-base")
    if base_path_kind == "file":
        sub.unlink()
    sub.mkdir()
    (sub / "README.md").write_text("new project")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-qm", "add project")
    message = "does not exist" if base_path_kind == "missing" else "is not a directory"
    with pytest.raises(WorktreeError, match=message):
        create_worktree(
            repo_path=str(sub),
            branch_name="old-base" if existing_branch else "new-worktree",
            base_branch=None if existing_branch else "old-base",
            existing_branch=existing_branch,
        )
    assert _worktree_count(git_repo) == 1
    assert not _branch_exists(git_repo, "new-worktree")
    assert _branch_exists(git_repo, "old-base")


@pytest.mark.parametrize("detached", [False, True])
@pytest.mark.parametrize("subdirectory", [False, True])
def test_create_worktree_from_linked_worktree_anchors_at_main_repo(
    git_repo: Path, detached: bool, subdirectory: bool
) -> None:
    """Creating a worktree while inside a LINKED worktree anchors at the MAIN repo.

    Resolving the repo root naively (``rev-parse --show-toplevel``) from a
    linked worktree would nest the new worktree under it
    (``…/feature-a-worktrees/feature-b``). ``_main_work_tree`` resolves to
    the main checkout so worktrees stay siblings
    (``…/myrepo-worktrees/feature-b``) — the fork-resume picker prefills a
    worktree as the source session's workspace, so this is the common path.
    """
    # First worktree, created off the main repo.
    first = create_worktree(repo_path=str(git_repo), branch_name="feature/a")
    first_path = Path(first.worktree_path)
    assert first_path == git_repo.parent / "myrepo-worktrees" / "feature-a"
    (first_path / "src").mkdir()
    (first_path / "src" / "source.txt").write_text("Only in the source checkout")
    _git(first_path, "add", ".")
    _git(first_path, "commit", "-qm", "advance source checkout")
    if detached:
        _git(first_path, "checkout", "--detach", "-q")

    # Second worktree, requested from INSIDE the first (linked) worktree.
    source_directory = first_path / "src" if subdirectory else first_path
    second = create_worktree(repo_path=str(source_directory), branch_name="feature/b")

    # Sibling of the MAIN repo, NOT nested under the first worktree. A
    # regression to --show-toplevel would put it under
    # ``feature-a-worktrees/`` and this fails.
    assert second.worktree_path == str(git_repo.parent / "myrepo-worktrees" / "feature-b")
    assert "feature-a-worktrees" not in second.worktree_path
    assert Path(second.worktree_path).is_dir()
    assert _current_branch(Path(second.worktree_path)) == "feature/b"
    assert _rev_parse(Path(second.worktree_path)) == _rev_parse(first_path)
    assert _rev_parse(Path(second.worktree_path)) != _rev_parse(git_repo)
    assert (
        Path(second.worktree_path) / "src" / "source.txt"
    ).read_text() == "Only in the source checkout"


def test_create_worktree_from_base_branch(git_repo: Path) -> None:
    """A worktree branches from the explicit base ref's tip, not HEAD."""
    # Advance develop with its own commit so it differs from main —
    # otherwise the test would pass even if base_branch were ignored
    # (both would resolve to the same single commit).
    _git(git_repo, "checkout", "-q", "-b", "develop")
    (git_repo / "dev.txt").write_text("dev-only")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-q", "-m", "dev commit")
    _git(git_repo, "checkout", "-q", "main")

    created = create_worktree(
        repo_path=str(git_repo), branch_name="from-develop", base_branch="develop"
    )
    assert _current_branch(Path(created.worktree_path)) == "from-develop"
    # Points at develop's tip, not main's — proves base_branch routed
    # the new branch to develop rather than falling back to HEAD.
    assert _rev_parse(Path(created.worktree_path)) == _rev_parse(git_repo, "develop")
    assert _rev_parse(Path(created.worktree_path)) != _rev_parse(git_repo, "main")


def test_create_worktree_unknown_base_branch_fails(git_repo: Path) -> None:
    """An unresolvable base ref fails loud (after the best-effort fetch)."""
    with pytest.raises(WorktreeError) as exc:
        create_worktree(repo_path=str(git_repo), branch_name="x", base_branch="nope-not-a-branch")
    # Proves _ensure_base_resolvable rejects rather than silently
    # branching from HEAD when the requested base is missing.
    assert "base branch does not exist" in exc.value.message


@pytest.mark.parametrize("option_like", ["-f", "--exec-path"])
def test_create_worktree_option_like_base_branch_not_executed(
    git_repo: Path, option_like: str
) -> None:
    """A base_branch that looks like a git flag is rejected, never executed.

    ``base_branch`` is user-supplied and reaches ``git rev-parse`` and
    ``git worktree add`` argv. An option-like value (e.g. ``"-f"``, which
    is ``git worktree add``'s ``--force``) must be treated as an
    unresolvable rev, not parsed as a flag. This guards the end-to-end
    security property at the public API: the ref-resolution pre-check and
    the ``--end-of-options`` argv terminators together keep such a value
    from creating a worktree. A regression that let ``"-f"`` through as a
    flag would build a worktree from the wrong base (and force-create it)
    instead of failing — so the assertion below would see a linked
    worktree appear.
    """
    with pytest.raises(WorktreeError):
        create_worktree(repo_path=str(git_repo), branch_name="from-flag", base_branch=option_like)
    # Still only the main work tree — no linked worktree was added, proving
    # git treated the value as a (rejected) rev rather than a flag that
    # would have run `worktree add`. If `-f` were parsed as --force, the
    # count would be 2.
    assert _worktree_count(git_repo) == 1


def test_create_worktree_duplicate_branch_fails(git_repo: Path) -> None:
    """Creating two worktrees for the same branch name fails loud with the friendly error."""
    create_worktree(repo_path=str(git_repo), branch_name="dup")
    with pytest.raises(WorktreeError) as exc:
        create_worktree(repo_path=str(git_repo), branch_name="dup")
    # The pre-check catches the existing branch before git's raw error;
    # we must NOT silently reuse the existing worktree.
    assert "already exists" in exc.value.message


def test_create_worktree_existing_branch_no_worktree_fails(git_repo: Path) -> None:
    """A branch that exists WITHOUT a worktree is still rejected by the pre-check.

    Proves the pre-check keys off branch existence, not directory
    occupancy — creating a worktree for a plain pre-existing branch
    would otherwise hit git's raw error.
    """
    _git(git_repo, "branch", "preexisting")
    with pytest.raises(WorktreeError) as exc:
        create_worktree(repo_path=str(git_repo), branch_name="preexisting")
    assert "already exists" in exc.value.message
    assert "preexisting" in exc.value.message


def test_create_worktree_existing_branch_recreates_after_dir_deleted(git_repo: Path) -> None:
    """A branch whose worktree directory was deleted can be checked back out.

    Simulates the deleted-worktree fork: the directory is rm'd from disk
    (leaving a stale registration), then ``existing_branch=True`` prunes
    the stale entry and adds a fresh worktree for the same branch.
    """
    import shutil

    created = create_worktree(repo_path=str(git_repo), branch_name="fix-1")
    shutil.rmtree(created.worktree_path)
    recreated = create_worktree(repo_path=str(git_repo), branch_name="fix-1", existing_branch=True)
    assert recreated.branch == "fix-1"
    assert Path(recreated.worktree_path).is_dir()
    assert _current_branch(Path(recreated.worktree_path)) == "fix-1"


def test_create_worktree_existing_branch_missing_branch_fails(git_repo: Path) -> None:
    """``existing_branch=True`` for a branch that doesn't exist fails loud."""
    with pytest.raises(WorktreeError) as exc:
        create_worktree(repo_path=str(git_repo), branch_name="ghost", existing_branch=True)
    assert "does not exist" in exc.value.message
    assert _worktree_count(git_repo) == 1


def test_create_worktree_existing_branch_live_worktree_fails(git_repo: Path) -> None:
    """``existing_branch=True`` refuses a branch checked out in a LIVE worktree.

    Two sessions must never share one working tree; only a stale (deleted-
    from-disk) registration is pruned, a live one aborts.
    """
    create_worktree(repo_path=str(git_repo), branch_name="busy")
    with pytest.raises(WorktreeError) as exc:
        create_worktree(repo_path=str(git_repo), branch_name="busy", existing_branch=True)
    assert "already checked out" in exc.value.message
    assert _worktree_count(git_repo) == 2


def test_create_worktree_existing_branch_rejects_base_branch(git_repo: Path) -> None:
    """``existing_branch`` + ``base_branch`` is contradictory and rejected."""
    _git(git_repo, "branch", "have")
    with pytest.raises(WorktreeError) as exc:
        create_worktree(
            repo_path=str(git_repo),
            branch_name="have",
            base_branch="main",
            existing_branch=True,
        )
    assert "base_branch" in exc.value.message


def test_create_worktree_checkout_outlasting_command_timeout_completes(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A large repo's slow checkout finishes instead of hitting the per-command git timeout."""
    _commit_slow_smudge_file(git_repo, delay_s=3)
    monkeypatch.setattr(git_worktree_module, "_GIT_TIMEOUT_S", 1.0)

    created = create_worktree(repo_path=str(git_repo), branch_name="large-checkout")

    assert (Path(created.worktree_path) / "slow.bin").read_text() == "payload\n"
    assert _current_branch(Path(created.worktree_path)) == "large-checkout"


def test_create_worktree_non_repo_fails(tmp_path: Path) -> None:
    """A directory that isn't a git repo is rejected."""
    plain = tmp_path / "plain"
    plain.mkdir()
    with pytest.raises(WorktreeError) as exc:
        create_worktree(repo_path=str(plain), branch_name="x")
    assert "not a git repository" in exc.value.message


def test_remove_worktree_deletes_dir_and_branch(git_repo: Path) -> None:
    """``delete_branch=True`` removes the directory AND the branch."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/login")
    remove_worktree(
        worktree_path=created.worktree_path, branch="feature/login", delete_branch=True
    )
    # Directory gone (git worktree remove --force ran)...
    assert not Path(created.worktree_path).exists()
    # ...and the branch deleted (git branch -D ran, after the worktree
    # was removed — git would refuse otherwise).
    assert not _branch_exists(git_repo, "feature/login")


def test_worktree_removal_risks_detects_untracked_dirty_and_unpushed(git_repo: Path) -> None:
    """Detect work that forced removal would otherwise silently destroy."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/risks")
    path = Path(created.worktree_path)
    _git(git_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    risks = git_worktree_module.worktree_removal_risks(str(path))
    assert risks == {"dirty": 0, "unpushed": 0, "branch": "feature/risks"}
    (path / "new.txt").write_text("new")
    assert git_worktree_module.worktree_removal_risks(str(path))["dirty"] == 1
    _git(path, "add", "new.txt")
    _git(path, "commit", "-m", "new work")
    assert git_worktree_module.worktree_removal_risks(str(path))["unpushed"] == 1
    (path / "new.txt").write_text("changed")
    assert git_worktree_module.worktree_removal_risks(str(path))["dirty"] == 1
    _git(git_repo, "update-ref", "refs/remotes/origin/feature", "feature/risks")
    assert git_worktree_module.worktree_removal_risks(str(path))["unpushed"] == 0


@pytest.mark.parametrize("flag", ["--assume-unchanged", "--skip-worktree"])
def test_removal_risks_detects_hidden_index_files(git_repo: Path, flag: str) -> None:
    """Hidden index flags must not let removal destroy tracked edits."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/hidden")
    path = Path(created.worktree_path)
    tracked = path / "README.md"
    _git(path, "update-index", flag, tracked.name)
    tracked.write_text("hidden edit")
    dirty = git_worktree_module.worktree_removal_risks(str(path))["dirty"]
    assert isinstance(dirty, int) and dirty > 0


def test_removal_risks_handles_non_utf8_branch_name(git_repo: Path) -> None:
    """Git branch names with raw bytes must not crash the safety check."""
    subprocess.run([b"git", b"branch", b"bad-\xff"], cwd=git_repo, check=True)
    subprocess.run(
        [b"git", b"checkout", b"bad-\xff"], cwd=git_repo, check=True, capture_output=True
    )
    risks = git_worktree_module.worktree_removal_risks(str(git_repo))
    assert risks["branch"] == "bad-\ufffd"


def test_unforced_remove_keeps_dirty_worktree_at_its_path(git_repo: Path) -> None:
    """A refused removal must put the quarantined worktree back."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/race")
    path = Path(created.worktree_path)
    (path / "new.txt").write_text("unsaved")
    risks = remove_worktree_if_safe(worktree_path=str(path))
    assert risks is not None and risks["dirty"] == 1
    assert (path / "new.txt").read_text() == "unsaved"
    assert str(path) in {tree.path for tree in list_worktrees(repo_path=str(git_repo))}


@pytest.mark.parametrize("late_work", ["untracked_file", "detached_commit"])
async def test_guarded_remove_keeps_work_made_after_the_risk_check(
    monkeypatch: pytest.MonkeyPatch, git_repo: Path, late_work: str
) -> None:
    """Work made between the risk check and ``git worktree remove`` must not be lost."""
    _git(git_repo, "config", "status.showUntrackedFiles", "no")
    _git(git_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/late")
    path = Path(created.worktree_path)
    made: list[str] = []
    run_git = git_worktree_module._exec_git

    def write_late_work() -> None:
        try:
            if late_work == "untracked_file":
                (path / "late.txt").write_text("late")
            else:
                _git(path, "checkout", "-q", "--detach")
                _git(path, "commit", "-q", "--allow-empty", "-m", "late")
            made.append(late_work)
        except OSError:
            pass  # The writer was told its path is gone, so nothing is lost.

    def barrier(args: list[str], *, cwd: str, timeout: float) -> subprocess.CompletedProcess[str]:
        if "remove" in args:
            write_late_work()
        return run_git(args, cwd=cwd, timeout=timeout)

    monkeypatch.setattr(git_worktree_module, "_exec_git", barrier)
    await _make_host_process()._handle_remove_worktree(HostRemoveWorktreeFrame("r", str(path)))

    assert not made or path.is_dir(), f"{late_work} succeeded and was then destroyed"


def test_unforced_remove_keeps_commit_only_the_reflog_reaches(git_repo: Path) -> None:
    """A detached commit left behind exists only in the worktree's HEAD reflog."""
    _git(git_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/detached")
    path = Path(created.worktree_path)
    _git(path, "checkout", "-q", "--detach")
    _git(path, "commit", "-q", "--allow-empty", "-m", "only in the reflog")
    _git(path, "checkout", "-q", "feature/detached")

    risks = remove_worktree_if_safe(worktree_path=str(path))

    assert risks is not None and risks["unpushed"] == 1
    assert path.is_dir()


def test_removal_risks_ignores_unchanged_flagged_files(git_repo: Path) -> None:
    """Index flags alone are not unsaved work; they must not block cleanup."""
    (git_repo / "link").symlink_to("README.md")
    (git_repo / "sparse.txt").write_text("sparse")
    _git(git_repo, "add", "link", "sparse.txt")
    _git(git_repo, "commit", "-q", "-m", "flagged files")
    _git(git_repo, "update-index", "--assume-unchanged", "README.md", "link")
    _git(git_repo, "update-index", "--skip-worktree", "sparse.txt")
    (git_repo / "sparse.txt").unlink()
    assert git_worktree_module.worktree_removal_risks(str(git_repo))["dirty"] == 0


@pytest.mark.parametrize("on_remote", [True, False])
def test_unforced_remove_decides_branch_deletion_before_removing(
    git_repo: Path, on_remote: bool
) -> None:
    """``git branch -d`` refusing after removal would leave a half-done cleanup."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/unmerged")
    path = Path(created.worktree_path)
    _git(path, "commit", "-q", "--allow-empty", "-m", "not merged into main")
    if on_remote:
        _git(git_repo, "update-ref", "refs/remotes/origin/other", "feature/unmerged")

    risks = remove_worktree_if_safe(
        worktree_path=str(path), branch="feature/unmerged", delete_branch=True
    )

    assert (risks is None) is on_remote
    assert path.exists() is not on_remote
    assert _branch_exists(git_repo, "feature/unmerged") is not on_remote


def test_cleanup_listing_tolerates_non_utf8_branch_name(git_repo: Path) -> None:
    """One raw-byte branch name elsewhere must not fail the archive preflight."""
    other = git_repo.parent / "other-tree"
    subprocess.run(
        [b"git", b"worktree", b"add", b"-b", b"bad-\xff", bytes(other)],
        cwd=git_repo,
        check=True,
        capture_output=True,
    )
    trees = list_worktrees(repo_path=str(git_repo), for_cleanup=True)
    assert "bad-\ufffd" in {tree.branch for tree in trees}


def test_remove_worktree_keeps_branch_when_flag_false(git_repo: Path) -> None:
    """``delete_branch=False`` removes the directory but keeps the branch."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/keep")
    remove_worktree(
        worktree_path=created.worktree_path, branch="feature/keep", delete_branch=False
    )
    assert not Path(created.worktree_path).exists()
    # Branch survives — only the checkout directory was removed.
    assert _branch_exists(git_repo, "feature/keep")


@pytest.mark.parametrize("branch", ["--all", "feature name", "feature..guard"])
def test_remove_worktree_rejects_invalid_branch_before_removing(
    git_repo: Path, branch: str
) -> None:
    """A branch name git could read as an option fails before anything is removed."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/guard")
    with pytest.raises(WorktreeError):
        remove_worktree(worktree_path=created.worktree_path, branch=branch, delete_branch=True)
    assert Path(created.worktree_path).is_dir()
    assert _branch_exists(git_repo, "feature/guard")


def test_remove_worktree_reports_branch_failure_after_removal(git_repo: Path) -> None:
    """Branch deletion failures must report that the worktree is already gone."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/removed")
    with pytest.raises(git_worktree_module.WorktreeBranchDeletionError):
        remove_worktree(worktree_path=created.worktree_path, branch="missing", delete_branch=True)
    assert not Path(created.worktree_path).exists()


def test_remove_worktree_missing_path_fails(git_repo: Path) -> None:
    """Removing a non-existent worktree path fails loud."""
    with pytest.raises(WorktreeError) as exc:
        remove_worktree(
            worktree_path=str(git_repo.parent / "myrepo-worktrees" / "ghost"),
            branch=None,
            delete_branch=False,
        )
    assert "does not exist" in exc.value.message


def test_list_worktrees_returns_main_first(git_repo: Path) -> None:
    """With no linked worktrees, only the main tree is listed."""
    result = list_worktrees(repo_path=str(git_repo))
    assert len(result) == 1
    main = result[0]
    assert main.path == str(git_repo)
    assert main.branch == "main"
    assert main.is_main is True
    assert main.detached is False
    assert isinstance(main.updated_at, int)


@pytest.mark.parametrize(
    "remote_url",
    [
        "https://github.com/omnigent-ai/omnigent.git",
        "https://gitlab.com/acme/repo.git",
        "git@github-personal:omnigent-ai/omnigent.git",
        "ssh://git@github.enterprise.example/omnigent-ai/omnigent.git",
        "https://[invalid/repo",
    ],
)
def test_list_worktrees_does_not_depend_on_remote_url(git_repo: Path, remote_url: str) -> None:
    """Local worktree support is independent of the configured remote."""
    _git(git_repo, "remote", "add", "origin", remote_url)
    result = list_worktrees(repo_path=str(git_repo))
    assert len(result) == 1
    assert result[0].path == str(git_repo)
    assert result[0].branch == "main"
    assert result[0].is_main is True


def test_list_worktrees_includes_linked(git_repo: Path) -> None:
    """A created worktree shows up with its branch and is not flagged main."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/login")
    result = list_worktrees(repo_path=str(git_repo))
    # Main first, then the linked worktree.
    assert result[0].is_main is True
    linked = next(w for w in result if not w.is_main)
    assert linked.path == created.worktree_path
    assert linked.branch == "feature/login"
    assert linked.detached is False
    assert isinstance(linked.updated_at, int)


def test_list_worktrees_status_reports_divergence_dirty_and_failed_tree(
    git_repo: Path, tmp_path: Path
) -> None:
    """Status must not lose divergence or let one missing checkout break the list."""
    origin = tmp_path / "origin.git"
    _git(tmp_path, "init", "--bare", "-q", str(origin))
    _git(git_repo, "remote", "add", "origin", str(origin))
    _git(git_repo, "push", "-u", "origin", "main")
    _git(git_repo, "remote", "set-head", "origin", "main")
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/status")
    linked = Path(created.worktree_path)
    _git(linked, "branch", "--set-upstream-to=origin/main")
    for index in range(2):
        (linked / f"commit-{index}").write_text("content")
        _git(linked, "add", ".")
        _git(linked, "commit", "-q", "-m", f"feature {index}")
    (git_repo / "upstream").write_text("upstream")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-q", "-m", "upstream")
    _git(git_repo, "push", "origin", "main")
    (linked / "README.md").write_text("modified")
    (linked / "untracked").write_text("new")
    missing = create_worktree(repo_path=str(git_repo), branch_name="feature/missing")
    Path(missing.worktree_path).rename(tmp_path / "moved")

    trees = {tree.path: tree for tree in list_worktrees(repo_path=str(git_repo), with_status=True)}
    status = trees[str(linked)]
    assert status.status_state == "ready"
    assert trees[str(git_repo)].status_state == "ready"
    assert (status.ahead, status.behind, status.upstream, status.upstream_kind) == (
        2,
        1,
        "origin/main",
        "tracking",
    )
    assert (status.dirty, status.last_commit_subject) == (2, "feature 1")
    failed = trees[missing.worktree_path]
    assert failed.status_state == "error"
    assert (failed.ahead, failed.behind, failed.dirty, failed.last_commit_subject) == (
        None,
        None,
        None,
        None,
    )
    _git(linked, "branch", "--unset-upstream")
    status = next(
        t
        for t in list_worktrees(repo_path=str(git_repo), with_status=True)
        if t.path == str(linked)
    )
    assert (status.ahead, status.behind, status.upstream, status.upstream_kind) == (
        2,
        1,
        "origin/HEAD",
        "base",
    )


def test_list_status_counts_each_untracked_file_despite_config(git_repo: Path) -> None:
    """Hidden untracked files and directory collapsing must not undercount changes."""
    _git(git_repo, "config", "status.showUntrackedFiles", "no")
    directory = git_repo / "new-dir"
    directory.mkdir()
    (directory / "one").write_text("1")
    (directory / "two").write_text("2")
    assert list_worktrees(repo_path=str(git_repo), with_status=True)[0].dirty == 2


def test_list_status_uses_normal_untracked_mode_and_caps_count(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Status keeps ``--untracked-files=normal`` and caps untracked file counting."""
    _git(git_repo, "config", "status.showUntrackedFiles", "no")
    directory = git_repo / "new-dir"
    directory.mkdir()
    for index in range(10):
        (directory / f"file-{index}").write_text(str(index))

    monkeypatch.setattr(git_worktree_module, "_UNTRACKED_FILE_COUNT_LIMIT", 5)
    original = git_worktree_module._run_git
    status_args: list[list[str]] = []

    def run(args: list[str], *, cwd: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if "status" in args:
            status_args.append(args)
        return original(args, cwd=cwd, **kwargs)

    monkeypatch.setattr(git_worktree_module, "_run_git", run)
    tree = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert tree.dirty == 5
    assert len(status_args) == 1
    assert "--untracked-files=normal" in status_args[0]
    assert "--untracked-files=all" not in status_args[0]


def test_list_status_bounds_slow_fingerprint_by_deadline(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stalled freshness fingerprint lookup must not exceed the listing deadline."""
    import threading
    import time as real_time

    slow = create_worktree(repo_path=str(git_repo), branch_name="slow-fp")
    original_fp = git_worktree_module._worktree_status_fingerprint
    release = threading.Event()

    def slow_fp(
        tree: git_worktree_module.WorktreeInfo, common_dir: str
    ) -> tuple[object, ...] | None:
        if tree.path == slow.worktree_path:
            release.wait(timeout=3.0)
            return None
        return original_fp(tree, common_dir)

    monkeypatch.setattr(git_worktree_module, "_worktree_status_fingerprint", slow_fp)
    trees = list_worktrees(repo_path=str(git_repo))
    for tree in trees:
        tree.status_state = "error"

    started = real_time.monotonic()
    try:
        git_worktree_module._add_worktree_statuses(
            trees, repo_root=str(git_repo), deadline=started + 1.0
        )
        elapsed = real_time.monotonic() - started
    finally:
        release.set()

    by_path = {tree.path: tree for tree in trees}
    assert elapsed < 2.0
    assert by_path[slow.worktree_path].dirty is None
    assert by_path[slow.worktree_path].status_state == "error"
    assert by_path[str(git_repo)].status_state == "ready"
    assert by_path[str(git_repo)].dirty == 0


def test_list_status_reuses_cache_within_ttl_and_invalidates_on_change(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Repeated listings reuse cached status until TTL expires or freshness signals change."""
    clock = [100.0]
    monkeypatch.setattr(git_worktree_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    original = git_worktree_module._run_git
    status_calls = 0

    def run(args: list[str], *, cwd: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        nonlocal status_calls
        if "status" in args:
            status_calls += 1
        return original(args, cwd=cwd, **kwargs)

    monkeypatch.setattr(git_worktree_module, "_run_git", run)

    first = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert first.status_state == "ready"
    assert first.dirty == 0
    assert status_calls == 1

    # Within TTL and unchanged: cache hit spawns no new git status.
    clock[0] += 10.0
    second = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert second.status_state == "ready"
    assert second.dirty == 0
    assert status_calls == 1

    # Past TTL: rescans.
    clock[0] += git_worktree_module._STATUS_CACHE_TTL_S
    third = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert third.status_state == "ready"
    assert status_calls == 2

    # Worktree root dir change within TTL: invalidates cache and rescans.
    (git_repo / "new.txt").write_text("dirty")
    fourth = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert fourth.dirty == 1
    assert status_calls == 3


def test_list_status_bounds_concurrency_across_repos(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent listings across repositories never exceed the global status cap."""
    import threading
    import time as real_time

    repos: list[Path] = []
    for repo_index in range(6):
        repo = (tmp_path / f"repo-{repo_index}").resolve()
        repo.mkdir()
        _git(repo, "init", "-q", "-b", "main")
        (repo / "README.md").write_text("hi")
        _git(repo, "add", ".")
        _git(repo, "commit", "-q", "-m", "init")
        create_worktree(repo_path=str(repo), branch_name="wt-1")
        repos.append(repo)

    original = git_worktree_module._run_git
    lock = threading.Lock()
    active = 0
    max_active = 0

    def run(args: list[str], *, cwd: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        nonlocal active, max_active
        is_status = "status" in args
        if is_status:
            with lock:
                active += 1
                max_active = max(max_active, active)
            try:
                real_time.sleep(0.08)
                return original(args, cwd=cwd, **kwargs)
            finally:
                with lock:
                    active -= 1
        return original(args, cwd=cwd, **kwargs)

    monkeypatch.setattr(git_worktree_module, "_run_git", run)

    results: list[list[git_worktree_module.WorktreeInfo]] = []
    errors: list[BaseException] = []

    def worker(repo_path: Path) -> None:
        try:
            trees = list_worktrees(repo_path=str(repo_path), with_status=True)
            with lock:
                results.append(trees)
        except BaseException as exc:  # pragma: no cover - surfaced by assert below
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=worker, args=(repo,)) for repo in repos]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not errors
    assert len(results) == len(repos)
    assert all(tree.status_state == "ready" for trees in results for tree in trees)
    assert max_active <= git_worktree_module._MAX_CONCURRENT_STATUS_SCANS


def test_list_status_coalesces_concurrent_listings_of_same_repo(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent listings of the same repository share one status scan."""
    import threading
    import time as real_time

    (git_repo / "untracked.txt").write_text("dirty")
    callers = 5
    barrier = threading.Barrier(callers)
    original = git_worktree_module._run_git
    lock = threading.Lock()
    status_calls = 0

    def run(args: list[str], *, cwd: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        nonlocal status_calls
        result = original(args, cwd=cwd, **kwargs)
        if args == ["rev-parse", "--git-common-dir"]:
            barrier.wait(timeout=10)
        elif "status" in args:
            with lock:
                status_calls += 1
            real_time.sleep(0.1)
        return result

    monkeypatch.setattr(git_worktree_module, "_run_git", run)

    results: list[list[git_worktree_module.WorktreeInfo]] = []
    errors: list[BaseException] = []

    def worker() -> None:
        try:
            trees = list_worktrees(repo_path=str(git_repo), with_status=True)
            with lock:
                results.append(trees)
        except BaseException as exc:  # pragma: no cover - surfaced by assert below
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(callers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not errors
    assert len(results) == callers
    assert status_calls == 1
    assert all(trees[0].status_state == "ready" and trees[0].dirty == 1 for trees in results)


def test_list_status_uses_optional_locks_zero_and_low_priority(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Status scans set GIT_OPTIONAL_LOCKS=0 and prepend low-priority wrappers when available."""
    real_run = subprocess.run
    seen: list[tuple[list[str], dict[str, str]]] = []

    def run(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if "status" in argv:
            seen.append((argv, dict(kwargs.get("env", {}))))
        return real_run(argv, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    tree = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert tree.status_state == "ready"
    assert len(seen) == 1
    argv, env = seen[0]
    assert env.get("GIT_OPTIONAL_LOCKS") == "0"
    prefix = list(git_worktree_module._LOW_PRIORITY_PREFIX)
    assert argv[: len(prefix)] == prefix
    assert argv[len(prefix)] == "git"


@pytest.mark.parametrize("replacement", ["empty-dir", "unrelated-repo", "sibling-entry"])
def test_list_status_rejects_recreated_nested_checkout(
    git_repo: Path, tmp_path: Path, replacement: str
) -> None:
    """A replaced worktree must not report a parent, unrelated, or sibling checkout."""
    sibling = tmp_path / "sibling"
    _git(git_repo, "worktree", "add", "-b", "sibling", str(sibling))
    nested = git_repo / "nested"
    _git(git_repo, "worktree", "add", "-b", "nested", str(nested))
    nested.rename(tmp_path / "moved-nested")
    nested.mkdir()
    if replacement == "unrelated-repo":
        _git(nested, "init", "-q", "-b", "main")
        _git(nested, "commit", "--allow-empty", "-q", "-m", "unrelated")
    elif replacement == "sibling-entry":
        (nested / ".git").write_text((sibling / ".git").read_text())
    result = list_worktrees(repo_path=str(git_repo), with_status=True)
    trees = {tree.path: tree for tree in result}
    replaced = trees[str(nested)]
    assert (replaced.dirty, replaced.ahead, replaced.last_commit_subject) == (None, None, None)
    assert trees[str(sibling)].dirty == 0


def test_list_status_uses_remote_ref_when_tag_shadows_origin_head(git_repo: Path) -> None:
    """A similarly named tag must not override the remote default base."""
    _git(git_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _git(git_repo, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")
    (git_repo / "new").write_text("new")
    _git(git_repo, "add", "new")
    _git(git_repo, "commit", "-q", "-m", "new")
    _git(git_repo, "tag", "origin/HEAD")
    tree = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert (tree.upstream, tree.ahead, tree.behind) == ("origin/HEAD", 1, 0)


def test_list_status_isolates_git_decoding_error(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A decoding error in one checkout must not abort the listing."""
    created = create_worktree(repo_path=str(git_repo), branch_name="encoding")
    original = git_worktree_module._run_git

    def run(args: list[str], *, cwd: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if cwd == created.worktree_path:
            raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")
        return original(args, cwd=cwd, **kwargs)

    monkeypatch.setattr(git_worktree_module, "_run_git", run)
    trees = list_worktrees(repo_path=str(git_repo), with_status=True)
    assert trees[0].dirty == 0
    assert trees[1].dirty is None


def test_list_status_decodes_non_utf8_git_output(git_repo: Path) -> None:
    """A configured non-UTF-8 log encoding must not abort the list."""
    _git(git_repo, "config", "i18n.logOutputEncoding", "ISO-8859-1")
    _git(git_repo, "commit", "--allow-empty", "-q", "-m", "café")
    assert (
        list_worktrees(repo_path=str(git_repo), with_status=True)[0].last_commit_subject == "café"
    )


def test_list_status_bounds_each_git_call(git_repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Slow git commands must receive a short timeout within the overall budget."""
    original = git_worktree_module._run_git
    bounds: list[float] = []

    def run(
        args: list[str], *, cwd: str, timeout: float | None = None, **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        if args[:2] == ["-c", "i18n.logOutputEncoding=UTF-8"]:
            assert timeout is not None
            bounds.append(timeout)
        return original(args, cwd=cwd, timeout=timeout, **kwargs)

    monkeypatch.setattr(git_worktree_module, "_run_git", run)
    assert list_worktrees(repo_path=str(git_repo), with_status=True)[0].dirty == 0
    assert bounds and all(0 < bound <= 15 for bound in bounds)


def test_list_status_stops_slow_git_at_budget(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A slow git runner must not start more status commands after the budget."""
    original = git_worktree_module._run_git
    clock = [0.0]
    commands: list[str] = []

    def run(args: list[str], *, cwd: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        result = original(args, cwd=cwd, **kwargs)
        if args[:2] == ["-c", "i18n.logOutputEncoding=UTF-8"]:
            commands.append(args[2])
            clock[0] += 61.0
        return result

    monkeypatch.setattr(git_worktree_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(git_worktree_module, "_run_git", run)
    tree = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert tree.dirty is None
    assert commands == ["rev-parse"]


def test_list_status_budget_returns_unfinished_worktrees(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stalled status worker must not block or mutate the returned listing."""
    from concurrent.futures import Future

    calls: list[object] = []

    class Executor:
        def __init__(self, *, max_workers: int) -> None:
            calls.append(max_workers)

        def submit(self, *args: object) -> Future[Any]:
            return Future()

        def shutdown(self, *, wait: bool, cancel_futures: bool) -> None:
            calls.append((wait, cancel_futures))

    def wait(futures: object, *, timeout: float) -> tuple[set[Any], set[Any]]:
        calls.append(timeout)
        return set(), set(futures)  # type: ignore[arg-type]

    monkeypatch.setattr(git_worktree_module, "ThreadPoolExecutor", Executor, raising=False)
    monkeypatch.setattr(git_worktree_module, "wait", wait, raising=False)
    tree = list_worktrees(repo_path=str(git_repo), with_status=True)[0]
    assert tree.dirty is None
    assert calls == [4, 60.0, (False, True)]


def test_list_worktrees_fetches_all_timestamps_with_one_git_command(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Timestamp metadata stays O(1) as the number of worktrees grows."""
    monkeypatch.setenv("GIT_COMMITTER_DATE", "@1700000000 +0000")
    _git(git_repo, "commit", "--amend", "--no-edit")
    expected_timestamps = {_rev_parse(git_repo): 1_700_000_000}
    for index in range(4):
        created = create_worktree(repo_path=str(git_repo), branch_name=f"feature/{index}")
        worktree_path = Path(created.worktree_path)
        timestamp = 1_700_000_001 + index
        monkeypatch.setenv("GIT_COMMITTER_DATE", f"@{timestamp} +0000")
        _git(worktree_path, "commit", "--allow-empty", "-m", f"worktree {index}")
        expected_timestamps[_rev_parse(worktree_path)] = timestamp
    create_worktree(repo_path=str(git_repo), branch_name="feature/shared-head")

    original_run_git = git_worktree_module._run_git
    timestamp_calls: list[list[str]] = []

    def run_git(args: list[str], *, cwd: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if "--format=%H%x00%ct" in args:
            timestamp_calls.append(args)
        return original_run_git(args, cwd=cwd, **kwargs)

    monkeypatch.setattr(git_worktree_module, "_run_git", run_git)

    result = list_worktrees(repo_path=str(git_repo))

    assert len(result) == 6
    assert len(timestamp_calls) == 1
    assert timestamp_calls[0][:3] == ["log", "--no-walk=unsorted", "--format=%H%x00%ct"]
    assert timestamp_calls[0][-1] == "--"
    assert set(timestamp_calls[0][3:-1]) == {
        _rev_parse(Path(worktree.path)) for worktree in result
    }
    assert all(
        worktree.updated_at == expected_timestamps[_rev_parse(Path(worktree.path))]
        for worktree in result
    )


def test_list_worktrees_from_linked_resolves_same_list(git_repo: Path) -> None:
    """Listing from inside a linked worktree resolves the main repo's full list."""
    created = create_worktree(repo_path=str(git_repo), branch_name="feature/a")
    nested = Path(created.worktree_path) / "nested"
    nested.mkdir()
    # A subdirectory of the linked worktree resolves both checkouts.
    result = list_worktrees(repo_path=str(nested))
    paths = {w.path for w in result}
    assert str(git_repo) in paths
    assert created.worktree_path in paths


def test_list_worktrees_reports_detached_head(git_repo: Path) -> None:
    """A detached-HEAD worktree lists with ``branch=None`` and ``detached=True``."""
    head = _rev_parse(git_repo)
    wt = git_repo.parent / "myrepo-worktrees" / "detached"
    wt.parent.mkdir(parents=True, exist_ok=True)
    # Add a worktree checked out at a bare commit → detached HEAD.
    _git(git_repo, "worktree", "add", "--detach", str(wt), head)
    result = list_worktrees(repo_path=str(git_repo))
    detached = next(w for w in result if w.path == str(wt))
    assert detached.branch is None
    assert detached.detached is True


def test_list_worktrees_non_git_path_fails(tmp_path: Path) -> None:
    """A non-git directory fails loud (the route maps this to 'no worktrees')."""
    plain = (tmp_path / "plain").resolve()
    plain.mkdir()
    with pytest.raises(WorktreeError) as exc:
        list_worktrees(repo_path=str(plain))
    assert exc.value.message == f"not a git repository: {plain}"


def test_list_worktrees_preserves_invalid_config_error(git_repo: Path) -> None:
    """A broken config is not evidence that an existing repository is non-Git."""
    (git_repo / ".git" / "config").write_text("[broken\n")
    with pytest.raises(WorktreeError, match=r"git worktree list failed.*bad config line"):
        list_worktrees(repo_path=str(git_repo))


@pytest.mark.parametrize(
    "stderr",
    [
        "fatal: cannot access '.git/config': Permission denied",
        "fatal: detected dubious ownership in repository at '/repo'",
        "",
    ],
)
def test_list_worktrees_preserves_probe_failure(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch, stderr: str
) -> None:
    """Unknown probe failures retain diagnostics instead of claiming non-Git."""
    monkeypatch.setenv("LC_ALL", "fr_FR.UTF-8")
    failed = subprocess.CompletedProcess(
        args=["git", "worktree", "list", "--porcelain"],
        returncode=128,
        stdout="",
        stderr=stderr,
    )
    with patch("omnigent.host.git_worktree.subprocess.run", return_value=failed) as run:
        with pytest.raises(WorktreeError) as exc:
            list_worktrees(repo_path=str(git_repo))
    suffix = f": {stderr}" if stderr else ""
    assert exc.value.message == f"git worktree list failed (exit 128){suffix}"
    assert run.call_args.kwargs["env"]["LC_ALL"] == "C"
    # Git must never wait on a credential prompt the server cannot show.
    assert run.call_args.kwargs["env"]["GIT_TERMINAL_PROMPT"] == "0"
    assert run.call_args.kwargs["stdin"] is subprocess.DEVNULL


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "-leading",
        "a..b",
        "a/.hidden",
        "x.lock",
        "x.lock/y",
        "a b",
        "a~b",
        "a:b",
        "/lead",
        "trail/",
    ],
)
def test_validate_branch_name_rejects_bad(bad: str) -> None:
    """Branch names violating git ref-format are rejected before reaching argv."""
    with pytest.raises(WorktreeError):
        validate_branch_name(bad)


@pytest.mark.parametrize("good", ["feature/login", "fix-123", "a/b/c", "release_2", "v1.2"])
def test_validate_branch_name_accepts_good(good: str) -> None:
    """Well-formed branch names pass validation."""
    validate_branch_name(good)  # must not raise


@pytest.mark.parametrize("branch_has_directory", [True, False])
def test_existing_branch_directory_probe_ignores_same_named_tag(
    git_repo: Path, branch_has_directory: bool
) -> None:
    """Directory validation must inspect the branch that worktree add checks out."""
    before = _rev_parse(git_repo)
    source = git_repo / "web"
    source.mkdir()
    (source / "index.txt").write_text("tracked")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-m", "add web")
    after = _rev_parse(git_repo)
    _git(git_repo, "branch", "feature", after if branch_has_directory else before)
    _git(git_repo, "tag", "feature", before if branch_has_directory else after)
    if branch_has_directory:
        created = create_worktree(
            repo_path=str(source), branch_name="feature", existing_branch=True
        )
        assert Path(created.workspace).is_dir()
        assert (
            next(
                tree.branch
                for tree in list_worktrees(repo_path=created.worktree_path)
                if tree.path == created.worktree_path
            )
            == "feature"
        )
    else:
        with pytest.raises(WorktreeError, match="does not exist"):
            create_worktree(repo_path=str(source), branch_name="feature", existing_branch=True)


@pytest.mark.parametrize("replacement", ["file", "symlink"])
def test_remove_worktree_rejects_replaced_root(git_repo: Path, replacement: str) -> None:
    """A stale cleanup path must not remove a symlink target or raise an unhandled OS error."""
    original = create_worktree(repo_path=str(git_repo), branch_name="original")
    target = create_worktree(repo_path=str(git_repo), branch_name="target")
    remove_worktree(worktree_path=original.worktree_path)
    path = Path(original.worktree_path)
    if replacement == "file":
        path.write_text("replacement")
    else:
        path.symlink_to(target.worktree_path, target_is_directory=True)
    with pytest.raises(WorktreeError):
        remove_worktree(worktree_path=str(path), branch="original", delete_branch=True)
    assert Path(target.worktree_path).is_dir()
    assert _branch_exists(git_repo, "original")
    assert _branch_exists(git_repo, "target")


def test_worktree_picker_accepts_symlinked_prefix(git_repo: Path) -> None:
    """Picker paths may include a legitimate symlink such as macOS /tmp."""
    alias = git_repo.parent / "alias"
    alias.symlink_to(git_repo.parent, target_is_directory=True)
    created = create_worktree(repo_path=str(git_repo), branch_name="feature")
    trees = list_worktrees(repo_path=str(alias / git_repo.name))
    assert [tree.path for tree in trees] == [str(git_repo), created.worktree_path]


@pytest.mark.parametrize("mode", ["base", "head", "existing"])
def test_directory_validation_survives_revision_moving(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Ref movement cannot make creation succeed with a missing session directory."""
    before = _rev_parse(git_repo)
    source = git_repo / "web"
    source.mkdir()
    (source / "index.txt").write_text("tracked")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-m", "web")
    validated = _rev_parse(git_repo)
    _git(git_repo, "branch", "moving")
    real_run = git_worktree_module._run_git
    moved = False

    def move_after_validation(
        args: list[str], *, cwd: str, **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        nonlocal moved
        result = real_run(args, cwd=cwd, **kwargs)
        if args[:2] == ["cat-file", "-t"] and not moved:
            ref = "main" if mode == "head" else "moving"
            _git(git_repo, "update-ref", f"refs/heads/{ref}", before)
            moved = True
        return result

    monkeypatch.setattr(git_worktree_module, "_run_git", move_after_validation)
    if mode == "existing":
        with pytest.raises(WorktreeError, match="changed during worktree creation"):
            create_worktree(repo_path=str(source), branch_name="moving", existing_branch=True)
        assert len(list_worktrees(repo_path=str(git_repo))) == 1
        assert _rev_parse(git_repo, "refs/heads/moving") == before
    else:
        created = create_worktree(
            repo_path=str(source),
            branch_name="new",
            base_branch="moving" if mode == "base" else None,
        )
        assert Path(created.workspace).is_dir()
        assert _rev_parse(Path(created.worktree_path)) == validated
    assert moved


@pytest.mark.parametrize("auto_track", ["true", "false", "always", "simple", "inherit"])
def test_subdirectory_creation_preserves_remote_tracking(git_repo: Path, auto_track: str) -> None:
    """Pinned checkouts retain Git's native tracking policy for the requested start ref."""
    source = git_repo / "web"
    source.mkdir()
    (source / "index.txt").write_text("tracked")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-m", "web")
    _git(git_repo, "remote", "add", "origin", str(git_repo))
    _git(git_repo, "fetch", "origin")
    _git(git_repo, "config", "branch.autoSetupMerge", auto_track)
    root_created = create_worktree(
        repo_path=str(git_repo), branch_name="root-pick", base_branch="origin/main"
    )
    nested_created = create_worktree(
        repo_path=str(source), branch_name="nested-pick", base_branch="origin/main"
    )
    root_upstream = _rev_parse(Path(root_created.worktree_path), "@{upstream}")
    nested_upstream = _rev_parse(Path(nested_created.worktree_path), "@{upstream}")
    assert nested_upstream == root_upstream
    assert Path(nested_created.workspace).is_dir()


@pytest.mark.parametrize("rollback_fails", [False, True])
def test_failed_pinned_checkout_rolls_back_without_hiding_original_error(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch, rollback_fails: bool
) -> None:
    """Checkout errors remain visible even when rollback also fails."""
    source = git_repo / "web"
    source.mkdir()
    (source / "index.txt").write_text("tracked")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-m", "web")
    real_run = git_worktree_module._run_git

    def fail_checkout(
        args: list[str], *, cwd: str, **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        if args[:2] == ["checkout", "--force"]:
            return subprocess.CompletedProcess(args, 1, "", "checkout failed")
        if rollback_fails and args[:2] == ["worktree", "remove"]:
            return subprocess.CompletedProcess(args, 1, "", "rollback failed")
        return real_run(args, cwd=cwd, **kwargs)

    monkeypatch.setattr(git_worktree_module, "_run_git", fail_checkout)
    with pytest.raises(WorktreeError, match="could not check out validated"):
        create_worktree(repo_path=str(source), branch_name="new")
    assert _branch_exists(git_repo, "new") is rollback_fails
    assert len(list_worktrees(repo_path=str(git_repo))) == (2 if rollback_fails else 1)


def _commit_slow_smudge_file(repo: Path, delay_s: int) -> None:
    """Commit ``slow.bin`` behind a smudge filter that sleeps on every checkout.

    :param repo: Repository to commit into.
    :param delay_s: Seconds each checkout of the file takes.
    """
    (repo / ".gitattributes").write_text("slow.bin filter=slow\n")
    (repo / "slow.bin").write_text("payload\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "slow file")
    _git(repo, "config", "filter.slow.smudge", f"sh -c 'exec 2>/dev/null; sleep {delay_s}; cat'")
    _git(repo, "config", "filter.slow.clean", "cat")
    _git(repo, "config", "filter.slow.required", "true")


def test_create_worktree_slow_checkout_beyond_budget_times_out(git_repo: Path) -> None:
    """The create budget still bounds a slow checkout, and the error names it."""
    _commit_slow_smudge_file(git_repo, delay_s=3)

    with pytest.raises(WorktreeError, match="worktree creation timed out after 1s"):
        create_worktree(repo_path=str(git_repo), branch_name="feature/slow", timeout_s=1.0)


@dataclass
class _TimedGit:
    """Real git under a fake clock that advances by a set time per command.

    :param elapsed_s: Simulated seconds per command, keyed like ``"fetch"``
        or ``"worktree add"``.
    :param fail: Commands to report as failed instead of running.
    :param time_out: Commands that use their whole timeout and are killed.
    :param hang_after: Every command after the first one with this key also
        uses its whole timeout and is killed, e.g. ``"fetch"``.
    :param bounds: ``(command, timeout)`` each git process was given, in order.
    :param windows: ``(command, start, latest end)`` on the fake clock for
        each git process, where the latest end is when its timeout kills it.
    """

    elapsed_s: dict[str, float] = field(default_factory=dict)
    fail: set[str] = field(default_factory=set)
    time_out: set[str] = field(default_factory=set)
    hang_after: str | None = None
    bounds: list[tuple[str, float]] = field(default_factory=list)
    windows: list[tuple[str, float, float]] = field(default_factory=list)


@pytest.fixture
def timed_git(monkeypatch: pytest.MonkeyPatch) -> _TimedGit:
    """Run git processes against a controllable monotonic clock."""
    timed = _TimedGit()
    clock = [1000.0]
    real_exec = git_worktree_module._exec_git
    monkeypatch.setattr(git_worktree_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    def run(
        argv: list[str], *, cwd: str, timeout: float, lossy_utf8: bool = False
    ) -> subprocess.CompletedProcess[str]:
        command = f"worktree {argv[1]}" if argv[0] == "worktree" else argv[0]
        hangs = command in timed.time_out or timed.hang_after in {c for c, _ in timed.bounds}
        timed.bounds.append((command, timeout))
        timed.windows.append((command, clock[0], clock[0] + timeout))
        if hangs:
            clock[0] += timeout
            raise subprocess.TimeoutExpired(argv, timeout)
        clock[0] += timed.elapsed_s.get(command, 0.0)
        if command in timed.fail:
            return subprocess.CompletedProcess(argv, 1, "", f"{command} failed")
        return real_exec(argv, cwd=cwd, timeout=timeout, lossy_utf8=lossy_utf8)

    monkeypatch.setattr(git_worktree_module, "_exec_git", run)
    return timed


@pytest.mark.parametrize("hung_command", ["log", "-c"])
def test_list_status_setup_and_status_share_one_deadline(
    git_repo: Path, timed_git: _TimedGit, hung_command: str
) -> None:
    """Slow setup calls must not push the reply past the server's proxy deadline."""
    timed_git.elapsed_s["worktree list"] = 50.0
    timed_git.time_out.add(hung_command)
    trees = list_worktrees(repo_path=str(git_repo), with_status=True)
    assert [(tree.path, tree.dirty) for tree in trees] == [(str(git_repo), None)]
    assert hung_command in {command for command, _, _ in timed_git.windows}
    assert max(end for _, _, end in timed_git.windows) <= 1000.0 + 110.0


def test_list_worktrees_setup_timeout_is_a_structured_error(
    git_repo: Path, timed_git: _TimedGit
) -> None:
    """A hung ``git worktree list`` must fail before the server stops waiting."""
    timed_git.time_out.add("worktree list")
    with pytest.raises(WorktreeError, match="timed out"):
        list_worktrees(repo_path=str(git_repo), with_status=True)
    assert max(end for _, _, end in timed_git.windows) <= 1000.0 + 110.0


def test_only_status_listing_and_forced_removal_decode_git_output_lossily(
    git_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Create and plain listing decode strictly; status listing and forced removal may not."""
    _git(git_repo, "branch", "existing")
    real_run = subprocess.run
    decoding: list[str | None] = []

    def run(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        decoding.append(kwargs.get("errors"))
        return real_run(argv, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    created = create_worktree(
        repo_path=str(git_repo), branch_name="existing", existing_branch=True
    )
    assert set(decoding) == {None}
    decoding.clear()
    list_worktrees(repo_path=str(git_repo))
    assert set(decoding) == {None}
    # Not asserted: once git has acted, a decode error must not abort the removal.
    remove_worktree(worktree_path=created.worktree_path, branch="existing", delete_branch=True)
    decoding.clear()
    list_worktrees(repo_path=str(git_repo), with_status=True)
    assert set(decoding) == {"replace"}


def _subdirectory_repo_with_unfetched_base(repo: Path) -> Path:
    """Add ``web/`` and an ``origin`` whose ``main`` must be fetched first.

    :returns: The ``web`` directory, so create pins and checks out a commit.
    """
    (repo / "web").mkdir()
    (repo / "web" / "index.html").write_text("<html></html>")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "add web")
    _git(repo, "remote", "add", "origin", str(repo))
    return repo / "web"


def test_create_worktree_size_scaling_commands_share_one_budget(
    git_repo: Path, timed_git: _TimedGit
) -> None:
    """Fetch, ``worktree add`` and ``checkout`` draw on one budget; metadata keeps its bound."""
    source = _subdirectory_repo_with_unfetched_base(git_repo)
    timed_git.elapsed_s.update({"fetch": 100.0, "worktree add": 200.0})

    create_worktree(
        repo_path=str(source),
        branch_name="feature/budget",
        base_branch="origin/main",
        timeout_s=1000.0,
    )

    # The pinned checkout's rollback keeps min(120 s, a quarter of the budget) in reserve.
    size_scaling = {"fetch", "worktree add", "checkout"}
    assert [bound for bound in timed_git.bounds if bound[0] in size_scaling] == [
        ("fetch", 880.0),
        ("worktree add", 780.0),
        ("checkout", 580.0),
    ]


@pytest.mark.parametrize(
    ("timeout_s", "fetch_elapsed_s", "hang_after"),
    [(1000.0, 1000.0, None), (1000.0, 870.0, "fetch"), (140.0, 100.0, "fetch")],
    ids=["fetch-spends-budget", "metadata-after-fetch", "legacy-metadata-after-fetch"],
)
def test_create_worktree_stops_once_budget_is_spent(
    git_repo: Path,
    timed_git: _TimedGit,
    timeout_s: float,
    fetch_elapsed_s: float,
    hang_after: str | None,
) -> None:
    """Once fetch, or a metadata command after it, reaches the deadline, the create fails
    before ``worktree add`` starts, without overrunning the budget's reserve."""
    source = _subdirectory_repo_with_unfetched_base(git_repo)
    timed_git.elapsed_s["fetch"] = fetch_elapsed_s
    timed_git.hang_after = hang_after
    reserve = min(git_worktree_module._GIT_TIMEOUT_S, timeout_s / 4)

    with pytest.raises(WorktreeError, match=f"worktree creation timed out after {timeout_s:.0f}s"):
        create_worktree(
            repo_path=str(source),
            branch_name="feature/budget",
            base_branch="origin/main",
            timeout_s=timeout_s,
        )

    assert "worktree add" not in {command for command, _ in timed_git.bounds}
    assert not _branch_exists(git_repo, "feature/budget")
    assert max(end for _, _, end in timed_git.windows) <= 1000.0 + timeout_s
    if hang_after is not None:
        # The stalled metadata command was cut off where the work part of the budget ends.
        assert timed_git.windows[-1][2] == 1000.0 + timeout_s - reserve


@pytest.mark.parametrize(
    ("timeout_s", "checkout_elapsed_s", "checkout_times_out", "expected_remove_bound", "error"),
    [
        (1000.0, 100.0, False, 900.0, "could not check out validated"),
        (1000.0, 880.0, False, 120.0, "could not check out validated"),
        # An older server omits timeout_s and waits 150 s for the reply.
        (140.0, 0.0, True, 35.0, "worktree creation timed out after 140s"),
        (140.0, 100.0, False, 40.0, "could not check out validated"),
    ],
    ids=["budget-left", "reserve-only", "legacy-checkout-timeout", "legacy-late-failure"],
)
def test_create_worktree_rollback_gets_remaining_budget_or_metadata_bound(
    git_repo: Path,
    timed_git: _TimedGit,
    timeout_s: float,
    checkout_elapsed_s: float,
    checkout_times_out: bool,
    expected_remove_bound: float,
    error: str,
) -> None:
    """A failed checkout's rollback uses the rest of the budget, and a reserve kept back
    from fetch, add and checkout lets the whole failure path finish within ``timeout_s``."""
    source = _subdirectory_repo_with_unfetched_base(git_repo)
    timed_git.elapsed_s["checkout"] = checkout_elapsed_s
    if checkout_times_out:
        timed_git.time_out.add("checkout")
    else:
        timed_git.fail.add("checkout")
    deadline = 1000.0 + timeout_s

    with pytest.raises(WorktreeError, match=error):
        create_worktree(repo_path=str(source), branch_name="feature/rollback", timeout_s=timeout_s)

    assert ("worktree remove", expected_remove_bound) in timed_git.bounds
    assert not _branch_exists(git_repo, "feature/rollback")
    # Every git call, rollback included, is killed by the deadline at the latest.
    assert max(end for _, _, end in timed_git.windows) <= deadline
