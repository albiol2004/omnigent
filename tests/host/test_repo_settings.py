"""Tests for ``omnigent.host.repo_settings`` against real git repos with a bare origin."""

from __future__ import annotations

import hashlib
import os
import stat
import subprocess
from pathlib import Path

import pytest

from omnigent.host.repo_settings import (
    REPO_CONFIG_MAX_BYTES,
    list_branches,
    read_repo_config,
    run_repo_request,
    write_repo_config,
)

_ENV = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
}


def _git(cwd: Path, *args: str, date: int | None = None) -> str:
    """Run git in ``cwd`` (optionally with a fixed commit date) and return stdout."""
    env = {**os.environ, **_ENV}
    if date is not None:
        env["GIT_COMMITTER_DATE"] = f"@{date} +0000"
        env["GIT_AUTHOR_DATE"] = f"@{date} +0000"
    return subprocess.run(
        ["git", *args], cwd=cwd, env=env, check=True, capture_output=True, text=True
    ).stdout


def _commit(repo: Path, date: int) -> None:
    """Add an empty commit with a fixed date so ordering is deterministic."""
    _git(repo, "commit", "--allow-empty", "-m", f"c{date}", date=date)


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    """A clone of a bare origin: ``main`` pushed, ``origin/HEAD`` set, one remote-only branch."""
    origin = tmp_path / "origin.git"
    _git(tmp_path, "init", "--bare", "-b", "main", str(origin))
    work = tmp_path / "work"
    _git(tmp_path, "init", "-b", "main", str(work))
    _git(work, "remote", "add", "origin", str(origin))
    _commit(work, 1000)
    _git(work, "push", "-u", "origin", "main")
    _git(work, "checkout", "-b", "remote-only")
    _commit(work, 4000)
    _git(work, "push", "origin", "remote-only")
    _git(work, "checkout", "main")
    _git(work, "branch", "-D", "remote-only")
    _git(work, "remote", "set-head", "origin", "main")
    return work


def test_branches_order_default_base_and_checked_out(repo: Path, tmp_path: Path) -> None:
    """Newest-first order, symlink-resolved default_base, linked worktree path on its branch."""
    _git(repo, "checkout", "-b", "older")
    _commit(repo, 2000)
    _git(repo, "checkout", "main")
    linked = tmp_path / "linked"
    _git(repo, "worktree", "add", "-b", "newest", str(linked))
    _commit(linked, 3000)

    inside_linked = list_branches(repo_path=str(linked))
    result = list_branches(repo_path=str(repo))

    assert inside_linked == result  # a linked-worktree path maps to the main checkout
    assert result["repo_root"] == str(repo)
    assert result["default_base"] == "origin/main"
    assert [b["name"] for b in result["local"]] == ["newest", "older", "main"]
    assert [b["updated_at"] for b in result["local"]] == [3000, 2000, 1000]
    checked_out = {b["name"]: b["checked_out_at"] for b in result["local"]}
    assert checked_out == {"newest": str(linked), "older": None, "main": str(repo)}
    # Remote-only branch is listed; the origin/HEAD symref is skipped.
    assert [b["name"] for b in result["remote"]] == ["origin/remote-only", "origin/main"]
    assert result["truncated"] is False


def test_default_base_ignores_tag_shadowing_origin_head(repo: Path) -> None:
    """A tag named origin/HEAD must not shadow the fully qualified symref lookup."""
    _git(repo, "tag", "origin/HEAD")
    assert list_branches(repo_path=str(repo))["default_base"] == "origin/main"


def test_default_base_fallbacks(tmp_path: Path) -> None:
    """Without origin: local main, else null."""
    work = tmp_path / "solo"
    _git(tmp_path, "init", "-b", "trunk", str(work))
    _commit(work, 10)
    assert list_branches(repo_path=str(work))["default_base"] is None
    _git(work, "branch", "main")
    assert list_branches(repo_path=str(work))["default_base"] == "main"


def test_limit_truncates_oldest_and_flags_it(repo: Path) -> None:
    """The limit bounds local+remote together, dropping the oldest, and sets truncated."""
    result = list_branches(repo_path=str(repo), limit=1)
    assert [b["name"] for b in result["remote"]] == ["origin/remote-only"]
    assert result["local"] == []
    assert result["truncated"] is True


def test_non_utf8_branch_name_does_not_break_listing(repo: Path) -> None:
    """A branch whose name is not UTF-8 is listed (lossily) instead of failing the call."""
    commit = _git(repo, "rev-parse", "HEAD").strip()
    ref_dir = repo / ".git" / "refs" / "heads"
    (ref_dir / os.fsdecode(b"bad-\xff")).write_text(commit + "\n")
    names = [b["name"] for b in list_branches(repo_path=str(repo))["local"]]
    assert "bad-�" in names and "main" in names


def test_branches_non_repo_fails(tmp_path: Path) -> None:
    """Non-git paths surface a classified failure (route: 400), not an exception."""
    outcome = run_repo_request("branches", {"path": str(tmp_path)})
    assert outcome.error and outcome.code == "invalid"


# ── repo config ──


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def test_config_read_missing_then_create_update_roundtrip(repo: Path) -> None:
    """Create with if_match=null, update with the right sha; file is byte-exact and untracked."""
    missing = read_repo_config(repo_path=str(repo))
    assert missing == {
        "repo_root": str(repo),
        "exists": False,
        "content": None,
        "sha256": None,
        "size": 0,
    }

    body = 'base = "origin/main"\r\n# ünï\n'
    created = write_repo_config(repo_path=str(repo), content=body, if_match=None)
    target = repo / ".suite" / "worktree.toml"
    assert target.read_bytes() == body.encode()
    assert created["sha256"] == _sha(body)
    assert read_repo_config(repo_path=str(repo))["content"] == body

    updated = write_repo_config(repo_path=str(repo), content="a = 2\n", if_match=created["sha256"])
    assert target.read_text() == "a = 2\n" and updated["sha256"] == _sha("a = 2\n")
    # Nothing staged or committed; the file is just untracked.
    assert "?? .suite/" in _git(repo, "status", "--porcelain")
    assert _git(repo, "log", "--oneline").count("\n") == 1
    assert not list((repo / ".suite").glob(".worktree.toml.*"))  # temp file renamed away


def test_config_stale_or_missing_if_match_conflicts_with_current_sha(repo: Path) -> None:
    """Optimistic concurrency: a stale sha, or null on an existing file, is a conflict."""
    first = write_repo_config(repo_path=str(repo), content="a = 1\n", if_match=None)
    for stale in ("0" * 64, None):
        outcome = run_repo_request(
            "repo_config_write", {"path": str(repo), "content": "a = 9\n", "if_match": stale}
        )
        assert outcome.code == "conflict"
        assert outcome.current_sha256 == first["sha256"]
    assert (repo / ".suite" / "worktree.toml").read_text() == "a = 1\n"


def test_config_invalid_toml_and_oversize_rejected(repo: Path) -> None:
    """422-class: parser message returned; >64 KiB refused; nothing written."""
    bad = run_repo_request(
        "repo_config_write", {"path": str(repo), "content": "a = = 1", "if_match": None}
    )
    assert bad.code == "unprocessable" and "invalid TOML" in (bad.error or "")
    big = run_repo_request(
        "repo_config_write",
        {"path": str(repo), "content": "#" * (REPO_CONFIG_MAX_BYTES + 1), "if_match": None},
    )
    assert big.code == "unprocessable"
    assert not (repo / ".suite").exists()


def test_config_refuses_symlinked_suite_dir_and_file(repo: Path, tmp_path: Path) -> None:
    """A symlinked .suite or worktree.toml must never be followed, for read or write."""
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (repo / ".suite").symlink_to(elsewhere)
    for call in (
        lambda: read_repo_config(repo_path=str(repo)),
        lambda: write_repo_config(repo_path=str(repo), content="", if_match=None),
    ):
        with pytest.raises(Exception, match="refusing to use a symlink"):
            call()
    assert list(elsewhere.iterdir()) == []

    (repo / ".suite").unlink()
    (repo / ".suite").mkdir()
    victim = tmp_path / "victim.toml"
    victim.write_text("keep = 1\n")
    (repo / ".suite" / "worktree.toml").symlink_to(victim)
    with pytest.raises(Exception, match="refusing to use a symlink"):
        write_repo_config(repo_path=str(repo), content="a = 1\n", if_match=_sha("keep = 1\n"))
    assert victim.read_text() == "keep = 1\n"


def test_config_linked_worktree_writes_to_main_checkout_and_keeps_mode(
    repo: Path, tmp_path: Path
) -> None:
    """A path inside a linked worktree targets the main checkout; existing file mode survives."""
    linked = tmp_path / "linked"
    _git(repo, "worktree", "add", "-b", "wt", str(linked))
    created = write_repo_config(repo_path=str(linked), content="a = 1\n", if_match=None)
    assert created["repo_root"] == str(repo)
    assert (repo / ".suite" / "worktree.toml").exists()
    assert not (linked / ".suite").exists()

    target = repo / ".suite" / "worktree.toml"
    target.chmod(0o600)
    write_repo_config(repo_path=str(linked), content="a = 2\n", if_match=created["sha256"])
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
