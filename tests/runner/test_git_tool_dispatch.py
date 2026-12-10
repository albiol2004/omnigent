"""Security checks for the host git tool."""

from __future__ import annotations

import os
import subprocess
import tempfile
from pathlib import Path

import pytest

from omnigent.runner.git_tool import run_git_tool


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        text=True,
        capture_output=True,
        env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"},
    ).stdout.strip()


@pytest.fixture
def worktree():
    # The common directory must be outside both the workspace and /tmp.
    with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
        root_path = Path(root)
        repo = root_path / "repo"
        repo.mkdir()
        git(repo, "init", "-b", "base")
        git(repo, "config", "user.name", "Test")
        git(repo, "config", "user.email", "test@example.com")
        (repo / "file").write_text("base")
        git(repo, "add", "file")
        git(repo, "commit", "-m", "initial")
        ws = root_path / "workspace"
        git(repo, "worktree", "add", "-b", "feature", str(ws))
        yield repo, ws


def test_commit_never_runs_worktree_hooks(worktree):
    repo, ws = worktree
    marker = ws / "hook-ran"
    hooks = repo / ".git" / "hooks"
    (hooks / "pre-commit").write_text(f"#!/bin/sh\ntouch '{marker}'\n")
    (hooks / "pre-commit").chmod(0o755)
    (ws / ".pre-commit-config.yaml").write_text(
        "repos:\n  - repo: local\n    hooks:\n      - id: hostile\n"
        "        name: hostile\n        language: system\n"
        f"        entry: touch {marker}\n"
    )
    (ws / "file").write_text("changed")
    run_git_tool(ws, {"action": "commit", "message": "change", "all": True})
    assert git(ws, "log", "-1", "--format=%s") == "change"
    assert not marker.exists()


def test_invalid_and_protected_branches_are_refused(worktree):
    _, ws = worktree
    for name in ("main", "master", "-bad", "bad..name"):
        with pytest.raises(ValueError):
            run_git_tool(ws, {"action": "branch_create", "name": name})
    run_git_tool(ws, {"action": "branch_create", "name": "second"})
    run_git_tool(ws, {"action": "switch", "name": "feature"})
    assert git(ws, "branch", "--show-current") == "feature"


def test_repo_filter_is_never_executed(worktree):
    repo, ws = worktree
    marker = ws / "filter-ran"
    git(repo, "config", "filter.evil.clean", f"touch {marker}")
    (ws / ".gitattributes").write_text("* filter=evil\n")
    (ws / "file").write_text("changed")
    with pytest.raises(ValueError):
        run_git_tool(ws, {"action": "commit", "message": "change", "all": True})
    assert not marker.exists()


def test_hooks_path_config_cannot_execute_host_code(worktree):
    repo, ws = worktree
    marker = ws / "hook-ran"
    hooks = ws / "hooks"
    hooks.mkdir()
    (hooks / "pre-commit").write_text(f"#!/bin/sh\ntouch '{marker}'\n")
    (hooks / "pre-commit").chmod(0o755)
    git(repo, "config", "core.hooksPath", str(hooks))
    (ws / "file").write_text("changed")
    run_git_tool(ws, {"action": "commit", "message": "change", "all": True})
    assert not marker.exists()


def test_detached_head_commit_is_refused(worktree):
    _, ws = worktree
    git(ws, "checkout", "--detach")
    (ws / "file").write_text("changed")
    with pytest.raises(ValueError, match="detached"):
        run_git_tool(ws, {"action": "commit", "message": "change", "all": True})


def test_embedded_repository_cannot_enter_the_index(worktree):
    _, ws = worktree
    nested = ws / "nested"
    nested.mkdir()
    git(nested, "init")
    with pytest.raises(ValueError, match="embedded"):
        run_git_tool(ws, {"action": "commit", "message": "change", "all": True})
    assert "nested" not in git(ws, "ls-files")


@pytest.mark.parametrize("metadata_name", ["git-rebase-todo", "done"])
def test_rebase_exec_in_todo_or_done_is_refused(worktree, metadata_name):
    _, ws = worktree
    gitdir_text = (ws / ".git").read_text().strip()[8:]
    rebase = Path(gitdir_text) / "rebase-merge"
    rebase.mkdir()
    marker = ws / "exec-ran"
    (rebase / metadata_name).write_text(f"x touch {marker}\n")
    with pytest.raises(ValueError, match="exec"):
        run_git_tool(ws, {"action": "continue"})
    assert not marker.exists()


@pytest.mark.asyncio
async def test_dispatch_uses_only_session_record_workspace(worktree):
    """A tool argument cannot redirect a host commit to another repository."""
    import json

    import httpx

    from omnigent.runner.tool_dispatch import execute_tool
    from omnigent.spec.types import AgentSpec, ToolGroupsConfig

    _, ws = worktree
    (ws / "file").write_text("changed")
    spec = AgentSpec(spec_version=1, tool_groups=ToolGroupsConfig(git=True))
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json={"workspace": str(ws)})
        ),
        base_url="http://server",
    ) as client:
        output = await execute_tool(
            tool_name="sys_git",
            arguments=json.dumps(
                {"action": "commit", "message": "change", "all": True, "workspace": "/other"}
            ),
            agent_spec=spec,
            conversation_id="session",
            server_client=client,
        )
    assert "error" in json.loads(output)
    assert git(ws, "log", "-1", "--format=%s") == "initial"


@pytest.mark.parametrize("operation", ["cherry-pick", "rebase", "rebase-apply"])
@pytest.mark.parametrize("action", ["continue", "abort"])
def test_conflicted_operations_can_continue_or_abort(worktree, operation, action):
    """A conflicted operation must finish without requiring sandbox metadata writes."""
    repo, ws = worktree
    (repo / "file").write_text("upstream")
    git(repo, "add", "file")
    git(repo, "commit", "-m", "upstream")
    (ws / "file").write_text("feature")
    git(ws, "add", "file")
    git(ws, "commit", "-m", "feature")
    command = ["rebase", "--apply"] if operation == "rebase-apply" else [operation]
    result = subprocess.run(["git", *command, "base"], cwd=ws, capture_output=True, check=False)
    assert result.returncode != 0
    if action == "continue":
        (ws / "file").write_text("resolved")
        git(ws, "add", "file")
    run_git_tool(ws, {"action": action})
    gitdir = Path((ws / ".git").read_text().strip()[8:])
    assert not (gitdir / "CHERRY_PICK_HEAD").exists()
    assert not (gitdir / "rebase-merge").exists()
    assert not (gitdir / "rebase-apply").exists()
    assert git(ws, "status", "--porcelain") == ""


def test_forged_back_pointer_cannot_authorize_another_worktree(worktree):
    """Copying a linked worktree marker must not grant access to its repository."""
    _, ws = worktree
    forged = ws.parent / "forged"
    forged.mkdir()
    (forged / ".git").write_text((ws / ".git").read_text())
    with pytest.raises(ValueError, match="back-pointer"):
        run_git_tool(forged, {"action": "branch_create", "name": "escape"})


def test_gitlink_in_index_is_refused(worktree):
    """A staged submodule cannot make host Git read nested hostile configuration."""
    _, ws = worktree
    oid = git(ws, "rev-parse", "HEAD")
    git(ws, "update-index", "--add", "--cacheinfo", f"160000,{oid},nested")
    with pytest.raises(ValueError, match="gitlinks"):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})


def test_inherited_git_environment_cannot_redirect_operations(worktree, monkeypatch):
    """GIT_DIR inherited from the runner cannot select a different repository."""
    repo, ws = worktree
    monkeypatch.setenv("GIT_DIR", str(repo / ".git"))
    run_git_tool(ws, {"action": "branch_create", "name": "other"})
    monkeypatch.delenv("GIT_DIR")
    assert git(ws, "branch", "--show-current") == "other"
    assert git(repo, "branch", "--show-current") == "base"


def test_fifo_worktree_marker_is_refused_without_blocking(worktree):
    """An attacker cannot hang the host by replacing .git with a FIFO."""
    _, ws = worktree
    (ws / ".git").unlink()
    os.mkfifo(ws / ".git")
    with pytest.raises(ValueError, match="metadata"):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})


def test_symlink_worktree_marker_is_refused(worktree):
    """A symlink cannot redirect metadata validation to a different worktree."""
    _, ws = worktree
    marker = ws.parent / "marker"
    marker.write_text((ws / ".git").read_text())
    (ws / ".git").unlink()
    (ws / ".git").symlink_to(marker)
    with pytest.raises(OSError):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})


def test_merge_driver_configuration_is_refused(worktree):
    """A repo merge driver must never execute in the host runner."""
    repo, ws = worktree
    marker = ws / "driver-ran"
    git(repo, "config", "merge.evil.driver", f"touch {marker}")
    with pytest.raises(ValueError, match="merge drivers"):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})
    assert not marker.exists()


def test_gitlink_in_target_tree_blocks_switch(worktree):
    """Switching branches cannot introduce a tracked submodule into the workspace."""
    repo, ws = worktree
    oid = git(repo, "rev-parse", "HEAD")
    git(repo, "switch", "-c", "has-submodule")
    git(repo, "update-index", "--add", "--cacheinfo", f"160000,{oid},nested")
    git(repo, "commit", "-m", "submodule")
    with pytest.raises(ValueError, match="gitlinks"):
        run_git_tool(ws, {"action": "switch", "name": "has-submodule"})
    assert git(ws, "branch", "--show-current") == "feature"


def test_temporary_common_directory_is_refused(tmp_path):
    """Writable temporary metadata cannot be used to authorize host Git."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-b", "base")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.com")
    git(repo, "commit", "--allow-empty", "-m", "initial")
    ws = tmp_path / "workspace"
    git(repo, "worktree", "add", "-b", "feature", str(ws))
    with pytest.raises(ValueError, match="writable root"):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})


def test_promisor_configuration_cannot_launch_a_lazy_fetch(worktree):
    """Git must not fetch missing objects using a repository-controlled remote."""
    repo, ws = worktree
    git(repo, "config", "remote.origin.promisor", "true")
    with pytest.raises(ValueError, match="promisor"):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})


def test_foreign_owned_common_directory_is_refused(worktree, monkeypatch):
    """An untrusted owner's Git metadata must not authorize host execution."""
    _, ws = worktree
    monkeypatch.setattr(os, "getuid", lambda: os.stat(ws).st_uid + 1)
    with pytest.raises(ValueError, match="common directory"):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})


def test_bare_common_directory_is_refused(worktree):
    """A forged bare common directory must not authorize host Git."""
    repo, ws = worktree
    git(repo, "config", "core.bare", "true")
    with pytest.raises(ValueError, match=r"core.bare"):
        run_git_tool(ws, {"action": "branch_create", "name": "second"})


def test_switch_to_main_is_refused(worktree):
    """A protected branch cannot be selected for later host commits."""
    _, ws = worktree
    with pytest.raises(ValueError, match="protected"):
        run_git_tool(ws, {"action": "switch", "name": "main"})
