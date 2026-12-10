"""Constrained host-side Git operations for a session's linked worktree."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

from omnigent.runner.git_worktree import _metadata, validate_linked_worktree

DEFAULT_GIT_TIMEOUT = 120
DEFAULT_SCAN_LIMIT = 200_000


def run_git_tool(
    workspace: Path,
    args: dict[str, Any],
    *,
    timeout: float = DEFAULT_GIT_TIMEOUT,
    scan_limit: int = DEFAULT_SCAN_LIMIT,
) -> str:
    """Run an allowlisted Git operation after validating its worktree and inputs."""
    workspace, gitdir, _ = validate_linked_worktree(workspace)
    if set(args) - {"action", "message", "all", "paths", "name"}:
        raise ValueError("unsupported argument")
    env = {
        "PATH": "/usr/bin:/bin",
        "HOME": str(Path.home()),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_EDITOR": "true",
        "GIT_SEQUENCE_EDITOR": "true",
        "GIT_LITERAL_PATHSPECS": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_PAGER": "cat",
        "LC_ALL": "C",
    }
    options = [
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "commit.gpgsign=false",
        "-c",
        "gc.auto=0",
        "-c",
        "maintenance.auto=false",
        "-c",
        "protocol.allow=never",
        "-c",
        "submodule.recurse=false",
        "-c",
        "diff.ignoreSubmodules=all",
        "-c",
        f"safe.directory={workspace}",
    ]

    def git_subprocess(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        try:
            return subprocess.run(command, timeout=timeout, **kwargs)
        except subprocess.TimeoutExpired as exc:
            raise ValueError("git timed out") from exc

    # Only identity values are imported from the user's trusted global config.
    for key in ("user.name", "user.email"):
        result = git_subprocess(
            ["/usr/bin/git", "config", "--global", "--get", key],
            cwd="/",
            env={"PATH": "/usr/bin:/bin", "HOME": str(Path.home()), "GIT_CONFIG_NOSYSTEM": "1"},
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0 and result.stdout.strip():
            options += ["-c", f"{key}={result.stdout.strip()}"]
    base = ["/usr/bin/git", *options, f"--git-dir={gitdir}", f"--work-tree={workspace}"]

    def run(*command: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        result = git_subprocess(
            [*base, *command], cwd=workspace, env=env, text=True, capture_output=True, check=False
        )
        if check and result.returncode:
            raise ValueError(result.stderr.strip() or "git command failed")
        return result

    def no_gitlinks(tree: str) -> None:
        result = run("ls-tree", "-r", tree)
        if any(line.startswith("160000 ") for line in result.stdout.splitlines()):
            raise ValueError("gitlinks are not allowed")

    index = run("ls-files", "--stage").stdout
    if any(line.startswith("160000 ") for line in index.splitlines()):
        raise ValueError("gitlinks are not allowed")
    no_gitlinks("HEAD")
    action = args.get("action")
    branch = run("symbolic-ref", "--quiet", "--short", "HEAD", check=False).stdout.strip()
    operation = (
        "rebase"
        if (gitdir / "rebase-merge").is_dir() or (gitdir / "rebase-apply").is_dir()
        else "cherry-pick"
        if (gitdir / "CHERRY_PICK_HEAD").exists()
        else "merge"
        if (gitdir / "MERGE_HEAD").exists()
        else None
    )
    if action in {"commit", "continue"} and operation == "rebase":
        for directory in ("rebase-merge", "rebase-apply"):
            head_name = gitdir / directory / "head-name"
            if head_name.exists() and _metadata(head_name).strip() in {
                "refs/heads/main",
                "refs/heads/master",
            }:
                raise ValueError("continuing on a protected branch is not allowed")
    if action in {"commit", "continue"} and (
        branch in {"main", "master"} or (not branch and not operation)
    ):
        raise ValueError("committing on a protected or detached branch is not allowed")
    if action in {"branch_create", "switch"}:
        name = args.get("name")
        if not isinstance(name, str) or name.startswith("-") or name in {"main", "master"}:
            raise ValueError("invalid or protected branch name")
        checked_name = run("check-ref-format", "--branch", name, check=False)
        if checked_name.returncode or checked_name.stdout.strip() != name:
            raise ValueError("invalid branch name")
        if action == "switch":
            no_gitlinks(name)
        return run("switch", *(["-c"] if action == "branch_create" else []), name).stdout
    if action == "commit":
        message, paths, all_files = args.get("message"), args.get("paths"), args.get("all", False)
        if not isinstance(message, str) or not message.strip() or not isinstance(all_files, bool):
            raise ValueError("commit requires a message and paths or all")
        if (all_files and paths is not None) or (
            not all_files and (not isinstance(paths, list) or not paths)
        ):
            raise ValueError("select paths or all")
        if paths is not None and (
            not all(
                isinstance(p, str)
                and p
                and not Path(p).is_absolute()
                and ".." not in Path(p).parts
                for p in paths
            )
        ):
            raise ValueError("invalid path")
        untracked = run(
            "ls-files",
            "-z",
            "--others",
            "--exclude-standard",
            "--directory",
            "--",
            *(paths if paths is not None else ["."]),
        ).stdout.split("\0")
        entries = [entry for entry in untracked if entry]
        if len(entries) > scan_limit:
            raise ValueError("workspace scan limit exceeded")
        for entry in entries:
            if entry.endswith("/") and (workspace / entry / ".git").exists():
                raise ValueError("embedded repositories are not allowed")
        run("add", "--all", "--", *(paths if paths is not None else ["."]))
        if any(
            line.startswith("160000 ") for line in run("ls-files", "--stage").stdout.splitlines()
        ):
            run("reset", "-q")
            raise ValueError("gitlinks are not allowed")
        return run("commit", "-m", message).stdout
    if action in {"continue", "abort"} and operation:
        if action == "continue" and operation == "rebase":
            apply_dir = gitdir / "rebase-apply"
            if apply_dir.exists():
                for patch in apply_dir.iterdir():
                    if (patch.name.isdecimal() or patch.name == "patch") and (
                        "160000" in _metadata(patch)
                    ):
                        raise ValueError("gitlinks are not allowed")
            for filename in ("git-rebase-todo", "done"):
                path = gitdir / "rebase-merge" / filename
                if path.exists():
                    for line in _metadata(path).splitlines():
                        words = line.split()
                        if words and words[0] in {"exec", "x"}:
                            raise ValueError("rebase exec is not allowed")
                        if (
                            words
                            and not words[0].startswith("#")
                            and words[0]
                            not in {
                                "pick",
                                "p",
                                "reword",
                                "r",
                                "edit",
                                "e",
                                "squash",
                                "s",
                                "fixup",
                                "f",
                                "drop",
                                "d",
                                "noop",
                            }
                        ):
                            raise ValueError("unsupported rebase instruction")
                        if len(words) > 1 and words[0] in {
                            "pick",
                            "p",
                            "reword",
                            "r",
                            "edit",
                            "e",
                            "squash",
                            "s",
                            "fixup",
                            "f",
                        }:
                            no_gitlinks(words[1])
        for name in ("CHERRY_PICK_HEAD", "MERGE_HEAD"):
            if action == "continue" and (gitdir / name).exists():
                for revision in _metadata(gitdir / name).splitlines():
                    no_gitlinks(revision)
        return run(operation, f"--{action}").stdout
    raise ValueError("invalid action or no operation in progress")
