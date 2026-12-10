"""Validation of linked worktree metadata before host-side operations."""

from __future__ import annotations

import configparser
import os
import stat
from pathlib import Path


def _metadata(path: Path) -> str:
    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
            raise ValueError(f"invalid git metadata: {path.name}")
        return stream.read(65537).decode("utf-8")


def validate_linked_worktree(workspace: Path) -> tuple[Path, Path, Path]:
    """Validate linked worktree metadata before running Git on the host."""
    workspace = Path(os.path.abspath(workspace))
    if workspace != workspace.resolve() or not workspace.is_dir():
        raise ValueError("workspace must be a symlink-free directory")
    marker = workspace / ".git"
    text = _metadata(marker).strip()
    if not text.startswith("gitdir: "):
        raise ValueError("workspace is not a linked worktree")
    gitdir = Path(text[8:])
    if not gitdir.is_absolute():
        gitdir = workspace / gitdir
    gitdir = Path(os.path.abspath(gitdir))
    if gitdir != gitdir.resolve() or not gitdir.is_dir():
        raise ValueError("invalid worktree admin directory")
    common = Path(_metadata(gitdir / "commondir").strip())
    if not common.is_absolute():
        common = gitdir / common
    common = Path(os.path.abspath(common))
    back = Path(_metadata(gitdir / "gitdir").strip())
    if not back.is_absolute():
        back = gitdir / back
    if (
        common != common.resolve()
        or Path(os.path.abspath(back)) != marker
        or back != back.resolve()
        or gitdir.parent != common / "worktrees"
        or common.name != ".git"
        or common.stat().st_uid != os.getuid()
        or gitdir.stat().st_uid != os.getuid()
    ):
        raise ValueError("invalid linked worktree back-pointer or common directory")
    # Session launch does not expose additional Codex writable roots here.
    forbidden = [workspace, Path("/tmp"), Path("/var/tmp"), Path("/dev/shm")]
    if os.environ.get("TMPDIR"):
        forbidden.append(Path(os.environ["TMPDIR"]).resolve())
    for directory in (gitdir, common):
        if any(directory.is_relative_to(root) for root in forbidden):
            raise ValueError("git metadata is inside a writable root")
    for root, directories, files in os.walk(common, followlinks=False):
        for name in (*directories, *files):
            path = Path(root) / name
            mode = path.lstat().st_mode
            if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                raise ValueError("invalid or symlinked git metadata")
            if path == common / "objects" / "info" / "alternates" or name.endswith(".promisor"):
                raise ValueError("alternate or promised git objects are not allowed")
    for name in ("HEAD",):
        _metadata(common / name)
    for name in ("objects", "refs"):
        path = common / name
        if path != path.resolve() or not path.is_dir():
            raise ValueError(f"invalid git metadata directory: {name}")
    config = configparser.RawConfigParser(strict=False, allow_no_value=True)
    try:
        config.read_string(_metadata(common / "config"))
    except configparser.Error as exc:
        raise ValueError("invalid git configuration") from exc
    for section in config.sections():
        lower = section.lower()
        if lower.startswith(("include", "filter ", 'filter"', "filter.")):
            raise ValueError("git includes and filters are not allowed")
        if lower.startswith(("merge ", "merge.")) and config.has_option(section, "driver"):
            raise ValueError("custom merge drivers are not allowed")
        if lower == "extensions" and config.has_option(section, "partialclone"):
            raise ValueError("partial clones are not allowed")
        if lower.startswith(("remote ", "remote.")) and config.has_option(section, "promisor"):
            raise ValueError("promisor remotes are not allowed")
        for sec, key in (("core", "bare"), ("extensions", "worktreeconfig")):
            if lower == sec and config.has_option(section, key):
                value = config.get(section, key)
                if value is None or value.strip().lower() not in {"false", "no", "off", "0"}:
                    raise ValueError(f"unsupported git setting: {sec}.{key}")
    return workspace, gitdir, common
