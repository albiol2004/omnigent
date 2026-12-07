"""Host-side read of the hooks a repo commits for Claude Code, Codex and Cursor.

Backs the ``repo_native_hooks_read`` op of ``host.repo_request``. These hooks run
without Omnigent asking, so the owner can see them next to the session hooks.
Files are opened relative to directory fds without following symlinks and are
capped like ``.suite/worktree.toml``. Nothing here writes.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import stat
import tomllib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from omnigent.host.repo_settings import REPO_CONFIG_MAX_BYTES, RepoConfigError, _toplevel

#: Hook files a repo may hold, in answer order: (directory, file name, harness).
_NATIVE_HOOK_FILES: tuple[tuple[str, str, str], ...] = (
    (".claude", "settings.json", "claude"),
    (".claude", "settings.local.json", "claude"),
    (".codex", "hooks.json", "codex"),
    (".codex", "config.toml", "codex"),
    (".cursor", "hooks.json", "cursor"),
)


class _UnreadableHookFile(Exception):
    """A hook file exists but cannot be served (symlink, wrong type, too large)."""


@dataclass
class _HookFileBytes:
    """Raw bytes of one hook file, or the reason it was refused."""

    data: bytes | None
    error: str | None = None


def _open_dir_at(parent_fd: int, name: str) -> int | None:
    """Open ``name`` under ``parent_fd`` as a directory, refusing a symlink.

    :returns: The directory fd, or ``None`` when ``name`` does not exist.
    :raises _UnreadableHookFile: For a symlink or a non-directory.
    """
    try:
        return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            info = os.lstat(name, dir_fd=parent_fd)
            if stat.S_ISLNK(info.st_mode):
                raise _UnreadableHookFile(f"refusing to use a symlink: {name}") from exc
            raise _UnreadableHookFile(f"not a directory: {name}") from exc
        raise


def _read_file_at(dir_fd: int, name: str, relative: str) -> bytes | None:
    """Read ``name`` under ``dir_fd`` without following symlinks, up to the cap.

    :returns: The bytes, or ``None`` when the file does not exist.
    :raises _UnreadableHookFile: For a symlink, a non-regular file or one over the cap.
    """
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise _UnreadableHookFile(f"refusing to use a symlink: {relative}") from exc
        raise
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise _UnreadableHookFile(f"not a regular file: {relative}")
        if info.st_size > REPO_CONFIG_MAX_BYTES:
            raise _UnreadableHookFile(f"larger than {REPO_CONFIG_MAX_BYTES} bytes: {relative}")
        data = handle.read(REPO_CONFIG_MAX_BYTES + 1)
        if len(data) > REPO_CONFIG_MAX_BYTES:
            raise _UnreadableHookFile(f"larger than {REPO_CONFIG_MAX_BYTES} bytes: {relative}")
        return data


def _read_hook_file(root_fd: int, directory: str, name: str) -> _HookFileBytes | None:
    """Read ``<directory>/<name>`` under the root fd; ``None`` when it is absent."""
    relative = f"{directory}/{name}"
    try:
        dir_fd = _open_dir_at(root_fd, directory)
        if dir_fd is None:
            return None
        try:
            data = _read_file_at(dir_fd, name, relative)
        finally:
            os.close(dir_fd)
    except _UnreadableHookFile as exc:
        return _HookFileBytes(data=None, error=str(exc))
    except OSError as exc:
        return _HookFileBytes(data=None, error=f"cannot read {relative}: {exc.strerror or exc}")
    return None if data is None else _HookFileBytes(data=data)


def _hook_entry(
    harness: str,
    event: str,
    matcher: object,
    hook: dict[str, Any],
    is_managed: Callable[[dict[str, Any]], bool],
) -> dict[str, Any]:
    """Build one answer row from a command hook."""
    timeout = hook.get("timeout")
    return {
        "harness": harness,
        "event": event,
        "matcher": matcher if isinstance(matcher, str) else None,
        "command": hook["command"],
        "timeout": timeout if isinstance(timeout, int | float) and timeout > 0 else None,
        "omnigent_managed": is_managed(hook),
    }


def _is_command_hook(hook: object) -> bool:
    """Whether a hook entry runs a shell command (other types are counted as skipped)."""
    return (
        isinstance(hook, dict)
        and hook.get("type", "command") == "command"
        and isinstance(hook.get("command"), str)
    )


def _grouped_hooks(
    harness: str, hooks: object, is_managed: Callable[[dict[str, Any]], bool]
) -> tuple[list[dict[str, Any]], int]:
    """Flatten Claude/Codex ``{event: [{matcher?, hooks: [...]}]}`` hooks.

    :returns: ``(rows, skipped)``; ``skipped`` counts non-command hooks.
    :raises ValueError: When the shape is not that layout.
    """
    if not isinstance(hooks, dict):
        raise ValueError("'hooks' must be an object of event lists")
    rows: list[dict[str, Any]] = []
    skipped = 0
    for event, groups in hooks.items():
        if not isinstance(groups, list):
            raise ValueError(f"hooks for {event!r} must be a list")
        for group in groups:
            if not isinstance(group, dict) or not isinstance(group.get("hooks"), list):
                raise ValueError(f"each {event!r} entry must hold a 'hooks' list")
            for hook in group["hooks"]:
                if not _is_command_hook(hook):
                    skipped += 1
                    continue
                rows.append(_hook_entry(harness, event, group.get("matcher"), hook, is_managed))
    return rows, skipped


def _flat_hooks(
    harness: str, hooks: object, is_managed: Callable[[dict[str, Any]], bool]
) -> tuple[list[dict[str, Any]], int]:
    """Flatten Cursor ``{event: [{command, matcher?, timeout?}]}`` hooks.

    :returns: ``(rows, skipped)``; ``skipped`` counts non-command hooks.
    :raises ValueError: When the shape is not that layout.
    """
    if not isinstance(hooks, dict):
        raise ValueError("'hooks' must be an object of event lists")
    rows: list[dict[str, Any]] = []
    skipped = 0
    for event, entries in hooks.items():
        if not isinstance(entries, list):
            raise ValueError(f"hooks for {event!r} must be a list")
        for hook in entries:
            if not _is_command_hook(hook):
                skipped += 1
                continue
            rows.append(_hook_entry(harness, event, hook.get("matcher"), hook, is_managed))
    return rows, skipped


_LEGACY_SESSION_HOOK_RE = re.compile(r"session-hook-[0-9]{1,3}\.sh")


def _never_managed(_hook: dict[str, Any]) -> bool:
    """Claude and Codex repo files hold no Omnigent entries."""
    return False


def _is_sdk_session_entry(hook: dict[str, Any]) -> bool:
    """Whether the entry is a Cursor SDK wrapper: in ``.cursor/``, or under the bridge root."""
    from omnigent.harnesses.cursor_native.bridge import bridge_root

    command = hook.get("command")
    if not isinstance(command, str):
        return False
    path = Path(command)
    if path.name == "omnigent-hook.sh":
        return path.parent.name == ".cursor" or path.parent.parent == bridge_root() / "sdk-hooks"
    return (
        _LEGACY_SESSION_HOOK_RE.fullmatch(path.name) is not None
        and path.parent.parent == bridge_root() / "sdk-hooks"
    )


def _is_omnigent_cursor_hook(hook: dict[str, Any]) -> bool:
    """Whether a ``.cursor/hooks.json`` entry is one Omnigent writes for its sessions.

    Covers the Cursor SDK session wrappers, the cursor-native usage stop hook and
    the plugin stop armer. Each match is exact to the writer's output, so a repo
    hook that merely mentions an Omnigent module is not marked managed.
    """
    from omnigent.harnesses.cursor_native.bridge import (
        is_owned_usage_hook_command,
        is_plugin_stop_armer,
    )

    return (
        _is_sdk_session_entry(hook)
        or is_owned_usage_hook_command(hook.get("command"))
        or is_plugin_stop_armer(hook)
    )


def _parse_hook_file(
    name: str, harness: str, data: bytes
) -> tuple[list[dict[str, Any]], int] | None:
    """Parse one file's hooks.

    :returns: ``(rows, skipped)``, or ``None`` for a ``config.toml`` with no hooks.
    :raises ValueError: For undecodable text, bad JSON/TOML, too-deep nesting or a
        wrong shape.
    """
    text = data.decode("utf-8")
    try:
        if name == "config.toml":
            try:
                config: object = tomllib.loads(text)
            except tomllib.TOMLDecodeError as exc:
                raise ValueError(f"invalid TOML: {exc}") from exc
        else:
            try:
                config = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ValueError(f"invalid JSON: {exc}") from exc
    except (RecursionError, MemoryError) as exc:
        # Both parsers recurse per nesting level; a committed file must not crash the read.
        raise ValueError("nesting too deep") from exc
    if not isinstance(config, dict):
        raise ValueError("top level must be an object")
    if "hooks" not in config:
        return None if name == "config.toml" else ([], 0)
    if harness == "cursor":
        return _flat_hooks(harness, config["hooks"], _is_omnigent_cursor_hook)
    return _grouped_hooks(harness, config["hooks"], _never_managed)


def read_repo_native_hooks(*, repo_path: str) -> dict[str, Any]:
    """List the hooks committed in a repo or worktree for Claude, Codex and Cursor.

    Reads from the work tree ``repo_path`` belongs to (a linked worktree reads
    its own files, as its sessions do).

    :param repo_path: Any directory inside the repo or worktree.
    :returns: ``{repo_root, files: [{path, harness, sha256, size, hooks, skipped,
        error}]}``; a missing file is left out, an unreadable one carries ``error``.
    :raises RepoConfigError: When ``repo_path`` is not inside a git work tree.
    """
    if not os.path.isdir(repo_path):
        raise RepoConfigError(f"path is not a directory: {repo_path}")
    repo_root = _toplevel(repo_path)
    if repo_root is None:
        raise RepoConfigError(f"not inside a git work tree: {repo_path}")
    root_fd = os.open(repo_root, os.O_RDONLY | os.O_DIRECTORY)
    files: list[dict[str, Any]] = []
    try:
        for directory, name, harness in _NATIVE_HOOK_FILES:
            read = _read_hook_file(root_fd, directory, name)
            if read is None:
                continue
            entry: dict[str, Any] = {
                "path": f"{directory}/{name}",
                "harness": harness,
                "sha256": None,
                "size": None,
                "hooks": [],
                "skipped": 0,
                "error": read.error,
            }
            if read.data is not None:
                entry["sha256"] = hashlib.sha256(read.data).hexdigest()
                entry["size"] = len(read.data)
                try:
                    parsed = _parse_hook_file(name, harness, read.data)
                except UnicodeDecodeError:
                    entry["error"] = "not valid UTF-8"
                except ValueError as exc:
                    entry["error"] = str(exc)
                else:
                    if parsed is None:
                        continue
                    entry["hooks"], entry["skipped"] = parsed
            files.append(entry)
    finally:
        os.close(root_fd)
    return {"repo_root": repo_root, "files": files}
