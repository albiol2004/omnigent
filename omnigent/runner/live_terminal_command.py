"""Read the output of the running Claude terminal shell command."""

from __future__ import annotations

import codecs
import os
import stat
from pathlib import Path
from typing import Any
from uuid import UUID


def _children(pid: int) -> list[int]:
    children: set[int] = set()
    try:
        for task in Path(f"/proc/{pid}/task").iterdir():
            try:
                children.update(map(int, (task / "children").read_text().split()))
            except (OSError, ValueError):
                continue
    except OSError:
        pass
    return list(children)


def _argv(pid: int) -> list[str]:
    try:
        return (
            Path(f"/proc/{pid}/cmdline")
            .read_bytes()
            .decode(errors="replace")
            .rstrip("\0")
            .split("\0")
        )
    except OSError:
        return []


def _shell_outputs(pane_pid: int) -> list[Path]:
    """Find shell stdout paths below the Claude process in the pane."""
    pending = [pane_pid]
    seen: set[int] = set()
    claude_pid = None
    while pending:
        pid = pending.pop()
        if pid in seen:
            continue
        seen.add(pid)
        argv = _argv(pid)
        if argv and Path(argv[0]).name == "claude":
            claude_pid = pid
            break
        pending.extend(_children(pid))
    if claude_pid is None:
        return []
    candidates: list[tuple[int, Path]] = []
    for pid in _children(claude_pid):
        argv = _argv(pid)
        if (
            len(argv) < 2
            or Path(argv[0]).name not in {"bash", "sh", "zsh", "fish", "dash", "ksh"}
            or "-c" not in argv[1:]
        ):
            continue
        try:
            path = Path(os.readlink(f"/proc/{pid}/fd/1"))
            # Process start time is monotonic since boot and distinguishes reused pids.
            start = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19])
            candidates.append((start, path))
        except (OSError, ValueError, IndexError):
            continue
    return [path for _, path in sorted(candidates, reverse=True)]


def _claude_tmp_root() -> Path:
    return Path(f"/tmp/claude-{os.getuid()}")


def _find_output(pane_pid: int, session_uuid: str) -> tuple[str, Path] | None:
    try:
        UUID(session_uuid)
    except ValueError:
        return None
    root = _claude_tmp_root()
    for path in _shell_outputs(pane_pid):
        try:
            relative = path.relative_to(root)
            if len(relative.parts) != 4 or relative.parts[1:3] != (session_uuid, "tasks"):
                continue
            if not path.name.endswith(".output") or path.name == ".output":
                continue
            if path.resolve(strict=True) != path:
                continue
        except (ValueError, OSError):
            continue
        return path.name.removesuffix(".output"), path
    return None


def read_live_command(
    pane_pid: int, session_uuid: str, offset: int, max_bytes: int
) -> dict[str, Any]:
    """Read one bounded chunk, leaving an incomplete UTF-8 suffix for the next poll."""
    result: dict[str, Any] = {
        "supported": True,
        "running": False,
        "command_id": None,
        "offset": offset,
        "text": "",
        "truncated": False,
        "reset": False,
    }
    found = _find_output(pane_pid, session_uuid)
    if found is None:
        return result
    command_id, path = found
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return result
            reset = offset > info.st_size
            start = 0 if reset else offset
            data = os.pread(fd, max_bytes, start)
        finally:
            os.close(fd)
    except OSError:
        return result
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    text = decoder.decode(data, final=False)
    remaining, _ = decoder.getstate()
    end = start + len(data) - len(remaining)
    result.update(
        running=True,
        command_id=command_id,
        offset=end,
        text=text,
        truncated=end < info.st_size,
        reset=reset,
    )
    return result
