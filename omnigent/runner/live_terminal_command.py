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


def _start_time(pid: int) -> int:
    return int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19])


def _find_output(pane_pid: int, session_uuid: str) -> tuple[str, int] | None:
    """Open the newest matching shell descriptor within a bounded process tree."""
    try:
        UUID(session_uuid)
    except ValueError:
        return None
    pending = [(pane_pid, 0)]
    seen: set[int] = set()
    candidates: list[tuple[int, str, int]] = []
    while pending and len(seen) < 256:
        pid, depth = pending.pop()
        if pid in seen:
            continue
        seen.add(pid)
        if depth < 8:
            pending.extend((child, depth + 1) for child in _children(pid))
        argv = _argv(pid)
        if (
            len(argv) < 2
            or Path(argv[0]).name not in {"bash", "sh", "zsh", "fish", "dash", "ksh"}
            or "-c" not in argv[1:]
        ):
            continue
        proc_fd = f"/proc/{pid}/fd/1"
        fd = None
        try:
            start = _start_time(pid)
            path = Path(os.readlink(proc_fd))
            relative = path.relative_to(Path(f"/tmp/claude-{os.getuid()}"))
            if (
                len(relative.parts) != 4
                or relative.parts[0] in {".", ".."}
                or relative.parts[1:3] != (session_uuid, "tasks")
                or not path.name.endswith(".output")
                or path.name == ".output"
            ):
                continue
            before = os.stat(proc_fd)
            fd = os.open(proc_fd, os.O_RDONLY | os.O_NONBLOCK)
            opened = os.fstat(fd)
            if (
                not stat.S_ISREG(opened.st_mode)
                or (before.st_dev, before.st_ino) != (opened.st_dev, opened.st_ino)
                or _start_time(pid) != start
            ):
                continue
            candidates.append((start, path.name.removesuffix(".output"), fd))
            fd = None
        except (OSError, ValueError, IndexError):
            continue
        finally:
            if fd is not None:
                os.close(fd)
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0], reverse=True)
    for _, _, fd in candidates[1:]:
        os.close(fd)
    _, command_id, fd = candidates[0]
    return command_id, fd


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
    command_id, fd = found
    try:
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return result
            reset = offset > info.st_size
            start = 0 if reset else offset
            # Skip the remainder of a character when the client supplies an interior offset.
            while start > 0 and start < info.st_size:
                byte = os.pread(fd, 1, start)
                if not byte or byte[0] & 0xC0 != 0x80:
                    break
                start += 1
            data = os.pread(fd, max(max_bytes, 4), start)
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
