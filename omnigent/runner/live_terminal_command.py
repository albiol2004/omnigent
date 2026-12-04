"""Read the output of the running Claude terminal shell command."""

from __future__ import annotations

import os
import stat
from pathlib import Path
from typing import Any
from uuid import UUID


def _children(pid: int, budget: int) -> list[int]:
    children: set[int] = set()
    try:
        for task in Path(f"/proc/{pid}/task").iterdir():
            try:
                for child in (task / "children").read_text().split():
                    children.add(int(child))
                    if len(children) >= budget:
                        return list(children)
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
    try:
        pending = [(pane_pid, 0, _start_time(pane_pid))]
    except (OSError, ValueError, IndexError):
        return None
    seen: set[int] = set()
    candidates: list[tuple[int, str, int]] = []
    while pending and len(seen) < 256:
        pid, depth, visited_start = pending.pop()
        if pid in seen:
            continue
        seen.add(pid)
        try:
            if _start_time(pid) != visited_start:
                continue
            if depth < 8:
                budget = 256 - len(seen) - len(pending)
                for child in _children(pid, budget) if budget > 0 else []:
                    try:
                        pending.append((child, depth + 1, _start_time(child)))
                    except (OSError, ValueError, IndexError):
                        continue
        except (OSError, ValueError, IndexError):
            continue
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
            if start != visited_start:
                continue
            link1 = os.readlink(proc_fd)
            path = Path(link1)
            relative = path.relative_to(Path(f"/tmp/claude-{os.getuid()}"))
            if (
                len(relative.parts) != 4
                or relative.parts[0] in {".", ".."}
                or relative.parts[1:3] != (session_uuid, "tasks")
                or not path.name.endswith(".output")
                or path.name == ".output"
            ):
                continue
            fd = os.open(proc_fd, os.O_RDONLY | os.O_NONBLOCK)
            opened = os.fstat(fd)
            link2 = os.readlink(proc_fd)
            after = os.stat(proc_fd)
            if (
                not stat.S_ISREG(opened.st_mode)
                # A same-uid process could flip A to B to A between these checks;
                # it can already read the user's files.
                or link1 != link2
                or (after.st_dev, after.st_ino) != (opened.st_dev, opened.st_ino)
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
            data = os.pread(fd, max_bytes + 3, start)
        finally:
            os.close(fd)
    except OSError:
        return result
    skip = 0
    if start > 0:
        while skip < min(4, len(data)) and data[skip] & 0xC0 == 0x80:
            skip += 1
        if skip > 3:
            skip = 0
    start += skip
    data = data[skip:]
    text_parts: list[str] = []
    consumed = 0
    while consumed < len(data):
        first = data[consumed]
        width = (
            1
            if first < 0x80
            else 2
            if 0xC2 <= first <= 0xDF
            else 3
            if 0xE0 <= first <= 0xEF
            else 4
            if 0xF0 <= first <= 0xF4
            else 1
        )
        chunk = data[consumed : consumed + width]
        if len(chunk) < width:
            try:
                chunk.decode("utf-8", errors="strict")
            except UnicodeDecodeError as exc:
                if exc.reason == "unexpected end of data":
                    break
            width = 1
        try:
            character = data[consumed : consumed + width].decode("utf-8")
        except UnicodeDecodeError:
            width = 1
            character = "\ufffd"
        if consumed + width > max_bytes and text_parts:
            break
        text_parts.append(character)
        consumed += width
        if consumed >= max_bytes:
            break
    text = "".join(text_parts)
    end = start + consumed
    result.update(
        running=True,
        command_id=command_id,
        offset=end,
        text=text,
        truncated=end < info.st_size,
        reset=reset,
    )
    return result
