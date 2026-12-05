"""Read the output of the running Claude terminal shell command."""

from __future__ import annotations

import codecs
import os
import stat
from pathlib import Path
from typing import Any
from uuid import UUID


class _ReadBudget:
    def __init__(self) -> None:
        self.remaining = 512

    def take(self) -> None:
        if self.remaining <= 0:
            raise StopIteration
        self.remaining -= 1


def _children(pid: int, budget: _ReadBudget):
    seen: set[int] = set()
    try:
        budget.take()
        for task in Path(f"/proc/{pid}/task").iterdir():
            try:
                budget.take()
                for child in (task / "children").read_text().split():
                    child_pid = int(child)
                    if child_pid not in seen:
                        seen.add(child_pid)
                        if len(seen) > 256:
                            return
                        try:
                            budget.take()
                            yield child_pid, _start_time(child_pid)
                        except (OSError, ValueError, IndexError):
                            continue
            except (OSError, ValueError):
                continue
    except (OSError, StopIteration):
        return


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


def _find_output(
    pane_pid: int, session_uuid: str, pane_start: int | None = None, command_id: str | None = None
) -> tuple[str, int] | None:
    """Open the newest matching shell descriptor within a bounded process tree."""
    try:
        UUID(session_uuid)
    except ValueError:
        return None
    budget = _ReadBudget()
    try:
        budget.take()  # The pane identity read also counts when captured by the caller.
        if pane_start is None:
            pane_start = _start_time(pane_pid)
        pending = [(pane_pid, 0, pane_start)]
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
            budget.take()
            if _start_time(pid) != visited_start:
                continue
            if depth < 8:
                for child, child_start in _children(pid, budget):
                    if len(seen) + len(pending) >= 256:
                        break
                    pending.append((child, depth + 1, child_start))
        except (OSError, ValueError, IndexError):
            continue
        except StopIteration:
            break
        try:
            budget.take()
        except StopIteration:
            break
        argv = _argv(pid)
        if (
            len(argv) < 2
            or Path(argv[0]).name not in {"bash", "sh", "zsh", "fish", "dash", "ksh"}
            or "-c" not in argv[1:]
        ):
            continue
        for descriptor in (1, 2):
            proc_fd = f"/proc/{pid}/fd/{descriptor}"
            fd = None
            try:
                budget.take()
                start = _start_time(pid)
                if start != visited_start:
                    continue
                budget.take()
                link1 = os.readlink(proc_fd)
                path = Path(link1)
                relative = path.relative_to(Path(f"/tmp/claude-{os.getuid()}"))
                if (
                    len(relative.parts) != 4
                    or relative.parts[0] in {".", ".."}
                    or relative.parts[1:3] != (session_uuid, "tasks")
                    or not path.name.endswith(".output")
                    or path.name == ".output"
                    or (command_id is not None and path.name != f"{command_id}.output")
                ):
                    continue
                budget.take()
                fd = os.open(proc_fd, os.O_RDONLY | os.O_NONBLOCK)
                opened = os.fstat(fd)
                budget.take()
                link2 = os.readlink(proc_fd)
                budget.take()
                after = os.stat(proc_fd)
                budget.take()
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
                break
            except (OSError, ValueError, IndexError):
                continue
            except StopIteration:
                break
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
    pane_pid: int,
    session_uuid: str,
    offset: int,
    max_bytes: int,
    pane_start: int | None = None,
    command_id: str | None = None,
    last_served: str | None = None,
) -> dict[str, Any]:
    """Read one bounded chunk, leaving an incomplete UTF-8 suffix for the next poll.

    Without ``command_id``, ``last_served`` is the command this session was last
    given; a different winner restarts the read from the beginning (no record: keep offset).
    """
    result: dict[str, Any] = {
        "supported": True,
        "running": False,
        "command_id": None,
        "offset": offset,
        "text": "",
        "truncated": False,
        "reset": False,
    }
    found = (
        _find_output(pane_pid, session_uuid, pane_start, command_id)
        if command_id is not None
        else _find_output(pane_pid, session_uuid, pane_start)
    )
    if found is None:
        return result
    found_command_id, fd = found
    try:
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return result
            reset = offset > info.st_size or (
                command_id is None and last_served not in (None, found_command_id)
            )
            start = 0 if reset else offset
            data = os.pread(fd, max_bytes, start)
            decoder = codecs.getincrementaldecoder("utf-8")("replace")
            text = decoder.decode(data, final=False)
            if decoder.getstate()[0] and start + len(data) < info.st_size:
                for byte in os.pread(fd, 3, start + len(data)):
                    state = decoder.getstate()
                    decoded = decoder.decode(bytes([byte]), final=False)
                    if len(decoded) > 1:
                        decoder.setstate(state)
                        text += decoder.decode(b"", final=True)
                        decoder.reset()
                        break
                    data += bytes([byte])
                    text += decoded
                    if not decoder.getstate()[0]:
                        break
            suffix = decoder.getstate()[0]
            if len(suffix) > 1 and start + len(data) == info.st_size:
                probe = codecs.getincrementaldecoder("utf-8")("strict")
                try:
                    probe.decode(suffix + b"\x80" * 3, final=False)
                except UnicodeDecodeError as exc:
                    if exc.start < len(suffix):
                        text += decoder.decode(b"", final=True)
                        suffix = b""
        finally:
            os.close(fd)
    except OSError:
        return result
    consumed = len(data) - len(suffix)
    end = start + consumed
    result.update(
        running=True,
        command_id=found_command_id,
        offset=end,
        text=text,
        truncated=end < info.st_size,
        reset=reset,
    )
    return result
