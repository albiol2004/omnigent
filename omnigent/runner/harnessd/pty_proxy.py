"""Detached harness PTY proxy bridging ``omg-harnessd`` PTY RPCs for ``direct_attach``."""

from __future__ import annotations

import base64
import contextlib
import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from omnigent.runner.harnessd.protocol import SessionEventEnvelope

if TYPE_CHECKING:
    from omnigent.runner.harnessd.client import HarnessdClient

_logger = logging.getLogger(__name__)

PtyOutputListener = Callable[[str, str, bytes], Awaitable[None] | None]
PtyExitListener = Callable[[str, str, int | None, str | None], Awaitable[None] | None]


@dataclass
class HarnessdPtyHandle:
    """Live or exited handle for a detached harness PTY owned by ``omg-harnessd``."""

    session_id: str
    pty_id: str
    pid: int
    cols: int
    rows: int
    exited: bool = False
    exit_code: int | None = None
    signal: str | None = None
    _proxy: HarnessdPtyProxy | None = field(default=None, repr=False, compare=False)

    async def write(self, data: bytes) -> None:
        """Write raw stdin bytes to this PTY."""
        if self._proxy is None:
            raise RuntimeError("HarnessdPtyHandle is not bound to a HarnessdPtyProxy")
        await self._proxy.write(self.session_id, self.pty_id, data)

    async def resize(self, cols: int, rows: int) -> None:
        """Resize this PTY."""
        if self._proxy is None:
            raise RuntimeError("HarnessdPtyHandle is not bound to a HarnessdPtyProxy")
        await self._proxy.resize(self.session_id, self.pty_id, cols, rows)

    async def close(self) -> None:
        """Close this PTY on ``omg-harnessd``."""
        if self._proxy is None:
            raise RuntimeError("HarnessdPtyHandle is not bound to a HarnessdPtyProxy")
        await self._proxy.close(self.session_id, self.pty_id)

    def subscribe(
        self,
        *,
        on_output: PtyOutputListener | None = None,
        on_exit: PtyExitListener | None = None,
    ) -> Callable[[], None]:
        """Subscribe to decoded output chunks and exit notifications for this PTY."""
        if self._proxy is None:
            raise RuntimeError("HarnessdPtyHandle is not bound to a HarnessdPtyProxy")
        return self._proxy.subscribe(
            self.session_id,
            self.pty_id,
            on_output=on_output,
            on_exit=on_exit,
        )


class HarnessdPtyProxy:
    """Wraps ``pty.open/write/resize/close`` and routes ``pty.output`` / ``pty.exit`` events.

    Designed for ``direct_attach`` integration so detached TUI-fallback PTYs owned by
    ``omg-harnessd`` present a clean subscribe/write/resize/exit surface to the Python runner.
    """

    def __init__(
        self,
        client: HarnessdClient,
        *,
        attach_to_client: bool = True,
    ) -> None:
        self._client = client
        self._handles: dict[tuple[str, str], HarnessdPtyHandle] = {}
        self._output_listeners: dict[tuple[str, str], list[PtyOutputListener]] = {}
        self._exit_listeners: dict[tuple[str, str], list[PtyExitListener]] = {}
        self._unregister_client: Callable[[], None] | None = (
            client.register_event_listener(self._on_client_event) if attach_to_client else None
        )

    async def _on_client_event(self, envelope: SessionEventEnvelope) -> None:
        await self.handle_event(envelope)

    def detach(self) -> None:
        """Unregister this proxy's direct listener from :class:`HarnessdClient`, if attached."""
        if self._unregister_client is not None:
            self._unregister_client()
            self._unregister_client = None

    def get_handle(self, session_id: str, pty_id: str) -> HarnessdPtyHandle | None:
        """Return the tracked :class:`HarnessdPtyHandle`, if any."""
        return self._handles.get((session_id, pty_id))

    def live_handles(self, *, session_id: str | None = None) -> list[HarnessdPtyHandle]:
        """Return all non-exited PTY handles, optionally filtered by *session_id*."""
        return [
            handle
            for handle in self._handles.values()
            if not handle.exited and (session_id is None or handle.session_id == session_id)
        ]

    async def open(
        self,
        session_id: str,
        command: str,
        cwd: str,
        cols: int,
        rows: int,
        *,
        pty_id: str | None = None,
        args: Sequence[str] | None = None,
        env: Mapping[str, str] | None = None,
    ) -> HarnessdPtyHandle:
        """Open a detached PTY via ``pty.open`` and register its local handle."""
        result = await self._client.pty_open(
            session_id,
            command,
            cwd,
            cols,
            rows,
            pty_id=pty_id,
            args=args,
            env=env,
        )
        handle = HarnessdPtyHandle(
            session_id=result.session_id,
            pty_id=result.pty_id,
            pid=result.pid,
            cols=cols,
            rows=rows,
            _proxy=self,
        )
        self._handles[(handle.session_id, handle.pty_id)] = handle
        return handle

    async def write(self, session_id: str, pty_id: str, data: bytes) -> None:
        """Write raw bytes to a detached PTY via ``pty.write``."""
        await self._client.pty_write(session_id, pty_id, data)

    async def resize(self, session_id: str, pty_id: str, cols: int, rows: int) -> None:
        """Resize a detached PTY via ``pty.resize``."""
        await self._client.pty_resize(session_id, pty_id, cols, rows)
        handle = self._handles.get((session_id, pty_id))
        if handle is not None:
            handle.cols = cols
            handle.rows = rows

    async def close(self, session_id: str, pty_id: str) -> None:
        """Close a detached PTY via ``pty.close``."""
        await self._client.pty_close(session_id, pty_id)
        handle = self._handles.get((session_id, pty_id))
        if handle is not None:
            handle.exited = True

    def subscribe(
        self,
        session_id: str,
        pty_id: str,
        *,
        on_output: PtyOutputListener | None = None,
        on_exit: PtyExitListener | None = None,
    ) -> Callable[[], None]:
        """Register output/exit callbacks for ``(session_id, pty_id)``.

        May be called before ``open()`` completes or during reattach so early
        ``pty.output`` events are never dropped.
        """
        key = (session_id, pty_id)
        if on_output is not None:
            self._output_listeners.setdefault(key, []).append(on_output)
        if on_exit is not None:
            self._exit_listeners.setdefault(key, []).append(on_exit)

        def _unsubscribe() -> None:
            if on_output is not None:
                outputs = self._output_listeners.get(key)
                if outputs is not None:
                    with contextlib.suppress(ValueError):
                        outputs.remove(on_output)
                    if not outputs:
                        self._output_listeners.pop(key, None)
            if on_exit is not None:
                exits = self._exit_listeners.get(key)
                if exits is not None:
                    with contextlib.suppress(ValueError):
                        exits.remove(on_exit)
                    if not exits:
                        self._exit_listeners.pop(key, None)

        return _unsubscribe

    async def handle_event(self, envelope: SessionEventEnvelope) -> bool:
        """Route ``pty.output`` and ``pty.exit`` stream events to subscribers.

        Returns ``True`` when the event was a PTY event handled by this proxy.
        """
        event_type = envelope.event_type
        if event_type == "pty.output":
            pty_id = envelope.event.get("pty_id")
            data_b64 = envelope.event.get("data_b64")
            if not isinstance(pty_id, str) or not isinstance(data_b64, str):
                return True
            try:
                decoded = base64.b64decode(data_b64, validate=True)
            except ValueError:
                _logger.warning(
                    "Dropping malformed base64 pty.output for session=%s pty_id=%s",
                    envelope.session_id,
                    pty_id,
                )
                return True
            key = (envelope.session_id, pty_id)
            for listener in list(self._output_listeners.get(key, ())):
                try:
                    maybe_awaitable = listener(envelope.session_id, pty_id, decoded)
                    if inspect.isawaitable(maybe_awaitable):
                        await maybe_awaitable
                except Exception:
                    _logger.exception(
                        "PTY output listener failed for session=%s pty_id=%s",
                        envelope.session_id,
                        pty_id,
                    )
            return True

        if event_type == "pty.exit":
            pty_id = envelope.event.get("pty_id")
            if not isinstance(pty_id, str):
                return True
            raw_code = envelope.event.get("exit_code")
            exit_code = (
                raw_code if isinstance(raw_code, int) and not isinstance(raw_code, bool) else None
            )
            raw_signal = envelope.event.get("signal")
            signal = raw_signal if isinstance(raw_signal, str) else None
            await self._emit_exit(envelope.session_id, pty_id, exit_code, signal)
            return True

        return False

    async def handle_daemon_lost(self, reason: str = "daemon_lost") -> list[tuple[str, str]]:
        """Emit synthetic exit notifications for every live PTY when ``omg-harnessd`` dies."""
        affected: list[tuple[str, str]] = []
        for handle in self.live_handles():
            affected.append((handle.session_id, handle.pty_id))
            await self._emit_exit(handle.session_id, handle.pty_id, None, reason)
        return affected

    async def _emit_exit(
        self,
        session_id: str,
        pty_id: str,
        exit_code: int | None,
        signal: str | None,
    ) -> None:
        key = (session_id, pty_id)
        handle = self._handles.get(key)
        if handle is not None:
            handle.exited = True
            handle.exit_code = exit_code
            handle.signal = signal
        for listener in list(self._exit_listeners.get(key, ())):
            try:
                maybe_awaitable = listener(session_id, pty_id, exit_code, signal)
                if inspect.isawaitable(maybe_awaitable):
                    await maybe_awaitable
            except Exception:
                _logger.exception(
                    "PTY exit listener failed for session=%s pty_id=%s",
                    session_id,
                    pty_id,
                )


__all__ = [
    "HarnessdPtyHandle",
    "HarnessdPtyProxy",
    "PtyExitListener",
    "PtyOutputListener",
]
