"""In-process UDS fake ``omg-harnessd`` server and deterministic clock for tests."""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import os
import secrets
import shutil
import tempfile
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

from omnigent.runner.harnessd.errors import RPC_ERR_UNAUTHORIZED
from omnigent.runner.harnessd.paths import SOCKET_FILENAME, TOKEN_FILENAME
from omnigent.runner.harnessd.protocol import PROTOCOL_VERSION

RpcHandler = Callable[
    [str, dict[str, Any], asyncio.StreamWriter],
    Awaitable[dict[str, Any]] | None,
]


class _YieldLoop:
    """Single event-loop turn yield without invoking ``asyncio.sleep``."""

    def __await__(self) -> Any:
        yield


async def yield_loop(turns: int = 1) -> None:
    """Yield control to the event loop *turns* times with zero wall-clock sleep."""
    for _ in range(turns):
        await _YieldLoop()


class FakeClock:
    """Deterministic manual clock and waiter with zero real sleeps."""

    def __init__(self, initial: float = 0.0) -> None:
        self._now = initial
        self._waiters: list[tuple[float, asyncio.Future[None]]] = []
        self._sleep_registered = asyncio.Event()

    def __call__(self) -> float:
        return self._now

    @property
    def now(self) -> float:
        return self._now

    async def wait_until_sleeping(self) -> None:
        """Wait until at least one coroutine is parked in :meth:`sleep`."""
        while not self._waiters:
            self._sleep_registered.clear()
            await self._sleep_registered.wait()

    async def sleep(self, delay_s: float) -> None:
        if delay_s <= 0.0:
            await yield_loop()
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        target = self._now + delay_s
        self._waiters.append((target, future))
        self._sleep_registered.set()
        try:
            await future
        finally:
            self._waiters = [(t, f) for (t, f) in self._waiters if f is not future]

    async def advance(self, delta_s: float) -> None:
        self._now += delta_s
        ready = [future for (target, future) in self._waiters if target <= self._now]
        self._waiters = [
            (target, future) for (target, future) in self._waiters if target > self._now
        ]
        for future in ready:
            if not future.done():
                future.set_result(None)
        await yield_loop(3)


class FakeHarnessdServer:
    """Real ``asyncio.start_unix_server`` speaking the M1 NDJSON JSON-RPC 2.0 wire contract."""

    def __init__(
        self,
        *,
        runtime_dir: Path | None = None,
        token: str | None = None,
        dir_mode: int = 0o700,
        token_mode: int = 0o600,
        chunk_write_size: int | None = None,
        capabilities: Sequence[str] | None = None,
        protocol_version: int = PROTOCOL_VERSION,
    ) -> None:
        self._owns_dir = runtime_dir is None
        if runtime_dir is None:
            # Keep socket path well under the 104-byte Unix sun_path limit.
            self.runtime_dir = Path(tempfile.mkdtemp(prefix="omg-test-", dir="/tmp"))
        else:
            self.runtime_dir = runtime_dir
            self.runtime_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.runtime_dir, dir_mode)

        self.socket_path = self.runtime_dir / SOCKET_FILENAME
        self.token_path = self.runtime_dir / TOKEN_FILENAME
        self.token = token if token is not None else secrets.token_hex(32)
        self.token_path.write_text(self.token + "\n", encoding="utf-8")
        os.chmod(self.token_path, token_mode)

        self.chunk_write_size = chunk_write_size
        self.capabilities = (
            list(capabilities)
            if capabilities is not None
            else ["structured-harness-v1", "event-ack-v2"]
        )
        self.protocol_version = protocol_version
        self.server: asyncio.AbstractServer | None = None
        self.connections: list[asyncio.StreamWriter] = []
        self.received_calls: list[tuple[str, dict[str, Any]]] = []
        self.connections_accepted = 0
        self.custom_handlers: dict[str, RpcHandler] = {}
        self.ack_floors: dict[str, int] = {}
        self._client_tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self.server = await asyncio.start_unix_server(
            self._handle_connection,
            path=str(self.socket_path),
            limit=4 * 1024 * 1024,
        )
        os.chmod(self.socket_path, 0o600)

    async def stop(self) -> None:
        await self.drop_all_connections()
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
            self.server = None
        for task in list(self._client_tasks):
            if not task.done():
                task.cancel()
        if self._client_tasks:
            await asyncio.gather(*self._client_tasks, return_exceptions=True)
            self._client_tasks.clear()
        if self._owns_dir:
            shutil.rmtree(self.runtime_dir, ignore_errors=True)

    async def drop_all_connections(self) -> None:
        """Abruptly close every active client socket to simulate daemon crash/EOF."""
        writers = list(self.connections)
        self.connections.clear()
        for writer in writers:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def emit_session_event(
        self,
        session_id: str,
        seq: int,
        event: dict[str, Any],
        *,
        ts_ms: int = 1_700_000_000_000,
        writer: asyncio.StreamWriter | None = None,
    ) -> None:
        """Send a ``session.event`` JSON-RPC notification to active client(s)."""
        payload = {
            "jsonrpc": "2.0",
            "method": "session.event",
            "params": {
                "session_id": session_id,
                "seq": seq,
                "ts_ms": ts_ms,
                "event": event,
            },
        }
        targets = [writer] if writer is not None else list(self.connections)
        for target in targets:
            await self._write_json(target, payload)

    async def send_raw_bytes(
        self,
        data: bytes,
        *,
        writer: asyncio.StreamWriter | None = None,
    ) -> None:
        """Write raw bytes to connected client(s) for framing edge-case tests."""
        targets = [writer] if writer is not None else list(self.connections)
        for target in targets:
            target.write(data)
            await target.drain()

    async def _write_json(self, writer: asyncio.StreamWriter, obj: dict[str, Any]) -> None:
        raw = (json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")
        if self.chunk_write_size is None or self.chunk_write_size <= 0:
            writer.write(raw)
            await writer.drain()
            return
        for offset in range(0, len(raw), self.chunk_write_size):
            writer.write(raw[offset : offset + self.chunk_write_size])
            await writer.drain()
            await yield_loop()

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._client_tasks.add(task)
        self.connections_accepted += 1
        self.connections.append(writer)
        authenticated = False
        try:
            while True:
                raw_line = await reader.readline()
                if not raw_line:
                    break
                msg = json.loads(raw_line.decode("utf-8"))
                req_id = msg.get("id")
                method = msg.get("method")
                params = msg.get("params") or {}
                self.received_calls.append((method, params))

                if not authenticated:
                    if method != "daemon.hello" or not hmac.compare_digest(
                        str(params.get("token", "")),
                        self.token,
                    ):
                        await self._write_json(
                            writer,
                            {
                                "jsonrpc": "2.0",
                                "id": req_id,
                                "error": {
                                    "code": RPC_ERR_UNAUTHORIZED,
                                    "message": "unauthorized",
                                },
                            },
                        )
                        break
                    authenticated = True
                    result = await self._dispatch_method(method, params, writer)
                    await self._write_json(
                        writer,
                        {"jsonrpc": "2.0", "id": req_id, "result": result},
                    )
                    continue

                try:
                    result = await self._dispatch_method(method, params, writer)
                except _RpcErrorSignal as err:
                    await self._write_json(
                        writer,
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {
                                "code": err.code,
                                "message": err.message,
                                "data": err.data,
                            },
                        },
                    )
                else:
                    await self._write_json(
                        writer,
                        {"jsonrpc": "2.0", "id": req_id, "result": result},
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            if writer in self.connections:
                self.connections.remove(writer)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            if task is not None:
                self._client_tasks.discard(task)

    async def _dispatch_method(
        self,
        method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        handler = self.custom_handlers.get(method)
        if handler is not None:
            custom_result = handler(method, params, writer)
            if custom_result is not None:
                return await custom_result
        return self._default_result(method, params)

    def _default_result(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        session_id = str(params.get("session_id", ""))
        if method == "daemon.hello":
            return {
                "protocol_version": self.protocol_version,
                "daemon_pid": os.getpid(),
                "daemon_version": "0.1.0-test",
                "capabilities": list(self.capabilities),
            }
        if method == "daemon.ping":
            return {"ok": True, "daemon_pid": os.getpid(), "now_ms": 1_700_000_000_000}
        if method == "daemon.reconcile":
            return {"live_sessions": [], "orphaned_sessions": []}
        if method == "session.open":
            return {
                "session_id": session_id,
                "external_session_id": params.get("external_session_id") or f"ext-{session_id}",
                "reattached": False,
                "fresh_owed": False,
                "ack_floor": self.ack_floors.get(session_id, 0),
                "latest_seq": 0,
                "process_loss_count": 0,
                "child_pid": 4242,
            }
        if method == "session.attach":
            floor = int(params.get("ack_floor", self.ack_floors.get(session_id, 0)))
            return {
                "session_id": session_id,
                "reattached": True,
                "fresh_owed": False,
                "ack_floor": floor,
                "latest_seq": floor,
                "exited": False,
                "child_start_time": 123456,
                "open_approvals": [],
                "open_policies": [],
                "reconciled_usage": None,
            }
        if method == "session.ack":
            requested = int(params["ack_floor"])
            current = max(self.ack_floors.get(session_id, 0), requested)
            self.ack_floors[session_id] = current
            return {"session_id": session_id, "ack_floor": current}
        if method == "session.close":
            return {"session_id": session_id, "closed": True}
        if method == "session.set_model":
            return {"session_id": session_id, "applied": True, "model": params["model"]}
        if method == "session.set_effort":
            return {
                "session_id": session_id,
                "applied": True,
                "reasoning_effort": params["reasoning_effort"],
            }
        if method == "turn.start":
            return {
                "session_id": session_id,
                "turn_id": params["turn_id"],
                "accepted": True,
                "resend_count": 0,
            }
        if method == "turn.steer":
            return {"session_id": session_id, "accepted": True}
        if method == "turn.interrupt":
            return {"session_id": session_id, "interrupted": True}
        if method == "turn.cancel":
            return {"session_id": session_id, "cancelled": True}
        if method == "approval.verdict":
            return {
                "session_id": session_id,
                "elicitation_id": params["elicitation_id"],
                "accepted": True,
            }
        if method == "approval.cancel":
            return {
                "session_id": session_id,
                "elicitation_id": params["elicitation_id"],
                "cancelled": True,
            }
        if method == "policy.verdict":
            return {
                "session_id": session_id,
                "evaluation_id": params["evaluation_id"],
                "accepted": True,
            }
        if method == "mcp.config_sync":
            return {"session_id": session_id, "synced": True}
        if method == "pty.open":
            return {
                "session_id": session_id,
                "pty_id": params.get("pty_id") or "pty-1",
                "pid": 9001,
            }
        if method in ("pty.write", "pty.resize", "pty.close"):
            return {"ok": True}
        raise _RpcErrorSignal(-32601, f"method not found: {method}")


class _RpcErrorSignal(Exception):
    """Helper exception used by custom fake daemon handlers to return JSON-RPC errors."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data
