"""Real-process integration harness for the M1 4x5 crash matrix (ZERO sleeps).

Launches isolated instances of:
- real ``omnigentd`` broker + ``omg-store`` SQLite database on an ephemeral loopback port;
- real ``omg-harnessd`` daemon (Node bundle) spawning real ``fake-harness-child.mjs``;
- real Python runner worker subprocesses (``tests.runner.harnessd._crash_worker``).

All synchronization is strictly event-driven (stderr readiness lines, Linux ``inotify``,
SSE stream conditions, and NDJSON control pipes) with zero sleeps.
"""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import ctypes.util
import json
import os
import re
import shutil
import signal
import sqlite3
import struct
import sys
import tempfile
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest_asyncio

from omnigent.db.compression import decode as decode_compressed
from omnigent.runner.identity import token_bound_runner_id

DEFAULT_BROKER_BIN = Path(
    "/home/coder/personal/omnigent-rs-worktrees/.m2-integration-target/debug/omnigentd"
)
FALLBACK_BROKER_BIN = Path("/home/coder/personal/omnigent-rs-worktrees/.m1-target/debug/omnigentd")

_LISTEN_RE = re.compile(r"omnigentd: listening on (127\.0\.0\.1:(\d+))")
_LIVE_STATUS_BY_CODE: dict[int, str] = {
    1: "idle",
    2: "running",
    3: "waiting",
    4: "failed",
}

# Linux inotify constants (sys/inotify.h)
_IN_MOVED_TO = 0x00000080
_IN_CREATE = 0x00000100
_IN_NONBLOCK = 0x00000800
_IN_CLOEXEC = 0x00080000
_INOTIFY_HEADER_STRUCT = struct.Struct("iIII")

_LIBC: ctypes.CDLL | None = None


def _get_libc() -> ctypes.CDLL:
    global _LIBC
    if _LIBC is None:
        libc_name = ctypes.util.find_library("c") or "libc.so.6"
        _LIBC = ctypes.CDLL(libc_name, use_errno=True)
        _LIBC.inotify_init1.argtypes = [ctypes.c_int]
        _LIBC.inotify_init1.restype = ctypes.c_int
        _LIBC.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        _LIBC.inotify_add_watch.restype = ctypes.c_int
    return _LIBC


def resolve_broker_bin() -> Path:
    """Resolve the real ``omnigentd`` binary path (overridable via ``OMG_BROKER_BIN``)."""
    raw = os.environ.get("OMG_BROKER_BIN")
    if raw:
        path = Path(raw)
        if not path.is_file():
            raise FileNotFoundError(f"Real omnigentd binary not found at {path}")
        return path
    for candidate in (DEFAULT_BROKER_BIN, FALLBACK_BROKER_BIN):
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(
        f"Real omnigentd binary not found at {DEFAULT_BROKER_BIN} or {FALLBACK_BROKER_BIN}"
    )


def resolve_harnessd_entry() -> Path:
    """Resolve the real ``harnessd.mjs`` bundle path from ``OMG_HARNESSD_ENTRY``."""
    raw = os.environ.get("OMG_HARNESSD_ENTRY", "").strip()
    if not raw:
        raise RuntimeError(
            "OMG_HARNESSD_ENTRY must be set to the built ts/harnessd/dist/harnessd.mjs "
            "bundle path so realproc tests never silently run against an older bundle."
        )
    path = Path(raw)
    if not path.is_file():
        raise FileNotFoundError(f"Real omg-harnessd bundle not found at OMG_HARNESSD_ENTRY={path}")
    return path


def runner_id_for_token(token: str) -> str:
    """Derive the deterministic broker runner ID for *token*."""
    return token_bound_runner_id(token)


def make_short_temp_dir(prefix: str = "omg-m1-") -> Path:
    """Create a private ``0700`` temp directory under ``/tmp`` with a short path."""
    path = Path(tempfile.mkdtemp(prefix=prefix, dir="/tmp"))
    os.chmod(path, 0o700)
    return path


def pid_proc_state(pid: int) -> str | None:
    """Return Linux ``/proc/<pid>/stat`` process state character, or ``None`` if absent."""
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        raw = stat_path.read_text(encoding="utf-8")
    except OSError:
        return None
    rparen = raw.rfind(")")
    if rparen < 0:
        return None
    tail = raw[rparen + 1 :].strip().split()
    return tail[0] if tail else None


def is_pid_alive(pid: int) -> bool:
    """Return whether OS process *pid* is live and non-zombie (treats ``ESRCH``/``Z`` as dead)."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    state = pid_proc_state(pid)
    if state is None or state in ("Z", "X", "x"):
        return False
    return True


def _isolated_env(root: Path) -> dict[str, str]:
    home_dir = root / "home"
    xdg_data = root / "xdg_data"
    xdg_state = root / "xdg_state"
    xdg_config = root / "xdg_config"
    data_dir = root / "data"
    for directory in (home_dir, xdg_data, xdg_state, xdg_config, data_dir):
        directory.mkdir(parents=True, exist_ok=True)
        os.chmod(directory, 0o700)

    env = dict(os.environ)
    for forbidden in (
        "OMNIGENT_DATABASE_URI",
        "OMNIGENT_LIVE_DB_ACK",
        "OMNIGENT_LOCK_DIR",
        "OMG_LIVE_DB_ACK",
        "OMG_POLICY_PYTHON",
        "OMG_POLICY_PACKAGE",
        "OMG_POLICY_PIN",
        "OMG_POLICY_DIR",
    ):
        env.pop(forbidden, None)

    env["HOME"] = str(home_dir)
    env["XDG_DATA_HOME"] = str(xdg_data)
    env["XDG_STATE_HOME"] = str(xdg_state)
    env["XDG_CONFIG_HOME"] = str(xdg_config)
    env["OMNIGENT_DATA_DIR"] = str(data_dir)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


class BrokerSseObserver:
    """Event-driven SSE subscriber for ``GET /v1/sessions/{id}/stream`` (ZERO sleeps)."""

    def __init__(self, base_url: str, session_id: str) -> None:
        self._base_url = base_url
        self._session_id = session_id
        self._client: httpx.AsyncClient | None = None
        self._task: asyncio.Task[None] | None = None
        self._caught_up = asyncio.Event()
        self._condition = asyncio.Condition()
        self._events: list[dict[str, Any]] = []
        self._error: BaseException | None = None

    @property
    def events(self) -> list[dict[str, Any]]:
        """All live SSE events observed after ``session.caught_up``."""
        return list(self._events)

    async def start(self, *, timeout: float = 10.0) -> None:
        """Connect to the broker SSE stream and wait until ``session.caught_up``."""
        self._client = httpx.AsyncClient(base_url=self._base_url, timeout=None)
        self._task = asyncio.create_task(self._read_loop(), name=f"sse-{self._session_id}")
        await asyncio.wait_for(self._caught_up.wait(), timeout=timeout)
        if self._error is not None:
            raise RuntimeError(
                f"SSE observer failed during startup: {self._error}"
            ) from self._error

    async def _read_loop(self) -> None:
        assert self._client is not None
        seen_caught_up = False
        try:
            async with self._client.stream(
                "GET",
                f"/v1/sessions/{self._session_id}/stream",
            ) as response:
                if response.status_code != 200:
                    body = await response.aread()
                    decoded = body.decode("utf-8", "replace")
                    raise RuntimeError(f"SSE stream returned {response.status_code}: {decoded}")
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    raw = line[len("data:") :].strip()
                    if not raw or raw == "[DONE]":
                        continue
                    try:
                        payload = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(payload, dict):
                        continue
                    if not seen_caught_up:
                        if payload.get("type") == "session.caught_up":
                            seen_caught_up = True
                            self._caught_up.set()
                        continue
                    async with self._condition:
                        self._events.append(payload)
                        self._condition.notify_all()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._error = exc
            self._caught_up.set()
            async with self._condition:
                self._condition.notify_all()

    async def wait_for(
        self,
        predicate: Callable[[dict[str, Any]], bool],
        *,
        count: int = 1,
        timeout: float = 10.0,
    ) -> list[dict[str, Any]]:
        """Wait until at least *count* live SSE events satisfy *predicate*."""

        async def _wait() -> list[dict[str, Any]]:
            async with self._condition:
                while True:
                    matches = [ev for ev in self._events if predicate(ev)]
                    if len(matches) >= count:
                        return matches
                    if self._error is not None:
                        raise RuntimeError(
                            f"SSE observer failed while waiting: {self._error}"
                        ) from self._error
                    await self._condition.wait()

        return await asyncio.wait_for(_wait(), timeout=timeout)

    def matching(self, predicate: Callable[[dict[str, Any]], bool]) -> list[dict[str, Any]]:
        """Return all currently observed live SSE events matching *predicate*."""
        return [ev for ev in self._events if predicate(ev)]

    async def close(self) -> None:
        """Close the SSE stream and underlying HTTP client."""
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
        self._task = None
        if self._client is not None:
            await self._client.aclose()
            self._client = None


class BrokerProcess:
    """Real ``omnigentd`` broker + ``omg-store`` SQLite subprocess (ZERO sleeps)."""

    def __init__(self, root: Path, *, broker_bin: Path | None = None) -> None:
        self.root = root
        self.broker_bin = broker_bin or resolve_broker_bin()
        self.db_path = root / "chat.db"
        self.lock_dir = root / "locks"
        self.artifacts_dir = root / "artifacts"
        self.data_dir = root / "data"
        self.host_port: str | None = None
        self.port: int | None = None
        self._proc: asyncio.subprocess.Process | None = None
        self._stdout_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stderr_lines: list[str] = []
        self._http: httpx.AsyncClient | None = None

    @property
    def base_url(self) -> str:
        if self.host_port is None:
            raise RuntimeError("BrokerProcess is not started")
        return f"http://{self.host_port}"

    def ws_tunnel_url(self, runner_id: str) -> str:
        """WebSocket URL for runner tunnel connection."""
        if self.host_port is None:
            raise RuntimeError("BrokerProcess is not started")
        return f"ws://{self.host_port}/v1/runners/{runner_id}/tunnel"

    async def start(self, *, timeout: float = 20.0) -> None:
        """Spawn ``omnigentd`` on an ephemeral port and wait on its listening log line."""
        real_home_db = Path.home() / ".omnigent" / "chat.db"
        assert self.db_path.resolve() != real_home_db.resolve(), (
            "Refusing to launch broker against real ~/.omnigent/chat.db"
        )
        self.lock_dir.mkdir(parents=True, exist_ok=True)
        self.artifacts_dir.mkdir(parents=True, exist_ok=True)
        self.data_dir.mkdir(parents=True, exist_ok=True)

        env = _isolated_env(self.root)
        cmd = [
            str(self.broker_bin),
            "--listen",
            "127.0.0.1:0",
            "--db",
            str(self.db_path),
            "--lock-dir",
            str(self.lock_dir),
            "--artifacts",
            str(self.artifacts_dir),
            "--data-dir",
            str(self.data_dir),
            "--standalone",
            "--no-host",
        ]
        self._proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )

        ready_future: asyncio.Future[tuple[str, int]] = asyncio.get_running_loop().create_future()

        proc = self._proc
        assert proc is not None and proc.stdout is not None and proc.stderr is not None
        stdout = proc.stdout
        stderr = proc.stderr

        async def _drain_stdout() -> None:
            while await stdout.readline():
                pass

        async def _drain_stderr() -> None:
            while True:
                raw = await stderr.readline()
                if not raw:
                    if not ready_future.done():
                        ready_future.set_exception(
                            RuntimeError(
                                "omnigentd exited before listening:\n"
                                + "\n".join(self._stderr_lines[-40:])
                            )
                        )
                    return
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                self._stderr_lines.append(line)
                if not ready_future.done():
                    match = _LISTEN_RE.search(line)
                    if match is not None:
                        ready_future.set_result((match.group(1), int(match.group(2))))

        self._stdout_task = asyncio.create_task(_drain_stdout(), name="broker-stdout")
        self._stderr_task = asyncio.create_task(_drain_stderr(), name="broker-stderr")

        host_port, port = await asyncio.wait_for(ready_future, timeout=timeout)
        assert port != 6767, "Refusing to use live port 6767 in tests"
        self.host_port = host_port
        self.port = port
        self._http = httpx.AsyncClient(base_url=self.base_url, timeout=15.0)

    async def stop(self) -> None:
        """Gracefully stop ``omnigentd`` and reap its subprocess."""
        if self._http is not None:
            await self._http.aclose()
            self._http = None
        proc = self._proc
        self._proc = None
        if proc is not None and proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=5.0)
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                await proc.wait()
        for task in (self._stdout_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        self._stdout_task = None
        self._stderr_task = None

    # ── Broker HTTP helpers ────────────────────────────────────────────

    async def get_agent_id(self, name: str = "opencode-native-ui") -> str:
        """Return the seeded built-in agent ID matching *name*."""
        assert self._http is not None
        resp = await self._http.get("/v1/agents")
        assert resp.status_code == 200, resp.text
        data = resp.json().get("data", [])
        for agent in data:
            if agent.get("name") == name:
                return str(agent["id"])
        raise AssertionError(f"Seeded agent {name!r} not found in {[a.get('name') for a in data]}")

    async def create_session(self, *, agent_name: str = "opencode-native-ui") -> str:
        """Create a real session on ``omnigentd`` and return its 32-hex ID."""
        assert self._http is not None
        agent_id = await self.get_agent_id(agent_name)
        resp = await self._http.post("/v1/sessions", json={"agent_id": agent_id})
        assert resp.status_code in (200, 201), (
            f"POST /v1/sessions failed: {resp.status_code} {resp.text}"
        )
        return str(resp.json()["id"])

    async def bind_runner(self, session_id: str, runner_id: str) -> dict[str, Any]:
        """Bind *session_id* to the connected runner *runner_id*."""
        assert self._http is not None
        resp = await self._http.patch(
            f"/v1/sessions/{session_id}",
            json={"runner_id": runner_id},
        )
        assert resp.status_code == 200, (
            f"PATCH /v1/sessions/{session_id} failed: {resp.status_code} {resp.text}"
        )
        return dict(resp.json())

    async def get_session(self, session_id: str) -> dict[str, Any]:
        """Fetch session metadata via ``GET /v1/sessions/{id}``."""
        assert self._http is not None
        resp = await self._http.get(f"/v1/sessions/{session_id}")
        assert resp.status_code == 200, resp.text
        return dict(resp.json())

    async def get_items(self, session_id: str) -> list[dict[str, Any]]:
        """Fetch committed items via ``GET /v1/sessions/{id}/items``."""
        assert self._http is not None
        resp = await self._http.get(f"/v1/sessions/{session_id}/items")
        assert resp.status_code == 200, resp.text
        return list(resp.json().get("data", []))

    async def resolve_elicitation(
        self,
        session_id: str,
        elicitation_id: str,
        *,
        action: str = "accept",
        content: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Resolve a parked approval card on ``omnigentd``."""
        assert self._http is not None
        body: dict[str, Any] = {"action": action}
        if content is not None:
            body["content"] = content
        resp = await self._http.post(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
            json=body,
        )
        assert resp.status_code == 202, f"Resolve failed: {resp.status_code} {resp.text}"
        return dict(resp.json())

    async def get_elicitation(self, session_id: str, elicitation_id: str) -> dict[str, Any]:
        """Inspect approval card state via ``GET /v1/sessions/{id}/elicitations/{eid}``."""
        assert self._http is not None
        resp = await self._http.get(f"/v1/sessions/{session_id}/elicitations/{elicitation_id}")
        assert resp.status_code == 200, resp.text
        return dict(resp.json())

    async def admit_recovery(
        self,
        session_id: str,
        recovery_id: str,
        *,
        runner_token: str | None = None,
    ) -> dict[str, Any]:
        """Call ``POST /v1/sessions/{id}/recovery/admit``."""
        assert self._http is not None
        headers: dict[str, str] = {}
        if runner_token is not None:
            headers["x-omnigent-runner-tunnel-token"] = runner_token
        resp = await self._http.post(
            f"/v1/sessions/{session_id}/recovery/admit",
            params={"recovery_id": recovery_id},
            headers=headers,
        )
        assert resp.status_code == 200, f"admit_recovery failed: {resp.status_code} {resp.text}"
        return dict(resp.json())

    async def open_sse_observer(self, session_id: str) -> BrokerSseObserver:
        """Open a live SSE observer positioned cleanly at ``session.caught_up``."""
        observer = BrokerSseObserver(self.base_url, session_id)
        await observer.start()
        return observer

    # ── Direct SQLite verification against <tmp>/chat.db ───────────────

    def _connect_sqlite(self) -> sqlite3.Connection:
        return sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)

    def sqlite_items(self, session_id: str) -> list[dict[str, Any]]:
        """Read committed ``conversation_items`` rows directly from ``chat.db``."""
        conv_bytes = bytes.fromhex(session_id)
        with self._connect_sqlite() as conn:
            rows = conn.execute(
                "SELECT lower(hex(id)), response_id, type, status, data "
                "FROM conversation_items "
                "WHERE workspace_id = 0 AND conversation_id = ? "
                "ORDER BY position ASC",
                (conv_bytes,),
            ).fetchall()
        items: list[dict[str, Any]] = []
        for item_id, response_id, item_type_code, status_code, raw_data in rows:
            decoded_text = decode_compressed(raw_data)
            parsed_data = json.loads(decoded_text) if decoded_text else {}
            items.append(
                {
                    "id": item_id,
                    "response_id": response_id,
                    "type_code": item_type_code,
                    "status_code": status_code,
                    "data": parsed_data,
                }
            )
        return items

    def sqlite_session_usage(self, session_id: str) -> dict[str, Any]:
        """Read decoded ``session_usage`` JSON directly from ``chat.db``."""
        conv_bytes = bytes.fromhex(session_id)
        with self._connect_sqlite() as conn:
            row = conn.execute(
                "SELECT session_usage FROM omnigent_conversation_metadata "
                "WHERE workspace_id = 0 AND id = ?",
                (conv_bytes,),
            ).fetchone()
        if row is None or row[0] is None:
            return {}
        decoded = decode_compressed(row[0])
        return dict(json.loads(decoded)) if decoded else {}

    def sqlite_daily_cost(self, user_id: str = "local") -> float:
        """Read cumulative daily cost directly from ``user_daily_cost`` in ``chat.db``."""
        with self._connect_sqlite() as conn:
            row = conn.execute(
                "SELECT coalesce(sum(cost_usd), 0.0) FROM user_daily_cost "
                "WHERE workspace_id = 0 AND user_id = ?",
                (user_id,),
            ).fetchone()
        return float(row[0]) if row is not None else 0.0

    def sqlite_live_status(self, session_id: str) -> str | None:
        """Read ``live_status`` directly from ``omnigent_conversation_metadata``."""
        conv_bytes = bytes.fromhex(session_id)
        with self._connect_sqlite() as conn:
            row = conn.execute(
                "SELECT live_status FROM omnigent_conversation_metadata "
                "WHERE workspace_id = 0 AND id = ?",
                (conv_bytes,),
            ).fetchone()
        if row is None or row[0] is None:
            return None
        return _LIVE_STATUS_BY_CODE.get(int(row[0]), f"unknown({row[0]})")

    def sqlite_turn_edge_labels(self, session_id: str) -> list[tuple[str, str]]:
        """Read durable ``omnigent.turn_edge.*`` dedup rows from ``conversation_labels``."""
        conv_bytes = bytes.fromhex(session_id)
        with self._connect_sqlite() as conn:
            rows = conn.execute(
                "SELECT key, value FROM conversation_labels "
                "WHERE workspace_id = 0 AND conversation_id = ? "
                "AND key LIKE 'omnigent.turn_edge.%' "
                "ORDER BY key ASC",
                (conv_bytes,),
            ).fetchall()
        return [(str(k), str(v)) for k, v in rows]


class HarnessdProcess:
    """Real ``omg-harnessd`` daemon subprocess with Linux ``inotify`` startup (ZERO sleeps)."""

    def __init__(
        self,
        root: Path,
        *,
        harnessd_entry: Path | None = None,
        node_executable: str = "node",
    ) -> None:
        self.root = root
        self.harnessd_entry = harnessd_entry or resolve_harnessd_entry()
        self.node_executable = node_executable
        self.run_dir = root / "run"
        self.state_dir = root / "state"
        self.socket_path = self.run_dir / "harnessd.sock"
        self.token_path = self.run_dir / "harnessd.token"
        self._proc: asyncio.subprocess.Process | None = None
        self._stdout_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stderr_lines: list[str] = []

    @property
    def pid(self) -> int:
        if self._proc is None or self._proc.pid is None:
            raise RuntimeError("HarnessdProcess is not running")
        return self._proc.pid

    async def start(self, *, timeout: float = 15.0) -> None:
        """Spawn ``omg-harnessd`` and wait via Linux ``inotify`` for socket+token readiness."""
        # Guard against a Node event-loop exit-0 race inside omg-harnessd's OrphanReaper
        # (`SYSTEM_CLOCK.yield` uses `timer.unref()` before `netServer.listen` runs).
        for attempt in range(5):
            exited_zero = await self._start_once(timeout=timeout)
            if not exited_zero:
                return
            if attempt == 4:
                raise RuntimeError(
                    "omg-harnessd repeatedly exited with code 0 during startup; stderr:\n"
                    + "\n".join(self._stderr_lines[-40:])
                )

    async def _start_once(self, *, timeout: float) -> bool:
        """Run one startup attempt; returns ``True`` only on silent exit-0 before bind."""
        self.run_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.run_dir, 0o700)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.state_dir, 0o700)

        assert len(str(self.socket_path).encode("utf-8")) <= 96, (
            f"Socket path too long: {self.socket_path}"
        )

        # Preserve canonical socket (Orca ownership invariant), but remove token file so
        # HarnessdServer.start() writes a fresh token AFTER OrphanReaper + bindAndPublish.
        old_sock_ino: int | None = None
        if self.socket_path.exists():
            with contextlib.suppress(OSError):
                old_sock_ino = os.lstat(self.socket_path).st_ino
        with contextlib.suppress(FileNotFoundError):
            self.token_path.unlink()

        libc = _get_libc()
        inotify_fd = libc.inotify_init1(_IN_NONBLOCK | _IN_CLOEXEC)
        if inotify_fd < 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err))

        loop = asyncio.get_running_loop()
        ready_future: asyncio.Future[None] = loop.create_future()

        def _is_ready() -> bool:
            if not self.token_path.exists() or not self.socket_path.exists():
                return False
            try:
                sock_stat = os.lstat(self.socket_path)
                if old_sock_ino is not None and sock_stat.st_ino == old_sock_ino:
                    return False
                token_content = self.token_path.read_text(encoding="utf-8").strip()
                return len(token_content) > 0
            except OSError:
                return False

        def _on_inotify_readable() -> None:
            try:
                data = os.read(inotify_fd, 65536)
            except BlockingIOError:
                return
            except OSError:
                return
            offset = 0
            header_size = _INOTIFY_HEADER_STRUCT.size
            while offset + header_size <= len(data):
                _wd, _mask, _cookie, name_len = _INOTIFY_HEADER_STRUCT.unpack_from(data, offset)
                offset += header_size + name_len
            if not ready_future.done() and _is_ready():
                ready_future.set_result(None)

        try:
            wd = libc.inotify_add_watch(
                inotify_fd,
                os.fsencode(self.run_dir),
                _IN_CREATE | _IN_MOVED_TO,
            )
            if wd < 0:
                err = ctypes.get_errno()
                raise OSError(err, os.strerror(err))
            loop.add_reader(inotify_fd, _on_inotify_readable)

            env = _isolated_env(self.root)
            self._stderr_lines.clear()
            self._proc = await asyncio.create_subprocess_exec(
                self.node_executable,
                str(self.harnessd_entry),
                "--socket",
                str(self.socket_path),
                "--state-dir",
                str(self.state_dir),
                "--token-file",
                str(self.token_path),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )

            proc = self._proc
            assert proc is not None and proc.stdout is not None and proc.stderr is not None
            h_stdout = proc.stdout
            h_stderr = proc.stderr

            async def _drain_stdout() -> None:
                while await h_stdout.readline():
                    pass

            async def _drain_stderr() -> None:
                while True:
                    raw = await h_stderr.readline()
                    if not raw:
                        return
                    self._stderr_lines.append(raw.decode("utf-8", "replace").rstrip("\r\n"))

            self._stdout_task = asyncio.create_task(_drain_stdout(), name="harnessd-stdout")
            self._stderr_task = asyncio.create_task(_drain_stderr(), name="harnessd-stderr")

            if _is_ready() and not ready_future.done():
                ready_future.set_result(None)

            exit_task = asyncio.create_task(self._proc.wait(), name="harnessd-startup-wait")
            try:
                done, pending = await asyncio.wait(
                    {ready_future, exit_task},
                    timeout=timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in pending:
                    if task is exit_task:
                        task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await task
                if not done:
                    raise TimeoutError(
                        "Timed out waiting for omg-harnessd readiness; stderr:\n"
                        + "\n".join(self._stderr_lines[-40:])
                    )
                if exit_task in done and not ready_future.done():
                    rc = exit_task.result()
                    await self._cleanup_drain_tasks()
                    self._proc = None
                    non_warning_stderr = [
                        line
                        for line in self._stderr_lines
                        if "ExperimentalWarning: SQLite" not in line
                        and "node --trace-warnings" not in line
                    ]
                    if rc == 0 and not non_warning_stderr:
                        return True
                    raise RuntimeError(
                        f"omg-harnessd exited early with code {rc}; stderr:\n"
                        + "\n".join(self._stderr_lines[-40:])
                    )
                ready_future.result()
                return False
            finally:
                if not exit_task.done():
                    exit_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await exit_task
        finally:
            loop.remove_reader(inotify_fd)
            os.close(inotify_fd)

    async def sigkill_and_wait(self) -> int:
        """Deliver real ``SIGKILL`` to ``omg-harnessd`` and wait for exit."""
        proc = self._proc
        if proc is None:
            raise RuntimeError("HarnessdProcess is not running")
        if proc.returncode is None:
            os.kill(proc.pid, signal.SIGKILL)
        rc = await proc.wait()
        await self._cleanup_drain_tasks()
        self._proc = None
        return rc

    async def stop(self) -> None:
        """Stop ``omg-harnessd`` cleanly (``SIGTERM`` -> ``SIGKILL`` fallback) and reap."""
        proc = self._proc
        self._proc = None
        if proc is not None and proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=5.0)
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(proc.pid, signal.SIGKILL)
                await proc.wait()
        await self._cleanup_drain_tasks()

    async def _cleanup_drain_tasks(self) -> None:
        for task in (self._stdout_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        self._stdout_task = None
        self._stderr_task = None

    # ── On-disk journal & reaper state inspection ──────────────────────

    def session_dir(self, session_id: str) -> Path:
        """Return ``<state_dir>/sessions/<session_id>``."""
        return self.state_dir / "sessions" / session_id

    def read_journal_records(self, session_id: str) -> list[dict[str, Any]]:
        """Read all NDJSON records currently persisted in ``journal.ndjson``."""
        journal_path = self.session_dir(session_id) / "journal.ndjson"
        if not journal_path.exists():
            return []
        records: list[dict[str, Any]] = []
        for raw_line in journal_path.read_text(encoding="utf-8").splitlines():
            stripped = raw_line.strip()
            if stripped:
                records.append(json.loads(stripped))
        return records

    def read_ack_floor(self, session_id: str) -> int:
        """Read durable ``ack_floor`` from ``ack_floor.json`` (0 if absent)."""
        ack_path = self.session_dir(session_id) / "ack_floor.json"
        if not ack_path.exists():
            return 0
        payload = json.loads(ack_path.read_text(encoding="utf-8"))
        return int(payload.get("ack_floor", 0))

    def read_meta(self, session_id: str) -> dict[str, Any]:
        """Read ``meta.json`` for *session_id* (empty dict if absent)."""
        meta_path = self.session_dir(session_id) / "meta.json"
        if not meta_path.exists():
            return {}
        return dict(json.loads(meta_path.read_text(encoding="utf-8")))

    def provider_process_files(self) -> list[Path]:
        """List ownership record JSON files in ``<state_dir>/provider-processes``."""
        records_dir = self.state_dir / "provider-processes"
        if not records_dir.exists():
            return []
        return sorted(records_dir.glob("*.json"))


@dataclass
class _PendingCommand:
    cmd_id: int
    future: asyncio.Future[dict[str, Any]]


class CrashWorkerProcess:
    """Real Python runner worker subprocess controlled via line-buffered NDJSON (ZERO sleeps)."""

    def __init__(
        self,
        *,
        broker_base_url: str,
        broker_ws_url: str,
        runner_token: str,
        cwd: Path,
    ) -> None:
        self.broker_base_url = broker_base_url
        self.broker_ws_url = broker_ws_url
        self.runner_token = runner_token
        self.runner_id = runner_id_for_token(runner_token)
        self.cwd = cwd
        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stderr_lines: list[str] = []
        self._next_id = 0
        self._pending: dict[int, _PendingCommand] = {}
        self._milestones: list[dict[str, Any]] = []
        self._milestone_cond = asyncio.Condition()
        self._eof = False

    @property
    def pid(self) -> int:
        if self._proc is None or self._proc.pid is None:
            raise RuntimeError("CrashWorkerProcess is not running")
        return self._proc.pid

    async def start(self, *, timeout: float = 15.0) -> None:
        """Spawn the Python crash worker subprocess and wait for its ``ready`` frame."""
        env = dict(os.environ)
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        env["PYTHONUNBUFFERED"] = "1"
        self._proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            "-m",
            "tests.runner.harnessd._crash_worker",
            "--broker-base-url",
            self.broker_base_url,
            "--broker-ws-url",
            self.broker_ws_url,
            "--runner-token",
            self.runner_token,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(self.cwd),
            env=env,
        )

        ready_future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()

        proc = self._proc
        assert proc is not None and proc.stdout is not None and proc.stderr is not None
        w_stdout = proc.stdout
        w_stderr = proc.stderr

        async def _drain_stderr() -> None:
            while True:
                raw = await w_stderr.readline()
                if not raw:
                    return
                self._stderr_lines.append(raw.decode("utf-8", "replace").rstrip("\r\n"))

        async def _read_stdout() -> None:
            try:
                while True:
                    raw = await w_stdout.readline()
                    if not raw:
                        break
                    line = raw.decode("utf-8", "replace").strip()
                    if not line:
                        continue
                    msg = json.loads(line)
                    if msg.get("event") == "worker_ready":
                        if not ready_future.done():
                            ready_future.set_result(msg)
                        continue
                    if "cmd_id" in msg:
                        cmd_id = int(msg["cmd_id"])
                        pending = self._pending.pop(cmd_id, None)
                        if pending is not None and not pending.future.done():
                            pending.future.set_result(msg)
                        continue
                    if msg.get("event") == "milestone":
                        async with self._milestone_cond:
                            self._milestones.append(msg)
                            self._milestone_cond.notify_all()
            finally:
                self._eof = True
                err = RuntimeError(
                    "Crash worker exited unexpectedly; stderr:\n"
                    + "\n".join(self._stderr_lines[-40:])
                )
                if not ready_future.done():
                    ready_future.set_exception(err)
                for pending in list(self._pending.values()):
                    if not pending.future.done():
                        pending.future.set_exception(err)
                self._pending.clear()
                async with self._milestone_cond:
                    self._milestone_cond.notify_all()

        self._stderr_task = asyncio.create_task(_drain_stderr(), name="worker-stderr")
        self._reader_task = asyncio.create_task(_read_stdout(), name="worker-stdout")
        await asyncio.wait_for(ready_future, timeout=timeout)

    async def send_cmd(
        self,
        cmd: str,
        *,
        timeout: float = 15.0,
        **params: Any,
    ) -> dict[str, Any]:
        """Send a JSON command to the worker and await its correlated reply."""
        if self._proc is None or self._proc.stdin is None:
            raise RuntimeError("CrashWorkerProcess is not running")
        self._next_id += 1
        cmd_id = self._next_id
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[cmd_id] = _PendingCommand(cmd_id=cmd_id, future=future)
        payload = {"cmd_id": cmd_id, "cmd": cmd, **params}
        self._proc.stdin.write((json.dumps(payload) + "\n").encode("utf-8"))
        await self._proc.stdin.drain()
        reply = await asyncio.wait_for(future, timeout=timeout)
        if not reply.get("ok", False):
            raise WorkerCommandError(
                cmd=cmd,
                error=str(reply.get("error", "unknown error")),
                error_code=reply.get("error_code"),
                reply=reply,
            )
        return reply

    async def wait_milestone(
        self,
        kind: str,
        *,
        predicate: Callable[[dict[str, Any]], bool] | None = None,
        timeout: float = 15.0,
    ) -> dict[str, Any]:
        """Wait deterministically for a matching milestone from the worker."""

        async def _wait() -> dict[str, Any]:
            async with self._milestone_cond:
                while True:
                    for idx, item in enumerate(self._milestones):
                        if item.get("kind") != kind:
                            continue
                        if predicate is not None and not predicate(item):
                            continue
                        return self._milestones.pop(idx)
                    if self._eof:
                        raise RuntimeError(
                            f"Worker exited before milestone {kind!r}; stderr:\n"
                            + "\n".join(self._stderr_lines[-40:])
                        )
                    await self._milestone_cond.wait()

        return await asyncio.wait_for(_wait(), timeout=timeout)

    async def sigkill_and_wait(self) -> int:
        """Deliver real ``SIGKILL`` to the Python worker subprocess and wait for exit."""
        proc = self._proc
        if proc is None:
            raise RuntimeError("CrashWorkerProcess is not running")
        if proc.returncode is None:
            os.kill(proc.pid, signal.SIGKILL)
        rc = await proc.wait()
        await self._cleanup_tasks()
        self._proc = None
        return rc

    async def stop(self) -> None:
        """Shut down the worker cleanly (falling back to ``SIGKILL``) and reap."""
        proc = self._proc
        if proc is not None and proc.returncode is None:
            with contextlib.suppress(Exception):
                await self.send_cmd("shutdown", timeout=5.0)
            try:
                await asyncio.wait_for(proc.wait(), timeout=5.0)
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(proc.pid, signal.SIGKILL)
                await proc.wait()
        self._proc = None
        await self._cleanup_tasks()

    async def _cleanup_tasks(self) -> None:
        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        self._reader_task = None
        self._stderr_task = None


class WorkerCommandError(RuntimeError):
    """Raised when ``_crash_worker`` returns an ``ok=False`` command reply."""

    def __init__(
        self,
        *,
        cmd: str,
        error: str,
        error_code: int | None,
        reply: dict[str, Any],
    ) -> None:
        super().__init__(f"Worker command {cmd!r} failed ({error_code}): {error}")
        self.cmd = cmd
        self.error = error
        self.error_code = error_code
        self.reply = reply


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shared_broker() -> AsyncIterator[BrokerProcess]:
    """Module-scoped isolated ``omnigentd`` broker shared across realproc tests."""
    root = make_short_temp_dir("omg-brk-")
    broker = BrokerProcess(root / "broker")
    await broker.start()
    try:
        yield broker
    finally:
        with contextlib.suppress(Exception):
            await broker.stop()
        shutil.rmtree(root, ignore_errors=True)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shared_fake_openai() -> AsyncIterator[Any]:
    """Module-scoped loopback ``FakeOpenAiServer`` shared across realproc tests."""
    from tests.runner.harnessd._fake_openai_server import FakeOpenAiServer

    server = FakeOpenAiServer()
    await server.start()
    try:
        yield server
    finally:
        with contextlib.suppress(Exception):
            await server.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shared_fake_responses() -> AsyncIterator[Any]:
    """Module-scoped loopback ``FakeResponsesServer`` shared across Codex realproc tests."""
    from tests.runner.harnessd._fake_responses_server import FakeResponsesServer

    server = FakeResponsesServer()
    await server.start()
    try:
        yield server
    finally:
        with contextlib.suppress(Exception):
            await server.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shared_fake_anthropic() -> AsyncIterator[Any]:
    """Module-scoped loopback ``FakeAnthropicServer`` shared across Claude realproc tests."""
    from tests.runner.harnessd._fake_anthropic_server import FakeAnthropicServer

    server = FakeAnthropicServer()
    await server.start()
    try:
        yield server
    finally:
        with contextlib.suppress(Exception):
            await server.stop()
