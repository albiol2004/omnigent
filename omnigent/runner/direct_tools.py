"""Shared Unix-socket tool helper for ``omg-harnessd`` direct mode.

Runs Omnigent's existing Python tool dispatcher (``tool_dispatch.py``),
global manual Claude account switch (``switch_global_claude_cswap_slot``),
and Codex side-chat resume (``side_chat.resume_side_chat``) inside ONE shared
process serving many chats with strict per-chat isolation.

Security:
- Listens only on a Unix domain socket inside a ``0700`` owner-only directory
  with socket mode ``0600``.
- Verifies peer UID via ``SO_PEERCRED`` (Linux) on every connection.
- Authenticates every request with ``OMNIGENT_DIRECT_TOOLS_TOKEN`` (passed via
  environment variable, never argv) using ``hmac.compare_digest``.
- Never logs bearer tokens, binding tokens, or per-session environment values.
- Automatic Claude account rotation is deliberately NOT exposed.

Run: ``OMNIGENT_DIRECT_TOOLS_TOKEN=... python -m omnigent.runner.direct_tools --socket <path>``
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hmac
import json
import logging
import os
import resource
import signal
import socket
import stat
import struct
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_logger = logging.getLogger("omnigent.runner.direct_tools")

TOKEN_ENV_VAR = "OMNIGENT_DIRECT_TOOLS_TOKEN"
MAX_LINE_BYTES = 16 * 1024 * 1024  # 16 MiB
DEFAULT_MAX_CONCURRENT_REQUESTS = 64


def _verify_socket_dir(directory: Path) -> None:
    """Create or verify an owner-only ``0700`` parent directory."""
    if not directory.exists():
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    info = os.lstat(directory)
    if not stat.S_ISDIR(info.st_mode):
        raise RuntimeError(f"Socket parent path is not a directory: {directory}")
    if os.name == "posix":
        if info.st_uid != os.getuid():
            raise RuntimeError(f"Socket directory owned by foreign uid: {directory}")
        if info.st_mode & 0o077:
            os.chmod(directory, 0o700)
            info = os.lstat(directory)
            if info.st_mode & 0o077:
                raise RuntimeError(f"Socket directory must be mode 0700: {directory}")


def _peer_uid_allowed(sock: socket.socket) -> bool:
    """Verify the connected Unix socket peer matches our UID."""
    if os.name != "posix":
        return False
    expected_uid = os.getuid()
    so_peercred = getattr(socket, "SO_PEERCRED", None)
    if so_peercred is not None:
        try:
            raw = sock.getsockopt(socket.SOL_SOCKET, so_peercred, struct.calcsize("3i"))
            _pid, uid, _gid = struct.unpack("3i", raw)
            return uid == expected_uid
        except OSError:
            return False
    # Fail closed if SO_PEERCRED is unavailable on this platform.
    return False


def _rss_bytes() -> int:
    """Return current resident set size in bytes (best-effort)."""
    try:
        with open("/proc/self/statm", encoding="ascii") as handle:
            parts = handle.read().split()
            if len(parts) >= 2:
                return int(parts[1]) * os.sysconf("SC_PAGE_SIZE")
    except OSError:
        pass
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Linux reports KiB; macOS reports bytes.
    return int(ru if sys.platform == "darwin" else ru * 1024)


@dataclass
class _SessionState:
    session_id: str
    broker_url: str = ""
    auth_token: str | None = None
    binding_token: str | None = None
    workspace: str | None = None
    harness: str | None = None
    owner: str | None = None
    agent_id: str | None = None
    agent_spec_raw: dict[str, Any] | None = None
    labels: dict[str, str] = field(default_factory=dict)
    env: dict[str, str] = field(default_factory=dict)
    permissions: dict[str, Any] = field(default_factory=dict)
    inbox: asyncio.Queue[dict[str, Any]] = field(default_factory=asyncio.Queue)
    async_tasks: dict[str, tuple[asyncio.Task[str], asyncio.Event]] = field(default_factory=dict)
    http_client: Any = None  # Lazily created httpx.AsyncClient

    def get_http_client(self) -> Any:
        if self.http_client is not None:
            return self.http_client
        import httpx

        headers: dict[str, str] = {}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        if self.binding_token:
            headers["x-omnigent-runner-tunnel-token"] = self.binding_token
        base_url = self.broker_url.rstrip("/") if self.broker_url else "http://127.0.0.1"
        self.http_client = httpx.AsyncClient(base_url=base_url, headers=headers, timeout=60.0)
        return self.http_client

    async def aclose(self) -> None:
        for task, _ev in list(self.async_tasks.values()):
            task.cancel()
        self.async_tasks.clear()
        if self.http_client is not None:
            with contextlib.suppress(Exception):
                await self.http_client.aclose()
            self.http_client = None


class DirectToolsServer:
    """Multiplexed Unix-socket tool helper serving many direct-mode chats."""

    def __init__(self, socket_path: Path, token: str, *, max_concurrent: int = DEFAULT_MAX_CONCURRENT_REQUESTS) -> None:
        if not token:
            raise ValueError(f"{TOKEN_ENV_VAR} must be non-empty")
        self._socket_path = socket_path
        self._token = token
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._sessions: dict[str, _SessionState] = {}
        self._inflight_tasks: dict[str, asyncio.Task[None]] = {}
        self._shutdown_event = asyncio.Event()
        self._server: asyncio.AbstractServer | None = None
        self._resource_registry: Any = None
        self._terminal_registry: Any = None
        self._filesystem_registry: Any = None
        self._pending_timers: int = 0

    def _ensure_registries(self) -> tuple[Any, Any, Any]:
        if self._resource_registry is None:
            from omnigent.runner.resource_registry import SessionResourceRegistry

            self._resource_registry = SessionResourceRegistry()
        if self._terminal_registry is None:
            with contextlib.suppress(Exception):
                from omnigent.terminals.registry import TerminalRegistry

                self._terminal_registry = TerminalRegistry()
        if self._filesystem_registry is None:
            with contextlib.suppress(Exception):
                from omnigent.runtime.filesystem_registry import FilesystemRegistry

                self._filesystem_registry = FilesystemRegistry()
        return self._resource_registry, self._terminal_registry, self._filesystem_registry

    def _parse_agent_spec(self, raw_spec: dict[str, Any] | None) -> Any:
        if not isinstance(raw_spec, dict):
            return None
        from omnigent.spec.types import AgentSpec

        return AgentSpec.model_validate(raw_spec)

    def _open_terminal_count(self) -> int:
        if self._terminal_registry is None:
            return 0
        try:
            list_fn = getattr(self._terminal_registry, "list_all", None)
            if callable(list_fn):
                return len(list_fn())
            sessions = getattr(self._terminal_registry, "_sessions", None)
            if isinstance(sessions, dict):
                return sum(len(v) if hasattr(v, "__len__") else 1 for v in sessions.values())
        except Exception:  # noqa: BLE001
            pass
        return 0

    def _status_payload(self) -> dict[str, Any]:
        pending_async = sum(
            1
            for s in self._sessions.values()
            for task, _ev in s.async_tasks.values()
            if not task.done()
        )
        pending_inboxes = sum(s.inbox.qsize() for s in self._sessions.values())
        open_terminals = self._open_terminal_count()
        idle_safe = (
            pending_async == 0
            and pending_inboxes == 0
            and open_terminals == 0
            and self._pending_timers == 0
        )
        return {
            "ok": True,
            "pid": os.getpid(),
            "active_sessions": len(self._sessions),
            "pending_timers": self._pending_timers,
            "pending_async_tasks": pending_async,
            "pending_inboxes": pending_inboxes,
            "open_terminals": open_terminals,
            "idle_safe": idle_safe,
            "rss_bytes": _rss_bytes(),
        }

    async def start(self) -> None:
        _verify_socket_dir(self._socket_path.parent)
        if self._socket_path.exists() or self._socket_path.is_symlink():
            info = os.lstat(self._socket_path)
            if info.st_uid != os.getuid():
                raise RuntimeError(f"Refusing to replace foreign socket: {self._socket_path}")
            self._socket_path.unlink(missing_ok=True)
        self._server = await asyncio.start_unix_server(
            self._handle_client,
            path=str(self._socket_path),
            limit=MAX_LINE_BYTES,
        )
        os.chmod(self._socket_path, 0o600)

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        try:
            await self._shutdown_event.wait()
        finally:
            await self.close()

    async def close(self) -> None:
        for task in list(self._inflight_tasks.values()):
            task.cancel()
        self._inflight_tasks.clear()
        for sess in list(self._sessions.values()):
            await sess.aclose()
        self._sessions.clear()
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
            self._server = None
        with contextlib.suppress(OSError):
            self._socket_path.unlink(missing_ok=True)

    async def _send(self, writer: asyncio.StreamWriter, write_lock: asyncio.Lock, payload: dict[str, Any]) -> None:
        encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        async with write_lock:
            if writer.is_closing():
                return
            writer.write(encoded)
            await writer.drain()

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw_sock = writer.get_extra_info("socket")
        if raw_sock is None or not _peer_uid_allowed(raw_sock):
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            return
        write_lock = asyncio.Lock()
        try:
            while not self._shutdown_event.is_set():
                try:
                    line = await reader.readline()
                except (asyncio.LimitOverrunError, ValueError):
                    await self._send(
                        writer,
                        write_lock,
                        {"id": None, "error": {"code": -32700, "message": "Request line too large"}},
                    )
                    break
                if not line:
                    break
                try:
                    req = json.loads(line.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    await self._send(
                        writer,
                        write_lock,
                        {"id": None, "error": {"code": -32700, "message": "Invalid JSON"}},
                    )
                    continue
                if not isinstance(req, dict):
                    await self._send(
                        writer,
                        write_lock,
                        {"id": None, "error": {"code": -32600, "message": "Request must be an object"}},
                    )
                    continue
                req_id = req.get("id")
                provided_token = req.get("token")
                if not isinstance(provided_token, str) or not hmac.compare_digest(
                    provided_token, self._token
                ):
                    await self._send(
                        writer,
                        write_lock,
                        {"id": req_id, "error": {"code": -32001, "message": "Unauthorized"}},
                    )
                    continue
                method = req.get("method")
                params = req.get("params") if isinstance(req.get("params"), dict) else {}
                if method == "cancel":
                    target_id = params.get("id")
                    if isinstance(target_id, str):
                        task = self._inflight_tasks.get(target_id)
                        if task is not None:
                            task.cancel()
                    await self._send(writer, write_lock, {"id": req_id, "result": {"cancelled": True}})
                    continue
                task_key = req_id if isinstance(req_id, str) else f"_anon_{id(req)}"
                task = asyncio.create_task(
                    self._dispatch_one(writer, write_lock, req_id, str(method or ""), params, task_key)
                )
                self._inflight_tasks[task_key] = task
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def _dispatch_one(
        self,
        writer: asyncio.StreamWriter,
        write_lock: asyncio.Lock,
        req_id: Any,
        method: str,
        params: dict[str, Any],
        task_key: str,
    ) -> None:
        try:
            async with self._semaphore:
                result = await self._handle_method(method, params)
            await self._send(writer, write_lock, {"id": req_id, "result": result})
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await self._send(
                    writer,
                    write_lock,
                    {"id": req_id, "error": {"code": -32002, "message": "Cancelled"}},
                )
        except Exception as exc:  # noqa: BLE001
            _logger.warning("direct_tools %s failed: %s", method, type(exc).__name__)
            with contextlib.suppress(Exception):
                await self._send(
                    writer,
                    write_lock,
                    {"id": req_id, "error": {"code": -32000, "message": f"{type(exc).__name__}: {exc}"}},
                )
        finally:
            self._inflight_tasks.pop(task_key, None)

    async def _handle_method(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if method == "ping":
            return self._status_payload()

        if method == "shutdown":
            self._shutdown_event.set()
            return {"ok": True, "shutting_down": True}

        if method == "session/register":
            session_id = str(params.get("session_id") or "").strip()
            if not session_id:
                raise ValueError("session_id is required")
            prev = self._sessions.get(session_id)
            if prev is not None and prev.http_client is not None:
                await prev.http_client.aclose()
                prev.http_client = None
            raw_labels = params.get("labels")
            raw_env = params.get("env")
            raw_perms = params.get("permissions")
            sess = prev if prev is not None else _SessionState(session_id=session_id)
            sess.broker_url = str(params.get("broker_url") or sess.broker_url)
            if "auth_token" in params:
                tok = params.get("auth_token")
                sess.auth_token = str(tok) if isinstance(tok, str) and tok else None
            if "binding_token" in params:
                bt = params.get("binding_token")
                sess.binding_token = str(bt) if isinstance(bt, str) and bt else None
            if "workspace" in params and isinstance(params["workspace"], str):
                sess.workspace = params["workspace"]
            if "harness" in params and isinstance(params["harness"], str):
                sess.harness = params["harness"]
            if "owner" in params and isinstance(params["owner"], str):
                sess.owner = params["owner"]
            if "agent_id" in params and isinstance(params["agent_id"], str):
                sess.agent_id = params["agent_id"]
            if "spec" in params:
                sess.agent_spec_raw = params["spec"] if isinstance(params["spec"], dict) else None
            if isinstance(raw_labels, dict):
                sess.labels = {str(k): str(v) for k, v in raw_labels.items()}
            if isinstance(raw_env, dict):
                sess.env = {str(k): str(v) for k, v in raw_env.items()}
            if isinstance(raw_perms, dict):
                sess.permissions = dict(raw_perms)
            self._sessions[session_id] = sess
            return {"ok": True, "session_id": session_id}

        if method == "session/forget":
            session_id = str(params.get("session_id") or "").strip()
            sess = self._sessions.pop(session_id, None)
            if sess is not None:
                await sess.aclose()
            if self._resource_registry is not None:
                with contextlib.suppress(Exception):
                    await self._resource_registry.cleanup_session(session_id)
            return {"ok": True, "removed": sess is not None}

        if method == "tools/list":
            from omnigent.runner.tool_dispatch import build_native_relay_tool_schemas

            session_id = str(params.get("session_id") or "").strip()
            sess = self._sessions.get(session_id)
            raw_spec = params.get("spec") if isinstance(params.get("spec"), dict) else (
                sess.agent_spec_raw if sess is not None else None
            )
            resolution_failed = bool(params.get("resolution_failed", False))
            spec = self._parse_agent_spec(raw_spec)
            schemas = build_native_relay_tool_schemas(spec, resolution_failed=resolution_failed)
            tool_names = [s["name"] for s in schemas if isinstance(s.get("name"), str)]
            return {"schemas": schemas, "tool_names": tool_names}

        if method == "tools/call":
            from omnigent.runner.tool_dispatch import _os_tool_refusal, execute_tool

            session_id = str(params.get("session_id") or "").strip()
            if not session_id:
                raise ValueError("session_id is required")
            tool_name = str(params.get("name") or "").strip()
            if not tool_name:
                raise ValueError("tool name is required")
            raw_args = params.get("arguments")
            arguments = raw_args if isinstance(raw_args, dict) else {}

            sess = self._sessions.get(session_id)
            if sess is None:
                sess = _SessionState(session_id=session_id)
                self._sessions[session_id] = sess

            if isinstance(params.get("broker_url"), str) and params["broker_url"]:
                sess.broker_url = params["broker_url"]
            if isinstance(params.get("workspace"), str) and params["workspace"]:
                sess.workspace = params["workspace"]
            if isinstance(params.get("harness"), str) and params["harness"]:
                sess.harness = params["harness"]
            if isinstance(params.get("spec"), dict):
                sess.agent_spec_raw = params["spec"]

            spec = self._parse_agent_spec(sess.agent_spec_raw)
            if spec is not None:
                target = arguments.get("tool") if tool_name == "sys_call_async" else tool_name
                refusal = _os_tool_refusal(target, spec) if isinstance(target, str) else None
                if refusal:
                    return {"output": json.dumps({"error": refusal})}

            resource_registry, terminal_registry, filesystem_registry = self._ensure_registries()
            cwd_path = Path(sess.workspace).resolve() if sess.workspace else Path.cwd()

            def _publish_event(_conv_id: str, _ev: Any) -> None:
                # Events emitted during direct tool execution go via broker REST when needed.
                return

            async def _wake_on_async_result(target_session_id: str, payload: dict[str, Any]) -> None:
                target_sess = self._sessions.get(target_session_id)
                if target_sess is None or not target_sess.broker_url:
                    return
                with contextlib.suppress(Exception):
                    await target_sess.get_http_client().post(
                        f"/v1/sessions/{target_session_id}/events",
                        json={"type": "external_async_result", "data": payload},
                    )

            def _request_compaction(target_session_id: str) -> dict[str, Any]:
                target_sess = self._sessions.get(target_session_id)
                if target_sess is None or not target_sess.broker_url:
                    return {"error": "broker_url unavailable"}
                return {"requested": True, "session_id": target_session_id}

            output = await execute_tool(
                tool_name=tool_name,
                arguments=json.dumps(arguments),
                server_client=sess.get_http_client(),
                terminal_registry=terminal_registry,
                resource_registry=resource_registry,
                agent_spec=spec,
                conversation_id=session_id,
                task_id=session_id,
                agent_id=sess.agent_id,
                agent_name=getattr(spec, "name", None) if spec is not None else None,
                runner_workspace=cwd_path,
                local_tool_workdir=cwd_path,
                mcp_manager=None,
                session_inbox=sess.inbox,
                session_async_tasks=sess.async_tasks,
                harness_client=None,
                publish_event=_publish_event,
                filesystem_registry=filesystem_registry,
                effective_harness=sess.harness,
                wake_on_async_result=_wake_on_async_result,
                request_compaction=_request_compaction,
                session_workspace=cwd_path if sess.workspace else None,
            )
            return {"output": output}

        if method == "claude_accounts/switch":
            from omnigent.harnesses.claude_native.cswap import parse_account_selector, parse_bool_flag
            from omnigent.runner.native.orchestration import (
                _CLAUDE_CSWAP_SWITCH_CONFIRM_TTL_S,
                _CLAUDE_CSWAP_SWITCH_FENCE_TTL_S,
                confirm_claude_cswap_switch_fence,
                prepare_claude_cswap_switch_fence,
                release_claude_cswap_switch_fence,
                switch_global_claude_cswap_slot,
            )

            phase = params.get("phase") if isinstance(params.get("phase"), str) else None
            fence_id = (
                params["fence_id"]
                if isinstance(params.get("fence_id"), str) and params["fence_id"]
                else None
            )
            if phase == "release":
                code, payload = await release_claude_cswap_switch_fence(fence_id=fence_id)
                return {"status_code": code, "payload": payload}
            if phase == "confirm":
                raw_ttl = params.get("fence_ttl_s")
                ttl_s = float(raw_ttl) if isinstance(raw_ttl, (int, float)) and not isinstance(raw_ttl, bool) else _CLAUDE_CSWAP_SWITCH_CONFIRM_TTL_S
                code, payload = await confirm_claude_cswap_switch_fence(fence_id=fence_id, ttl_s=ttl_s)
                return {"status_code": code, "payload": payload}
            if phase == "prepare":
                raw_ttl = params.get("fence_ttl_s")
                ttl_s = float(raw_ttl) if isinstance(raw_ttl, (int, float)) and not isinstance(raw_ttl, bool) else _CLAUDE_CSWAP_SWITCH_FENCE_TTL_S
                code, payload = await prepare_claude_cswap_switch_fence(fence_id=fence_id, ttl_s=ttl_s)
                return {"status_code": code, "payload": payload}
            if phase is not None:
                return {
                    "status_code": 422,
                    "payload": {
                        "error": "invalid_claude_switch_phase",
                        "detail": f"Unsupported switch phase {phase!r}.",
                    },
                }
            raw_selector = (
                params.get("target")
                if params.get("target") is not None
                else (
                    params.get("slot")
                    if params.get("slot") is not None
                    else (params.get("index") if params.get("index") is not None else params.get("email"))
                )
            )
            try:
                selector = parse_account_selector(raw_selector)
            except ValueError as exc:
                return {
                    "status_code": 422,
                    "payload": {"error": "invalid_claude_account", "detail": str(exc)},
                }
            code, payload = await switch_global_claude_cswap_slot(
                selector,
                force=parse_bool_flag(params.get("force")),
                dry_run=parse_bool_flag(params.get("dry_run")),
                skip_switch=parse_bool_flag(params.get("skip_switch")),
                fence_id=fence_id,
            )
            return {"status_code": code, "payload": payload}

        if method == "codex/side_chat_resume":
            from omnigent.harnesses.codex_native import side_chat

            bridge_dir_raw = str(params.get("bridge_dir") or "").strip()
            child_session_id = str(params.get("codex_side_session_id") or "").strip()
            if not child_session_id:
                return {
                    "status_code": 400,
                    "payload": {"error": "invalid_request", "detail": "Missing side-chat session id."},
                }
            if not bridge_dir_raw:
                return {
                    "status_code": 400,
                    "payload": {"error": "invalid_request", "detail": "Missing bridge_dir."},
                }
            try:
                await side_chat.resume_side_chat(Path(bridge_dir_raw), child_session_id)
                return {"status_code": 200, "payload": {"ok": True}}
            except side_chat.SideChatValidationError:
                return {
                    "status_code": 400,
                    "payload": {
                        "error": "invalid_request",
                        "detail": "This session is not a side chat of the active Codex parent.",
                    },
                }

        raise ValueError(f"Unknown method: {method}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Shared direct-mode Python tool helper")
    parser.add_argument("--socket", required=True, help="Unix socket path inside a 0700 directory")
    args = parser.parse_args(argv)
    token = os.environ.get(TOKEN_ENV_VAR, "")
    if not token:
        sys.stderr.write(f"{TOKEN_ENV_VAR} must be set\n")
        return 2
    server = DirectToolsServer(Path(args.socket), token)

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, server._shutdown_event.set)
        await server.serve_forever()

    asyncio.run(_run())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
