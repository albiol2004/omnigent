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
import base64
import contextlib
import contextvars
import hmac
import json
import logging
import os
import re
import resource
import secrets
import shlex
import signal
import socket
import stat
import struct
import subprocess
import sys
import tempfile
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_logger = logging.getLogger("omnigent.runner.direct_tools")

TOKEN_ENV_VAR = "OMNIGENT_DIRECT_TOOLS_TOKEN"
MAX_LINE_BYTES = 16 * 1024 * 1024  # 16 MiB
DEFAULT_MAX_CONCURRENT_REQUESTS = 64
DEFAULT_MAX_CONCURRENT_HTTP = 64
HTTP_RESPONSE_CHUNK_BYTES = 256 * 1024  # 256 KiB per streamed frame
MAX_STREAMED_HTTP_BODY_BYTES = 64 * 1024 * 1024  # 64 MiB cap per streamed request
MAX_SEARCH_REGISTRIES_PER_SESSION = 8
MAX_CONCURRENT_BACKGROUND_TITLES = 2
_SESSION_PATH_RE = re.compile(r"^/v1/sessions/([^/]+)(?:/|$)")
_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CODEX_TITLE_CONFIG_OVERRIDES: tuple[str, ...] = (
    'approval_policy="never"',
    "features.unified_exec=false",
    "features.shell_tool=false",
    'web_search="disabled"',
    "features.apps=false",
    "features.browser_use=false",
    "features.computer_use=false",
    "features.image_generation=false",
    "features.multi_agent=false",
    "features.plugins=false",
    "features.tool_search=false",
)


def _live_group_members(pgid: int, *, exclude_pid: int) -> list[Any]:
    """Snapshot live non-leader members of *pgid* before signaling the group."""
    import psutil  # type: ignore[import-untyped]

    members: list[Any] = []
    for proc in psutil.process_iter(["pid"]):
        pid = proc.info.get("pid")
        if not isinstance(pid, int) or pid <= 1 or pid == exclude_pid:
            continue
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            if os.getpgid(pid) == pgid:
                members.append(proc)
    return members


def _wait_processes_gone(members: list[Any], timeout_s: float) -> None:
    """Wait (bounded) for snapshotted group members to finish exiting."""
    import psutil  # type: ignore[import-untyped]

    _gone, _alive = psutil.wait_procs(members, timeout=timeout_s)


def _canonical_title_harness(raw_harness: str | None) -> str | None:
    """Map direct/native harness names onto the background-title CLI family."""
    if not raw_harness:
        return None
    normalized = raw_harness.strip().lower()
    if normalized in ("claude", "claude-native", "claude-sdk"):
        return "claude-native"
    if normalized in ("codex", "codex-native"):
        return "codex-native"
    return None


def _build_title_command(
    canonical_harness: str,
    binary: str,
    *,
    instructions: str,
    prompt: str,
    model: str | None,
    output_path: Path,
) -> list[str]:
    """Build an isolated, tool-free official CLI invocation using its own login."""
    if canonical_harness == "claude-native":
        args = [
            binary,
            "--safe-mode",
            "--system-prompt",
            instructions,
            "-p",
            f"<user_message>\n{prompt}\n</user_message>",
            "--tools",
            "",
            "--output-format",
            "text",
            "--no-session-persistence",
            "--effort",
            "low",
        ]
        if model:
            args.extend(("--model", model))
        return args
    args = [
        binary,
        "exec",
        "--ephemeral",
        "--ignore-user-config",
        "--ignore-rules",
        "--skip-git-repo-check",
        "--sandbox",
        "read-only",
        "--output-last-message",
        str(output_path),
        "--color",
        "never",
    ]
    for override in _CODEX_TITLE_CONFIG_OVERRIDES:
        args.extend(("--config", override))
    if model:
        args.extend(("--model", model))
    args.append(f"{instructions} Do not use tools.\n<user_message>\n{prompt}\n</user_message>")
    return args


class _DirectBackgroundTitleRunner:
    """Lazily-created runner spawning short-lived official CLIs for chat titles.

    Caps concurrency at ``MAX_CONCURRENT_BACKGROUND_TITLES``, runs inside a fresh
    empty temp directory with ``stdin=DEVNULL``, uses each CLI's own login (never
    reads or copies credentials), and tears down the full process tree on timeout,
    cancel, or exit.
    """

    def __init__(self, *, max_concurrent: int = MAX_CONCURRENT_BACKGROUND_TITLES) -> None:
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self.active = 0

    async def generate(
        self,
        *,
        canonical_harness: str,
        prompt: str,
        additional_instructions: str | None,
        model_override: str | None,
        extra_env: dict[str, str] | None = None,
    ) -> str | None:
        from omnigent._platform import resolve_cli_binary
        from omnigent.inner import _proc
        from omnigent.runner.background_titles.service import (
            BACKGROUND_TITLE_INFERENCE_TIMEOUT_SECONDS,
            BACKGROUND_TITLE_MAX_PROMPT_CHARS,
            background_title_model,
            build_background_title_instructions,
        )

        binary_name = "claude" if canonical_harness == "claude-native" else "codex"
        binary = resolve_cli_binary(binary_name)
        if binary is None:
            raise FileNotFoundError(f"CLI binary '{binary_name}' not found")

        instructions = build_background_title_instructions(additional_instructions)
        clipped_prompt = prompt[:BACKGROUND_TITLE_MAX_PROMPT_CHARS]
        economy_model = background_title_model(canonical_harness)
        fallback_model = (
            model_override.strip()
            if isinstance(model_override, str) and model_override.strip()
            else None
        )
        candidates: list[str | None] = []
        if economy_model is not None:
            candidates.append(economy_model)
        if not candidates or fallback_model != economy_model:
            candidates.append(fallback_model)

        async with asyncio.timeout(BACKGROUND_TITLE_INFERENCE_TIMEOUT_SECONDS):
            async with self._semaphore:
                self.active += 1
                try:
                    for model in candidates:
                        title = await self._run_once(
                            canonical_harness=canonical_harness,
                            binary=binary,
                            instructions=instructions,
                            prompt=clipped_prompt,
                            model=model,
                            proc_mod=_proc,
                            extra_env=extra_env,
                        )
                        if title:
                            return title
                    return None
                finally:
                    self.active -= 1

    async def _run_once(
        self,
        *,
        canonical_harness: str,
        binary: str,
        instructions: str,
        prompt: str,
        model: str | None,
        proc_mod: Any,
        extra_env: dict[str, str] | None = None,
    ) -> str | None:
        with tempfile.TemporaryDirectory(prefix="omnigent-direct-title-") as temp_dir:
            temp_root = Path(temp_dir)
            output_path = temp_root / "title.txt"
            cmd = _build_title_command(
                canonical_harness,
                binary,
                instructions=instructions,
                prompt=prompt,
                model=model,
                output_path=output_path,
            )
            child_env: dict[str, str] | None = None
            if extra_env:
                child_env = {**os.environ, **extra_env}
            # Use subprocess.Popen rather than asyncio.create_subprocess_exec so no
            # asyncio child watcher reaps the leader before finally kills the group.
            process = subprocess.Popen(
                cmd,
                cwd=str(temp_root),
                env=child_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                **proc_mod.spawn_kwargs(),
            )
            proc_mod.remember_process_group(process)
            pgid = process.pid
            verified_pgid: int | None = None
            if os.name == "posix" and pgid is not None and pgid > 1:
                with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                    if os.getpgid(pgid) == pgid and pgid != os.getpgid(0):
                        verified_pgid = pgid
            assert process.stdout is not None and process.stderr is not None
            try:
                stdout, _stderr = await asyncio.gather(
                    asyncio.to_thread(process.stdout.read),
                    asyncio.to_thread(process.stderr.read),
                )
            finally:
                # Kill the whole process group and wait for live members before
                # reaping the leader so the PGID cannot be reused prematurely.
                group_members: list[Any] = []
                if verified_pgid is not None and verified_pgid > 1:
                    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                        if os.getpgid(
                            verified_pgid
                        ) == verified_pgid and verified_pgid != os.getpgid(0):
                            group_members = _live_group_members(
                                verified_pgid, exclude_pid=verified_pgid
                            )
                            os.killpg(verified_pgid, signal.SIGKILL)
                proc_mod.kill_tree(process)
                if group_members:
                    await asyncio.to_thread(_wait_processes_gone, group_members, 1.0)
                with contextlib.suppress(Exception):
                    await asyncio.to_thread(process.wait)
                for pipe in (process.stdout, process.stderr):
                    with contextlib.suppress(Exception):
                        pipe.close()
            if process.returncode != 0:
                _logger.warning(
                    "direct_tools background title failed harness=%s returncode=%s",
                    canonical_harness,
                    process.returncode,
                )
                return None
            if canonical_harness == "codex-native":
                if not output_path.is_file():
                    return None
                text = output_path.read_text(encoding="utf-8", errors="replace").strip()
                return text or None
            text = stdout.decode("utf-8", errors="replace").strip()
            return text or None


_current_http_client: contextvars.ContextVar[Any] = contextvars.ContextVar(
    "direct_tools_http_client", default=None
)


class _ContextVarHttpClient:
    """Task-local proxy forwarding httpx calls to the active chat's AsyncClient."""

    def __getattr__(self, name: str) -> Any:
        client = _current_http_client.get()
        if client is None:
            raise RuntimeError("No session HTTP client bound to the current request")
        return getattr(client, name)


class _PerSessionResourceRegistry:
    """Routes SessionResourceRegistry calls strictly to each chat's private instance.

    Prevents any two chats from ever sharing a cached ``OSEnvironment``,
    ``runner_workspace``, or resource map inside the shared helper process.
    """

    def __init__(self, server: DirectToolsServer) -> None:
        self._server = server
        self.terminal_registry: Any = None

    def _for_session(self, session_id: str) -> Any:
        return self._server._get_or_create_session(session_id).ensure_resource_registry()

    def close_terminal(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return self._for_session(session_id).close_terminal(session_id, *args, **kwargs)

    def compute_default_env_root(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return self._for_session(session_id).compute_default_env_root(session_id, *args, **kwargs)

    def get_resource(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return self._for_session(session_id).get_resource(session_id, *args, **kwargs)

    def get_terminal_resource(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return self._for_session(session_id).get_terminal_resource(session_id, *args, **kwargs)

    async def launch_auxiliary_terminal(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return await self._for_session(session_id).launch_auxiliary_terminal(
            session_id, *args, **kwargs
        )

    async def launch_required_terminal(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return await self._for_session(session_id).launch_required_terminal(
            session_id, *args, **kwargs
        )

    def list_resources(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return self._for_session(session_id).list_resources(session_id, *args, **kwargs)

    def resolve_environment(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return self._for_session(session_id).resolve_environment(session_id, *args, **kwargs)

    def terminal_resource_role(self, session_id: str, *args: Any, **kwargs: Any) -> Any:
        return self._for_session(session_id).terminal_resource_role(session_id, *args, **kwargs)

    async def transfer_terminal(
        self, source_session_id: str, target_session_id: str, terminal_id: str
    ) -> Any:
        return await self._for_session(source_session_id).transfer_terminal(
            source_session_id, target_session_id, terminal_id
        )

    async def cleanup_session(self, session_id: str) -> None:
        sess = self._server._sessions.get(session_id)
        if sess is not None and sess.resource_registry is not None:
            await sess.resource_registry.cleanup_session(session_id)


class _PerSessionFilesystemRegistry:
    """Routes editor change-tracking calls strictly to each chat's private registry."""

    def __init__(self, server: DirectToolsServer) -> None:
        self._server = server

    def _for_session(self, session_id: str | None) -> Any:
        if not session_id:
            return None
        return self._server._resolve_session_fs_registry_sync(session_id)

    def record_change(self, path: str, operation: str, session_id: str) -> None:
        registry = self._for_session(session_id)
        if registry is not None:
            registry.record_change(path, operation, session_id)

    async def record_tracked_change(
        self,
        path: str,
        operation: str,
        session_id: str,
        read_text: Any,
    ) -> None:
        registry = self._for_session(session_id)
        if registry is not None:
            await registry.record_tracked_change(path, operation, session_id, read_text)

    def forget_original(self, path: str, *, session_id: str) -> None:
        registry = self._for_session(session_id)
        if registry is not None:
            registry.forget_original(path, session_id=session_id)

    def seed_snapshot(
        self, path: str, content: str | None, *, session_id: str | None = None
    ) -> None:
        registry = self._for_session(session_id)
        if registry is not None:
            registry.seed_snapshot(path, content, session_id=session_id)


def register_resource_error_handlers(app: Any) -> None:
    """Register the same resource/domain exception handlers as ``omnigent.runner.app``."""
    from fastapi import Request
    from fastapi.responses import JSONResponse

    from omnigent.entities.environment_filesystem import (
        DirectoryNotEmpty,
        FilesystemPathNotFound,
        FileTooLarge,
        InvalidPath,
        PathUnreachable,
        PermissionDenied,
        ResourceError,
        UnsupportedMediaType,
    )
    from omnigent.errors import OmnigentError

    @app.exception_handler(OmnigentError)
    async def _handle_omnigent_error(request: Request, exc: OmnigentError) -> JSONResponse:
        del request
        return JSONResponse(
            status_code=exc.http_status,
            content={"error": {"code": exc.code, "message": exc.message}},
        )

    @app.exception_handler(ValueError)
    async def _handle_value_error(request: Request, exc: ValueError) -> JSONResponse:
        del request
        return JSONResponse(
            status_code=400,
            content={"error": {"code": "invalid_input", "message": str(exc)}},
        )

    @app.exception_handler(ResourceError)
    async def _handle_resource_error(request: Request, exc: ResourceError) -> JSONResponse:
        del request
        status = 500
        error: dict[str, object] = {"code": exc.code, "message": exc.message}
        if isinstance(exc, FilesystemPathNotFound):
            status = 404
        elif isinstance(exc, PathUnreachable):
            status = 403
            error["reachable_roots"] = exc.reachable_roots
        elif isinstance(exc, PermissionDenied):
            status = 403
        elif isinstance(exc, InvalidPath):
            status = 400
        elif isinstance(exc, DirectoryNotEmpty):
            status = 409
        elif isinstance(exc, FileTooLarge):
            status = 413
        elif isinstance(exc, UnsupportedMediaType):
            status = 415
        return JSONResponse(status_code=status, content={"error": error})


def _verify_socket_dir(socket_path: Path) -> None:
    """Create missing parent dir privately, then refuse wrong mode/owner/symlink."""
    from omnigent.runner.harnessd.paths import verify_private_socket_dir

    directory = socket_path.parent
    if not directory.exists() and not directory.is_symlink():
        old_umask = os.umask(0o077)
        try:
            directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        finally:
            os.umask(old_umask)
    verify_private_socket_dir(socket_path)


def _apply_shell_env_prefix(
    command: str,
    env: dict[str, str],
    previous_keys: set[str],
) -> tuple[str, set[str]]:
    """Prepend POSIX export/unset statements for per-chat env without touching os.environ."""
    current = {k: v for k, v in env.items() if _ENV_NAME_RE.match(k)}
    removed = sorted(previous_keys - set(current))
    parts: list[str] = []
    if removed:
        parts.append("unset " + " ".join(removed))
    if current:
        parts.append("export " + " ".join(f"{k}={shlex.quote(v)}" for k, v in current.items()))
    if not parts:
        return command, set()
    return "; ".join(parts) + "; " + command, set(current)


def _resolve_verified_session_id(
    params: dict[str, Any],
    *,
    raw_path: str | None = None,
    tool_args: dict[str, Any] | None = None,
) -> str:
    """Resolve one session id and refuse mismatches across path, params, context, and args."""
    from urllib.parse import unquote

    param_sid = str(params.get("session_id") or "").strip()
    ctx = params.get("context")
    ctx_sid = str(ctx.get("session_id") or "").strip() if isinstance(ctx, dict) else ""
    path_sid = ""
    if raw_path is not None:
        match = _SESSION_PATH_RE.match(raw_path)
        if match is not None:
            path_sid = unquote(match.group(1)).strip()

    seen = [sid for sid in (path_sid, param_sid, ctx_sid) if sid]
    if len(set(seen)) > 1:
        raise ValueError("session_id mismatch between path, params, and context")
    resolved = seen[0] if seen else ""
    if tool_args is not None and resolved:
        for arg_key in ("session_id", "conversation_id"):
            val = tool_args.get(arg_key)
            if isinstance(val, str) and val.strip() and val.strip() != resolved:
                raise ValueError(f"{arg_key} in tool arguments does not match session_id")
    return resolved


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
    applied_shell_env_keys: set[str] = field(default_factory=set)
    permissions: dict[str, Any] = field(default_factory=dict)
    inbox: asyncio.Queue[dict[str, Any]] = field(default_factory=asyncio.Queue)
    async_tasks: dict[str, tuple[asyncio.Task[str], asyncio.Event]] = field(default_factory=dict)
    http_client: Any = None  # Lazily created httpx.AsyncClient
    resource_registry: Any = None  # Private per-session SessionResourceRegistry
    fs_registry: Any = None  # Private per-session FilesystemRegistry
    fs_registry_root: str | None = None
    search_fs_registries: OrderedDict[str, Any] = field(default_factory=OrderedDict)

    def sync_registry_labels(self) -> None:
        if self.resource_registry is None:
            return
        surface = self.labels.get("omnigent.client_surface")
        if surface is not None:
            self.resource_registry.set_client_surface(self.session_id, surface)
        source = self.labels.get("omnigent.execution_source")
        if source is not None:
            self.resource_registry.set_execution_source(self.session_id, source)

    def ensure_resource_registry(self) -> Any:
        if self.resource_registry is None:
            from omnigent.runner.resource_registry import SessionResourceRegistry

            ws = Path(self.workspace).resolve() if self.workspace else None
            self.resource_registry = SessionResourceRegistry(
                terminal_registry=None,
                runner_workspace=ws,
                per_session_workspace=False,
            )
            self.sync_registry_labels()
        return self.resource_registry

    async def invalidate_workspace_caches(self) -> None:
        """Close and drop this session's private env/fs caches (e.g. workspace change)."""
        reg = self.resource_registry
        self.resource_registry = None
        if reg is not None:
            with contextlib.suppress(Exception):
                await reg.cleanup_session(self.session_id)
        self.fs_registry = None
        self.fs_registry_root = None
        self.search_fs_registries.clear()
        self.applied_shell_env_keys.clear()

    def get_http_client(self) -> Any:
        if self.http_client is not None:
            return self.http_client
        import httpx

        headers: dict[str, str] = {}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        if self.binding_token:
            headers["x-omnigent-runner-tunnel-token"] = self.binding_token
        base_url = self.broker_url.rstrip("/") if self.broker_url else "http://127.0.0.1:0"
        self.http_client = httpx.AsyncClient(
            base_url=base_url,
            headers=headers,
            timeout=httpx.Timeout(60.0, connect=5.0),
        )
        return self.http_client

    async def aclose(self) -> None:
        for task, _ev in list(self.async_tasks.values()):
            task.cancel()
        self.async_tasks.clear()
        await self.invalidate_workspace_caches()
        if self.http_client is not None:
            with contextlib.suppress(Exception):
                await self.http_client.aclose()
            self.http_client = None


class DirectToolsServer:
    """Multiplexed Unix-socket tool helper serving many direct-mode chats."""

    def __init__(
        self,
        socket_path: Path,
        token: str,
        *,
        max_concurrent: int = DEFAULT_MAX_CONCURRENT_REQUESTS,
        max_concurrent_http: int = DEFAULT_MAX_CONCURRENT_HTTP,
    ) -> None:
        if not token:
            raise ValueError(f"{TOKEN_ENV_VAR} must be non-empty")
        self._socket_path = socket_path
        self._token = token
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._http_semaphore = asyncio.Semaphore(max_concurrent_http)
        self._sessions: dict[str, _SessionState] = {}
        self._next_conn_id = 1
        self._inflight_tasks: dict[tuple[int, str], asyncio.Task[None]] = {}
        self._http_body_queues: dict[tuple[int, str], asyncio.Queue[dict[str, Any]]] = {}
        self._http_body_sizes: dict[tuple[int, str], int] = {}
        self._http_disconnect_events: dict[tuple[int, str], asyncio.Event] = {}
        self._abort_reasons: dict[tuple[int, str], tuple[int, str]] = {}
        self._bg_send_tasks: set[asyncio.Task[None]] = set()
        self._shutdown_event = asyncio.Event()
        self._server: asyncio.AbstractServer | None = None
        self._socket_identity: tuple[int, int] | None = None
        self._resource_proxy = _PerSessionResourceRegistry(self)
        self._fs_proxy = _PerSessionFilesystemRegistry(self)
        self._terminal_registry: Any = None
        self._title_runner: _DirectBackgroundTitleRunner | None = None
        self._http_app: Any = None
        self._active_http_session: contextvars.ContextVar[str | None] = contextvars.ContextVar(
            "direct_tools_active_session", default=None
        )
        self._pending_timers: int = 0

    def _ensure_terminal_registry(self) -> Any:
        if self._terminal_registry is None:
            with contextlib.suppress(Exception):
                from omnigent.terminals.registry import TerminalRegistry

                self._terminal_registry = TerminalRegistry()
        return self._terminal_registry

    def _get_or_create_session(self, session_id: str) -> _SessionState:
        sess = self._sessions.get(session_id)
        if sess is None:
            sess = _SessionState(session_id=session_id)
            self._sessions[session_id] = sess
        return sess

    async def _apply_session_context(
        self, session_id: str, params: dict[str, Any]
    ) -> _SessionState:
        sess = self._get_or_create_session(session_id)
        if "broker_url" in params and isinstance(params["broker_url"], str):
            new_url = params["broker_url"]
            if new_url and new_url != sess.broker_url and sess.http_client is not None:
                await sess.http_client.aclose()
                sess.http_client = None
            if new_url:
                sess.broker_url = new_url
        if "auth_token" in params:
            tok = params.get("auth_token")
            new_tok = str(tok) if isinstance(tok, str) and tok else None
            if new_tok != sess.auth_token and sess.http_client is not None:
                await sess.http_client.aclose()
                sess.http_client = None
            sess.auth_token = new_tok
        if "binding_token" in params:
            bt = params.get("binding_token")
            new_bt = str(bt) if isinstance(bt, str) and bt else None
            if new_bt != sess.binding_token and sess.http_client is not None:
                await sess.http_client.aclose()
                sess.http_client = None
            sess.binding_token = new_bt
        if "workspace" in params and isinstance(params["workspace"], str):
            new_ws = params["workspace"] or None
            if new_ws != sess.workspace:
                sess.workspace = new_ws
                await sess.invalidate_workspace_caches()
        if "harness" in params and isinstance(params["harness"], str) and params["harness"]:
            sess.harness = params["harness"]
        if "owner" in params and isinstance(params["owner"], str):
            sess.owner = params["owner"]
        if "agent_id" in params and isinstance(params["agent_id"], str):
            sess.agent_id = params["agent_id"]
        if "spec" in params:
            sess.agent_spec_raw = params["spec"] if isinstance(params["spec"], dict) else None
        raw_labels = params.get("labels")
        if isinstance(raw_labels, dict):
            sess.labels = {str(k): str(v) for k, v in raw_labels.items()}
            sess.sync_registry_labels()
        raw_env = params.get("env")
        if isinstance(raw_env, dict):
            sess.env = {str(k): str(v) for k, v in raw_env.items()}
        raw_perms = params.get("permissions")
        if isinstance(raw_perms, dict):
            sess.permissions = dict(raw_perms)
        return sess

    def _resolve_session_fs_registry_sync(self, session_id: str) -> Any:
        from omnigent.runtime.filesystem_registry import (
            create_filesystem_registry,
            detect_git_root,
        )

        sess = self._get_or_create_session(session_id)
        if not sess.workspace:
            return None
        ws_path = Path(sess.workspace).resolve()
        root_key = str(ws_path)
        if (
            sess.fs_registry is None
            or sess.fs_registry_root != root_key
            or sess.fs_registry.git_root != detect_git_root(ws_path)
        ):
            sess.fs_registry = create_filesystem_registry(watch_path=ws_path)
            sess.fs_registry_root = root_key
        return sess.fs_registry

    def _search_registry_for_root(self, root: Path) -> Any:
        from omnigent.runtime.filesystem_registry import (
            create_filesystem_registry,
            detect_git_root,
        )

        session_id = self._active_http_session.get()
        if not session_id:
            return create_filesystem_registry(watch_path=root)
        sess = self._get_or_create_session(session_id)
        key = str(root)
        registry = sess.search_fs_registries.get(key)
        if registry is None or registry.git_root != detect_git_root(root):
            registry = create_filesystem_registry(watch_path=root)
            sess.search_fs_registries[key] = registry
            while len(sess.search_fs_registries) > MAX_SEARCH_REGISTRIES_PER_SESSION:
                sess.search_fs_registries.popitem(last=False)
        sess.search_fs_registries.move_to_end(key)
        return registry

    def _ensure_http_app(self) -> Any:
        """Lazily build the FastAPI app mounting Python's real runner routes."""
        if self._http_app is not None:
            return self._http_app

        from fastapi import FastAPI, Request
        from fastapi.responses import JSONResponse

        from omnigent.entities.session_resources import session_resource_view_to_dict
        from omnigent.runner.resource_routes import register_resource_routes

        app = FastAPI()
        register_resource_error_handlers(app)

        async def _noop_async(*_args: Any, **_kwargs: Any) -> None:
            return None

        def _noop(*_args: Any, **_kwargs: Any) -> None:
            return None

        async def _resolve_agent_spec(session_id: str) -> Any:
            sess = self._sessions.get(session_id)
            return self._parse_agent_spec(sess.agent_spec_raw if sess is not None else None)

        async def _resolve_none(_session_id: str) -> Any:
            return None

        async def _resolve_fs_registry(session_id: str) -> Any:
            return self._resolve_session_fs_registry_sync(session_id)

        def _session_harness_name(session_id: str) -> str | None:
            sess = self._sessions.get(session_id)
            return sess.harness if sess is not None else None

        def _auth_token_factory() -> str | None:
            sid = self._active_http_session.get()
            if not sid:
                return None
            sess = self._sessions.get(sid)
            return sess.auth_token if sess is not None else None

        resource_routes = register_resource_routes(
            app,
            _antigravity_terminal_ensure_locks={},
            _claude_terminal_ensure_locks={},
            _codex_terminal_ensure_locks={},
            _cursor_terminal_ensure_locks={},
            _devin_terminal_ensure_locks={},
            _discard_comment_relay=_noop,
            _ensure_comment_relay_started=_noop_async,
            _ensure_session_registered=_noop_async,
            _goose_terminal_ensure_locks={},
            _hermes_terminal_ensure_locks={},
            _kimi_terminal_ensure_locks={},
            _kiro_terminal_ensure_locks={},
            _native_pane_names=lambda _sid: set(),
            _opencode_terminal_ensure_locks={},
            _pi_terminal_ensure_locks={},
            _publish_event=_noop,
            _qwen_terminal_ensure_locks={},
            _rebind_claude_bridge=_noop_async,
            _record_session_claude_launch_config=_noop,
            _repl_terminal_ensure_locks={},
            _repop_pending_cost_popup_on_attach=_noop_async,
            _resolve_session_agent_spec=_resolve_agent_spec,
            _resolve_session_agent_spec_or_none=_resolve_agent_spec,
            _resolve_session_claude_launch_config=_resolve_none,
            _resolve_session_fs_registry=_resolve_fs_registry,
            _resolve_session_spec_entry=_resolve_none,
            _resp_to_conv={},
            _search_registry_for_root=self._search_registry_for_root,
            _session_comment_relays={},
            _session_harness_name=_session_harness_name,
            auth_token_factory=_auth_token_factory,
            filesystem_registry=self._fs_proxy,  # type: ignore[arg-type]
            resource_registry=self._resource_proxy,  # type: ignore[arg-type]
            server_client=_ContextVarHttpClient(),  # type: ignore[arg-type]
            terminal_registry=None,
        )
        _require_os_env = resource_routes.require_os_env

        async def run_environment_shell(
            session_id: str,
            environment_id: str,
            request: Request,
        ) -> JSONResponse:
            from omnigent.runner.environment_filesystem import _run_os_env_async

            agent_spec = await _require_os_env(session_id)
            env = self._resource_proxy.resolve_environment(
                session_id,
                environment_id,
                agent_spec,
            )
            body = await request.json()
            command = body.get("command")
            if not command or not isinstance(command, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": {
                            "code": "invalid_input",
                            "message": "'command' is required",
                        }
                    },
                )
            timeout = body.get("timeout")
            if timeout is not None and (not isinstance(timeout, int) or isinstance(timeout, bool)):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": {
                            "code": "invalid_input",
                            "message": "'timeout' must be an integer",
                        }
                    },
                )
            sess = self._sessions.get(session_id)
            if sess is not None and sess.env:
                command, sess.applied_shell_env_keys = _apply_shell_env_prefix(
                    command, sess.env, sess.applied_shell_env_keys
                )
            elif sess is not None and sess.applied_shell_env_keys:
                command, sess.applied_shell_env_keys = _apply_shell_env_prefix(
                    command, {}, sess.applied_shell_env_keys
                )
            result = await _run_os_env_async(env.shell, command, timeout)
            return JSONResponse(
                status_code=200,
                content={
                    "object": "session.environment.shell_result",
                    "stdout": result["stdout"],
                    "stderr": result["stderr"],
                    "exit_code": result["exit_code"],
                    "timed_out": result["timed_out"],
                    "cwd": result.get("cwd"),
                },
            )

        # Resolve deferred annotations before FastAPI inspects Request for DI.
        run_environment_shell.__annotations__.update(
            {"session_id": str, "environment_id": str, "request": Request, "return": JSONResponse}
        )
        app.post("/v1/sessions/{session_id}/resources/environments/{environment_id}/shell")(
            run_environment_shell
        )

        @app.get("/v1/sessions/{session_id}/resources/{resource_id}")
        async def get_session_resource(
            session_id: str,
            resource_id: str,
        ) -> JSONResponse:
            resource = self._resource_proxy.get_resource(session_id, resource_id)
            if resource is None:
                return JSONResponse(
                    status_code=404,
                    content={
                        "error": {
                            "code": "not_found",
                            "message": f"Resource {resource_id!r} not found",
                        }
                    },
                )
            return JSONResponse(
                status_code=200,
                content=session_resource_view_to_dict(resource),
            )

        @app.delete("/v1/sessions/{session_id}/resources")
        async def cleanup_session_resources(session_id: str) -> JSONResponse:
            sess = self._sessions.get(session_id)
            if sess is not None:
                await sess.invalidate_workspace_caches()
            else:
                await self._resource_proxy.cleanup_session(session_id)
            return JSONResponse(
                status_code=200,
                content={
                    "session_id": session_id,
                    "object": "session.resources.cleaned",
                    "cleaned": True,
                },
            )

        from omnigent.server.schemas import (
            BackgroundSessionTitleRequest,
            BackgroundSessionTitleResponse,
        )

        async def generate_background_session_title(
            conversation_id: str,
            body: BackgroundSessionTitleRequest,
        ) -> JSONResponse:
            sess = self._sessions.get(conversation_id)
            raw_harness = body.harness_override or (sess.harness if sess is not None else None)
            canonical = _canonical_title_harness(raw_harness)
            if canonical is None:
                return JSONResponse(
                    status_code=200,
                    content=BackgroundSessionTitleResponse(status="unsupported").model_dump(),
                )
            if self._title_runner is None:
                self._title_runner = _DirectBackgroundTitleRunner()
            try:
                title = await self._title_runner.generate(
                    canonical_harness=canonical,
                    prompt=body.prompt,
                    additional_instructions=body.additional_instructions,
                    model_override=body.model_override,
                    extra_env=sess.env if sess is not None and sess.env else None,
                )
            except TimeoutError:
                return JSONResponse(
                    status_code=504,
                    content={
                        "error": "title_harness_timeout",
                        "detail": "Harness title generation timed out.",
                    },
                )
            except (ImportError, OSError, RuntimeError) as exc:
                _logger.warning("direct_tools background title error: %s", type(exc).__name__)
                return JSONResponse(
                    status_code=502,
                    content={
                        "error": "title_harness_failed",
                        "detail": f"Title generation failed ({type(exc).__name__}).",
                    },
                )
            if title is None:
                return JSONResponse(
                    status_code=502,
                    content={
                        "error": "title_harness_failed",
                        "detail": "Harness title generation returned no text.",
                    },
                )
            return JSONResponse(
                status_code=200,
                content=BackgroundSessionTitleResponse(
                    status="generated",
                    title=" ".join(title.split()),
                ).model_dump(),
            )

        # Resolve deferred annotations before FastAPI builds the Pydantic body validator.
        generate_background_session_title.__annotations__.update(
            {
                "conversation_id": str,
                "body": BackgroundSessionTitleRequest,
                "return": JSONResponse,
            }
        )
        app.post("/v1/sessions/{conversation_id}/background-title")(
            generate_background_session_title
        )

        self._http_app = app
        return app

    def _parse_agent_spec(self, raw_spec: dict[str, Any] | None) -> Any:
        if not isinstance(raw_spec, dict):
            return None
        import yaml

        from omnigent.spec.parser import parse

        with tempfile.TemporaryDirectory(prefix="omnigent-direct-spec-") as temp_dir:
            temp_root = Path(temp_dir)
            (temp_root / "config.yaml").write_text(
                yaml.safe_dump(raw_spec, sort_keys=False),
                encoding="utf-8",
            )
            return parse(temp_root, expand_env=False)

    def _session_cwd_path(self, sess: _SessionState) -> Path:
        if sess.workspace:
            return Path(sess.workspace).resolve()
        from omnigent.runner.resource_registry import _session_workspace

        path = Path(_session_workspace(sess.session_id))
        os.makedirs(path, mode=0o700, exist_ok=True)
        os.chmod(path, 0o700)
        return path.resolve()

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
        active_titles = self._title_runner.active if self._title_runner is not None else 0
        idle_safe = (
            pending_async == 0
            and pending_inboxes == 0
            and open_terminals == 0
            and active_titles == 0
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
        _verify_socket_dir(self._socket_path)
        try:
            info = os.lstat(self._socket_path)
        except FileNotFoundError:
            info = None
        if info is not None:
            if info.st_uid != os.getuid():
                raise RuntimeError(f"Refusing to replace foreign socket: {self._socket_path}")
            if not stat.S_ISSOCK(info.st_mode):
                raise RuntimeError(f"Refusing to replace non-socket path: {self._socket_path}")
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.setblocking(False)
                probe.connect(str(self._socket_path))
            except (ConnectionRefusedError, FileNotFoundError):
                pass
            except OSError as exc:
                raise RuntimeError(
                    f"Direct tools socket already in use: {self._socket_path}"
                ) from exc
            else:
                raise RuntimeError(
                    f"Direct tools socket already has a live listener: {self._socket_path}"
                )
            finally:
                probe.close()

        # Keep temp socket name shorter than typical "tools.sock" to stay under AF_UNIX limits.
        tmp_path = self._socket_path.with_name(f".{secrets.token_hex(3)}")
        for _ in range(8):
            if not tmp_path.exists() and not tmp_path.is_symlink():
                break
            tmp_path = self._socket_path.with_name(f".{secrets.token_hex(3)}")
        else:
            raise RuntimeError(f"Could not allocate temp socket near {self._socket_path}")
        with contextlib.suppress(OSError):
            tmp_path.unlink(missing_ok=True)
        server: asyncio.AbstractServer | None = None
        try:
            old_umask = os.umask(0o077)
            try:
                server = await asyncio.start_unix_server(
                    self._handle_client,
                    path=str(tmp_path),
                    limit=MAX_LINE_BYTES,
                )
            finally:
                os.umask(old_umask)
            os.chmod(tmp_path, 0o600)
            tmp_info = os.lstat(tmp_path)
            os.replace(tmp_path, self._socket_path)
            self._server = server
            self._socket_identity = (tmp_info.st_dev, tmp_info.st_ino)
        except BaseException:
            if server is not None:
                server.close()
                with contextlib.suppress(Exception):
                    await server.wait_closed()
            with contextlib.suppress(OSError):
                tmp_path.unlink(missing_ok=True)
            raise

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
        identity = self._socket_identity
        self._socket_identity = None
        if identity is not None:
            with contextlib.suppress(OSError):
                info = os.lstat(self._socket_path)
                if stat.S_ISSOCK(info.st_mode) and (info.st_dev, info.st_ino) == identity:
                    self._socket_path.unlink(missing_ok=True)

    async def _send(
        self, writer: asyncio.StreamWriter, write_lock: asyncio.Lock, payload: dict[str, Any]
    ) -> None:
        encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        async with write_lock:
            if writer.is_closing():
                return
            writer.write(encoded)
            await writer.drain()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        raw_sock = writer.get_extra_info("socket")
        if raw_sock is None or not _peer_uid_allowed(raw_sock):
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            return
        conn_id = self._next_conn_id
        self._next_conn_id += 1
        write_lock = asyncio.Lock()
        conn_tasks: set[tuple[int, str]] = set()
        try:
            while not self._shutdown_event.is_set():
                try:
                    line = await reader.readline()
                except (asyncio.LimitOverrunError, ValueError):
                    await self._send(
                        writer,
                        write_lock,
                        {
                            "id": None,
                            "error": {"code": -32700, "message": "Request line too large"},
                        },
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
                        {
                            "id": None,
                            "error": {"code": -32600, "message": "Request must be an object"},
                        },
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
                        target_key = (conn_id, target_id)
                        disc_ev = self._http_disconnect_events.pop(target_key, None)
                        if disc_ev is not None:
                            disc_ev.set()
                        body_q = self._http_body_queues.pop(target_key, None)
                        self._http_body_sizes.pop(target_key, None)
                        if body_q is not None:
                            with contextlib.suppress(asyncio.QueueFull):
                                body_q.put_nowait({"type": "http.disconnect"})
                        task = self._inflight_tasks.get(target_key)
                        if task is not None:
                            self._abort_reasons.setdefault(target_key, (-32002, "Cancelled"))
                            task.cancel()
                    await self._send(
                        writer, write_lock, {"id": req_id, "result": {"cancelled": True}}
                    )
                    continue
                if method == "http/body":
                    target_id = params.get("id")
                    target_key = (conn_id, target_id) if isinstance(target_id, str) else None
                    body_q = (
                        self._http_body_queues.get(target_key) if target_key is not None else None
                    )
                    if body_q is not None and target_key is not None:
                        raw_b64 = params.get("body_b64")
                        chunk = (
                            base64.b64decode(raw_b64)
                            if isinstance(raw_b64, str) and raw_b64
                            else b""
                        )
                        new_size = self._http_body_sizes.get(target_key, 0) + len(chunk)
                        if new_size > MAX_STREAMED_HTTP_BODY_BYTES:
                            self._http_body_queues.pop(target_key, None)
                            self._http_body_sizes.pop(target_key, None)
                            target_task = self._inflight_tasks.get(target_key)
                            if target_task is not None:
                                self._abort_reasons[target_key] = (
                                    -32003,
                                    "Request body exceeds maximum size",
                                )
                                target_task.cancel()
                            await self._send(
                                writer,
                                write_lock,
                                {
                                    "id": req_id,
                                    "error": {
                                        "code": -32003,
                                        "message": "Request body exceeds maximum size",
                                    },
                                },
                            )
                            continue
                        self._http_body_sizes[target_key] = new_size
                        more = bool(params.get("more", False))
                        body_q.put_nowait(
                            {"type": "http.request", "body": chunk, "more_body": more}
                        )
                        if not more:
                            self._http_body_queues.pop(target_key, None)
                            self._http_body_sizes.pop(target_key, None)
                    await self._send(writer, write_lock, {"id": req_id, "result": {"ok": True}})
                    continue
                req_key = req_id if isinstance(req_id, str) else f"_anon_{id(req)}"
                task_key = (conn_id, req_key)
                if task_key in self._inflight_tasks:
                    await self._send(
                        writer,
                        write_lock,
                        {
                            "id": req_id,
                            "error": {"code": -32600, "message": "Duplicate request id"},
                        },
                    )
                    continue

                def _on_task_done(
                    _done: asyncio.Task[None],
                    *,
                    _key: tuple[int, str] = task_key,
                    _req_id: Any = req_id,
                    _writer: asyncio.StreamWriter = writer,
                    _lock: asyncio.Lock = write_lock,
                    _conn_tasks: set[tuple[int, str]] = conn_tasks,
                ) -> None:
                    _conn_tasks.discard(_key)
                    self._inflight_tasks.pop(_key, None)
                    self._http_disconnect_events.pop(_key, None)
                    self._http_body_queues.pop(_key, None)
                    self._http_body_sizes.pop(_key, None)
                    reason = self._abort_reasons.pop(_key, None)
                    if reason is not None and not _writer.is_closing():
                        code, message = reason
                        send_task = asyncio.create_task(
                            self._send(
                                _writer,
                                _lock,
                                {"id": _req_id, "error": {"code": code, "message": message}},
                            )
                        )
                        self._bg_send_tasks.add(send_task)
                        send_task.add_done_callback(self._bg_send_tasks.discard)

                if method == "http/request":
                    body_streaming = bool(params.get("body_streaming", False))
                    if body_streaming:
                        self._http_body_queues[task_key] = asyncio.Queue()
                        self._http_body_sizes[task_key] = 0
                    self._http_disconnect_events[task_key] = asyncio.Event()
                    task = asyncio.create_task(
                        self._dispatch_http(
                            writer, write_lock, req_id, params, task_key, conn_tasks
                        )
                    )
                    task.add_done_callback(_on_task_done)
                    conn_tasks.add(task_key)
                    self._inflight_tasks[task_key] = task
                    continue
                task = asyncio.create_task(
                    self._dispatch_one(
                        writer, write_lock, req_id, str(method or ""), params, task_key, conn_tasks
                    )
                )
                task.add_done_callback(_on_task_done)
                conn_tasks.add(task_key)
                self._inflight_tasks[task_key] = task
        finally:
            for key in list(conn_tasks):
                disc_ev = self._http_disconnect_events.pop(key, None)
                if disc_ev is not None:
                    disc_ev.set()
                body_q = self._http_body_queues.pop(key, None)
                self._http_body_sizes.pop(key, None)
                if body_q is not None:
                    with contextlib.suppress(asyncio.QueueFull):
                        body_q.put_nowait({"type": "http.disconnect"})
                task = self._inflight_tasks.get(key)
                if task is not None and not task.done():
                    task.cancel()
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
        task_key: tuple[int, str],
        conn_tasks: set[tuple[int, str]],
    ) -> None:
        try:
            async with self._semaphore:
                result = await self._handle_method(method, params)
            await self._send(writer, write_lock, {"id": req_id, "result": result})
        except asyncio.CancelledError:
            code, message = self._abort_reasons.pop(task_key, (-32002, "Cancelled"))
            with contextlib.suppress(Exception):
                await self._send(
                    writer,
                    write_lock,
                    {"id": req_id, "error": {"code": code, "message": message}},
                )
        except Exception as exc:  # noqa: BLE001
            self._abort_reasons.pop(task_key, None)
            _logger.warning("direct_tools %s failed: %s", method, type(exc).__name__)
            with contextlib.suppress(Exception):
                await self._send(
                    writer,
                    write_lock,
                    {
                        "id": req_id,
                        "error": {"code": -32000, "message": f"{type(exc).__name__}: {exc}"},
                    },
                )
        finally:
            conn_tasks.discard(task_key)
            self._inflight_tasks.pop(task_key, None)

    async def _dispatch_http(
        self,
        writer: asyncio.StreamWriter,
        write_lock: asyncio.Lock,
        req_id: Any,
        params: dict[str, Any],
        task_key: tuple[int, str],
        conn_tasks: set[tuple[int, str]],
    ) -> None:
        head_sent = False
        try:
            async with self._http_semaphore:
                http_method = str(params.get("method") or "GET").upper()
                raw_path = str(params.get("path") or "/")
                if not raw_path.startswith("/"):
                    raw_path = f"/{raw_path}"
                raw_query = str(params.get("query") or "")
                if raw_query.startswith("?"):
                    raw_query = raw_query[1:]
                try:
                    session_id = _resolve_verified_session_id(params, raw_path=raw_path)
                except ValueError as exc:
                    payload = json.dumps(
                        {"error": {"code": "invalid_input", "message": str(exc)}}
                    ).encode("utf-8")
                    head_sent = True
                    await self._send(
                        writer,
                        write_lock,
                        {
                            "id": req_id,
                            "kind": "http.head",
                            "status": 400,
                            "headers": [["content-type", "application/json"]],
                        },
                    )
                    await self._send(
                        writer,
                        write_lock,
                        {
                            "id": req_id,
                            "kind": "http.body",
                            "body_b64": base64.b64encode(payload).decode("ascii"),
                        },
                    )
                    await self._send(writer, write_lock, {"id": req_id, "kind": "http.end"})
                    return
                ctx_params = params.get("context")
                sess: _SessionState | None = None
                if session_id:
                    if isinstance(ctx_params, dict):
                        sess = await self._apply_session_context(session_id, ctx_params)
                    else:
                        sess = self._get_or_create_session(session_id)

                raw_headers = params.get("headers")
                asgi_headers: list[tuple[bytes, bytes]] = []
                if isinstance(raw_headers, list):
                    for pair in raw_headers:
                        if isinstance(pair, (list, tuple)) and len(pair) == 2:
                            k = str(pair[0]).lower().encode("latin-1", errors="ignore")
                            v = str(pair[1]).encode("latin-1", errors="ignore")
                            asgi_headers.append((k, v))

                body_queue = self._http_body_queues.get(task_key)
                disconnect_event = self._http_disconnect_events.get(task_key)
                inline_b64 = params.get("body_b64")
                inline_bytes = (
                    base64.b64decode(inline_b64)
                    if isinstance(inline_b64, str) and inline_b64
                    else b""
                )
                inline_sent = False

                async def receive() -> dict[str, Any]:
                    nonlocal inline_sent
                    if body_queue is not None:
                        return await body_queue.get()
                    if not inline_sent:
                        inline_sent = True
                        return {"type": "http.request", "body": inline_bytes, "more_body": False}
                    if disconnect_event is not None:
                        await disconnect_event.wait()
                    return {"type": "http.disconnect"}

                async def send(message: dict[str, Any]) -> None:
                    nonlocal head_sent
                    mtype = message.get("type")
                    if mtype == "http.response.start":
                        head_sent = True
                        status = int(message.get("status", 200))
                        hdrs: list[list[str]] = []
                        for k, v in message.get("headers", []):
                            hdrs.append(
                                [
                                    k.decode("latin-1")
                                    if isinstance(k, (bytes, bytearray))
                                    else str(k),
                                    v.decode("latin-1")
                                    if isinstance(v, (bytes, bytearray))
                                    else str(v),
                                ]
                            )
                        await self._send(
                            writer,
                            write_lock,
                            {"id": req_id, "kind": "http.head", "status": status, "headers": hdrs},
                        )
                    elif mtype == "http.response.body":
                        body_bytes = bytes(message.get("body") or b"")
                        for off in range(0, len(body_bytes), HTTP_RESPONSE_CHUNK_BYTES):
                            chunk = body_bytes[off : off + HTTP_RESPONSE_CHUNK_BYTES]
                            await self._send(
                                writer,
                                write_lock,
                                {
                                    "id": req_id,
                                    "kind": "http.body",
                                    "body_b64": base64.b64encode(chunk).decode("ascii"),
                                },
                            )
                        if not message.get("more_body", False):
                            await self._send(
                                writer,
                                write_lock,
                                {"id": req_id, "kind": "http.end"},
                            )

                from urllib.parse import unquote

                decoded_path = unquote(raw_path)
                scope = {
                    "type": "http",
                    "asgi": {"version": "3.0"},
                    "http_version": "1.1",
                    "method": http_method,
                    "scheme": "http",
                    "path": decoded_path,
                    "raw_path": raw_path.encode("utf-8"),
                    "query_string": raw_query.encode("latin-1", errors="ignore"),
                    "headers": asgi_headers,
                    "client": ("127.0.0.1", 0),
                    "server": ("127.0.0.1", 0),
                }
                app = self._ensure_http_app()
                sid_token = self._active_http_session.set(session_id or None)
                client_token = _current_http_client.set(
                    sess.get_http_client() if sess is not None else None
                )
                try:
                    await app(scope, receive, send)
                finally:
                    _current_http_client.reset(client_token)
                    self._active_http_session.reset(sid_token)
                if not head_sent:
                    await self._send(
                        writer,
                        write_lock,
                        {
                            "id": req_id,
                            "kind": "http.head",
                            "status": 500,
                            "headers": [["content-type", "application/json"]],
                        },
                    )
                    await self._send(
                        writer,
                        write_lock,
                        {
                            "id": req_id,
                            "kind": "http.body",
                            "body_b64": base64.b64encode(
                                b'{"detail":"No response produced"}'
                            ).decode("ascii"),
                        },
                    )
                    await self._send(writer, write_lock, {"id": req_id, "kind": "http.end"})
        except asyncio.CancelledError:
            code, message = self._abort_reasons.pop(task_key, (-32002, "Cancelled"))
            with contextlib.suppress(Exception):
                await self._send(
                    writer,
                    write_lock,
                    {"id": req_id, "error": {"code": code, "message": message}},
                )
        except Exception as exc:  # noqa: BLE001
            self._abort_reasons.pop(task_key, None)
            _logger.warning("direct_tools http/request failed: %s", type(exc).__name__)
            with contextlib.suppress(Exception):
                if head_sent:
                    await self._send(writer, write_lock, {"id": req_id, "kind": "http.end"})
                else:
                    await self._send(
                        writer,
                        write_lock,
                        {
                            "id": req_id,
                            "error": {
                                "code": -32000,
                                "message": f"{type(exc).__name__}: {exc}",
                            },
                        },
                    )
        finally:
            conn_tasks.discard(task_key)
            self._http_disconnect_events.pop(task_key, None)
            self._http_body_queues.pop(task_key, None)
            self._http_body_sizes.pop(task_key, None)
            self._inflight_tasks.pop(task_key, None)

    async def _handle_method(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if method == "ping":
            return self._status_payload()

        if method == "shutdown":
            self._shutdown_event.set()
            return {"ok": True, "shutting_down": True}

        if method == "session/register":
            session_id = _resolve_verified_session_id(params)
            if not session_id:
                raise ValueError("session_id is required")
            await self._apply_session_context(session_id, params)
            return {"ok": True, "session_id": session_id}

        if method == "session/forget":
            session_id = _resolve_verified_session_id(params)
            sess = self._sessions.pop(session_id, None)
            if sess is not None:
                await sess.aclose()
            return {"ok": True, "removed": sess is not None}

        if method == "tools/list":
            from omnigent.runner.tool_dispatch import build_native_relay_tool_schemas

            session_id = _resolve_verified_session_id(params)
            sess = self._sessions.get(session_id)
            raw_spec = (
                params.get("spec")
                if isinstance(params.get("spec"), dict)
                else (sess.agent_spec_raw if sess is not None else None)
            )
            resolution_failed = bool(params.get("resolution_failed", False))
            spec = self._parse_agent_spec(raw_spec)
            schemas = build_native_relay_tool_schemas(spec, resolution_failed=resolution_failed)
            tool_names = [s["name"] for s in schemas if isinstance(s.get("name"), str)]
            return {"schemas": schemas, "tool_names": tool_names}

        if method == "tools/call":
            from omnigent.runner.tool_dispatch import _os_tool_refusal, execute_tool

            raw_args = params.get("arguments")
            arguments = raw_args if isinstance(raw_args, dict) else {}
            session_id = _resolve_verified_session_id(params, tool_args=arguments)
            if not session_id:
                raise ValueError("session_id is required")
            tool_name = str(params.get("name") or "").strip()
            if not tool_name:
                raise ValueError("tool name is required")

            ctx_keys = (
                "broker_url",
                "auth_token",
                "binding_token",
                "workspace",
                "harness",
                "owner",
                "agent_id",
                "spec",
                "labels",
                "env",
                "permissions",
            )
            ctx_params = {
                k: params[k]
                for k in ctx_keys
                if k in params
                and (params[k] != "" or k not in ("broker_url", "workspace", "harness"))
            }
            sess = await self._apply_session_context(session_id, ctx_params)

            spec = self._parse_agent_spec(sess.agent_spec_raw)
            if spec is not None:
                target = arguments.get("tool") if tool_name == "sys_call_async" else tool_name
                refusal = _os_tool_refusal(target, spec) if isinstance(target, str) else None
                if refusal:
                    return {"output": json.dumps({"error": refusal})}

            terminal_registry = self._ensure_terminal_registry()
            resource_registry = sess.ensure_resource_registry()
            fs_registry = self._resolve_session_fs_registry_sync(session_id)
            cwd_path = self._session_cwd_path(sess)
            exec_args = dict(arguments)
            if (
                tool_name == "sys_os_shell"
                and isinstance(exec_args.get("command"), str)
                and (sess.env or sess.applied_shell_env_keys)
            ):
                exec_args["command"], sess.applied_shell_env_keys = _apply_shell_env_prefix(
                    exec_args["command"], sess.env, sess.applied_shell_env_keys
                )
            elif (
                tool_name == "sys_call_async"
                and exec_args.get("tool") == "sys_os_shell"
                and isinstance(exec_args.get("arguments"), dict)
                and isinstance(exec_args["arguments"].get("command"), str)
                and (sess.env or sess.applied_shell_env_keys)
            ):
                nested = dict(exec_args["arguments"])
                nested["command"], sess.applied_shell_env_keys = _apply_shell_env_prefix(
                    nested["command"], sess.env, sess.applied_shell_env_keys
                )
                exec_args["arguments"] = nested

            def _publish_event(_conv_id: str, _ev: Any) -> None:
                # Events emitted during direct tool execution go via broker REST when needed.
                return

            async def _wake_on_async_result(
                target_session_id: str, payload: dict[str, Any]
            ) -> None:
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
                arguments=json.dumps(exec_args),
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
                filesystem_registry=fs_registry,
                effective_harness=sess.harness,
                wake_on_async_result=_wake_on_async_result,
                request_compaction=_request_compaction,
                caller_user_id=sess.owner,
                session_workspace=cwd_path,
            )
            return {"output": output}

        if method == "claude_accounts/switch":
            from omnigent.harnesses.claude_native.cswap import (
                parse_account_selector,
                parse_bool_flag,
            )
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
                ttl_s = (
                    float(raw_ttl)
                    if isinstance(raw_ttl, (int, float)) and not isinstance(raw_ttl, bool)
                    else _CLAUDE_CSWAP_SWITCH_CONFIRM_TTL_S
                )
                code, payload = await confirm_claude_cswap_switch_fence(
                    fence_id=fence_id, ttl_s=ttl_s
                )
                return {"status_code": code, "payload": payload}
            if phase == "prepare":
                raw_ttl = params.get("fence_ttl_s")
                ttl_s = (
                    float(raw_ttl)
                    if isinstance(raw_ttl, (int, float)) and not isinstance(raw_ttl, bool)
                    else _CLAUDE_CSWAP_SWITCH_FENCE_TTL_S
                )
                code, payload = await prepare_claude_cswap_switch_fence(
                    fence_id=fence_id, ttl_s=ttl_s
                )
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
                    else (
                        params.get("index")
                        if params.get("index") is not None
                        else params.get("email")
                    )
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
                    "payload": {
                        "error": "invalid_request",
                        "detail": "Missing side-chat session id.",
                    },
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
