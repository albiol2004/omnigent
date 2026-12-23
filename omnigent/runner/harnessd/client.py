"""Asyncio Unix Domain Socket JSON-RPC 2.0 + NDJSON client for ``omg-harnessd``."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import inspect
import json
import logging
import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from omnigent.runner.harnessd.errors import (
    HarnessdDisconnectedError,
    HarnessdError,
    HarnessdProtocolError,
    rpc_error_from_payload,
)
from omnigent.runner.harnessd.paths import (
    TOKEN_FILENAME,
    read_private_token,
    resolve_harnessd_paths,
    verify_private_socket_dir,
)
from omnigent.runner.harnessd.protocol import (
    MAX_NDJSON_LINE_BYTES,
    PROTOCOL_VERSION,
    ApprovalAction,
    HelloResult,
    PingResult,
    PluginSpec,
    PtyOpenResult,
    ReconcileResult,
    SessionAckResult,
    SessionAttachResult,
    SessionEventEnvelope,
    SessionLaunchConfig,
    SessionOpenResult,
    SessionSwitchAccountResult,
    SettingSource,
    SkillSpec,
    TurnRequestConfig,
    UsageSnapshot,
    parse_usage_baseline,
)

_logger = logging.getLogger(__name__)

_READ_CHUNK_BYTES = 65536
DEFAULT_HELLO_TIMEOUT_S = 10.0

SessionEventListener = Callable[[SessionEventEnvelope], Awaitable[None] | None]
DisconnectListener = Callable[[BaseException | None], Awaitable[None] | None]


def _serialize_usage(usage: UsageSnapshot | Mapping[str, Any]) -> dict[str, Any] | None:
    parsed = parse_usage_baseline(usage)
    if parsed is None:
        return None
    return parsed.to_dict()


class HarnessdClient:
    """Asyncio UDS JSON-RPC 2.0 + NDJSON client for ``omg-harnessd``.

    Verifies private socket directory ownership/permissions before connecting or
    sending the bearer token, sends ``daemon.hello`` as the first frame, enforces
    the 4 MiB NDJSON line cap, and delivers ``session.event`` notifications in
    strict arrival order without blocking the socket reader loop.
    """

    def __init__(
        self,
        *,
        socket_path: Path | str | None = None,
        token_path: Path | str | None = None,
        token: str | None = None,
        client_id: str | None = None,
        client_pid: int | None = None,
        uid: int | None = None,
        env: Mapping[str, str] | None = None,
        max_line_bytes: int = MAX_NDJSON_LINE_BYTES,
        hello_timeout_s: float | None = DEFAULT_HELLO_TIMEOUT_S,
        on_disconnect: DisconnectListener | None = None,
    ) -> None:
        if socket_path is None:
            resolved = resolve_harnessd_paths(env=env, uid=uid)
            self._socket_path = resolved.socket_path
            self._token_path = Path(token_path) if token_path is not None else resolved.token_path
        else:
            self._socket_path = Path(socket_path)
            self._token_path = (
                Path(token_path)
                if token_path is not None
                else self._socket_path.parent / TOKEN_FILENAME
            )
        self._explicit_token = token
        self._client_id = client_id or f"py-runner-{os.getpid()}"
        self._client_pid = os.getpid() if client_pid is None else client_pid
        self._uid = uid
        self._max_line_bytes = max_line_bytes
        self._hello_timeout_s = hello_timeout_s

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._write_lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()
        self._connection_generation = 0
        self._next_id = 0
        self._pending: dict[int | str, asyncio.Future[dict[str, Any]]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self._event_queue: asyncio.Queue[SessionEventEnvelope | None] = asyncio.Queue()
        self._dispatch_task: asyncio.Task[None] | None = None
        self._disconnect_tasks: set[asyncio.Task[None]] = set()

        self._global_listeners: list[SessionEventListener] = []
        self._session_listeners: dict[str, list[SessionEventListener]] = {}
        self._disconnect_listeners: list[DisconnectListener] = (
            [on_disconnect] if on_disconnect is not None else []
        )

        self._authenticated = False
        self._connected = False
        self._closing = False
        self._hello_result: HelloResult | None = None

    @property
    def socket_path(self) -> Path:
        """Resolved UDS path for this client."""
        return self._socket_path

    @property
    def token_path(self) -> Path:
        """Resolved bearer token file path for this client."""
        return self._token_path

    @property
    def connected(self) -> bool:
        """Whether the UDS transport is open and ``daemon.hello`` succeeded."""
        return self._connected and self._authenticated

    @property
    def connection_generation(self) -> int:
        """Monotonic counter incremented each time ``connect()`` completes ``daemon.hello``."""
        return self._connection_generation

    @property
    def hello_result(self) -> HelloResult | None:
        """The :class:`HelloResult` from the active connection, if connected."""
        return self._hello_result

    async def __aenter__(self) -> HarnessdClient:
        await self.connect()
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        await self.close()

    def register_event_listener(
        self,
        listener: SessionEventListener,
        *,
        session_id: str | None = None,
    ) -> Callable[[], None]:
        """Register an async or sync listener for incoming ``session.event`` notifications.

        Events are delivered in strict arrival order. Returns a zero-argument
        callable that unregisters *listener*.
        """
        if session_id is None:
            self._global_listeners.append(listener)

            def _unregister_global() -> None:
                with contextlib.suppress(ValueError):
                    self._global_listeners.remove(listener)

            return _unregister_global

        listeners = self._session_listeners.setdefault(session_id, [])
        listeners.append(listener)

        def _unregister_session() -> None:
            registered = self._session_listeners.get(session_id)
            if registered is None:
                return
            with contextlib.suppress(ValueError):
                registered.remove(listener)
            if not registered:
                self._session_listeners.pop(session_id, None)

        return _unregister_session

    def register_disconnect_listener(self, listener: DisconnectListener) -> Callable[[], None]:
        """Register a callback invoked when the UDS transport disconnects unexpectedly."""
        self._disconnect_listeners.append(listener)

        def _unregister() -> None:
            with contextlib.suppress(ValueError):
                self._disconnect_listeners.remove(listener)

        return _unregister

    async def connect(self) -> HelloResult:
        """Verify socket directory security, open the UDS, and complete ``daemon.hello``.

        ``daemon.hello`` is always sent as the very first frame before any other
        RPC is permitted.
        """
        if self.connected and self._hello_result is not None:
            return self._hello_result

        async with self._connect_lock:
            if self.connected and self._hello_result is not None:
                return self._hello_result

            verify_private_socket_dir(self._socket_path, uid=self._uid)
            token = (
                self._explicit_token
                if self._explicit_token is not None
                else read_private_token(self._token_path, uid=self._uid)
            )

            self._closing = False
            self._authenticated = False
            self._hello_result = None
            self._event_queue = asyncio.Queue()

            try:
                connect_coro = asyncio.open_unix_connection(str(self._socket_path))
                if self._hello_timeout_s is not None:
                    reader, writer = await asyncio.wait_for(
                        connect_coro, timeout=self._hello_timeout_s
                    )
                else:
                    reader, writer = await connect_coro
            except OSError as exc:
                raise HarnessdDisconnectedError(
                    f"Failed to connect to omg-harnessd socket {self._socket_path}: {exc}"
                ) from exc

            self._reader = reader
            self._writer = writer
            self._connected = True
            self._dispatch_task = asyncio.create_task(
                self._event_dispatch_loop(),
                name="harnessd-event-dispatch",
            )
            self._reader_task = asyncio.create_task(
                self._read_loop(),
                name="harnessd-uds-reader",
            )

            try:
                hello_coro = self.hello(
                    token=token,
                    client_id=self._client_id,
                    client_pid=self._client_pid,
                    protocol_version=PROTOCOL_VERSION,
                )
                if self._hello_timeout_s is not None:
                    hello_result = await asyncio.wait_for(
                        hello_coro, timeout=self._hello_timeout_s
                    )
                else:
                    hello_result = await hello_coro
            except BaseException:
                await self.close()
                raise

            self._authenticated = True
            self._hello_result = hello_result
            self._connection_generation += 1
            return hello_result

    async def flush_events(self) -> None:
        """Wait until all currently queued ``session.event`` notifications have been dispatched."""
        await self._event_queue.join()

    async def close(self) -> None:
        """Close the UDS connection and fail any remaining in-flight RPC futures."""
        self._closing = True
        self._connected = False
        self._authenticated = False
        self._hello_result = None

        writer = self._writer
        self._writer = None
        self._reader = None
        if writer is not None:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

        reader_task = self._reader_task
        self._reader_task = None
        current = asyncio.current_task()
        if reader_task is not None and reader_task is not current and not reader_task.done():
            reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await reader_task

        dispatch_task = self._dispatch_task
        self._dispatch_task = None
        if dispatch_task is not None and dispatch_task is not current and not dispatch_task.done():
            self._event_queue.put_nowait(None)
            dispatch_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await dispatch_task

        self._fail_pending(HarnessdDisconnectedError("omg-harnessd client closed"))

        for task in list(self._disconnect_tasks):
            if task is not current and not task.done():
                task.cancel()
        if self._disconnect_tasks:
            await asyncio.gather(
                *(task for task in self._disconnect_tasks if task is not current),
                return_exceptions=True,
            )
            self._disconnect_tasks.clear()

    def _fail_pending(self, error: BaseException) -> None:
        pending = list(self._pending.values())
        self._pending.clear()
        for future in pending:
            if not future.done():
                future.set_exception(error)

    async def _send_raw_request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        allow_unauthenticated: bool = False,
    ) -> dict[str, Any]:
        if not self._connected or self._writer is None:
            raise HarnessdDisconnectedError("omg-harnessd client is not connected")
        if not allow_unauthenticated and not self._authenticated:
            raise HarnessdDisconnectedError(
                "omg-harnessd client has not completed daemon.hello handshake"
            )

        self._next_id += 1
        req_id = self._next_id
        frame = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        }
        encoded = (json.dumps(frame, separators=(",", ":")) + "\n").encode("utf-8")
        if len(encoded) > self._max_line_bytes:
            raise HarnessdProtocolError(
                f"Outbound JSON-RPC line exceeds {self._max_line_bytes} byte limit "
                f"({len(encoded)} bytes) for method {method!r}"
            )

        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending[req_id] = future

        try:
            async with self._write_lock:
                writer = self._writer
                if not self._connected or writer is None:
                    raise HarnessdDisconnectedError("omg-harnessd connection lost before send")
                writer.write(encoded)
                await writer.drain()
        except HarnessdError:
            self._pending.pop(req_id, None)
            raise
        except (OSError, ConnectionError) as exc:
            self._pending.pop(req_id, None)
            disconnect_err = HarnessdDisconnectedError(
                f"Failed writing {method!r} to omg-harnessd: {exc}"
            )
            self._handle_transport_drop(disconnect_err)
            raise disconnect_err from exc

        try:
            return await future
        finally:
            self._pending.pop(req_id, None)

    def _handle_transport_drop(self, error: BaseException) -> None:
        was_connected = self._connected
        self._connected = False
        self._authenticated = False
        self._hello_result = None
        writer = self._writer
        self._writer = None
        if writer is not None:
            with contextlib.suppress(Exception):
                writer.close()
        self._fail_pending(error)
        if was_connected and not self._closing and self._disconnect_listeners:
            task = asyncio.create_task(
                self._notify_disconnect(error),
                name="harnessd-disconnect-notify",
            )
            self._disconnect_tasks.add(task)
            task.add_done_callback(self._disconnect_tasks.discard)

    async def _notify_disconnect(self, error: BaseException) -> None:
        for listener in list(self._disconnect_listeners):
            try:
                maybe_awaitable = listener(error)
                if inspect.isawaitable(maybe_awaitable):
                    await maybe_awaitable
            except Exception:
                _logger.exception("harnessd disconnect listener raised an error")

    async def _read_loop(self) -> None:
        reader = self._reader
        if reader is None:
            return
        buffer = bytearray()
        drop_error: BaseException | None = None
        try:
            while True:
                chunk = await reader.read(_READ_CHUNK_BYTES)
                if not chunk:
                    if buffer:
                        drop_error = HarnessdDisconnectedError(
                            "omg-harnessd closed socket with incomplete NDJSON frame"
                        )
                    else:
                        drop_error = HarnessdDisconnectedError(
                            "omg-harnessd closed UDS connection (EOF)"
                        )
                    break

                buffer.extend(chunk)
                while True:
                    newline_idx = buffer.find(b"\n")
                    if newline_idx == -1:
                        if len(buffer) > self._max_line_bytes:
                            drop_error = HarnessdProtocolError(
                                f"Inbound NDJSON line exceeded {self._max_line_bytes} byte limit"
                            )
                            break
                        break
                    if newline_idx > self._max_line_bytes:
                        drop_error = HarnessdProtocolError(
                            f"Inbound NDJSON line exceeded {self._max_line_bytes} byte limit"
                        )
                        break
                    raw_line = bytes(buffer[:newline_idx])
                    del buffer[: newline_idx + 1]
                    if raw_line.endswith(b"\r"):
                        raw_line = raw_line[:-1]
                    if not raw_line.strip():
                        continue
                    self._process_line(raw_line)
                if drop_error is not None:
                    break
        except asyncio.CancelledError:
            raise
        except HarnessdProtocolError as exc:
            drop_error = exc
        except (OSError, ConnectionError) as exc:
            drop_error = HarnessdDisconnectedError(f"omg-harnessd UDS read failed: {exc}")
        except Exception as exc:  # noqa: BLE001 - convert unexpected transport failure cleanly
            drop_error = HarnessdDisconnectedError(f"omg-harnessd reader failed: {exc}")
        finally:
            if not self._closing:
                self._handle_transport_drop(
                    drop_error
                    if drop_error is not None
                    else HarnessdDisconnectedError("omg-harnessd connection closed")
                )

    def _process_line(self, raw_line: bytes) -> None:
        try:
            text = raw_line.decode("utf-8")
            message = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HarnessdProtocolError(f"Invalid NDJSON frame from omg-harnessd: {exc}") from exc

        if not isinstance(message, dict):
            raise HarnessdProtocolError("JSON-RPC frame from omg-harnessd must be an object")

        if "id" in message and ("result" in message or "error" in message):
            req_id = message["id"]
            future = self._pending.pop(req_id, None)
            if future is None or future.done():
                return
            if "error" in message and message["error"] is not None:
                err_obj = message["error"]
                if not isinstance(err_obj, dict):
                    future.set_exception(
                        HarnessdProtocolError(f"Malformed JSON-RPC error payload: {err_obj!r}")
                    )
                    return
                code = err_obj.get("code")
                err_msg = err_obj.get("message", "")
                if not isinstance(code, int) or isinstance(code, bool):
                    future.set_exception(
                        HarnessdProtocolError(f"JSON-RPC error missing integer code: {err_obj!r}")
                    )
                    return
                future.set_exception(
                    rpc_error_from_payload(code, str(err_msg), err_obj.get("data"))
                )
                return

            result = message.get("result")
            if not isinstance(result, dict):
                future.set_exception(
                    HarnessdProtocolError(
                        "Expected JSON object result from omg-harnessd, "
                        f"got {type(result).__name__}"
                    )
                )
                return
            future.set_result(result)
            return

        method = message.get("method")
        if method == "session.event":
            params = message.get("params")
            if not isinstance(params, dict):
                raise HarnessdProtocolError("session.event notification missing params object")
            try:
                envelope = SessionEventEnvelope.from_params(params)
            except ValueError as exc:
                raise HarnessdProtocolError(str(exc)) from exc
            self._event_queue.put_nowait(envelope)
            return

        _logger.debug("Ignoring unknown JSON-RPC notification from omg-harnessd: %r", method)

    async def _event_dispatch_loop(self) -> None:
        while True:
            envelope = await self._event_queue.get()
            try:
                if envelope is None:
                    return
                listeners: list[SessionEventListener] = [
                    *self._global_listeners,
                    *self._session_listeners.get(envelope.session_id, ()),
                ]
                for listener in listeners:
                    try:
                        maybe_awaitable = listener(envelope)
                        if inspect.isawaitable(maybe_awaitable):
                            await maybe_awaitable
                    except Exception:
                        _logger.exception(
                            "session.event listener failed for session %s seq %d",
                            envelope.session_id,
                            envelope.seq,
                        )
            finally:
                self._event_queue.task_done()

    # ── Daemon lifecycle RPCs ──────────────────────────────────────────

    async def hello(
        self,
        *,
        token: str,
        client_id: str | None = None,
        client_pid: int | None = None,
        protocol_version: int = PROTOCOL_VERSION,
    ) -> HelloResult:
        """Send ``daemon.hello`` handshake frame."""
        result = await self._send_raw_request(
            "daemon.hello",
            {
                "protocol_version": protocol_version,
                "token": token,
                "client_id": self._client_id if client_id is None else client_id,
                "client_pid": self._client_pid if client_pid is None else client_pid,
            },
            allow_unauthenticated=True,
        )
        return HelloResult.from_dict(result)

    async def ping(self) -> PingResult:
        """Send ``daemon.ping`` liveness probe."""
        result = await self._send_raw_request("daemon.ping", {})
        return PingResult.from_dict(result)

    async def reconcile(
        self,
        *,
        known_sessions: Sequence[Mapping[str, Any]] | None = None,
    ) -> ReconcileResult:
        """Send ``daemon.reconcile`` to settle orphaned sessions on startup/reconnect."""
        params: dict[str, Any] = {}
        if known_sessions is not None:
            params["known_sessions"] = [dict(item) for item in known_sessions]
        result = await self._send_raw_request("daemon.reconcile", params)
        return ReconcileResult.from_dict(result)

    # ── Session lifecycle RPCs ─────────────────────────────────────────

    async def session_open(
        self,
        session_id: str,
        harness: str,
        cwd: str,
        *,
        env: Mapping[str, str] | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        account_key: str | None = None,
        tools_key: str | None = None,
        mcp_config: Mapping[str, Any] | None = None,
        native_usage_baseline: UsageSnapshot | Mapping[str, Any] | None = None,
        cost_control_mode: str | None = None,
        external_session_id: str | None = None,
        system_prompt: str | None = None,
        append_system_prompt: str | None = None,
        instructions: Sequence[str] | None = None,
        skills: Sequence[SkillSpec] | None = None,
        plugins: Sequence[PluginSpec] | None = None,
        setting_sources: Sequence[SettingSource] | None = None,
        permission_mode: str | None = None,
        sandbox_mode: str | None = None,
        approval_policy: str | None = None,
        additional_dirs: Sequence[str] | None = None,
        prewarm: bool = False,
    ) -> SessionOpenResult:
        """Send ``session.open`` to create or reattach a kept harness session."""
        config = SessionLaunchConfig(
            session_id=session_id,
            harness=harness,
            cwd=cwd,
            env=env,
            model=model,
            reasoning_effort=reasoning_effort,
            account_key=account_key,
            tools_key=tools_key,
            mcp_config=mcp_config,
            native_usage_baseline=native_usage_baseline,
            cost_control_mode=cost_control_mode,
            external_session_id=external_session_id,
            system_prompt=system_prompt,
            append_system_prompt=append_system_prompt,
            instructions=tuple(instructions) if instructions is not None else None,
            skills=tuple(skills) if skills is not None else None,
            plugins=tuple(plugins) if plugins is not None else None,
            setting_sources=tuple(setting_sources) if setting_sources is not None else None,
            permission_mode=permission_mode,
            sandbox_mode=sandbox_mode,
            approval_policy=approval_policy,
            additional_dirs=tuple(additional_dirs) if additional_dirs is not None else None,
            prewarm=prewarm,
        )
        return await self.session_open_config(config)

    async def session_open_config(self, config: SessionLaunchConfig) -> SessionOpenResult:
        """Send ``session.open`` from a typed :class:`SessionLaunchConfig`."""
        result = await self._send_raw_request("session.open", config.to_wire_params())
        return SessionOpenResult.from_dict(result)

    async def session_attach(
        self,
        session_id: str,
        *,
        ack_floor: int | None = None,
        account_key: str | None = None,
        tools_key: str | None = None,
        native_usage_baseline: UsageSnapshot | Mapping[str, Any] | None = None,
    ) -> SessionAttachResult:
        """Send ``session.attach`` to reattach and drain journaled events above ``ack_floor``."""
        params: dict[str, Any] = {"session_id": session_id}
        if ack_floor is not None:
            params["ack_floor"] = ack_floor
        if account_key is not None:
            params["account_key"] = account_key
        if tools_key is not None:
            params["tools_key"] = tools_key
        if native_usage_baseline is not None:
            serialized = _serialize_usage(native_usage_baseline)
            if serialized is not None:
                params["native_usage_baseline"] = serialized
        result = await self._send_raw_request("session.attach", params)
        return SessionAttachResult.from_dict(result)

    async def session_ack(self, session_id: str, ack_floor: int) -> SessionAckResult:
        """Send ``session.ack`` to advance the daemon's durable ``ack_floor``."""
        result = await self._send_raw_request(
            "session.ack",
            {"session_id": session_id, "ack_floor": ack_floor},
        )
        return SessionAckResult.from_dict(result)

    async def session_close(self, session_id: str, *, reason: str | None = None) -> dict[str, Any]:
        """Send ``session.close`` to stop the child and close the daemon session."""
        params: dict[str, Any] = {"session_id": session_id}
        if reason is not None:
            params["reason"] = reason
        return await self._send_raw_request("session.close", params)

    async def session_set_model(self, session_id: str, model: str) -> dict[str, Any]:
        """Send ``session.set_model`` to update the session's active model."""
        return await self._send_raw_request(
            "session.set_model",
            {"session_id": session_id, "model": model},
        )

    async def session_set_effort(self, session_id: str, reasoning_effort: str) -> dict[str, Any]:
        """Send ``session.set_effort`` to update the session's reasoning effort."""
        return await self._send_raw_request(
            "session.set_effort",
            {"session_id": session_id, "reasoning_effort": reasoning_effort},
        )

    async def session_compact(self, session_id: str) -> dict[str, Any]:
        """Send ``session.compact`` to trigger manual compaction on the session."""
        return await self._send_raw_request(
            "session.compact",
            {"session_id": session_id},
        )

    async def session_switch_account(
        self,
        session_id: str,
        *,
        target_claude_config_dir: str,
        initiated_by: str,
        target_account_id: str | None = None,
        probe_prompt: str | None = None,
        target_model: str | None = None,
    ) -> SessionSwitchAccountResult:
        """Send ``session.switch_account`` for a user-initiated Claude account switch."""
        params: dict[str, Any] = {
            "session_id": session_id,
            "target_claude_config_dir": target_claude_config_dir,
            "initiated_by": initiated_by,
        }
        if target_account_id is not None:
            params["target_account_id"] = target_account_id
        if probe_prompt is not None:
            params["probe_prompt"] = probe_prompt
        if target_model is not None:
            params["target_model"] = target_model
        result = await self._send_raw_request("session.switch_account", params)
        return SessionSwitchAccountResult.from_dict(result)

    # ── Turn RPCs ──────────────────────────────────────────────────────

    async def turn_start(
        self,
        session_id: str,
        turn_id: str,
        prompt: str,
        *,
        input_items: Sequence[Any] | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        permission_mode: str | None = None,
        idempotency_key: str | None = None,
        resend: bool | None = None,
    ) -> dict[str, Any]:
        """Send ``turn.start`` to begin a turn in *session_id*."""
        config = TurnRequestConfig(
            session_id=session_id,
            turn_id=turn_id,
            prompt=prompt,
            input_items=tuple(input_items) if input_items is not None else None,
            model=model,
            reasoning_effort=reasoning_effort,
            permission_mode=permission_mode,
            idempotency_key=idempotency_key,
            resend=resend,
        )
        return await self.turn_start_config(config)

    async def turn_start_config(self, config: TurnRequestConfig) -> dict[str, Any]:
        """Send ``turn.start`` from a typed :class:`TurnRequestConfig`."""
        return await self._send_raw_request("turn.start", config.to_wire_params())

    async def turn_steer(
        self,
        session_id: str,
        prompt: str,
        *,
        turn_id: str | None = None,
        input_items: Sequence[Any] | None = None,
        model: str | None = None,
        reasoning_effort: str | None = None,
        permission_mode: str | None = None,
    ) -> dict[str, Any]:
        """Send ``turn.steer`` to deliver in-band steering to an active turn."""
        params: dict[str, Any] = {
            "session_id": session_id,
            "prompt": prompt,
        }
        if turn_id is not None:
            params["turn_id"] = turn_id
        if input_items is not None:
            params["input_items"] = list(input_items)
        if model is not None:
            params["model"] = model
        if reasoning_effort is not None:
            params["reasoning_effort"] = reasoning_effort
        if permission_mode is not None:
            params["permission_mode"] = permission_mode
        return await self._send_raw_request("turn.steer", params)

    async def turn_interrupt(
        self,
        session_id: str,
        *,
        turn_id: str | None = None,
    ) -> dict[str, Any]:
        """Send ``turn.interrupt`` for soft turn interruption."""
        params: dict[str, Any] = {"session_id": session_id}
        if turn_id is not None:
            params["turn_id"] = turn_id
        return await self._send_raw_request("turn.interrupt", params)

    async def turn_cancel(
        self,
        session_id: str,
        *,
        turn_id: str | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        """Send ``turn.cancel`` for hard turn cancellation."""
        params: dict[str, Any] = {"session_id": session_id}
        if turn_id is not None:
            params["turn_id"] = turn_id
        if reason is not None:
            params["reason"] = reason
        return await self._send_raw_request("turn.cancel", params)

    # ── Approval & Policy RPCs ─────────────────────────────────────────

    async def approval_verdict(
        self,
        session_id: str,
        elicitation_id: str,
        request_digest: str,
        action: ApprovalAction,
        *,
        content: Mapping[str, Any] | None = None,
        verdict_seq: int | None = None,
    ) -> dict[str, Any]:
        """Send ``approval.verdict`` back to ``omg-harnessd``."""
        params: dict[str, Any] = {
            "session_id": session_id,
            "elicitation_id": elicitation_id,
            "request_digest": request_digest,
            "action": action,
        }
        if content is not None:
            params["content"] = dict(content)
        if verdict_seq is not None:
            params["verdict_seq"] = verdict_seq
        return await self._send_raw_request("approval.verdict", params)

    async def approval_cancel(
        self,
        session_id: str,
        elicitation_id: str,
        *,
        reason: str | None = None,
    ) -> dict[str, Any]:
        """Send ``approval.cancel`` to cancel a parked approval callback."""
        params: dict[str, Any] = {
            "session_id": session_id,
            "elicitation_id": elicitation_id,
        }
        if reason is not None:
            params["reason"] = reason
        return await self._send_raw_request("approval.cancel", params)

    async def policy_verdict(
        self,
        session_id: str,
        evaluation_id: str,
        phase: str,
        action: str,
        *,
        reason: str | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send ``policy.verdict`` back to ``omg-harnessd``."""
        params: dict[str, Any] = {
            "session_id": session_id,
            "evaluation_id": evaluation_id,
            "phase": phase,
            "action": action,
        }
        if reason is not None:
            params["reason"] = reason
        if data is not None:
            params["data"] = dict(data)
        return await self._send_raw_request("policy.verdict", params)

    # ── MCP & PTY RPCs ─────────────────────────────────────────────────

    async def mcp_config_sync(
        self,
        session_id: str,
        servers: Mapping[str, Any] | Sequence[Any],
        *,
        relay_url: str | None = None,
        relay_token: str | None = None,
    ) -> dict[str, Any]:
        """Send ``mcp.config_sync`` to sync Python-hosted MCP relay config into the session."""
        params: dict[str, Any] = {
            "session_id": session_id,
            "servers": dict(servers) if isinstance(servers, Mapping) else list(servers),
        }
        if relay_url is not None:
            params["relay_url"] = relay_url
        if relay_token is not None:
            params["relay_token"] = relay_token
        return await self._send_raw_request("mcp.config_sync", params)

    async def pty_open(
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
    ) -> PtyOpenResult:
        """Send ``pty.open`` to spawn a detached harness TUI-fallback PTY."""
        params: dict[str, Any] = {
            "session_id": session_id,
            "command": command,
            "cwd": cwd,
            "cols": cols,
            "rows": rows,
        }
        if pty_id is not None:
            params["pty_id"] = pty_id
        if args is not None:
            params["args"] = list(args)
        if env is not None:
            params["env"] = dict(env)
        result = await self._send_raw_request("pty.open", params)
        return PtyOpenResult.from_dict(result)

    async def pty_write(
        self,
        session_id: str,
        pty_id: str,
        data: bytes | None = None,
        *,
        data_b64: str | None = None,
    ) -> dict[str, Any]:
        """Send ``pty.write`` with raw *data* bytes or pre-encoded *data_b64*."""
        if (data is None) == (data_b64 is None):
            raise ValueError("pty_write requires exactly one of data (bytes) or data_b64 (str)")
        encoded = (
            data_b64 if data_b64 is not None else base64.b64encode(data or b"").decode("ascii")
        )
        return await self._send_raw_request(
            "pty.write",
            {"session_id": session_id, "pty_id": pty_id, "data_b64": encoded},
        )

    async def pty_resize(
        self,
        session_id: str,
        pty_id: str,
        cols: int,
        rows: int,
    ) -> dict[str, Any]:
        """Send ``pty.resize`` to resize a detached PTY."""
        return await self._send_raw_request(
            "pty.resize",
            {"session_id": session_id, "pty_id": pty_id, "cols": cols, "rows": rows},
        )

    async def pty_close(self, session_id: str, pty_id: str) -> dict[str, Any]:
        """Send ``pty.close`` to close a detached PTY."""
        return await self._send_raw_request(
            "pty.close",
            {"session_id": session_id, "pty_id": pty_id},
        )


__all__ = [
    "DEFAULT_HELLO_TIMEOUT_S",
    "DisconnectListener",
    "HarnessdClient",
    "SessionEventListener",
]
