"""Deterministic loopback Anthropic Messages API SSE server (ZERO sleeps).

Mirrors ``ts/harnessd/test/claude/fake-anthropic-server.ts`` and
``tests/runner/harnessd/_fake_responses_server.py`` for real ``claude`` CLI
integration tests with zero external network access and event-driven async
barriers.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_CLAUDE_BIN = Path("/home/coder/.local/bin/claude")
FALLBACK_CLAUDE_BIN = Path("/usr/bin/claude")
DEFAULT_CLAUDE_MODEL = "claude-sonnet-4-20250514"


def resolve_claude_bin() -> Path:
    """Resolve the real ``claude`` CLI executable path."""
    override = os.environ.get("OMNIGENT_CLAUDE_PATH", "").strip()
    if override:
        path = Path(override)
        if path.is_file() and os.access(path, os.X_OK):
            return path
        raise FileNotFoundError(f"Configured OMNIGENT_CLAUDE_PATH is not executable: {path}")
    if DEFAULT_CLAUDE_BIN.is_file() and os.access(DEFAULT_CLAUDE_BIN, os.X_OK):
        return DEFAULT_CLAUDE_BIN
    which = shutil.which("claude")
    if which:
        return Path(which)
    if FALLBACK_CLAUDE_BIN.is_file() and os.access(FALLBACK_CLAUDE_BIN, os.X_OK):
        return FALLBACK_CLAUDE_BIN
    raise FileNotFoundError(
        f"Real claude CLI not found at {DEFAULT_CLAUDE_BIN}, on PATH, or at {FALLBACK_CLAUDE_BIN}"
    )


def _assert_isolated_claude_config_dir(claude_config_dir: Path | str) -> str:
    raw = str(claude_config_dir).strip()
    if not raw:
        raise ValueError("Refusing empty or whitespace-only claude_config_dir")
    expanded = Path(raw).expanduser()
    if not expanded.is_absolute():
        raise ValueError(f"Refusing relative path {raw!r} as isolated claude_config_dir")
    candidate = expanded.resolve(strict=False)
    real_claude = (Path.home() / ".claude").expanduser().resolve(strict=False)
    if candidate.is_relative_to(real_claude):
        raise ValueError(
            f"Refusing to use real ~/.claude ({real_claude}) or its descendant "
            f"({candidate}) as isolated CLAUDE_CONFIG_DIR"
        )
    return str(candidate)


def claude_gateway_env(
    base_url: str,
    *,
    claude_config_dir: Path | str,
    model: str | None = DEFAULT_CLAUDE_MODEL,
    claude_bin: Path | str | None = None,
    api_key: str = "sk-ant-test-fake",
) -> dict[str, str]:
    """Return isolated ``session.open`` env keys for Claude ``launch.ts`` and ``v2_router.py``."""
    resolved_bin = str(claude_bin) if claude_bin is not None else str(resolve_claude_bin())
    isolated_dir = _assert_isolated_claude_config_dir(claude_config_dir)
    env: dict[str, str] = {
        "OMNIGENT_CLAUDE_PATH": resolved_bin,
        "CLAUDE_CONFIG_DIR": isolated_dir,
        "OMNIGENT_CLAUDE_ACCOUNT_HOME": isolated_dir,
        "ANTHROPIC_BASE_URL": base_url,
        "ANTHROPIC_API_KEY": api_key,
    }
    if model:
        env["ANTHROPIC_MODEL"] = model
    return env


def is_auxiliary_request(body: dict[str, Any]) -> bool:
    """Return True for auxiliary Claude requests (e.g. title generation) with no tools."""
    tools = body.get("tools")
    return not isinstance(tools, list) or len(tools) == 0


def extract_tool_results(requests: list[RecordedAnthropicRequest]) -> list[str]:
    """Collect all ``tool_result`` payloads sent back to the model across requests."""
    outputs: list[str] = []
    for req in requests:
        messages = req.body.get("messages")
        if not isinstance(messages, list):
            continue
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            content = msg.get("content")
            if not isinstance(content, list):
                continue
            for block in content:
                if not isinstance(block, dict) or block.get("type") != "tool_result":
                    continue
                raw = block.get("content", "")
                if isinstance(raw, str):
                    outputs.append(raw)
                else:
                    outputs.append(json.dumps(raw, separators=(",", ":")))
    return outputs


@dataclass(frozen=True)
class FakeAnthropicTextStep:
    """Deterministic assistant text reply over Anthropic Messages API SSE/JSON."""

    text: str
    input_tokens: int = 42
    output_tokens: int = 11
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    thinking: str | None = None
    delay_event: asyncio.Event | None = None
    hold_before_start: asyncio.Event | None = None
    hold_mid_stream: asyncio.Event | None = None
    on_request_seen: asyncio.Event | None = None
    on_mid_stream: asyncio.Event | None = None
    kind: str = field(default="text", init=False)


@dataclass(frozen=True)
class FakeAnthropicToolUseStep:
    """Deterministic ``tool_use`` reply (e.g. ``Bash`` or ``Read``)."""

    name: str = "Bash"
    tool_input: dict[str, Any] = field(default_factory=dict)
    tool_use_id: str | None = None
    text: str | None = None
    input_tokens: int = 40
    output_tokens: int = 12
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    hold_before_start: asyncio.Event | None = None
    on_request_seen: asyncio.Event | None = None
    kind: str = field(default="tool_use", init=False)


@dataclass(frozen=True)
class FakeAnthropicErrorStep:
    """Deterministic Anthropic Messages API JSON error reply."""

    status_code: int = 400
    error_type: str = "invalid_request_error"
    message: str = "Fake Anthropic error"
    kind: str = field(default="error", init=False)


FakeAnthropicStep = FakeAnthropicTextStep | FakeAnthropicToolUseStep | FakeAnthropicErrorStep


@dataclass(frozen=True)
class RecordedAnthropicRequest:
    """Captured HTTP request sent to the fake Anthropic Messages API server."""

    index: int
    method: str
    path: str
    headers: dict[str, str]
    raw_body: str
    body: dict[str, Any]
    is_auxiliary: bool


FakeAnthropicHandler = Callable[
    [RecordedAnthropicRequest],
    FakeAnthropicStep | Awaitable[FakeAnthropicStep],
]


async def _read_chunked_body(reader: asyncio.StreamReader) -> bytes:
    chunks: list[bytes] = []
    while True:
        size_line = await reader.readline()
        if not size_line:
            break
        token = size_line.strip().split(b";", 1)[0]
        if not token:
            continue
        size = int(token, 16)
        if size == 0:
            while True:
                trailer = await reader.readline()
                if not trailer or trailer in (b"\r\n", b"\n"):
                    break
            break
        data = await reader.readexactly(size)
        chunks.append(data)
        await reader.readexactly(2)
    return b"".join(chunks)


def _format_sse_event(event_name: str, payload: dict[str, Any]) -> bytes:
    encoded = json.dumps(payload, separators=(",", ":"))
    return f"event: {event_name}\ndata: {encoded}\n\n".encode()


def _format_http_chunk(data: bytes) -> bytes:
    return f"{len(data):x}\r\n".encode("ascii") + data + b"\r\n"


def _http_reason(status: int) -> str:
    reasons = {
        200: "OK",
        400: "Bad Request",
        401: "Unauthorized",
        403: "Forbidden",
        404: "Not Found",
        429: "Too Many Requests",
        500: "Internal Server Error",
        502: "Bad Gateway",
        503: "Service Unavailable",
    }
    return reasons.get(status, "Error")


class FakeAnthropicServer:
    """In-process ``asyncio`` loopback Anthropic Messages API SSE/JSON server."""

    def __init__(
        self,
        handler: FakeAnthropicHandler | None = None,
        *,
        model_id: str = DEFAULT_CLAUDE_MODEL,
        handle_auxiliary: bool = False,
    ) -> None:
        self._model_id = model_id
        self._handle_auxiliary = handle_auxiliary
        self._handler: FakeAnthropicHandler = handler or (
            lambda _req: FakeAnthropicTextStep(text="Hello from fake Anthropic Messages API!")
        )
        self._server: asyncio.base_events.Server | None = None
        self._port: int | None = None
        self._requests: list[RecordedAnthropicRequest] = []
        self._condition = asyncio.Condition()
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._message_counter = 0

    @property
    def base_url(self) -> str:
        if self._port is None:
            raise RuntimeError("FakeAnthropicServer has not been started")
        return f"http://127.0.0.1:{self._port}"

    @property
    def port(self) -> int:
        if self._port is None:
            raise RuntimeError("FakeAnthropicServer has not been started")
        return self._port

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def requests(self) -> list[RecordedAnthropicRequest]:
        """All recorded ``POST /v1/messages`` requests in arrival order."""
        return list(self._requests)

    @property
    def primary_requests(self) -> list[RecordedAnthropicRequest]:
        """Recorded ``POST /v1/messages`` requests that carry non-empty ``tools``."""
        return [req for req in self._requests if not req.is_auxiliary]

    def set_handler(self, handler: FakeAnthropicHandler) -> None:
        """Replace the active request handler."""
        self._handler = handler

    def reset_requests(self) -> None:
        """Clear recorded requests while keeping the current handler."""
        self._requests.clear()

    def reset(self, handler: FakeAnthropicHandler | None = None) -> None:
        """Clear recorded requests and reset handler for module-scoped reuse."""
        self._requests.clear()
        self._message_counter = 0
        self._handle_auxiliary = False
        self._handler = handler or (
            lambda _req: FakeAnthropicTextStep(text="Hello from fake Anthropic Messages API!")
        )

    async def start(self) -> str:
        """Bind ``127.0.0.1:0`` and return the loopback base URL."""
        if self._server is not None:
            return self.base_url
        self._server = await asyncio.start_server(
            self._handle_connection_wrapper,
            host="127.0.0.1",
            port=0,
        )
        sock = self._server.sockets[0]
        self._port = int(sock.getsockname()[1])
        return self.base_url

    async def stop(self) -> None:
        """Stop accepting connections and cancel any active SSE streams."""
        server = self._server
        self._server = None
        self._port = None
        if server is not None:
            server.close()
        tasks = list(self._active_tasks)
        self._active_tasks.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if server is not None:
            with contextlib.suppress(Exception):
                await server.wait_closed()

    async def wait_for_requests(
        self,
        count: int,
        *,
        include_auxiliary: bool = False,
        timeout: float = 15.0,
    ) -> list[RecordedAnthropicRequest]:
        """Wait until at least *count* matching ``POST /v1/messages`` requests arrive."""

        async def _wait() -> list[RecordedAnthropicRequest]:
            async with self._condition:
                while True:
                    matching = self._requests if include_auxiliary else self.primary_requests
                    if len(matching) >= count:
                        return list(matching)
                    await self._condition.wait()

        return await asyncio.wait_for(_wait(), timeout=timeout)

    def _handle_connection_wrapper(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.create_task(self._handle_connection(reader, writer))
        self._active_tasks.add(task)
        task.add_done_callback(self._active_tasks.discard)

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            while True:
                request_line = await reader.readline()
                if not request_line:
                    return
                parts = request_line.decode("latin-1").strip().split()
                if len(parts) < 2:
                    return
                method = parts[0].upper()
                raw_path = parts[1]
                path = raw_path.split("?", 1)[0]

                headers: dict[str, str] = {}
                while True:
                    header_line = await reader.readline()
                    if not header_line or header_line in (b"\r\n", b"\n"):
                        break
                    decoded = header_line.decode("latin-1").strip()
                    if ":" in decoded:
                        name, value = decoded.split(":", 1)
                        headers[name.strip().lower()] = value.strip()

                transfer_encoding = headers.get("transfer-encoding", "").lower()
                if "chunked" in transfer_encoding:
                    raw_bytes = await _read_chunked_body(reader)
                else:
                    content_length = int(headers.get("content-length", "0") or "0")
                    raw_bytes = (
                        await reader.readexactly(content_length) if content_length > 0 else b""
                    )

                if method == "POST" and path == "/v1/messages/count_tokens":
                    payload = json.dumps({"input_tokens": 10}, separators=(",", ":")).encode(
                        "utf-8"
                    )
                    await self._send_json(writer, 200, payload, keep_alive=False)
                    return

                if method == "POST" and path in ("/v1/messages", "/messages"):
                    raw_body = raw_bytes.decode("utf-8", "replace")
                    body: dict[str, Any] = {}
                    if raw_body.strip():
                        with contextlib.suppress(json.JSONDecodeError):
                            parsed = json.loads(raw_body)
                            if isinstance(parsed, dict):
                                body = parsed

                    auxiliary = is_auxiliary_request(body)
                    recorded = RecordedAnthropicRequest(
                        index=len(self._requests),
                        method=method,
                        path=path,
                        headers=headers,
                        raw_body=raw_body,
                        body=body,
                        is_auxiliary=auxiliary,
                    )
                    async with self._condition:
                        self._requests.append(recorded)
                        self._condition.notify_all()

                    if auxiliary and not self._handle_auxiliary:
                        step: FakeAnthropicStep = FakeAnthropicTextStep(
                            text=f"FAKE_CLAUDE_AUX_{recorded.index}",
                            input_tokens=16,
                            output_tokens=4,
                        )
                    else:
                        maybe = self._handler(recorded)
                        step = await maybe if asyncio.iscoroutine(maybe) else maybe  # type: ignore[misc]

                    await self._send_messages_response(writer, recorded, step)
                    return

                not_found = json.dumps(
                    {"error": "not_found", "path": path},
                    separators=(",", ":"),
                ).encode("utf-8")
                await self._send_json(writer, 404, not_found, keep_alive=False)
                return
        except (asyncio.CancelledError, asyncio.IncompleteReadError):
            return
        except (BrokenPipeError, ConnectionResetError, OSError):
            return
        finally:
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()

    async def _send_json(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        payload: bytes,
        *,
        keep_alive: bool = False,
    ) -> None:
        conn = "keep-alive" if keep_alive else "close"
        head = (
            f"HTTP/1.1 {status} {_http_reason(status)}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(payload)}\r\n"
            f"Connection: {conn}\r\n"
            "\r\n"
        ).encode("latin-1")
        writer.write(head + payload)
        await writer.drain()

    async def _send_messages_response(
        self,
        writer: asyncio.StreamWriter,
        recorded: RecordedAnthropicRequest,
        step: FakeAnthropicStep,
    ) -> None:
        if isinstance(step, FakeAnthropicErrorStep):
            payload = json.dumps(
                {
                    "type": "error",
                    "error": {
                        "type": step.error_type,
                        "message": step.message,
                    },
                },
                separators=(",", ":"),
            ).encode("utf-8")
            await self._send_json(writer, step.status_code, payload, keep_alive=False)
            return

        if step.on_request_seen is not None:
            step.on_request_seen.set()
        if step.hold_before_start is not None:
            await step.hold_before_start.wait()

        self._message_counter += 1
        message_id = f"msg_fake_{self._message_counter}"
        req_model = recorded.body.get("model")
        model = req_model if isinstance(req_model, str) and req_model else self._model_id
        streaming = recorded.body.get("stream") is not False

        if not streaming:
            content: list[dict[str, Any]] = []
            if isinstance(step, FakeAnthropicTextStep):
                if step.thinking:
                    content.append(
                        {"type": "thinking", "thinking": step.thinking, "signature": "sig_fake"}
                    )
                content.append({"type": "text", "text": step.text})
                stop_reason = "end_turn"
            else:
                if step.text:
                    content.append({"type": "text", "text": step.text})
                tool_use_id = step.tool_use_id or f"toolu_fake_{recorded.index + 1}"
                content.append(
                    {
                        "type": "tool_use",
                        "id": tool_use_id,
                        "name": step.name,
                        "input": step.tool_input,
                    }
                )
                stop_reason = "tool_use"

            payload = json.dumps(
                {
                    "id": message_id,
                    "type": "message",
                    "role": "assistant",
                    "model": model,
                    "content": content,
                    "stop_reason": stop_reason,
                    "stop_sequence": None,
                    "usage": {
                        "input_tokens": step.input_tokens,
                        "output_tokens": step.output_tokens,
                        "cache_read_input_tokens": step.cache_read_tokens,
                        "cache_creation_input_tokens": step.cache_write_tokens,
                    },
                },
                separators=(",", ":"),
            ).encode("utf-8")
            await self._send_json(writer, 200, payload, keep_alive=False)
            return

        head = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/event-stream\r\n"
            "Cache-Control: no-cache\r\n"
            "Transfer-Encoding: chunked\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("latin-1")
        writer.write(head)
        await writer.drain()

        async def _write_event(event_name: str, payload: dict[str, Any]) -> None:
            writer.write(_format_http_chunk(_format_sse_event(event_name, payload)))
            await writer.drain()

        await _write_event(
            "message_start",
            {
                "type": "message_start",
                "message": {
                    "id": message_id,
                    "type": "message",
                    "role": "assistant",
                    "model": model,
                    "content": [],
                    "stop_reason": None,
                    "stop_sequence": None,
                    "usage": {
                        "input_tokens": step.input_tokens,
                        "output_tokens": 0,
                        "cache_read_input_tokens": step.cache_read_tokens,
                        "cache_creation_input_tokens": step.cache_write_tokens,
                    },
                },
            },
        )

        block_index = 0
        if isinstance(step, FakeAnthropicTextStep):
            if step.thinking:
                await _write_event(
                    "content_block_start",
                    {
                        "type": "content_block_start",
                        "index": block_index,
                        "content_block": {"type": "thinking", "thinking": ""},
                    },
                )
                await _write_event(
                    "content_block_delta",
                    {
                        "type": "content_block_delta",
                        "index": block_index,
                        "delta": {"type": "thinking_delta", "thinking": step.thinking},
                    },
                )
                await _write_event(
                    "content_block_delta",
                    {
                        "type": "content_block_delta",
                        "index": block_index,
                        "delta": {"type": "signature_delta", "signature": "sig_fake"},
                    },
                )
                await _write_event(
                    "content_block_stop",
                    {"type": "content_block_stop", "index": block_index},
                )
                block_index += 1

            await _write_event(
                "content_block_start",
                {
                    "type": "content_block_start",
                    "index": block_index,
                    "content_block": {"type": "text", "text": ""},
                },
            )
            mid_gate = step.hold_mid_stream or step.delay_event
            if mid_gate is not None and len(step.text) > 1:
                mid = max(1, len(step.text) // 2)
                chunks = [step.text[:mid], step.text[mid:]]
            else:
                chunks = [step.text]
            for idx, chunk in enumerate(chunks):
                await _write_event(
                    "content_block_delta",
                    {
                        "type": "content_block_delta",
                        "index": block_index,
                        "delta": {"type": "text_delta", "text": chunk},
                    },
                )
                if idx == 0 and mid_gate is not None:
                    if step.on_mid_stream is not None:
                        step.on_mid_stream.set()
                    await mid_gate.wait()
            await _write_event(
                "content_block_stop",
                {"type": "content_block_stop", "index": block_index},
            )
            await _write_event(
                "message_delta",
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                    "usage": {"output_tokens": step.output_tokens},
                },
            )
        else:
            if step.text:
                await _write_event(
                    "content_block_start",
                    {
                        "type": "content_block_start",
                        "index": block_index,
                        "content_block": {"type": "text", "text": ""},
                    },
                )
                await _write_event(
                    "content_block_delta",
                    {
                        "type": "content_block_delta",
                        "index": block_index,
                        "delta": {"type": "text_delta", "text": step.text},
                    },
                )
                await _write_event(
                    "content_block_stop",
                    {"type": "content_block_stop", "index": block_index},
                )
                block_index += 1

            tool_use_id = step.tool_use_id or f"toolu_fake_{recorded.index + 1}"
            input_json = json.dumps(step.tool_input, separators=(",", ":"))
            await _write_event(
                "content_block_start",
                {
                    "type": "content_block_start",
                    "index": block_index,
                    "content_block": {
                        "type": "tool_use",
                        "id": tool_use_id,
                        "name": step.name,
                        "input": {},
                    },
                },
            )
            await _write_event(
                "content_block_delta",
                {
                    "type": "content_block_delta",
                    "index": block_index,
                    "delta": {"type": "input_json_delta", "partial_json": input_json},
                },
            )
            await _write_event(
                "content_block_stop",
                {"type": "content_block_stop", "index": block_index},
            )
            await _write_event(
                "message_delta",
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "tool_use", "stop_sequence": None},
                    "usage": {"output_tokens": step.output_tokens},
                },
            )

        await _write_event("message_stop", {"type": "message_stop"})
        writer.write(b"0\r\n\r\n")
        await writer.drain()


__all__ = [
    "DEFAULT_CLAUDE_BIN",
    "DEFAULT_CLAUDE_MODEL",
    "FALLBACK_CLAUDE_BIN",
    "FakeAnthropicErrorStep",
    "FakeAnthropicHandler",
    "FakeAnthropicServer",
    "FakeAnthropicStep",
    "FakeAnthropicTextStep",
    "FakeAnthropicToolUseStep",
    "RecordedAnthropicRequest",
    "claude_gateway_env",
    "extract_tool_results",
    "is_auxiliary_request",
    "resolve_claude_bin",
]
