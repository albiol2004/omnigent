"""Deterministic loopback OpenAI Chat Completions SSE server (ZERO sleeps).

Used by M2 real-OpenCode integration tests (``opencode v2.0.20`` via
``omg-harnessd``) so every turn, tool call, streaming barrier, cancellation,
and policy-denial assertion runs completely locally with zero external network
calls and zero sleeps.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_OPENCODE_BIN = Path("/home/coder/.local/bin/opencode")
TITLE_GENERATOR_MARKER = "You are a title generator"


def resolve_opencode_bin() -> Path:
    """Resolve the real ``opencode`` CLI executable path."""
    override = os.environ.get("OMNIGENT_OPENCODE_PATH", "").strip()
    if override:
        path = Path(override)
        if path.is_file() and os.access(path, os.X_OK):
            return path
        raise FileNotFoundError(f"Configured OMNIGENT_OPENCODE_PATH is not executable: {path}")
    which = shutil.which("opencode")
    if which:
        return Path(which)
    if DEFAULT_OPENCODE_BIN.is_file() and os.access(DEFAULT_OPENCODE_BIN, os.X_OK):
        return DEFAULT_OPENCODE_BIN
    raise FileNotFoundError(f"Real opencode CLI not found on PATH or at {DEFAULT_OPENCODE_BIN}")


def is_title_generator_request(raw_body: str) -> bool:
    """Return whether *raw_body* is OpenCode's background title-generator prompt."""
    return TITLE_GENERATOR_MARKER in raw_body


def opencode_gateway_env(
    base_url: str,
    *,
    opencode_path: Path | str | None = None,
    api_key: str = "fake-local-key",
    provider_id: str = "fake",
    provider_name: str = "Fake Local OpenAI",
    model: str = "fake-model",
) -> dict[str, str]:
    """Return the exact ``session.open`` env keys consumed by ``launch.ts``."""
    resolved_bin = str(opencode_path) if opencode_path is not None else str(resolve_opencode_bin())
    return {
        "OMNIGENT_OPENCODE_PATH": resolved_bin,
        "OMNIGENT_OPENCODE_BASE_URL": base_url,
        "OMNIGENT_OPENCODE_API_KEY": api_key,
        "OMNIGENT_OPENCODE_PROVIDER_ID": provider_id,
        "OMNIGENT_OPENCODE_PROVIDER_NAME": provider_name,
        "OMNIGENT_OPENCODE_MODEL": model,
    }


@dataclass(frozen=True)
class FakeOpenAiToolCall:
    """One OpenAI Chat Completions function tool call."""

    id: str
    name: str
    arguments: str | dict[str, Any]

    def arguments_json(self) -> str:
        if isinstance(self.arguments, str):
            return self.arguments
        return json.dumps(self.arguments, separators=(",", ":"))


@dataclass(frozen=True)
class FakeOpenAiTextResponse:
    """Deterministic assistant text reply (optionally event-barrier gated)."""

    text: str
    reasoning: str | None = None
    prompt_tokens: int = 10
    completion_tokens: int = 5
    hold_before_start: asyncio.Event | None = None
    hold_mid_stream: asyncio.Event | None = None
    on_request_seen: asyncio.Event | None = None
    on_mid_stream: asyncio.Event | None = None
    kind: str = field(default="text", init=False)


@dataclass(frozen=True)
class FakeOpenAiToolCallResponse:
    """Deterministic function tool-call reply (optionally event-barrier gated)."""

    tool_calls: tuple[FakeOpenAiToolCall, ...]
    text: str | None = None
    prompt_tokens: int = 10
    completion_tokens: int = 5
    hold_before_start: asyncio.Event | None = None
    on_request_seen: asyncio.Event | None = None
    kind: str = field(default="tool_call", init=False)


FakeOpenAiResponse = FakeOpenAiTextResponse | FakeOpenAiToolCallResponse


@dataclass(frozen=True)
class RecordedOpenAiRequest:
    """Captured HTTP request sent to the fake OpenAI server."""

    index: int
    method: str
    path: str
    headers: dict[str, str]
    raw_body: str
    body: dict[str, Any]
    is_title_generator: bool


FakeOpenAiHandler = Callable[
    [RecordedOpenAiRequest],
    FakeOpenAiResponse | Awaitable[FakeOpenAiResponse],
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
            # Consume optional trailing headers until blank line.
            while True:
                trailer = await reader.readline()
                if not trailer or trailer in (b"\r\n", b"\n"):
                    break
            break
        data = await reader.readexactly(size)
        chunks.append(data)
        crlf = await reader.readexactly(2)
        del crlf
    return b"".join(chunks)


def _format_sse(payload: dict[str, Any]) -> bytes:
    return f"data: {json.dumps(payload, separators=(',', ':'))}\n\n".encode()


def _format_http_chunk(data: bytes) -> bytes:
    return f"{len(data):x}\r\n".encode("ascii") + data + b"\r\n"


class FakeOpenAiServer:
    """In-process ``asyncio`` loopback OpenAI Chat Completions SSE server."""

    def __init__(
        self,
        handler: FakeOpenAiHandler | None = None,
        *,
        model_id: str = "fake-model",
    ) -> None:
        self._handler: FakeOpenAiHandler = handler or (
            lambda _req: FakeOpenAiTextResponse(text="Hello from fake OpenAI backend!")
        )
        self._model_id = model_id
        self._server: asyncio.base_events.Server | None = None
        self._port: int | None = None
        self._requests: list[RecordedOpenAiRequest] = []
        self._condition = asyncio.Condition()
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._next_completion_id = 0

    @property
    def base_url(self) -> str:
        if self._port is None:
            raise RuntimeError("FakeOpenAiServer has not been started")
        return f"http://127.0.0.1:{self._port}/v1"

    @property
    def requests(self) -> list[RecordedOpenAiRequest]:
        """All recorded requests (including background title-generator calls)."""
        return list(self._requests)

    @property
    def non_title_requests(self) -> list[RecordedOpenAiRequest]:
        """All recorded requests excluding OpenCode title-generator calls."""
        return [req for req in self._requests if not req.is_title_generator]

    def set_handler(self, handler: FakeOpenAiHandler) -> None:
        """Replace the active request handler."""
        self._handler = handler

    def reset(self, handler: FakeOpenAiHandler | None = None) -> None:
        """Reset recorded requests and handler between tests sharing this server."""
        self._requests.clear()
        self._handler = handler or (
            lambda _req: FakeOpenAiTextResponse(text="Hello from fake OpenAI backend!")
        )

    async def start(self) -> str:
        """Bind ``127.0.0.1:0`` and return the ``/v1`` base URL."""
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
        """Stop accepting connections and cancel any in-flight SSE streams."""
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
        include_title: bool = False,
        timeout: float = 15.0,
    ) -> list[RecordedOpenAiRequest]:
        """Wait until at least *count* matching requests have been received."""

        async def _wait() -> list[RecordedOpenAiRequest]:
            async with self._condition:
                while True:
                    matching = self._requests if include_title else self.non_title_requests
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
                path = parts[1]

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

                if method == "GET" and path in ("/v1/models", "/models"):
                    payload = json.dumps(
                        {
                            "object": "list",
                            "data": [
                                {
                                    "id": self._model_id,
                                    "object": "model",
                                    "created": 0,
                                    "owned_by": "fake",
                                }
                            ],
                        },
                        separators=(",", ":"),
                    ).encode("utf-8")
                    await self._send_json(writer, 200, payload, keep_alive=False)
                    return

                raw_body = raw_bytes.decode("utf-8", "replace")
                body: dict[str, Any] = {}
                if raw_body.strip():
                    with contextlib.suppress(json.JSONDecodeError):
                        parsed = json.loads(raw_body)
                        if isinstance(parsed, dict):
                            body = parsed

                is_title = is_title_generator_request(raw_body)
                recorded = RecordedOpenAiRequest(
                    index=len(self._requests),
                    method=method,
                    path=path,
                    headers=headers,
                    raw_body=raw_body,
                    body=body,
                    is_title_generator=is_title,
                )
                async with self._condition:
                    self._requests.append(recorded)
                    self._condition.notify_all()

                if method == "POST" and path in ("/v1/chat/completions", "/chat/completions"):
                    if is_title:
                        response: FakeOpenAiResponse = FakeOpenAiTextResponse(
                            text="Fake Session Title",
                            prompt_tokens=1,
                            completion_tokens=1,
                        )
                    else:
                        maybe = self._handler(recorded)
                        response = await maybe if asyncio.iscoroutine(maybe) else maybe  # type: ignore[misc]
                    model = body.get("model")
                    model_name = model if isinstance(model, str) and model else self._model_id
                    stream = body.get("stream") is not False
                    await self._send_chat_completion(writer, model_name, stream, response)
                    return

                not_found = json.dumps(
                    {"error": {"message": f"Unhandled route: {method} {path}"}},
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
        reason = "OK" if status == 200 else "Not Found"
        conn = "keep-alive" if keep_alive else "close"
        head = (
            f"HTTP/1.1 {status} {reason}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(payload)}\r\n"
            f"Connection: {conn}\r\n"
            "\r\n"
        ).encode("latin-1")
        writer.write(head + payload)
        await writer.drain()

    async def _send_chat_completion(
        self,
        writer: asyncio.StreamWriter,
        model: str,
        stream: bool,
        response: FakeOpenAiResponse,
    ) -> None:
        if response.on_request_seen is not None:
            response.on_request_seen.set()
        if response.hold_before_start is not None:
            await response.hold_before_start.wait()

        self._next_completion_id += 1
        completion_id = f"chatcmpl-fake-{self._next_completion_id}"
        created = int(time.time())
        usage = {
            "prompt_tokens": response.prompt_tokens,
            "completion_tokens": response.completion_tokens,
            "total_tokens": response.prompt_tokens + response.completion_tokens,
        }

        if not stream:
            if isinstance(response, FakeOpenAiTextResponse):
                message: dict[str, Any] = {
                    "role": "assistant",
                    "content": response.text,
                }
                if response.reasoning is not None:
                    message["reasoning_content"] = response.reasoning
                finish_reason = "stop"
            else:
                message = {
                    "role": "assistant",
                    "content": response.text,
                    "tool_calls": [
                        {
                            "id": tc.id,
                            "type": "function",
                            "function": {
                                "name": tc.name,
                                "arguments": tc.arguments_json(),
                            },
                        }
                        for tc in response.tool_calls
                    ],
                }
                finish_reason = "tool_calls"
            payload = json.dumps(
                {
                    "id": completion_id,
                    "object": "chat.completion",
                    "created": created,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "message": message,
                            "finish_reason": finish_reason,
                        }
                    ],
                    "usage": usage,
                },
                separators=(",", ":"),
            ).encode("utf-8")
            await self._send_json(writer, 200, payload, keep_alive=False)
            return

        head = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/event-stream; charset=utf-8\r\n"
            "Cache-Control: no-cache\r\n"
            "Transfer-Encoding: chunked\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("latin-1")
        writer.write(head)
        await writer.drain()

        async def _write_sse(payload: dict[str, Any]) -> None:
            writer.write(_format_http_chunk(_format_sse(payload)))
            await writer.drain()

        if isinstance(response, FakeOpenAiTextResponse):
            if response.reasoning:
                await _write_sse(
                    {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "role": "assistant",
                                    "reasoning_content": response.reasoning,
                                },
                                "finish_reason": None,
                            }
                        ],
                    }
                )
            mid = max(1, len(response.text) // 2)
            chunks = (
                [response.text[:mid], response.text[mid:]]
                if len(response.text) > 1
                else [response.text]
            )
            for idx, chunk in enumerate(chunks):
                delta: dict[str, Any] = {"content": chunk}
                if idx == 0 and not response.reasoning:
                    delta["role"] = "assistant"
                await _write_sse(
                    {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model,
                        "choices": [
                            {
                                "index": 0,
                                "delta": delta,
                                "finish_reason": None,
                            }
                        ],
                    }
                )
                if idx == 0 and response.hold_mid_stream is not None:
                    if response.on_mid_stream is not None:
                        response.on_mid_stream.set()
                    await response.hold_mid_stream.wait()

            await _write_sse(
                {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                    "usage": usage,
                }
            )
        else:
            if response.text:
                await _write_sse(
                    {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model,
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"role": "assistant", "content": response.text},
                                "finish_reason": None,
                            }
                        ],
                    }
                )
            for idx, tc in enumerate(response.tool_calls):
                delta = {
                    "tool_calls": [
                        {
                            "index": idx,
                            "id": tc.id,
                            "type": "function",
                            "function": {
                                "name": tc.name,
                                "arguments": tc.arguments_json(),
                            },
                        }
                    ]
                }
                if idx == 0 and not response.text:
                    delta["role"] = "assistant"
                await _write_sse(
                    {
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model,
                        "choices": [
                            {
                                "index": 0,
                                "delta": delta,
                                "finish_reason": None,
                            }
                        ],
                    }
                )
            await _write_sse(
                {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
                    "usage": usage,
                }
            )

        writer.write(_format_http_chunk(b"data: [DONE]\n\n"))
        writer.write(b"0\r\n\r\n")
        await writer.drain()


__all__ = [
    "DEFAULT_OPENCODE_BIN",
    "TITLE_GENERATOR_MARKER",
    "FakeOpenAiHandler",
    "FakeOpenAiResponse",
    "FakeOpenAiServer",
    "FakeOpenAiTextResponse",
    "FakeOpenAiToolCall",
    "FakeOpenAiToolCallResponse",
    "RecordedOpenAiRequest",
    "is_title_generator_request",
    "opencode_gateway_env",
    "resolve_opencode_bin",
]
