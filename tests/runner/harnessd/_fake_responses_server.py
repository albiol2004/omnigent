"""Deterministic loopback OpenAI Responses API SSE server (ZERO sleeps).

Mirrors ``ts/harnessd/test/codex/fake-responses-server.ts`` for real
``codex app-server`` integration tests (verified against codex 0.167.0 and
0.179.0) with zero external network access and event-driven async barriers.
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

DEFAULT_CODEX_BIN = Path("/home/coder/.local/bin/codex")
FALLBACK_CODEX_BIN = Path("/usr/bin/codex")


def resolve_codex_bin() -> Path:
    """Resolve the real ``codex`` CLI executable path."""
    override = os.environ.get("OMNIGENT_CODEX_PATH", "").strip()
    if override:
        path = Path(override)
        if path.is_file() and os.access(path, os.X_OK):
            return path
        raise FileNotFoundError(f"Configured OMNIGENT_CODEX_PATH is not executable: {path}")
    if DEFAULT_CODEX_BIN.is_file() and os.access(DEFAULT_CODEX_BIN, os.X_OK):
        return DEFAULT_CODEX_BIN
    which = shutil.which("codex")
    if which:
        return Path(which)
    if FALLBACK_CODEX_BIN.is_file() and os.access(FALLBACK_CODEX_BIN, os.X_OK):
        return FALLBACK_CODEX_BIN
    raise FileNotFoundError(
        f"Real codex CLI not found at {DEFAULT_CODEX_BIN}, on PATH, or at {FALLBACK_CODEX_BIN}"
    )


def codex_gateway_env(
    base_url: str,
    *,
    codex_path: Path | str | None = None,
    account_home: Path | str | None = None,
    api_key: str = "test-local-key",
    model_provider: str = "omnigent_gateway",
    model: str | None = "gpt-fake-codex",
    approval_policy: str = "on-request",
    sandbox_mode: str = "workspace-write",
) -> dict[str, str]:
    """Return ``session.open`` env keys consumed by Codex ``launch.ts`` and ``v2_router.py``."""
    resolved_bin = str(codex_path) if codex_path is not None else str(resolve_codex_bin())
    env: dict[str, str] = {
        "OMNIGENT_CODEX_PATH": resolved_bin,
        "OMNIGENT_CODEX_GATEWAY_URL": base_url,
        "OMNIGENT_CODEX_GATEWAY_API_KEY": api_key,
        "OMNIGENT_CODEX_MODEL_PROVIDER": model_provider,
        "OMNIGENT_CODEX_APPROVAL_POLICY": approval_policy,
        "OMNIGENT_CODEX_SANDBOX_MODE": sandbox_mode,
    }
    if model:
        env["OMNIGENT_CODEX_MODEL"] = model
    if account_home is not None:
        isolated = str(account_home)
        env["OMNIGENT_CODEX_ACCOUNT_HOME"] = isolated
        env["CODEX_HOME"] = isolated
    return env


def extract_function_call_outputs(requests: list[RecordedResponsesRequest]) -> list[str]:
    """Collect all ``function_call_output`` strings sent back to the model."""
    outputs: list[str] = []
    for req in requests:
        inputs = req.body.get("input")
        if not isinstance(inputs, list):
            continue
        for item in inputs:
            if isinstance(item, dict) and item.get("type") == "function_call_output":
                outputs.append(str(item.get("output", "")))
    return outputs


@dataclass(frozen=True)
class FakeResponsesTextStep:
    """Deterministic assistant text reply over Responses API SSE."""

    text: str
    input_tokens: int = 42
    output_tokens: int = 11
    cached_tokens: int = 0
    reasoning_tokens: int = 0
    hold_before_start: asyncio.Event | None = None
    hold_mid_stream: asyncio.Event | None = None
    on_request_seen: asyncio.Event | None = None
    on_mid_stream: asyncio.Event | None = None
    kind: str = field(default="text", init=False)


@dataclass(frozen=True)
class FakeResponsesFunctionCallStep:
    """Deterministic function-call reply (e.g. ``exec_command`` / ``shell``)."""

    name: str = "exec_command"
    arguments: str | dict[str, Any] = "{}"
    call_id: str | None = None
    input_tokens: int = 40
    output_tokens: int = 12
    cached_tokens: int = 0
    reasoning_tokens: int = 0
    hold_before_start: asyncio.Event | None = None
    on_request_seen: asyncio.Event | None = None
    kind: str = field(default="function_call", init=False)

    def arguments_json(self) -> str:
        if isinstance(self.arguments, str):
            return self.arguments
        return json.dumps(self.arguments, separators=(",", ":"))


FakeResponsesStep = FakeResponsesTextStep | FakeResponsesFunctionCallStep


@dataclass(frozen=True)
class RecordedResponsesRequest:
    """Captured HTTP request sent to the fake Responses API server."""

    index: int
    method: str
    path: str
    headers: dict[str, str]
    raw_body: str
    body: dict[str, Any]


FakeResponsesHandler = Callable[
    [RecordedResponsesRequest],
    FakeResponsesStep | Awaitable[FakeResponsesStep],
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


class FakeResponsesServer:
    """In-process ``asyncio`` loopback OpenAI Responses API SSE server."""

    def __init__(
        self,
        handler: FakeResponsesHandler | None = None,
        *,
        model_id: str = "gpt-fake-codex",
    ) -> None:
        self._model_id = model_id
        self._handler: FakeResponsesHandler = handler or (
            lambda _req: FakeResponsesTextStep(text="Hello from fake Codex Responses API!")
        )
        self._server: asyncio.base_events.Server | None = None
        self._port: int | None = None
        self._requests: list[RecordedResponsesRequest] = []
        self._condition = asyncio.Condition()
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._response_counter = 0

    @property
    def base_url(self) -> str:
        if self._port is None:
            raise RuntimeError("FakeResponsesServer has not been started")
        return f"http://127.0.0.1:{self._port}/v1"

    @property
    def port(self) -> int:
        if self._port is None:
            raise RuntimeError("FakeResponsesServer has not been started")
        return self._port

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def requests(self) -> list[RecordedResponsesRequest]:
        """All recorded ``POST /v1/responses`` requests in arrival order."""
        return list(self._requests)

    def set_handler(self, handler: FakeResponsesHandler) -> None:
        """Replace the active request handler."""
        self._handler = handler

    def reset_requests(self) -> None:
        """Clear recorded requests while keeping the current handler."""
        self._requests.clear()

    def reset(self, handler: FakeResponsesHandler | None = None) -> None:
        """Clear recorded requests and reset handler for module-scoped reuse."""
        self._requests.clear()
        self._response_counter = 0
        self._handler = handler or (
            lambda _req: FakeResponsesTextStep(text="Hello from fake Codex Responses API!")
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
        timeout: float = 15.0,
    ) -> list[RecordedResponsesRequest]:
        """Wait until at least *count* ``POST /v1/responses`` requests arrive."""

        async def _wait() -> list[RecordedResponsesRequest]:
            async with self._condition:
                while len(self._requests) < count:
                    await self._condition.wait()
                return list(self._requests)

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

                if method == "GET" and path in ("/v1/models", "/models"):
                    payload = json.dumps(
                        {
                            "object": "list",
                            "data": [
                                {
                                    "id": self._model_id,
                                    "object": "model",
                                    "created": 1_700_000_000,
                                    "owned_by": "omnigent-test",
                                    "slug": self._model_id,
                                    "display_name": self._model_id,
                                    "supported_reasoning_levels": [
                                        {"effort": "medium", "description": "Medium"}
                                    ],
                                    "default_reasoning_level": "medium",
                                    "input_modalities": ["text"],
                                    "supports_reasoning_summaries": False,
                                    "support_verbosity": False,
                                    "apply_patch_tool_type": "freeform",
                                    "shell_type": "shell_command",
                                    "visibility": "list",
                                    "context_window": 128000,
                                }
                            ],
                        },
                        separators=(",", ":"),
                    ).encode("utf-8")
                    await self._send_json(writer, 200, payload, keep_alive=False)
                    return

                if method == "POST" and path in ("/v1/responses", "/responses"):
                    raw_body = raw_bytes.decode("utf-8", "replace")
                    body: dict[str, Any] = {}
                    if raw_body.strip():
                        with contextlib.suppress(json.JSONDecodeError):
                            parsed = json.loads(raw_body)
                            if isinstance(parsed, dict):
                                body = parsed

                    recorded = RecordedResponsesRequest(
                        index=len(self._requests),
                        method=method,
                        path=path,
                        headers=headers,
                        raw_body=raw_body,
                        body=body,
                    )
                    async with self._condition:
                        self._requests.append(recorded)
                        self._condition.notify_all()

                    maybe = self._handler(recorded)
                    step = await maybe if asyncio.iscoroutine(maybe) else maybe  # type: ignore[misc]
                    await self._send_responses_sse(writer, recorded.index, step)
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

    async def _send_responses_sse(
        self,
        writer: asyncio.StreamWriter,
        req_index: int,
        step: FakeResponsesStep,
    ) -> None:
        if step.on_request_seen is not None:
            step.on_request_seen.set()
        if step.hold_before_start is not None:
            await step.hold_before_start.wait()

        self._response_counter += 1
        response_id = f"resp_{self._response_counter}"
        item_id = f"item_{req_index + 1}"
        usage = {
            "input_tokens": step.input_tokens,
            "input_tokens_details": {"cached_tokens": step.cached_tokens},
            "output_tokens": step.output_tokens,
            "output_tokens_details": {"reasoning_tokens": step.reasoning_tokens},
            "total_tokens": step.input_tokens + step.output_tokens,
        }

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
            "response.created",
            {
                "type": "response.created",
                "response": {
                    "id": response_id,
                    "object": "response",
                    "status": "in_progress",
                    "model": self._model_id,
                    "output": [],
                },
            },
        )

        if isinstance(step, FakeResponsesFunctionCallStep):
            call_id = step.call_id or f"call_{req_index + 1}"
            args = step.arguments_json()
            item = {
                "id": item_id,
                "type": "function_call",
                "status": "in_progress",
                "call_id": call_id,
                "name": step.name,
                "arguments": "",
            }
            await _write_event(
                "response.output_item.added",
                {"type": "response.output_item.added", "output_index": 0, "item": item},
            )
            await _write_event(
                "response.function_call_arguments.delta",
                {
                    "type": "response.function_call_arguments.delta",
                    "item_id": item_id,
                    "output_index": 0,
                    "delta": args,
                },
            )
            await _write_event(
                "response.function_call_arguments.done",
                {
                    "type": "response.function_call_arguments.done",
                    "item_id": item_id,
                    "output_index": 0,
                    "arguments": args,
                },
            )
            done_item = {**item, "status": "completed", "arguments": args}
            await _write_event(
                "response.output_item.done",
                {"type": "response.output_item.done", "output_index": 0, "item": done_item},
            )
        else:
            text = step.text
            item = {
                "id": item_id,
                "type": "message",
                "status": "in_progress",
                "role": "assistant",
                "content": [],
            }
            await _write_event(
                "response.output_item.added",
                {"type": "response.output_item.added", "output_index": 0, "item": item},
            )
            await _write_event(
                "response.content_part.added",
                {
                    "type": "response.content_part.added",
                    "item_id": item_id,
                    "output_index": 0,
                    "content_index": 0,
                    "part": {"type": "output_text", "text": "", "annotations": []},
                },
            )
            if step.hold_mid_stream is not None and len(text) > 1:
                mid = max(1, len(text) // 2)
                chunks = [text[:mid], text[mid:]]
            else:
                chunks = [text]
            for idx, chunk in enumerate(chunks):
                await _write_event(
                    "response.output_text.delta",
                    {
                        "type": "response.output_text.delta",
                        "item_id": item_id,
                        "output_index": 0,
                        "content_index": 0,
                        "delta": chunk,
                    },
                )
                if idx == 0 and step.hold_mid_stream is not None:
                    if step.on_mid_stream is not None:
                        step.on_mid_stream.set()
                    await step.hold_mid_stream.wait()
            await _write_event(
                "response.output_text.done",
                {
                    "type": "response.output_text.done",
                    "item_id": item_id,
                    "output_index": 0,
                    "content_index": 0,
                    "text": text,
                },
            )
            done_item = {
                **item,
                "status": "completed",
                "content": [{"type": "output_text", "text": text, "annotations": []}],
            }
            await _write_event(
                "response.output_item.done",
                {"type": "response.output_item.done", "output_index": 0, "item": done_item},
            )

        await _write_event(
            "response.completed",
            {
                "type": "response.completed",
                "response": {
                    "id": response_id,
                    "object": "response",
                    "status": "completed",
                    "model": self._model_id,
                    "output": [done_item],
                    "usage": usage,
                },
            },
        )
        writer.write(b"0\r\n\r\n")
        await writer.drain()


__all__ = [
    "DEFAULT_CODEX_BIN",
    "FALLBACK_CODEX_BIN",
    "FakeResponsesFunctionCallStep",
    "FakeResponsesHandler",
    "FakeResponsesServer",
    "FakeResponsesStep",
    "FakeResponsesTextStep",
    "RecordedResponsesRequest",
    "codex_gateway_env",
    "extract_function_call_outputs",
    "resolve_codex_bin",
]
