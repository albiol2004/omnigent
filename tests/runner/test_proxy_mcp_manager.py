"""Unit tests for :class:`ProxyMcpManager`.

Covers:
- ``schemas_for`` short-circuit on empty ``mcp_servers``
- ``schemas_for`` happy path: JSON-RPC response → ``McpSchemasResult``
- ``inputSchema`` normalization (None, missing-properties)
- ``schemas_for`` soft errors: HTTP 500 and RPC error body → ``failures`` dict
- ``call_tool`` happy path: text content extracted from result
- ``call_tool`` isError=True → JSON error string (not raised)
- ``call_tool`` -32000 RPC error → JSON error string (soft error, not raised)
- ``call_tool`` non-32000 RPC error → raises RuntimeError
- ``call_tool`` network failure → raises RuntimeError
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
from dataclasses import dataclass
from typing import Any

import httpx
import pytest

from omnigent.runner import mcp_execution_registry as mcp_execution_registry_mod
from omnigent.runner import pending_approvals, proxy_mcp_manager
from omnigent.runner.mcp_execution_registry import (
    MCP_OPERATION_ID_PARAM,
    RUNNER_MCP_EXECUTION_DETACHED_CODE,
    McpExecutionRegistry,
    McpExecutionResult,
)
from omnigent.runner.mcp_manager import McpSchemasResult
from omnigent.runner.proxy_mcp_manager import McpGatewayCircuitBreaker, ProxyMcpManager
from omnigent.runtime.tool_call_deadline import ToolCallDeadline, bind_tool_call_deadline
from omnigent.spec.types import AgentSpec, MCPServerConfig
from omnigent.util import http_retry

# ── Helpers ────────────────────────────────────────────────────────────────


@dataclass
class _Call:
    """A single captured HTTP call made through the stub transport.

    :param url: The request URL path, e.g. ``"/v1/sessions/conv_1/mcp"``.
    :param body: The parsed JSON body of the request.
    """

    url: str
    body: dict[str, Any]


class _StubTransport(httpx.AsyncBaseTransport):
    """httpx async transport backed by a list of scripted responses.

    Each call to ``handle_async_request`` pops and returns the next
    response from the queue and records the request in ``calls``.

    :param responses: Pre-scripted :class:`httpx.Response` objects, in
        the order they will be returned.
    """

    def __init__(self, responses: list[httpx.Response]) -> None:
        """Create the stub transport with a list of canned responses.

        :param responses: The responses to return in order.
        """
        self._responses = list(responses)
        self.calls: list[_Call] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        """Return the next scripted response and record the request.

        :param request: The outgoing request.
        :returns: The next response in the queue.
        :raises IndexError: If the queue is exhausted (test setup error).
        """
        body = json.loads(request.content)
        self.calls.append(_Call(url=str(request.url), body=body))
        return self._responses.pop(0)


def _json_resp(data: dict[str, Any], status: int = 200) -> httpx.Response:
    """Build an httpx.Response with a JSON body.

    :param data: The JSON body dict.
    :param status: The HTTP status code; defaults to 200.
    :returns: A :class:`httpx.Response` with the encoded body.
    """
    return httpx.Response(
        status_code=status,
        headers={"Content-Type": "application/json"},
        content=json.dumps(data).encode(),
    )


def _make_spec(*names: str) -> AgentSpec:
    """Build an AgentSpec with one HTTP MCPServerConfig per name.

    :param names: Server names, e.g. ``"github"``, ``"jira"``.
    :returns: :class:`AgentSpec` with ``mcp_servers`` populated.
    """
    return AgentSpec(
        spec_version=1,
        name="test-agent",
        mcp_servers=[
            MCPServerConfig(name=n, transport="http", url=f"http://mcp/{n}") for n in names
        ],
    )


def _empty_spec() -> AgentSpec:
    """Build an AgentSpec with no MCP servers.

    :returns: :class:`AgentSpec` with an empty ``mcp_servers`` list.
    """
    return AgentSpec(spec_version=1, name="test-agent")


def _make_manager(transport: _StubTransport) -> ProxyMcpManager:
    """Build a ProxyMcpManager backed by the stub transport.

    :param transport: The stub transport to use for the httpx client.
    :returns: A :class:`ProxyMcpManager` bound to session ``"conv_test"``.
    """
    client = httpx.AsyncClient(transport=transport, base_url="http://ap-server")
    return ProxyMcpManager(session_id="conv_test", ap_client=client)


def _virtual_clock(monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, float], list[float]]:
    """Make rate-limit waits instant; return the clock and the pauses taken."""
    clock = {"now": 0.0}
    pauses: list[float] = []

    async def pause(seconds: float) -> None:
        pauses.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr(http_retry, "_clock", lambda: clock["now"])
    monkeypatch.setattr(http_retry, "_sleep", pause)
    monkeypatch.setattr(proxy_mcp_manager, "monotonic", lambda: clock["now"])
    return clock, pauses


def _rate_limited() -> httpx.Response:
    return httpx.Response(429, headers={"Retry-After": "2"})


@pytest.mark.asyncio
async def test_call_tool_waits_out_a_rate_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 429 means the server didn't take the call: send it again once the limit allows."""
    _, pauses = _virtual_clock(monkeypatch)
    ok = _json_resp(
        {"jsonrpc": "2.0", "id": 1, "result": {"content": [{"type": "text", "text": "done"}]}}
    )
    transport = _StubTransport([_rate_limited(), ok])

    output = await _make_manager(transport).call_tool(None, "sys_timer_cancel", {"timer_id": "t"})

    assert output == "done"
    assert len(transport.calls) == 2
    assert transport.calls[0].body == transport.calls[1].body
    assert pauses and pauses[0] >= 2


@pytest.mark.asyncio
async def test_call_tool_rate_limited_past_the_budget_says_so(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A limit that outlasts the wait fails with a clear rate-limited error."""
    clock, pauses = _virtual_clock(monkeypatch)
    transport = _StubTransport([_rate_limited() for _ in range(100)])

    with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError, match="rate limiting"):
        await _make_manager(transport).call_tool(None, "sys_timer_cancel", {"timer_id": "t"})

    assert len(transport.calls) == len(pauses) + 1
    assert clock["now"] <= 60
    [record] = [
        r for r in caplog.records if getattr(r, "event_name", None) == "mcp_proxy_call_failed"
    ]
    assert record.attributes["http_status"] == 429
    assert record.attributes["failure_phase"] == "http_status"


@pytest.mark.asyncio
@pytest.mark.parametrize("lost_by", ["detached_response", "transport_error"])
async def test_call_tool_rate_limited_reattach_does_not_say_not_run(
    monkeypatch: pytest.MonkeyPatch, lost_by: str
) -> None:
    """A limit that outlasts a reattach can't vouch for the first send, which may have run."""
    _virtual_clock(monkeypatch)
    sends = 0

    class _LoseThenRateLimit(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal sends
            sends += 1
            if sends > 1:
                return _rate_limited()
            # The first send reaches the server, then its server goes away.
            pending_approvals.notify_server_reconnect()
            if lost_by == "transport_error":
                raise httpx.ReadError("server went away", request=request)
            body = json.loads(request.content)
            return _json_resp(
                {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "error": {"code": RUNNER_MCP_EXECUTION_DETACHED_CODE, "message": "detached"},
                }
            )

    pending_approvals.reset_for_tests()
    try:
        async with httpx.AsyncClient(
            transport=_LoseThenRateLimit(), base_url="http://ap-server"
        ) as client:
            manager = ProxyMcpManager(
                session_id="conv_test", ap_client=client, execution_registry=McpExecutionRegistry()
            )
            with pytest.raises(RuntimeError) as raised:
                await manager.call_tool(None, "sys_os_write", {"content": "x"})
    finally:
        pending_approvals.reset_for_tests()

    assert sends > 2
    assert "wasn't run" not in str(raised.value)
    assert "Try again" not in str(raised.value)


@pytest.mark.asyncio
async def test_schemas_for_waits_out_a_rate_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 429 on tools/list is waited out, so the session keeps its tools."""
    _, pauses = _virtual_clock(monkeypatch)
    listed = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"tools": [{"name": "github__search", "inputSchema": {"type": "object"}}]},
        }
    )
    transport = _StubTransport([_rate_limited(), listed])

    result = await _make_manager(transport).schemas_for(_make_spec("github"))

    assert result.failures == {}
    assert "github__search" in result.tool_names
    assert pauses and pauses[0] >= 2


@pytest.mark.asyncio
async def test_schemas_for_waits_out_a_sustained_limit_once_per_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under a sustained limit, discovery waits one budget in total, then fails open."""
    clock, _ = _virtual_clock(monkeypatch)
    sends: list[str] = []

    class _AlwaysLimited(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            sends.append(request.url.path)
            return _rate_limited()

    spec = AgentSpec(
        spec_version=1,
        name="test-agent",
        mcp_servers=[
            MCPServerConfig(name="github", transport="http", url="http://mcp/github"),
            MCPServerConfig(name="jira", transport="registry"),
            MCPServerConfig(name="tracker", transport="registry"),
        ],
    )
    async with httpx.AsyncClient(
        transport=_AlwaysLimited(), base_url="http://ap-server"
    ) as client:
        result = await ProxyMcpManager(session_id="conv_test", ap_client=client).schemas_for(spec)

    # The session route and both registry services each fail open with their 429.
    assert set(result.failures) == {"proxy", "jira", "tracker"}
    assert result.tool_names == set()
    # One 60 s budget for the pass, not one per service.
    assert clock["now"] <= 60
    # Once it's spent, each remaining service is sent once.
    assert sends[-2:] == ["/v1/mcp/jira", "/v1/mcp/tracker"]


# ── schemas_for ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_schemas_for_empty_spec_returns_empty_without_network() -> None:
    """``schemas_for`` must return empty result without HTTP call when spec has no MCP servers.

    Failure means the proxy hits the network (or crashes) on specs that
    declare no MCP servers — agents without MCP tools should never trigger
    MCP proxy requests.
    """
    transport = _StubTransport([])  # no responses queued — would raise if called
    manager = _make_manager(transport)

    result = await manager.schemas_for(_empty_spec())

    assert result == McpSchemasResult(schemas=[], tool_names=set(), failures={}), (
        "Empty spec must return empty McpSchemasResult without calling the proxy"
    )
    assert transport.calls == [], "No HTTP request should be sent when mcp_servers is empty"


@pytest.mark.asyncio
async def test_schemas_for_happy_path_parses_tools() -> None:
    """``schemas_for`` must parse a JSON-RPC tools/list response into McpSchemasResult.

    Failure means ProxyMcpManager's response parsing is broken — the harness
    would see no tools and never dispatch any MCP tool calls.
    """
    rpc_resp = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "tools": [
                    {
                        "name": "github__search",
                        "description": "Search GitHub",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"query": {"type": "string"}},
                            "required": ["query"],
                        },
                    },
                    {
                        "name": "github__create_issue",
                        "description": "Create an issue",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"title": {"type": "string"}},
                        },
                    },
                ]
            },
        }
    )
    transport = _StubTransport([rpc_resp])
    manager = _make_manager(transport)

    result = await manager.schemas_for(_make_spec("github"))

    assert result.tool_names == {"github__search", "github__create_issue"}, (
        "Both tool names must appear in tool_names set"
    )
    assert result.failures == {}, "No failures expected on a clean response"
    assert len(result.schemas) == 2, "One schema per tool must be returned"

    search_schema = next(s for s in result.schemas if s["name"] == "github__search")
    assert search_schema["type"] == "function"
    assert search_schema["description"] == "Search GitHub"
    assert search_schema["parameters"]["properties"]["query"] == {"type": "string"}, (
        "inputSchema.properties must be forwarded as parameters.properties"
    )

    # Verify the request body was well-formed JSON-RPC 2.0
    assert len(transport.calls) == 1, "Exactly one HTTP call should be made"
    call = transport.calls[0]
    assert call.body["method"] == "tools/list"
    assert call.body["jsonrpc"] == "2.0"
    assert "/v1/sessions/conv_test/mcp" in call.url


@pytest.mark.asyncio
async def test_schemas_for_normalizes_null_input_schema() -> None:
    """A tool with ``inputSchema: null`` must normalize to ``{type: object, properties: {}}``.

    Failure means tools without an inputSchema crash the LLM provider
    call with a missing-properties validation error.
    """
    rpc_resp = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "tools": [{"name": "gh__ping", "description": "Ping", "inputSchema": None}]
            },
        }
    )
    transport = _StubTransport([rpc_resp])
    manager = _make_manager(transport)

    result = await manager.schemas_for(_make_spec("gh"))

    assert result.schemas[0]["parameters"] == {"type": "object", "properties": {}}, (
        "null inputSchema must normalize to object with empty properties"
    )


@pytest.mark.asyncio
async def test_schemas_for_injects_empty_properties_when_missing() -> None:
    """An object inputSchema without ``properties`` must get ``properties: {}`` injected.

    Failure means some LLM providers reject the schema (required key missing)
    for tools that accept no parameters.
    """
    rpc_resp = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "tools": [
                    {
                        "name": "gh__noop",
                        "description": "No-op",
                        "inputSchema": {"type": "object"},
                    }
                ]
            },
        }
    )
    transport = _StubTransport([rpc_resp])
    manager = _make_manager(transport)

    result = await manager.schemas_for(_make_spec("gh"))

    params = result.schemas[0]["parameters"]
    assert params["type"] == "object"
    assert params["properties"] == {}, "Missing properties key must be injected as empty dict"


@pytest.mark.asyncio
async def test_schemas_for_http_error_returns_failure() -> None:
    """An HTTP 500 from the proxy must surface as a failure, not raise.

    Failure means an Omnigent server error crashes the harness instead of surfacing
    as a graceful tool-unavailable message to the LLM.
    """
    transport = _StubTransport([httpx.Response(status_code=500)])
    manager = _make_manager(transport)

    result = await manager.schemas_for(_make_spec("github"))

    assert result.schemas == [], "No schemas on proxy error"
    assert result.tool_names == set(), "No tool names on proxy error"
    assert "proxy" in result.failures, "Error must surface in failures['proxy']"


@pytest.mark.asyncio
async def test_schemas_for_rpc_error_body_returns_failure() -> None:
    """A JSON-RPC error body from the proxy must surface as failures, not raise.

    Failure means RPC protocol errors (e.g. from an MCP pool miss) crash
    the harness instead of returning a graceful empty-tools result.
    """
    rpc_error = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "error": {"code": -32601, "message": "Method not found"},
        }
    )
    transport = _StubTransport([rpc_error])
    manager = _make_manager(transport)

    result = await manager.schemas_for(_make_spec("github"))

    assert result.schemas == []
    assert "proxy" in result.failures
    assert "-32601" in result.failures["proxy"], (
        "Error code must appear in the failure message for diagnostics"
    )
    assert "Method not found" in result.failures["proxy"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rpc_body", "expected_message"),
    [
        ({"jsonrpc": "2.0", "id": 1, "error": []}, "non-object RPC error"),
        ({"jsonrpc": "2.0", "id": 1, "result": []}, "non-object tools/list result"),
    ],
)
async def test_schemas_for_malformed_rpc_objects_return_failure(
    rpc_body: dict[str, Any],
    expected_message: str,
) -> None:
    """Malformed JSON-RPC objects surface as schema failures rather than empty success."""
    transport = _StubTransport([_json_resp(rpc_body)])
    manager = _make_manager(transport)

    result = await manager.schemas_for(_make_spec("github"))

    assert result.schemas == []
    assert result.tool_names == set()
    assert expected_message in result.failures["proxy"]


# ── call_tool ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_call_tool_happy_path_returns_text() -> None:
    """``call_tool`` must extract and return text content from a successful result.

    Failure means MCP tool results are dropped and the LLM sees empty responses,
    breaking the agent's ability to act on tool output.
    """
    rpc_resp = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "content": [
                    {"type": "text", "text": "Found 3 results"},
                    {"type": "text", "text": "Page 1 of 1"},
                ],
                "isError": False,
            },
        }
    )
    transport = _StubTransport([rpc_resp])
    manager = _make_manager(transport)
    spec = _make_spec("github")

    output = await manager.call_tool(spec, "github__search", {"query": "asyncio"})

    assert output == "Found 3 results\nPage 1 of 1", (
        "Multiple text blocks must be joined with newline"
    )
    # Verify the request was well-formed
    call = transport.calls[0]
    assert call.body["method"] == "tools/call"
    assert call.body["params"]["name"] == "github__search"
    assert call.body["params"]["arguments"] == {"query": "asyncio"}


@pytest.mark.asyncio
async def test_call_tool_raises_relay_budget_to_the_servers_own_timeout() -> None:
    """A relayed call to an MCP server with ``timeout: 900`` may run 900 s plus margin."""
    result = {"jsonrpc": "2.0", "id": 1, "result": {"content": [], "isError": False}}
    transport = _StubTransport([_json_resp(result), _json_resp(result)])
    manager = _make_manager(transport)
    spec = AgentSpec(
        spec_version=1,
        name="test-agent",
        mcp_servers=[
            MCPServerConfig(name="slow", transport="stdio", command="slow-mcp", timeout=900),
            MCPServerConfig(name="fast", transport="stdio", command="fast-mcp"),
        ],
    )
    slow = ToolCallDeadline(300, margin=15, limit=7215)
    fast = ToolCallDeadline(300, margin=15, limit=7215)

    with bind_tool_call_deadline(slow):
        await manager.call_tool(spec, "slow__wait", {})
    with bind_tool_call_deadline(fast):
        await manager.call_tool(spec, "fast__wait", {})

    assert slow.seconds == 915
    assert fast.seconds == 300


@pytest.mark.parametrize(
    ("servers", "tool_name", "expected"),
    [
        ([("team", 900), ("team__fast", None)], "team__fast__wait", 300),
        ([("team", None), ("team__slow", 900)], "team__slow__wait", 915),
        ([("team_", 900)], "team___wait", 915),
    ],
)
@pytest.mark.asyncio
async def test_call_tool_takes_the_timeout_of_the_server_routing_picks(
    servers: list[tuple[str, int | None]], tool_name: str, expected: int
) -> None:
    """As in runner routing, the longest ``<server>__`` prefix owns the tool, timeout or not."""
    result = {"jsonrpc": "2.0", "id": 1, "result": {"content": [], "isError": False}}
    manager = _make_manager(_StubTransport([_json_resp(result)]))
    spec = AgentSpec(
        spec_version=1,
        name="test-agent",
        mcp_servers=[
            MCPServerConfig(name=name, transport="stdio", command=f"{name}-mcp", timeout=timeout)
            for name, timeout in servers
        ],
    )
    deadline = ToolCallDeadline(300, margin=15, limit=7215)

    with bind_tool_call_deadline(deadline):
        await manager.call_tool(spec, tool_name, {})

    assert deadline.seconds == expected


@pytest.mark.asyncio
async def test_call_tool_recreates_approval_after_server_reconnect() -> None:
    """A reconnect discards stale requestState and repeats the original call."""
    old_elicitation = "elicit_old_server"
    new_elicitation = "elicit_new_server"

    def _input_required(elicitation_id: str, request_state: str, rpc_id: int) -> httpx.Response:
        return _json_resp(
            {
                "jsonrpc": "2.0",
                "id": rpc_id,
                "result": {
                    "resultType": "input_required",
                    "inputRequests": {
                        elicitation_id: {
                            "method": "elicitation/create",
                            "params": {
                                "message": "Approve shell command?",
                                "requestedSchema": {
                                    "type": "object",
                                    "properties": {"approved": {"type": "boolean"}},
                                    "required": ["approved"],
                                },
                            },
                        }
                    },
                    "requestState": request_state,
                },
            }
        )

    transport = _StubTransport(
        [
            _input_required(old_elicitation, "old-state", 1),
            _input_required(new_elicitation, "new-state", 2),
            _json_resp(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "result": {
                        "content": [{"type": "text", "text": "approval-resumed"}],
                        "isError": False,
                    },
                }
            ),
        ]
    )
    manager = _make_manager(transport)
    pending_approvals.reset_for_tests()
    task = asyncio.create_task(
        manager.call_tool(_make_spec("github"), "sys_os_shell", {"command": "printf ok"})
    )

    async def _wait_until_registered(elicitation_id: str) -> None:
        for _ in range(1000):
            if elicitation_id in pending_approvals._pending:
                return
            await asyncio.sleep(0.001)
        raise AssertionError(f"approval {elicitation_id} was never registered")

    try:
        await _wait_until_registered(old_elicitation)
        assert pending_approvals.notify_server_reconnect() == 1
        await _wait_until_registered(new_elicitation)
        assert pending_approvals.resolve(new_elicitation, approved=True)

        assert await task == "approval-resumed"
    finally:
        if not task.done():
            task.cancel()
        pending_approvals.reset_for_tests()

    assert [call.body["id"] for call in transport.calls] == [1, 2, 3]
    first_params, replay_params, retry_params = [call.body["params"] for call in transport.calls]
    assert replay_params == first_params
    assert "requestState" not in replay_params
    assert retry_params["requestState"] == "new-state"
    assert new_elicitation in retry_params["inputResponses"]
    assert old_elicitation not in retry_params["inputResponses"]


@pytest.mark.asyncio
async def test_call_tool_reattaches_expired_execution_after_server_disconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reconnect wait pins completed work past its normal retention window."""
    clock = 0.0
    monkeypatch.setattr(mcp_execution_registry_mod, "_COMPLETED_TTL_S", 1.0)
    monkeypatch.setattr(mcp_execution_registry_mod, "monotonic", lambda: clock)
    registry = McpExecutionRegistry()

    class _DetachThenSucceedTransport(httpx.AsyncBaseTransport):
        def __init__(self) -> None:
            self.calls: list[_Call] = []
            self.external_invocations = 0

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content)
            self.calls.append(_Call(url=str(request.url), body=body))
            operation_id = body["params"][MCP_OPERATION_ID_PARAM]

            async def _retained_work() -> McpExecutionResult:
                self.external_invocations += 1
                return McpExecutionResult(
                    status_code=200,
                    content={"result": {"output": "retained"}},
                )

            await registry.execute(
                session_id="conv_test",
                operation_id=operation_id,
                step="initial",
                params={"name": "github__deploy", "arguments": {}},
                run=_retained_work,
            )
            if len(self.calls) == 1:
                return _json_resp(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "error": {
                            "code": RUNNER_MCP_EXECUTION_DETACHED_CODE,
                            "message": "Runner MCP execution detached.",
                        },
                    }
                )
            return _json_resp(
                {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {
                        "content": [{"type": "text", "text": "reattached"}],
                        "isError": False,
                    },
                }
            )

    transport = _DetachThenSucceedTransport()
    client = httpx.AsyncClient(transport=transport, base_url="http://ap-server")
    manager = ProxyMcpManager(
        session_id="conv_test",
        ap_client=client,
        execution_registry=registry,
    )
    pending_approvals.reset_for_tests()
    task = asyncio.create_task(manager.call_tool(None, "github__deploy", {}))
    try:
        for _ in range(1000):
            if pending_approvals._server_reconnect_waiters:
                break
            await asyncio.sleep(0.001)
        assert pending_approvals._server_reconnect_waiters
        clock = 2.0
        pending_approvals.notify_server_reconnect()

        assert await task == "reattached"
    finally:
        if not task.done():
            task.cancel()
        await client.aclose()
        pending_approvals.reset_for_tests()

    assert transport.external_invocations == 1
    assert [call.body["id"] for call in transport.calls] == [1, 2]
    first_params, retry_params = [call.body["params"] for call in transport.calls]
    assert retry_params == first_params
    assert first_params[MCP_OPERATION_ID_PARAM].startswith("mcpop_")


@pytest.mark.asyncio
async def test_call_tool_is_error_returns_json_error_string() -> None:
    """``isError=True`` in result must be returned as a JSON error string, not raised.

    Failure means tool-reported errors raise RuntimeError and crash the harness
    instead of surfacing cleanly to the LLM as a tool result.
    """
    rpc_resp = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "content": [{"type": "text", "text": "Repository not found"}],
                "isError": True,
            },
        }
    )
    transport = _StubTransport([rpc_resp])
    manager = _make_manager(transport)

    output = await manager.call_tool(_make_spec("github"), "github__get_repo", {})

    parsed = json.loads(output)
    assert parsed == {"error": "Repository not found"}, (
        "isError=True must yield a JSON error object for the LLM to interpret"
    )


@pytest.mark.asyncio
async def test_call_tool_minus_32000_returns_json_error_not_raises() -> None:
    """RPC code -32000 (tool denial / server error) must return JSON string, not raise.

    Failure means policy denials (which use -32000) crash the harness instead
    of letting the LLM see the denial message.
    """
    rpc_error = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "error": {"code": -32000, "message": "Policy DENIED: push to main blocked"},
        }
    )
    transport = _StubTransport([rpc_error])

    def unexpected_reattach() -> httpx.AsyncClient:
        raise AssertionError("Application errors must not open a reattachment connection")

    async with httpx.AsyncClient(transport=transport, base_url="http://ap-server") as client:
        manager = ProxyMcpManager(
            "conv_test",
            client,
            execution_registry=McpExecutionRegistry(),
            reattach_client_factory=unexpected_reattach,
        )
        output = await manager.call_tool(_make_spec("github"), "github__push", {})
    assert len(transport.calls) == 1

    parsed = json.loads(output)
    assert parsed == {"error": "Policy DENIED: push to main blocked"}, (
        "-32000 must be returned as a soft JSON error, not raised"
    )


@pytest.mark.asyncio
async def test_call_tool_non_32000_rpc_error_raises() -> None:
    """An unexpected RPC error code (not -32000) must raise RuntimeError.

    Failure means protocol errors (invalid request, parse error) are silently
    swallowed and the LLM never learns the tool call failed.
    """
    rpc_error = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "error": {"code": -32600, "message": "Invalid Request"},
        }
    )
    transport = _StubTransport([rpc_error])
    manager = _make_manager(transport)

    with pytest.raises(RuntimeError, match="-32600"):
        await manager.call_tool(_make_spec("github"), "github__search", {})


@pytest.mark.asyncio
async def test_call_tool_non_object_rpc_error_raises_precise_error() -> None:
    """A malformed JSON-RPC error remains fail-closed with a precise diagnostic."""
    transport = _StubTransport([_json_resp({"jsonrpc": "2.0", "id": 1, "error": []})])
    manager = _make_manager(transport)

    with pytest.raises(RuntimeError, match="non-object RPC error"):
        await manager.call_tool(_make_spec("github"), "github__search", {})


@pytest.mark.asyncio
async def test_call_tool_network_error_raises() -> None:
    """A network failure must raise RuntimeError containing the tool name and session.

    Failure means network errors are swallowed, leaving the harness
    in an undefined state with no feedback about the failed call.
    """

    class _FailingTransport(httpx.AsyncBaseTransport):
        """Transport that always raises a connection error."""

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            """Simulate a network failure.

            :param request: Ignored.
            :raises httpx.ConnectError: Always.
            """
            raise httpx.ConnectError("connection refused")

    client = httpx.AsyncClient(transport=_FailingTransport(), base_url="http://ap")
    manager = ProxyMcpManager(session_id="conv_test", ap_client=client)

    with pytest.raises(RuntimeError) as exc_info:
        await manager.call_tool(_make_spec("github"), "github__search", {})

    error_msg = str(exc_info.value)
    assert "github__search" in error_msg, "Tool name must appear in the error message"
    assert "conv_test" in error_msg, "Session id must appear in the error message"


@pytest.mark.asyncio
@pytest.mark.parametrize("request_id", ["00000000-0000-4000-8000-000000000001", "private-header"])
async def test_call_tool_http_failure_keeps_operation_evidence_without_replaying(
    caplog: pytest.LogCaptureFixture, request_id: str
) -> None:
    response = httpx.Response(
        504,
        text="private-response-body",
        headers={"x-request-id": request_id, "authorization": "private-credential"},
    )
    transport = _StubTransport([response])
    manager = _make_manager(transport)

    with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError, match="504"):
        await manager.call_tool(None, "sys_os_shell", {"command": "private-shell-command"})

    assert len(transport.calls) == 1
    [record] = [
        r for r in caplog.records if getattr(r, "event_name", None) == "mcp_proxy_call_failed"
    ]
    attrs = record.attributes
    assert attrs["operation_id"] == transport.calls[0].body["params"][MCP_OPERATION_ID_PARAM]
    assert attrs["jsonrpc_request_id"] == 1
    assert attrs["failure_phase"] == "http_status"
    assert attrs["http_status"] == 504
    assert attrs["exception_type"] == "HTTPStatusError"
    assert attrs["proxy_route"] == "session"
    assert attrs["phase_elapsed_ms"] >= 0
    assert attrs.get("upstream_request_id") == (
        request_id if request_id != "private-header" else None
    )
    assert "private-" not in record.getMessage() + json.dumps(attrs)


@pytest.mark.asyncio
async def test_call_tool_failed_diagnostics_preserves_original_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner import proxy_mcp_manager

    def broken_sink(*args: Any, **kwargs: Any) -> None:
        raise ValueError("logging unavailable")

    monkeypatch.setattr(proxy_mcp_manager._logger, "warning", broken_sink)
    transport = _StubTransport([httpx.Response(504)])
    manager = _make_manager(transport)

    with pytest.raises(RuntimeError, match="504") as failure:
        await manager.call_tool(None, "sys_os_shell", {})

    assert isinstance(failure.value.__cause__, httpx.HTTPStatusError)
    assert len(transport.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("retained", [True, False])
async def test_call_tool_server_reattach_failure_keeps_operation_evidence(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, retained: bool
) -> None:
    from omnigent.runner import proxy_mcp_manager

    monkeypatch.setattr(proxy_mcp_manager, "_SERVER_RECONNECT_WAIT_S", 0.0)
    request_id = "00000000-0000-4000-8000-000000000001"
    response = _json_resp({"error": {"code": RUNNER_MCP_EXECUTION_DETACHED_CODE}})
    response.headers["x-request-id"] = request_id
    transport = _StubTransport([response])
    registry = McpExecutionRegistry() if retained else None
    pending_approvals.reset_for_tests()
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://ap-server") as client:
            manager = ProxyMcpManager(
                session_id="conv_test", ap_client=client, execution_registry=registry
            )
            expected = "no replacement" if retained else "without a reserved"
            with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError, match=expected):
                await manager.call_tool(None, "sys_os_write", {"content": "private-file-content"})
    finally:
        pending_approvals.reset_for_tests()

    assert len(transport.calls) == 1
    [record] = [
        r for r in caplog.records if getattr(r, "event_name", None) == "mcp_proxy_call_failed"
    ]
    attrs = record.attributes
    assert attrs["operation_id"] == transport.calls[0].body["params"][MCP_OPERATION_ID_PARAM]
    assert attrs["failure_phase"] == "server_reattach"
    assert attrs["exception_type"] == ("TimeoutError" if retained else "none")
    assert attrs["reattach_trigger"] == "detached_response"
    assert attrs["http_status"] == 200
    assert attrs["upstream_request_id"] == request_id
    assert attrs["operation_retained"] is retained
    assert attrs["server_generation"] == attrs["observed_server_generation"] == 0
    assert attrs["phase_elapsed_ms"] >= 0
    assert "private-" not in record.getMessage() + json.dumps(attrs)
    if registry is not None:
        assert not registry.has_operation("conv_test", attrs["operation_id"])


# ── dispatch timeout nesting ────────────────────────────────────────────────


def test_proxy_call_timeout_exceeds_forward_timeout() -> None:
    """The outer MCP proxy timeout must exceed the AP→runner timeout."""
    from omnigent.harnesses.claude_native.bridge import _TOOL_CALL_MAX_TIMEOUT_S
    from omnigent.runner.tool_dispatch import (
        _OS_ENV_SHELL_DEFAULT_TIMEOUT_S,
        _RUNNER_EXECUTION_TIMEOUT_S,
        MCP_PROXY_CALL_TIMEOUT_S,
        MCP_PROXY_FORWARD_TIMEOUT_S,
    )

    assert MCP_PROXY_FORWARD_TIMEOUT_S > _OS_ENV_SHELL_DEFAULT_TIMEOUT_S, (
        "AP→runner read timeout must exceed the default sys_os_shell timeout; "
        "otherwise a valid synchronous shell tool can be cut off by transport."
    )
    assert MCP_PROXY_FORWARD_TIMEOUT_S > _RUNNER_EXECUTION_TIMEOUT_S, (
        "AP→runner read timeout must exceed the runner execution timeout, not "
        "just the default shell timeout, because sys_os_shell accepts longer "
        "caller-provided timeouts."
    )
    assert MCP_PROXY_FORWARD_TIMEOUT_S < MCP_PROXY_CALL_TIMEOUT_S, (
        "Runner→AP outer timeout must exceed AP→runner forwarding timeout so "
        "the inner hop fails first with the useful runner-side error."
    )
    assert _RUNNER_EXECUTION_TIMEOUT_S < _TOOL_CALL_MAX_TIMEOUT_S < MCP_PROXY_FORWARD_TIMEOUT_S, (
        "A native relay call raised to its tool's own timeout must still end "
        "before the runner forwarding hop, after the runner's own execution limit."
    )


@pytest.mark.asyncio
async def test_call_tool_uses_configured_read_timeout() -> None:
    """``call_tool`` must POST with the configured proxy read timeout."""
    from omnigent.runner.tool_dispatch import MCP_PROXY_CALL_TIMEOUT_S

    captured: dict[str, object] = {}

    class _TimeoutCapturingTransport(httpx.AsyncBaseTransport):
        """Transport that records the request's timeout extension."""

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            """Record the timeout extension and return an empty-result response.

            :param request: The outgoing request whose timeout is captured.
            :returns: A minimal successful JSON-RPC result.
            """
            captured["timeout"] = request.extensions.get("timeout")
            return _json_resp({"jsonrpc": "2.0", "id": 1, "result": {"content": []}})

    client = httpx.AsyncClient(transport=_TimeoutCapturingTransport(), base_url="http://ap")
    manager = ProxyMcpManager(session_id="conv_test", ap_client=client)

    await manager.call_tool(_make_spec("github"), "github__search", {})

    timeout = captured["timeout"]
    assert isinstance(timeout, dict), "httpx records the timeout as a per-op dict"
    assert timeout["read"] == MCP_PROXY_CALL_TIMEOUT_S, (
        "ProxyMcpManager must pass MCP_PROXY_CALL_TIMEOUT_S as the read timeout; "
        "otherwise call_tool may regress to httpx's shorter default."
    )
    assert timeout["connect"] == 10.0, "Connect timeout stays short to fail fast on a dead server"


@pytest.mark.asyncio
async def test_reattach_uses_new_connection_without_disrupting_shared_requests() -> None:
    """A retained tool survives a replica change while an old HTTP socket stays live."""
    from contextlib import suppress

    from omnigent.cli_auth import open_server_client

    registry = McpExecutionRegistry()
    pending_approvals.reset_for_tests()
    moved = False
    started = asyncio.Event()
    detached = asyncio.Event()
    reattached = asyncio.Event()
    release_tool = asyncio.Event()
    unrelated_started = asyncio.Event()
    release_unrelated = asyncio.Event()
    calls: list[tuple[str, dict[str, Any]]] = []
    executions = 0
    work: list[asyncio.Task[McpExecutionResult]] = []
    handlers: set[asyncio.Task[None]] = set()

    async def retained_tool() -> McpExecutionResult:
        nonlocal executions
        executions += 1
        started.set()
        await release_tool.wait()
        return McpExecutionResult(status_code=200, content={"result": {"output": "done"}})

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        replica = "B" if moved else "A"
        task = asyncio.current_task()
        assert task is not None
        handlers.add(task)
        try:
            while True:
                head = await reader.readuntil(b"\r\n\r\n")
                request_line, *lines = head.decode().split("\r\n")
                headers = dict(line.lower().split(": ", 1) for line in lines if line)
                body = await reader.readexactly(int(headers.get("content-length", "0")))
                assert headers["x-routing-fixture"] == "preserved"
                assert headers["authorization"] == "bearer local-fixture"
                if request_line.startswith("GET /unrelated "):
                    unrelated_started.set()
                    await release_unrelated.wait()
                    response: dict[str, Any] = {"unrelated": "done"}
                else:
                    payload = json.loads(body)
                    calls.append((replica, payload))
                    operation_id = payload["params"][MCP_OPERATION_ID_PARAM]
                    if replica == "A" and len(calls) > 1:
                        response = {"error": {"code": -32000, "message": "No runner bound"}}
                    else:
                        execution = asyncio.create_task(
                            registry.execute(
                                session_id="conv_test",
                                operation_id=operation_id,
                                step="initial",
                                params={"name": "fixture__gated", "arguments": {}},
                                run=retained_tool,
                            )
                        )
                        work.append(execution)
                        await started.wait()
                        if replica == "A":
                            response = {
                                "error": {
                                    "code": RUNNER_MCP_EXECUTION_DETACHED_CODE,
                                    "message": "Runner MCP execution detached.",
                                }
                            }
                            detached.set()
                        else:
                            reattached.set()
                            await execution
                            response = {"result": {"content": [{"type": "text", "text": "done"}]}}
                encoded = json.dumps(response).encode()
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                    + str(len(encoded)).encode()
                    + b"\r\n\r\n"
                    + encoded
                )
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
            await writer.wait_closed()
            handlers.discard(task)

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    def client_factory() -> httpx.AsyncClient:
        return open_server_client(
            f"http://127.0.0.1:{port}",
            bearer_token="local-fixture",
            headers={"X-Routing-Fixture": "preserved"},
        )

    tool_task: asyncio.Task[str] | None = None
    unrelated: asyncio.Task[httpx.Response] | None = None
    try:
        async with client_factory() as client:
            manager = ProxyMcpManager(
                "conv_test",
                client,
                execution_registry=registry,
                reattach_client_factory=client_factory,
            )
            unrelated = asyncio.create_task(client.get("/unrelated"))
            await asyncio.wait_for(unrelated_started.wait(), 2)
            tool_task = asyncio.create_task(manager.call_tool(None, "fixture__gated", {}))
            await asyncio.wait_for(detached.wait(), 2)
            moved = True
            pending_approvals.notify_server_reconnect()
            await asyncio.wait_for(reattached.wait(), 2)
            assert not tool_task.done()
            assert not unrelated.done()
            assert executions == 1
            release_unrelated.set()
            assert (await asyncio.wait_for(unrelated, 2)).json() == {"unrelated": "done"}
            release_tool.set()
            assert await asyncio.wait_for(tool_task, 2) == "done"
            assert [replica for replica, _ in calls] == ["A", "B"]
            assert calls[0][1]["params"] == calls[1][1]["params"]
            assert [payload["id"] for _, payload in calls] == [1, 2]
            assert executions == 1
    finally:
        release_tool.set()
        release_unrelated.set()
        for pending in [tool_task, unrelated, *work]:
            if pending is not None:
                pending.cancel()
                with suppress(asyncio.CancelledError):
                    await pending
        server.close()
        await server.wait_closed()
        for handler in list(handlers):
            handler.cancel()
        await asyncio.gather(*handlers, return_exceptions=True)
        pending_approvals.reset_for_tests()


@pytest.mark.asyncio
async def test_proxy_mcp_manager_ignores_registry_when_opted_out() -> None:
    transport = _StubTransport(
        [
            _json_resp(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "tools": [
                            {
                                "name": "context__search_items",
                                "description": "search",
                                "inputSchema": {"type": "object"},
                            }
                        ]
                    },
                }
            ),
            _json_resp(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {"content": [{"type": "text", "text": "ok"}]},
                }
            ),
        ]
    )
    spec = AgentSpec(
        spec_version=1,
        name="contained",
        mcp_registry=False,
        mcp_servers=[
            MCPServerConfig(name="context", transport="stdio"),
            MCPServerConfig(name="brainy", transport="registry"),
        ],
    )
    async with httpx.AsyncClient(base_url="http://broker", transport=transport) as client:
        manager = ProxyMcpManager("conv_test", client)
        result = await manager.schemas_for(spec)
        assert result.tool_names == {"context__search_items"}
        await manager.call_tool(spec, "brainy__search", {})

    assert [call.url for call in transport.calls] == [
        "http://broker/v1/sessions/conv_test/mcp",
        "http://broker/v1/sessions/conv_test/mcp",
    ]


def _registry_spec(*names: str) -> AgentSpec:
    return AgentSpec(
        spec_version=1,
        name="registry-agent",
        mcp_registry=True,
        mcp_servers=[MCPServerConfig(name=n, transport="registry") for n in names],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [404, 403])
async def test_mcp_gateway_404_and_403_open_circuit_until_session_mcp_config_changes(
    status_code: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bug: MCP gateway 404/403 retried on every turn/relay call instead of opening a circuit."""
    from omnigent.runner import proxy_mcp_manager

    ok_tools = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "tools": [{"name": "search", "description": "Search", "inputSchema": None}]
            },
        }
    )
    transport = _StubTransport([httpx.Response(status_code), ok_tools, ok_tools])
    breaker = McpGatewayCircuitBreaker(clock=lambda: 100.0)
    spec_v1 = _registry_spec("brainy")
    spec_v2 = _registry_spec("brainy", "suite")

    async with httpx.AsyncClient(base_url="http://broker", transport=transport) as client:
        with caplog.at_level(logging.INFO, logger=proxy_mcp_manager._logger.name):
            # First call trips the circuit for 'brainy'.
            mgr1 = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
            first = await mgr1.schemas_for(spec_v1)
            assert "brainy" in first.failures
            assert len(transport.calls) == 1

            # Repeat discovery and tool calls (even via a new manager sharing the breaker)
            # are suppressed with zero HTTP requests and zero extra warnings.
            mgr2 = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
            second = await mgr2.schemas_for(spec_v1)
            assert "brainy" in second.failures
            with pytest.raises(RuntimeError, match="circuit open"):
                await mgr2.call_tool(spec_v1, "brainy__search", {})
            assert len(transport.calls) == 1

            # Mutating the session's MCP config resets the circuit so discovery resumes.
            mgr3 = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
            resumed = await mgr3.schemas_for(spec_v2)
            assert "brainy__search" in resumed.tool_names
            assert "suite__search" in resumed.tool_names
            assert len(transport.calls) == 3

    open_warnings = [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING and "circuit opened" in r.getMessage()
    ]
    reset_infos = [
        r
        for r in caplog.records
        if r.levelno == logging.INFO and "circuit reset" in r.getMessage()
    ]
    assert len(open_warnings) == 1
    assert len(reset_infos) == 1


@pytest.mark.asyncio
async def test_mcp_gateway_call_tool_404_opens_circuit_for_subsequent_calls(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bug: tools/call 404/403 on /v1/mcp/{service} did not open the route's circuit."""
    from omnigent.runner import proxy_mcp_manager

    transport = _StubTransport([httpx.Response(404)])
    breaker = McpGatewayCircuitBreaker(clock=lambda: 10.0)
    spec = _registry_spec("notion")

    async with httpx.AsyncClient(base_url="http://broker", transport=transport) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
        with caplog.at_level(logging.WARNING, logger=proxy_mcp_manager._logger.name):
            with pytest.raises(RuntimeError, match="404"):
                await mgr.call_tool(spec, "notion__search", {})
            with pytest.raises(RuntimeError, match="circuit open"):
                await mgr.call_tool(spec, "notion__search", {})

    assert len(transport.calls) == 1
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1


@pytest.mark.asyncio
async def test_mcp_gateway_retryable_errors_use_capped_jittered_backoff_with_fake_clock(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bug: retryable MCP gateway 5xx hammered the broker on every call with no backoff."""
    from omnigent.runner import proxy_mcp_manager

    now = 100.0
    ok_tools = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"tools": [{"name": "ping", "description": "Ping", "inputSchema": None}]},
        }
    )
    transport = _StubTransport([*(httpx.Response(503) for _ in range(7)), ok_tools])
    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(5))
    spec = _registry_spec("m365")

    async with httpx.AsyncClient(base_url="http://broker", transport=transport) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
        observed_delays: list[float] = []
        with caplog.at_level(logging.INFO, logger=proxy_mcp_manager._logger.name):
            for _ in range(7):
                before = len(transport.calls)
                result = await mgr.schemas_for(spec)
                assert "m365" in result.failures
                assert len(transport.calls) == before + 1
                state = breaker._routes[("conv_test", "m365")]
                delay = state.next_attempt_at - now
                observed_delays.append(delay)
                # Calling before the backoff deadline sends zero HTTP requests.
                now += delay - 0.05
                suppressed = await mgr.schemas_for(spec)
                assert "m365" in suppressed.failures
                assert len(transport.calls) == before + 1
                # Advancing past the deadline permits the next attempt.
                now += 0.06
            recovered = await mgr.schemas_for(spec)

    assert "m365__ping" in recovered.tool_names
    assert len(transport.calls) == 8
    assert observed_delays[0] == 1.0
    assert all(1.0 <= d <= 30.0 for d in observed_delays)
    assert observed_delays[-1] >= 24.0
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    recoveries = [
        r for r in caplog.records if r.levelno == logging.INFO and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert len(recoveries) == 1


@pytest.mark.asyncio
async def test_mcp_gateway_403_timeboxed_open_recovers_via_half_open_probe_without_config_change(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """403 time-boxed circuit probes half-open after backoff even without config change."""
    from omnigent.runner import proxy_mcp_manager

    now = 100.0
    ok_tools = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "tools": [{"name": "search", "description": "Search", "inputSchema": None}]
            },
        }
    )
    transport = _StubTransport([*(httpx.Response(403) for _ in range(7)), ok_tools])
    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(13))
    spec = _registry_spec("factory")

    async with httpx.AsyncClient(base_url="http://broker", transport=transport) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
        observed_delays: list[float] = []
        with caplog.at_level(logging.INFO, logger=proxy_mcp_manager._logger.name):
            for _ in range(7):
                before = len(transport.calls)
                result = await mgr.schemas_for(spec)
                assert "factory" in result.failures
                assert len(transport.calls) == before + 1
                assert breaker.is_circuit_open("conv_test", "factory")
                state = breaker._routes[("conv_test", "factory")]
                delay = state.next_attempt_at - now
                observed_delays.append(delay)

                # While the time-boxed 403 circuit is open, calls are suppressed with zero HTTP.
                now += delay - 0.05
                suppressed = await mgr.schemas_for(spec)
                assert "factory" in suppressed.failures
                with pytest.raises(RuntimeError, match="circuit open"):
                    await mgr.call_tool(spec, "factory__search", {})
                assert len(transport.calls) == before + 1

                # Advancing past the backoff window opens a half-open probe (no config change).
                now += 0.06
                assert not breaker.is_circuit_open("conv_test", "factory")

            # Half-open probe succeeds once authorization is restored.
            recovered = await mgr.schemas_for(spec)

    assert "factory__search" in recovered.tool_names
    assert not breaker.is_circuit_open("conv_test", "factory")
    assert len(transport.calls) == 8
    assert observed_delays[0] == 1.0
    assert all(1.0 <= d <= 30.0 for d in observed_delays)
    assert observed_delays[-1] >= 24.0
    open_warnings = [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING and "circuit opened" in r.getMessage()
    ]
    recoveries = [
        r for r in caplog.records if r.levelno == logging.INFO and "recovered" in r.getMessage()
    ]
    assert len(open_warnings) == 1
    assert len(recoveries) == 1


@pytest.mark.asyncio
async def test_mcp_gateway_jsonrpc_32603_counts_as_failure_not_success(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bug: breaker called record_success before checking JSON-RPC errors like -32603."""
    from omnigent.runner import proxy_mcp_manager

    now = 200.0
    rpc_internal_error = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "error": {"code": -32603, "message": "Internal error"},
        }
    )
    ok_tools = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"tools": [{"name": "query", "description": "Query", "inputSchema": None}]},
        }
    )
    ok_call = _json_resp(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"content": [{"type": "text", "text": "ok"}]},
        }
    )
    transport = _StubTransport(
        [rpc_internal_error, rpc_internal_error, ok_tools, rpc_internal_error, ok_call]
    )
    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(17))
    spec = _registry_spec("brainy")

    async with httpx.AsyncClient(base_url="http://broker", transport=transport) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
        with caplog.at_level(logging.INFO, logger=proxy_mcp_manager._logger.name):
            # tools/list -32603 must count as failure and activate backoff, never recovery.
            first = await mgr.schemas_for(spec)
            assert "-32603" in first.failures["brainy"]
            state = breaker._routes[("conv_test", "brainy")]
            assert state.failures == 1
            delay1 = state.next_attempt_at - now
            assert 1.0 <= delay1 <= 30.0

            # Suppressed during backoff with zero HTTP requests.
            suppressed = await mgr.schemas_for(spec)
            assert "backoff" in suppressed.failures["brainy"]
            assert len(transport.calls) == 1

            # Second -32603 increments failures instead of resetting them.
            now += delay1 + 0.01
            second = await mgr.schemas_for(spec)
            assert "-32603" in second.failures["brainy"]
            assert breaker._routes[("conv_test", "brainy")].failures == 2
            delay2 = breaker._routes[("conv_test", "brainy")].next_attempt_at - now
            assert 1.0 <= delay2 <= 30.0

            # Valid tools/list result recovers and clears failure state.
            now += delay2 + 0.01
            recovered = await mgr.schemas_for(spec)
            assert "brainy__query" in recovered.tool_names
            assert ("conv_test", "brainy") not in breaker._routes

            # tools/call -32603 also counts as a breaker failure and activates backoff.
            with pytest.raises(RuntimeError, match="-32603"):
                await mgr.call_tool(spec, "brainy__query", {})
            assert breaker._routes[("conv_test", "brainy")].failures == 1
            with pytest.raises(RuntimeError, match="backoff"):
                await mgr.call_tool(spec, "brainy__query", {})
            assert len(transport.calls) == 4

            now += (breaker._routes[("conv_test", "brainy")].next_attempt_at - now) + 0.01
            assert await mgr.call_tool(spec, "brainy__query", {}) == "ok"

    assert len(transport.calls) == 5
    recoveries = [
        r for r in caplog.records if r.levelno == logging.INFO and "recovered" in r.getMessage()
    ]
    assert len(recoveries) == 2


@pytest.mark.asyncio
async def test_mcp_gateway_half_open_probe_allows_exactly_one_concurrent_request() -> None:
    """Bug: McpGatewayCircuitBreaker.check_blocked let 10 concurrent half-open probes through."""
    now = 100.0
    total_requests = 0
    in_flight = 0
    max_in_flight = 0
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()
    next_status = 403

    async def handle(request: httpx.Request) -> httpx.Response:
        nonlocal total_requests, in_flight, max_in_flight
        del request
        total_requests += 1
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            if total_requests >= 2:
                probe_started.set()
                await release_probe.wait()
            if next_status == 200:
                return _json_resp(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {
                            "tools": [
                                {"name": "search", "description": "Search", "inputSchema": None}
                            ]
                        },
                    }
                )
            return httpx.Response(next_status)
        finally:
            in_flight -= 1

    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(19))
    spec = _registry_spec("factory")

    async with httpx.AsyncClient(
        base_url="http://broker", transport=httpx.MockTransport(handle)
    ) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)

        # Initial 403 opens the time-boxed circuit.
        first = await mgr.schemas_for(spec)
        assert "factory" in first.failures
        assert total_requests == 1
        assert breaker.is_circuit_open("conv_test", "factory")

        # Advance fake clock past backoff so the route enters half-open.
        now = breaker._routes[("conv_test", "factory")].next_attempt_at + 0.01

        # 10 concurrent calls while probe fails with 403 -> exactly 1 HTTP request, then re-opens.
        max_in_flight = 0
        batch_fail = asyncio.gather(*(mgr.schemas_for(spec) for _ in range(10)))
        await asyncio.wait_for(probe_started.wait(), timeout=2.0)
        assert breaker.is_circuit_open("conv_test", "factory")
        release_probe.set()
        fail_results = await asyncio.wait_for(batch_fail, timeout=2.0)

        assert total_requests == 2
        assert max_in_flight == 1
        assert all("factory" in r.failures for r in fail_results)
        assert sum("probe in flight" in r.failures["factory"] for r in fail_results) == 9
        # Probe failed -> circuit re-opened with a new backoff deadline.
        assert breaker.is_circuit_open("conv_test", "factory")
        suppressed = await mgr.schemas_for(spec)
        assert "factory" in suppressed.failures
        assert total_requests == 2

        # Advance past the new backoff and send 10 concurrent calls; probe succeeds -> closes.
        now = breaker._routes[("conv_test", "factory")].next_attempt_at + 0.01
        probe_started.clear()
        release_probe.clear()
        next_status = 200
        max_in_flight = 0

        batch_ok = asyncio.gather(*(mgr.schemas_for(spec) for _ in range(10)))
        await asyncio.wait_for(probe_started.wait(), timeout=2.0)
        release_probe.set()
        ok_results = await asyncio.wait_for(batch_ok, timeout=2.0)

        assert total_requests == 3
        assert max_in_flight == 1
        assert sum("factory__search" in r.tool_names for r in ok_results) == 1
        assert sum("probe in flight" in r.failures.get("factory", "") for r in ok_results) == 9
        assert not breaker.is_circuit_open("conv_test", "factory")

        # After the successful probe closed the circuit, subsequent calls proceed normally.
        after = await mgr.schemas_for(spec)
        assert "factory__search" in after.tool_names
        assert total_requests == 4


@pytest.mark.asyncio
async def test_mcp_gateway_403_probe_500_keeps_half_open_single_flight() -> None:
    """Bug: HTTP 500 during a 403 half-open probe cleared open_status and restored the storm."""
    now = 100.0
    total_requests = 0
    in_flight = 0
    max_in_flight = 0
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()
    next_status = 403

    async def handle(request: httpx.Request) -> httpx.Response:
        nonlocal total_requests, in_flight, max_in_flight
        del request
        total_requests += 1
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            if total_requests >= 2:
                probe_started.set()
                await release_probe.wait()
            if next_status == 200:
                return _json_resp(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {
                            "tools": [
                                {"name": "search", "description": "Search", "inputSchema": None}
                            ]
                        },
                    }
                )
            return httpx.Response(next_status)
        finally:
            in_flight -= 1

    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(23))
    spec = _registry_spec("factory")

    async with httpx.AsyncClient(
        base_url="http://broker", transport=httpx.MockTransport(handle)
    ) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)

        # Initial 403 opens the time-boxed circuit.
        first = await mgr.schemas_for(spec)
        assert "factory" in first.failures
        assert total_requests == 1
        assert breaker.is_circuit_open("conv_test", "factory")

        # Advance past backoff; probe receives HTTP 500 while 10 concurrent calls arrive.
        now = breaker._routes[("conv_test", "factory")].next_attempt_at + 0.01
        next_status = 500
        max_in_flight = 0
        batch_500 = asyncio.gather(*(mgr.schemas_for(spec) for _ in range(10)))
        await asyncio.wait_for(probe_started.wait(), timeout=2.0)
        release_probe.set()
        results_500 = await asyncio.wait_for(batch_500, timeout=2.0)

        assert total_requests == 2
        assert max_in_flight == 1
        assert sum("probe in flight" in r.failures.get("factory", "") for r in results_500) == 9
        state = breaker._routes[("conv_test", "factory")]
        assert breaker.is_circuit_open("conv_test", "factory")
        assert not state.half_open_in_flight

        # Suppressed while re-blocked in backoff.
        suppressed = await mgr.schemas_for(spec)
        assert "factory" in suppressed.failures
        assert total_requests == 2

        # Advance past backoff again; 10 concurrent calls must still send exactly 1 HTTP request.
        now = state.next_attempt_at + 0.01
        probe_started.clear()
        release_probe.clear()
        next_status = 200
        max_in_flight = 0
        batch_next = asyncio.gather(*(mgr.schemas_for(spec) for _ in range(10)))
        await asyncio.wait_for(probe_started.wait(), timeout=2.0)
        release_probe.set()
        results_next = await asyncio.wait_for(batch_next, timeout=2.0)

        assert total_requests == 3
        assert max_in_flight == 1
        assert sum("factory__search" in r.tool_names for r in results_next) == 1
        assert sum("probe in flight" in r.failures.get("factory", "") for r in results_next) == 9
        assert not breaker.is_circuit_open("conv_test", "factory")

        # After success closes the breaker, normal calls pass through.
        after = await mgr.schemas_for(spec)
        assert "factory__search" in after.tool_names
        assert total_requests == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["schemas_for", "call_tool"])
async def test_mcp_gateway_late_success_does_not_clear_permanent_404(path: str) -> None:
    """Bug: a late 200 admitted before a 404 cleared the permanent circuit."""
    now = 100.0
    total_requests = 0
    started = [asyncio.Event(), asyncio.Event()]
    releases = [asyncio.Event(), asyncio.Event()]
    statuses = [404, 200]
    ok_payload = (
        {"tools": [{"name": "search", "description": "Search", "inputSchema": None}]}
        if path == "schemas_for"
        else {"content": [{"type": "text", "text": "ok"}]}
    )

    async def handle(request: httpx.Request) -> httpx.Response:
        nonlocal total_requests
        del request
        idx = total_requests
        total_requests += 1
        if idx < 2:
            started[idx].set()
            await releases[idx].wait()
            status = statuses[idx]
            if status == 200:
                return _json_resp({"jsonrpc": "2.0", "id": 1, "result": ok_payload})
            return httpx.Response(status)
        raise AssertionError(f"unexpected HTTP request #{idx + 1} after permanent 404")

    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(29))
    spec = _registry_spec("factory")

    async def invoke(mgr: ProxyMcpManager) -> Any:
        if path == "schemas_for":
            return await mgr.schemas_for(spec)
        return await mgr.call_tool(spec, "factory__search", {})

    async with httpx.AsyncClient(
        base_url="http://broker", transport=httpx.MockTransport(handle)
    ) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)

        t1 = asyncio.create_task(invoke(mgr))
        t2 = asyncio.create_task(invoke(mgr))
        await asyncio.wait_for(asyncio.gather(started[0].wait(), started[1].wait()), timeout=2.0)
        assert total_requests == 2

        # First response is 404 -> permanent open.
        releases[0].set()
        if path == "schemas_for":
            res1 = await asyncio.wait_for(t1, timeout=2.0)
            assert "factory" in res1.failures
        else:
            with pytest.raises(RuntimeError, match="404"):
                await asyncio.wait_for(t1, timeout=2.0)
        assert breaker.is_circuit_open("conv_test", "factory")
        assert breaker._routes[("conv_test", "factory")].open_status == 404

        # Second response is a late 200 -> must NOT clear the permanent 404 circuit.
        releases[1].set()
        await asyncio.wait_for(t2, timeout=2.0)
        assert breaker.is_circuit_open("conv_test", "factory")
        assert breaker._routes[("conv_test", "factory")].open_status == 404

        # Advance well past max backoff and issue 10 concurrent calls -> zero HTTP requests.
        now += 60.0
        if path == "schemas_for":
            schema_results = await asyncio.gather(*(mgr.schemas_for(spec) for _ in range(10)))
            assert total_requests == 2
            assert all("circuit open" in r.failures["factory"] for r in schema_results)
        else:
            call_results = await asyncio.gather(
                *(mgr.call_tool(spec, "factory__search", {}) for _ in range(10)),
                return_exceptions=True,
            )
            assert total_requests == 2
            assert all(
                isinstance(r, RuntimeError) and "circuit open" in str(r) for r in call_results
            )


@pytest.mark.asyncio
async def test_mcp_gateway_stale_results_and_non_probe_success_ignored() -> None:
    """Stale failures/successes do not double-count, close active probes, or reopen closed."""
    now = 100.0
    total_requests = 0
    started: dict[int, asyncio.Event] = {}
    releases: dict[int, asyncio.Event] = {}
    outcomes: dict[int, int] = {}
    ok_body = {
        "jsonrpc": "2.0",
        "id": 1,
        "result": {"tools": [{"name": "search", "description": "Search", "inputSchema": None}]},
    }

    async def handle(request: httpx.Request) -> httpx.Response:
        nonlocal total_requests
        del request
        idx = total_requests
        total_requests += 1
        started[idx].set()
        await releases[idx].wait()
        status = outcomes[idx]
        if status == 200:
            return _json_resp(ok_body)
        return httpx.Response(status)

    def prep(idx: int, status: int) -> None:
        started[idx] = asyncio.Event()
        releases[idx] = asyncio.Event()
        outcomes[idx] = status

    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(31))
    spec = _registry_spec("factory")

    async with httpx.AsyncClient(
        base_url="http://broker", transport=httpx.MockTransport(handle)
    ) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)

        # Scenario A: 403 then stale 500 -> no double counting; non-probe success ignored.
        prep(0, 403)
        prep(1, 500)
        t0 = asyncio.create_task(mgr.schemas_for(spec))
        t1 = asyncio.create_task(mgr.schemas_for(spec))
        await asyncio.wait_for(asyncio.gather(started[0].wait(), started[1].wait()), timeout=2.0)
        releases[0].set()
        await asyncio.wait_for(t0, timeout=2.0)
        state = breaker._routes[("conv_test", "factory")]
        deadline = state.next_attempt_at
        assert state.open_status == 403
        assert state.failures == 1

        # Calling record_success with current generation while not half-open is a no-op.
        gen_now = breaker._current_generation(("conv_test", "factory"))
        breaker.record_success("conv_test", "factory", generation=gen_now)
        assert breaker.is_circuit_open("conv_test", "factory")

        # Stale 500 must not bump failures or change deadline.
        releases[1].set()
        await asyncio.wait_for(t1, timeout=2.0)
        assert state.open_status == 403
        assert state.failures == 1
        assert state.next_attempt_at == deadline

        # Scenario B: stale 200 arriving while a half-open probe is in flight is ignored.
        prep(2, 403)
        prep(3, 200)
        prep(4, 200)
        now = deadline + 0.01
        breaker.reset_session("conv_test")
        t2 = asyncio.create_task(mgr.schemas_for(spec))
        t3 = asyncio.create_task(mgr.schemas_for(spec))
        await asyncio.wait_for(asyncio.gather(started[2].wait(), started[3].wait()), timeout=2.0)
        releases[2].set()
        await asyncio.wait_for(t2, timeout=2.0)
        assert breaker.is_circuit_open("conv_test", "factory")

        now = breaker._routes[("conv_test", "factory")].next_attempt_at + 0.01
        t4 = asyncio.create_task(mgr.schemas_for(spec))
        await asyncio.wait_for(started[4].wait(), timeout=2.0)
        assert breaker._routes[("conv_test", "factory")].half_open_in_flight

        # Late 200 from t3 must NOT close circuit or clear half_open_in_flight.
        releases[3].set()
        await asyncio.wait_for(t3, timeout=2.0)
        assert breaker.is_circuit_open("conv_test", "factory")
        assert breaker._routes[("conv_test", "factory")].half_open_in_flight

        # Only current probe t4 can close the circuit.
        releases[4].set()
        await asyncio.wait_for(t4, timeout=2.0)
        assert not breaker.is_circuit_open("conv_test", "factory")
        assert ("conv_test", "factory") not in breaker._routes

        # Scenario C: stale 500 arriving after recovery must NOT reopen backoff.
        prep(5, 403)
        prep(6, 500)
        prep(7, 200)
        t5 = asyncio.create_task(mgr.schemas_for(spec))
        t6 = asyncio.create_task(mgr.schemas_for(spec))
        await asyncio.wait_for(asyncio.gather(started[5].wait(), started[6].wait()), timeout=2.0)
        releases[5].set()
        await asyncio.wait_for(t5, timeout=2.0)
        now = breaker._routes[("conv_test", "factory")].next_attempt_at + 0.01
        t7 = asyncio.create_task(mgr.schemas_for(spec))
        await asyncio.wait_for(started[7].wait(), timeout=2.0)
        releases[7].set()
        await asyncio.wait_for(t7, timeout=2.0)
        assert ("conv_test", "factory") not in breaker._routes

        releases[6].set()
        await asyncio.wait_for(t6, timeout=2.0)
        assert ("conv_test", "factory") not in breaker._routes

        # Direct call cannot clear a permanent 404 even with current generation.
        req = httpx.Request("POST", "http://broker/v1/mcp/factory")
        exc_404 = httpx.HTTPStatusError("404", request=req, response=httpx.Response(404))
        breaker.record_failure("conv_test", "factory", exc_404)
        breaker.record_success(
            "conv_test",
            "factory",
            generation=breaker._current_generation(("conv_test", "factory")),
        )
        assert breaker._routes[("conv_test", "factory")].open_status == 404


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["schemas_for", "call_tool"])
async def test_mcp_gateway_config_change_fences_in_flight_first_request_404(path: str) -> None:
    """Bug: first admission returned gen 0 unregistered, so config switch missed it."""
    now = 100.0
    factory_requests = 0
    started_a = asyncio.Event()
    release_a = asyncio.Event()
    ok_payload = (
        {"tools": [{"name": "search", "description": "Search", "inputSchema": None}]}
        if path == "schemas_for"
        else {"content": [{"type": "text", "text": "ok"}]}
    )
    a_req_seen = False

    async def handle(request: httpx.Request) -> httpx.Response:
        nonlocal factory_requests, a_req_seen
        del request
        factory_requests += 1
        if not a_req_seen:
            a_req_seen = True
            started_a.set()
            await release_a.wait()
            return httpx.Response(404)
        return _json_resp({"jsonrpc": "2.0", "id": 1, "result": ok_payload})

    def _versioned_spec(version: str) -> AgentSpec:
        return AgentSpec(
            spec_version=1,
            name="registry-agent",
            mcp_registry=True,
            mcp_servers=[
                MCPServerConfig(
                    name="factory",
                    transport="registry",
                    url=f"http://mcp/factory?v={version}",
                )
            ],
        )

    spec_a = _versioned_spec("a")
    spec_b = _versioned_spec("b")
    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(37))

    async def invoke(mgr: ProxyMcpManager, spec: AgentSpec) -> Any:
        if path == "schemas_for":
            return await mgr.schemas_for(spec)
        return await mgr.call_tool(spec, "factory__search", {})

    async with httpx.AsyncClient(
        base_url="http://broker", transport=httpx.MockTransport(handle)
    ) as client:
        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)

        # 1. Admit a request on a fresh route under config A (held).
        task_a = asyncio.create_task(invoke(mgr, spec_a))
        await asyncio.wait_for(started_a.wait(), timeout=2.0)
        assert factory_requests == 1
        gen_a = breaker._current_generation(("conv_test", "factory"))
        assert gen_a > 0
        assert ("conv_test", "factory") in breaker._route_generations

        # 2. Switch to config B (same service); B succeeds.
        res_b = await asyncio.wait_for(invoke(mgr, spec_b), timeout=2.0)
        assert factory_requests == 2
        if path == "schemas_for":
            assert "factory__search" in res_b.tool_names
        else:
            assert res_b == "ok"

        # 3. Release config A's delayed 404 -> stale, must be ignored.
        release_a.set()
        if path == "schemas_for":
            res_a = await asyncio.wait_for(task_a, timeout=2.0)
            assert "factory" in res_a.failures
        else:
            with pytest.raises(RuntimeError, match="404"):
                await asyncio.wait_for(task_a, timeout=2.0)
        assert not breaker.is_circuit_open("conv_test", "factory")
        assert ("conv_test", "factory") not in breaker._routes

        # 4. Advance clock and issue 10 calls under config B -> all 10 served normally.
        now += 60.0
        results = await asyncio.gather(*(invoke(mgr, spec_b) for _ in range(10)))
        assert factory_requests == 12
        if path == "schemas_for":
            assert all("factory__search" in r.tool_names and not r.failures for r in results)
        else:
            assert all(r == "ok" for r in results)


@pytest.mark.asyncio
async def test_mcp_gateway_reset_session_fences_in_flight_first_request_404() -> None:
    """Resetting a session fences in-flight requests admitted on a fresh route."""
    breaker = McpGatewayCircuitBreaker(clock=lambda: 100.0)
    reason_a, gen_a = breaker.admit("conv_test", "factory")
    assert reason_a is None
    assert gen_a > 0
    assert ("conv_test", "factory") in breaker._route_generations

    breaker.reset_session("conv_test")

    reason_b, gen_b = breaker.admit("conv_test", "factory")
    assert reason_b is None
    assert gen_b > gen_a
    breaker.record_success("conv_test", "factory", generation=gen_b)

    req = httpx.Request("POST", "http://broker/v1/mcp/factory")
    exc_404 = httpx.HTTPStatusError("404", request=req, response=httpx.Response(404))
    open_now, changed = breaker.record_failure("conv_test", "factory", exc_404, generation=gen_a)
    assert not open_now
    assert not changed
    assert not breaker.is_circuit_open("conv_test", "factory")
    assert ("conv_test", "factory") not in breaker._routes


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", range(25))
async def test_mcp_gateway_random_sequences_never_exceed_one_in_flight_while_not_closed(
    seed: int,
) -> None:
    """Property check: concurrent admissions + out-of-order completions stay safe."""
    from contextlib import suppress

    outcomes = (403, 404, 500, -32603, 200)
    ok_list_body = {
        "jsonrpc": "2.0",
        "id": 1,
        "result": {"tools": [{"name": "search", "description": "Search", "inputSchema": None}]},
    }
    ok_call_body = {
        "jsonrpc": "2.0",
        "id": 1,
        "result": {"content": [{"type": "text", "text": "ok"}]},
    }
    rpc_err_body = {
        "jsonrpc": "2.0",
        "id": 1,
        "error": {"code": -32603, "message": "Internal error"},
    }

    def _versioned_spec(version: int) -> AgentSpec:
        return AgentSpec(
            spec_version=1,
            name="registry-agent",
            mcp_registry=True,
            mcp_servers=[
                MCPServerConfig(
                    name="factory",
                    transport="registry",
                    url=f"http://mcp/factory?v={version}",
                )
            ],
        )

    def _state_snapshot(
        state: Any,
    ) -> tuple[int | None, int, float, bool, bool] | None:
        if state is None:
            return None
        return (
            state.open_status,
            state.failures,
            state.next_attempt_at,
            state.in_retry_state,
            state.half_open_in_flight,
        )

    rng = random.Random(seed)
    now = 100.0
    config_epoch = 0
    spec = _versioned_spec(config_epoch)
    next_entered: asyncio.Event | None = None
    last_req: dict[str, Any] | None = None
    held: list[dict[str, Any]] = []
    saw_permanent_404 = False
    total_admitted = 0

    async def handle(request: httpx.Request) -> httpx.Response:
        nonlocal last_req, total_admitted
        body = json.loads(request.content)
        is_call = body.get("method") == "tools/call"
        entry: dict[str, Any] = {
            "release": asyncio.Event(),
            "outcome": 200,
            "is_call": is_call,
            "config_epoch": config_epoch,
        }
        held.append(entry)
        last_req = entry
        total_admitted += 1
        if next_entered is not None:
            next_entered.set()
        try:
            await entry["release"].wait()
            outcome = entry["outcome"]
            if outcome == 200:
                return _json_resp(ok_call_body if is_call else ok_list_body)
            if outcome == -32603:
                return _json_resp(rpc_err_body)
            return httpx.Response(outcome)
        finally:
            held.remove(entry)

    breaker = McpGatewayCircuitBreaker(clock=lambda: now, rng=random.Random(seed + 1000))

    async def invoke(mgr: ProxyMcpManager, use_call: bool) -> Any:
        if use_call:
            return await mgr.call_tool(spec, "factory__search", {})
        return await mgr.schemas_for(spec)

    async def wait_admitted_or_done(task: asyncio.Task[Any], entered: asyncio.Event) -> bool:
        entered_task = asyncio.create_task(entered.wait())
        _, pending = await asyncio.wait(
            {task, entered_task}, return_when=asyncio.FIRST_COMPLETED, timeout=2.0
        )
        if entered_task in pending:
            entered_task.cancel()
            with suppress(asyncio.CancelledError):
                await entered_task
            return False
        return True

    async def settle_task(task: asyncio.Task[Any]) -> None:
        with suppress(RuntimeError):
            await asyncio.wait_for(task, timeout=2.0)

    async with httpx.AsyncClient(
        base_url="http://broker", transport=httpx.MockTransport(handle)
    ) as client:
        from omnigent.runner.proxy_mcp_manager import _mcp_config_fingerprint

        mgr = ProxyMcpManager("conv_test", client, circuit_breaker=breaker)
        breaker.sync_config("conv_test", _mcp_config_fingerprint(spec))

        try:
            for _ in range(40):
                state_before = breaker._routes.get(("conv_test", "factory"))
                if saw_permanent_404:
                    assert state_before is not None and state_before.open_status == 404, (
                        f"seed={seed}: permanent 404 was cleared"
                    )

                choices = [
                    "admit_one",
                    "admit_one",
                    "admit_burst",
                    "advance_partial",
                    "advance_past",
                    "change_config",
                ]
                if held:
                    choices.extend(("complete_random", "complete_random"))
                action = rng.choice(choices)

                if action == "change_config":
                    config_epoch += 1
                    spec = _versioned_spec(config_epoch)
                    changed = breaker.sync_config("conv_test", _mcp_config_fingerprint(spec))
                    assert changed, f"seed={seed}: config change did not trigger reset"
                    saw_permanent_404 = False
                    assert ("conv_test", "factory") not in breaker._routes
                    continue

                if action == "advance_partial":
                    if state_before is not None and state_before.next_attempt_at > now:
                        now += (state_before.next_attempt_at - now) * 0.5
                    else:
                        now += 0.5
                    continue
                if action == "advance_past":
                    if state_before is not None and state_before.next_attempt_at >= now:
                        now = state_before.next_attempt_at + 0.01
                    else:
                        now += 31.0
                    continue

                if action == "complete_random":
                    entry = rng.choice(held)
                    outcome = rng.choice(outcomes)
                    entry["outcome"] = outcome
                    snap_before = _state_snapshot(breaker._routes.get(("conv_test", "factory")))
                    entry_from_old_config = entry["config_epoch"] < config_epoch
                    entry["release"].set()
                    await settle_task(entry["task"])
                    state_after = breaker._routes.get(("conv_test", "factory"))
                    if entry_from_old_config:
                        assert _state_snapshot(state_after) == snap_before, (
                            f"seed={seed}: stale config outcome={outcome} mutated circuit state"
                        )
                        continue
                    if state_after is not None and state_after.open_status == 404:
                        saw_permanent_404 = True
                    if saw_permanent_404:
                        assert state_after is not None and state_after.open_status == 404, (
                            f"seed={seed}: permanent 404 cleared by outcome={outcome}"
                        )
                    continue

                was_not_closed = state_before is not None
                was_permanent = state_before is not None and state_before.open_status == 404
                was_in_backoff = (
                    state_before is not None
                    and not was_permanent
                    and now < state_before.next_attempt_at
                )
                was_probe_in_flight = state_before is not None and state_before.half_open_in_flight
                use_call = rng.choice((False, True))

                if action == "admit_one":
                    entered = asyncio.Event()
                    next_entered = entered
                    last_req = None
                    task = asyncio.create_task(invoke(mgr, use_call))
                    did_enter = await wait_admitted_or_done(task, entered)
                    next_entered = None
                    if not did_enter:
                        await settle_task(task)
                        continue
                    assert last_req is not None
                    assert not was_permanent, f"seed={seed}: admitted after permanent 404"
                    assert not was_in_backoff, f"seed={seed}: admitted during backoff"
                    assert not was_probe_in_flight, f"seed={seed}: admitted during probe"
                    if was_not_closed:
                        non_closed_in_flight = sum(
                            1
                            for e in held
                            if e.get("admitted_while_not_closed")
                            and e.get("config_epoch") == config_epoch
                        )
                        assert non_closed_in_flight == 0, (
                            f"seed={seed}: >1 in-flight ({non_closed_in_flight + 1}) "
                            "admitted while not closed"
                        )
                    last_req["task"] = task
                    last_req["admitted_while_not_closed"] = was_not_closed
                    continue

                # admit_burst: fire 10 concurrent requests; complete only newly admitted if none
                # were held or leave them held when closed to maximize interleaving.
                before_admitted = total_admitted
                burst_tasks: list[asyncio.Task[Any]] = []
                for _ in range(10):
                    entered = asyncio.Event()
                    next_entered = entered
                    last_req = None
                    task = asyncio.create_task(invoke(mgr, use_call))
                    did_enter = await wait_admitted_or_done(task, entered)
                    next_entered = None
                    if did_enter:
                        assert last_req is not None
                        last_req["task"] = task
                        last_req["admitted_while_not_closed"] = was_not_closed
                    else:
                        burst_tasks.append(task)
                for task in burst_tasks:
                    await settle_task(task)

                newly_admitted = total_admitted - before_admitted
                if was_permanent or was_in_backoff or was_probe_in_flight:
                    assert newly_admitted == 0, f"seed={seed}: storm admitted {newly_admitted}"
                elif was_not_closed:
                    assert newly_admitted == 1, (
                        f"seed={seed}: half-open burst admitted {newly_admitted}"
                    )
                    non_closed_in_flight = sum(
                        1
                        for e in held
                        if e.get("admitted_while_not_closed")
                        and e.get("config_epoch") == config_epoch
                    )
                    assert non_closed_in_flight == 1, (
                        f"seed={seed}: >1 in-flight ({non_closed_in_flight}) "
                        "admitted while not closed"
                    )
        finally:
            while held:
                entry = held[0]
                entry["outcome"] = 200
                entry["release"].set()
                await settle_task(entry["task"])
