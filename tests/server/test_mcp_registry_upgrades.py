"""Comprehensive tests for MCP registry upgrades:

1. Wildcard tools (``tools: ["*"]``) vs explicit allowlist.
2. ``default_enabled`` auto-attachment on session creation (JSON & bundle upload)
   and ``default_enabled_registry_labels`` edge cases.
3. Standard MCP OAuth discovery (RFC 9728 + RFC 8414) + Dynamic Client
   Registration (RFC 7591) caching, exchange, refresh, and async ``begin``.
4. Uniform registry MCP tool exposure across ALL 4 native harnesses
   (claude-native, codex-native, cursor-native, antigravity-native).
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import shutil
import tarfile
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
import yaml
from fastapi import FastAPI
from mcp.types import CallToolResult, TextContent, Tool
from pydantic import ValidationError

from omnigent.harnesses.antigravity_native import bridge as antigravity_bridge
from omnigent.harnesses.claude_native import bridge as claude_bridge
from omnigent.harnesses.codex_native import app_server as codex_app_server
from omnigent.harnesses.codex_native import bridge as codex_bridge
from omnigent.harnesses.cursor_native import bridge as cursor_bridge
from omnigent.mcp_selection import MCP_SELECTION_PREFIX
from omnigent.runner.native import ResolvedSpec
from omnigent.server.auth import RESERVED_USER_LOCAL, AuthProvider
from omnigent.server.mcp_policy_adapter import McpPolicyAdapter, McpPolicyContext
from omnigent.server.mcp_registry import (
    McpRegistry,
    McpRegistryConfig,
    McpService,
    OAuthConfig,
)
from omnigent.server.registry_gateway import execute_registry_tool, registry_tools
from omnigent.server.routes.connections_base import (
    ConnectionError,
    ConnectStart,
    create_connection_router,
)
from omnigent.server.routes.mcp_registry import create_mcp_registry_router
from omnigent.server.session_mcp_selection import default_enabled_registry_labels
from omnigent.spec.types import AgentSpec, ExecutorSpec, MCPServerConfig
from omnigent.stores.credential_store.secret_cipher import LocalFileSecretCipher
from omnigent.stores.credential_store.sqlalchemy_store import CredentialStore
from tests.server.test_credential_store import _FakeCipher


class _TestIdentity(AuthProvider):
    def get_user_id(self, request: Any) -> str | None:
        return request.headers.get("x-test-user")


def _make_bundle(
    name: str,
    *,
    harness: str = "claude-native",
    skills_filter: str | None = None,
    mcp_servers: dict[str, Any] | None = None,
) -> bytes:
    config: dict[str, Any] = {
        "spec_version": 1,
        "name": name,
        "executor": {"config": {"harness": harness}},
    }
    if skills_filter is not None:
        config["skills"] = skills_filter
    if mcp_servers:
        config["tools"] = mcp_servers
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        raw = yaml.safe_dump(config).encode("utf-8")
        info = tarfile.TarInfo(name="config.yaml")
        info.size = len(raw)
        tar.addfile(info, io.BytesIO(raw))
    return buf.getvalue()


def _service(**kwargs: Any) -> McpService:
    return McpService.model_validate(
        {
            "id": "brainy",
            "title": "Brainy",
            "url": "https://mcp.brainy.test/mcp",
            "auth": "bearer",
            "tools": ["*"],
            **kwargs,
        }
    )


# ── 1. Wildcard tools (tools: ["*"]) ─────────────────────────────────────────


def test_service_allows_tool_wildcard_vs_explicit() -> None:
    wild = _service(tools=["*"])
    assert wild.allows_tool("anything") is True
    assert wild.allows_tool("search_docs") is True

    strict = _service(tools=["read_ticket", "list_tickets"])
    assert strict.allows_tool("read_ticket") is True
    assert strict.allows_tool("list_tickets") is True
    assert strict.allows_tool("delete_ticket") is False


@pytest.mark.asyncio
async def test_execute_wildcard_exposes_all_and_allows_any_tool(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = CredentialStore(db_uri, _FakeCipher())
    store.upsert("alice", "mcp:brainy", secret={"access_token": "tok"}, metadata={})
    store.upsert("alice", "mcp:strict", secret={"access_token": "tok"}, metadata={})
    registry = McpRegistry(
        McpRegistryConfig(
            services=[
                _service(id="brainy", tools=["*"]),
                _service(id="strict", tools=["read_item"]),
            ]
        ),
        store,
    )

    def upstream(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(405)
        if request.method == "DELETE":
            return httpx.Response(200)
        message = json.loads(request.content)
        if "id" not in message:
            return httpx.Response(202)
        method = message["method"]
        if method == "initialize":
            result: dict[str, Any] = {
                "protocolVersion": "2025-11-25",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mock", "version": "1"},
            }
        elif method == "tools/list":
            result = {
                "tools": [
                    {"name": "read_item", "inputSchema": {"type": "object"}},
                    {"name": "write_item", "inputSchema": {"type": "object"}},
                ]
            }
        else:
            result = {
                "content": [{"type": "text", "text": f"called:{message['params']['name']}"}],
                "isError": False,
            }
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})

    client_cls = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kwargs: client_cls(transport=httpx.MockTransport(upstream), **kwargs),
    )

    wild_tools = await registry.execute("brainy", "alice", SimpleNamespace())
    assert [t.name for t in wild_tools] == ["read_item", "write_item"]
    call_result = await registry.execute("brainy", "alice", SimpleNamespace(), tool="write_item")
    assert call_result.content[0].text == "called:write_item"

    strict_tools = await registry.execute("strict", "alice", SimpleNamespace())
    assert [t.name for t in strict_tools] == ["read_item"]
    with pytest.raises(ConnectionError, match="not allowed"):
        await registry.execute("strict", "alice", SimpleNamespace(), tool="write_item")


@pytest.mark.asyncio
async def test_policy_adapter_and_gateway_respect_wildcard_and_agent_subset(
    db_uri: str,
) -> None:
    store = CredentialStore(db_uri, _FakeCipher())
    svc = _service(id="brainy", auth="none", tools=["*"])
    registry = McpRegistry(McpRegistryConfig(services=[svc]), store)
    backend = AsyncMock()
    backend.list_tools.return_value = [
        Tool(name="search", inputSchema={"type": "object"}),
        Tool(name="write", inputSchema={"type": "object"}),
    ]
    backend.call_tool.return_value = CallToolResult(
        content=[TextContent(type="text", text="ok")], isError=False
    )
    app_state = SimpleNamespace(mcp_registry=registry, mcp_gateway_backend=backend)
    request = SimpleNamespace(app=SimpleNamespace(state=app_state))

    # Full wildcard (agent has tools=None)
    spec_all = AgentSpec(
        spec_version=1,
        mcp_servers=[MCPServerConfig(name="brainy", transport="registry")],
    )
    discovered = await registry_tools(registry, request, spec_all, "alice")  # type: ignore[arg-type]
    assert [t["name"] for t in discovered] == ["brainy__search", "brainy__write"]

    # Agent narrows to ["search"] even though catalog service is ["*"]
    spec_subset = AgentSpec(
        spec_version=1,
        mcp_servers=[MCPServerConfig(name="brainy", transport="registry", tools=["search"])],
    )
    subset_discovered = await registry_tools(registry, request, spec_subset, "alice")  # type: ignore[arg-type]
    assert [t["name"] for t in subset_discovered] == ["brainy__search"]

    adapter = McpPolicyAdapter(None, None, None, None)  # type: ignore[arg-type]
    ctx = McpPolicyContext(
        conversation=SimpleNamespace(id="conv_1", archived=False),  # type: ignore[arg-type]
        config=MCPServerConfig(name="brainy", transport="registry"),
        service=svc,
        credential_user="alice",
        policy_actor=None,
    )
    listed = await adapter.list_tools(request, ctx)  # type: ignore[arg-type]
    assert [t["name"] for t in listed] == ["search", "write"]

    res = await execute_registry_tool(
        request,  # type: ignore[arg-type]
        SimpleNamespace(id="conv_1", archived=False),  # type: ignore[arg-type]
        MCPServerConfig(name="brainy", transport="registry"),
        "brainy__write",
        {},
        "alice",
    )
    assert res == {"result": {"output": "ok"}, "isError": False}


# ── 2. default_enabled auto-attachment ───────────────────────────────────────


@pytest.mark.asyncio
async def test_default_enabled_registry_labels_rules(db_uri: str) -> None:
    store = CredentialStore(db_uri, _FakeCipher())
    store.upsert("alice", "mcp:brainy", secret={"access_token": "tok"}, metadata={})
    store.upsert("alice", "mcp:suite", secret={"access_token": "tok"}, metadata={})
    store.upsert("alice", "mcp:notion", secret={"access_token": "tok"}, metadata={})
    # m365 is NOT connected for alice
    registry = McpRegistry(
        McpRegistryConfig(
            services=[
                _service(id="brainy", default_enabled=True),
                _service(id="suite", default_enabled=True),
                _service(id="m365", default_enabled=True),
                _service(id="notion", default_enabled=False),
                _service(id="admin", default_enabled=True, auth="none", allowed_users=["bob"]),
            ]
        ),
        store,
    )
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(mcp_registry=registry)))

    # Standard spec: brainy & suite auto-attach; m365 (disconnected), notion
    # (not default), and admin (disallowed) do not.
    plain_spec = AgentSpec(spec_version=1)
    labels = await default_enabled_registry_labels(request, plain_spec, "alice")  # type: ignore[arg-type]
    assert labels == {
        MCP_SELECTION_PREFIX + "brainy": "1",
        MCP_SELECTION_PREFIX + "suite": "1",
    }

    # Explicit opt-out via existing_labels ("0")
    labels_optout_one = await default_enabled_registry_labels(
        request,  # type: ignore[arg-type]
        plain_spec,
        "alice",
        existing_labels={MCP_SELECTION_PREFIX + "suite": "0"},
    )
    assert labels_optout_one == {MCP_SELECTION_PREFIX + "brainy": "1"}

    # Explicit opt-out via explicit_selection_provided=True (e.g. mcp_registry_services=[])
    assert (
        await default_enabled_registry_labels(
            request,  # type: ignore[arg-type]
            plain_spec,
            "alice",
            explicit_selection_provided=True,
        )
        == {}
    )

    # Named sub-agent does not inherit defaults
    assert (
        await default_enabled_registry_labels(
            request,  # type: ignore[arg-type]
            plain_spec,
            "alice",
            sub_agent_name="helper",
        )
        == {}
    )

    # Restricted agent (skills_filter="none" -> loads_user_settings=False) does not auto-inherit
    restricted_spec = AgentSpec(spec_version=1, skills_filter="none")
    assert (
        await default_enabled_registry_labels(request, restricted_spec, "alice")  # type: ignore[arg-type]
        == {}
    )

    # Conflicting non-registry server in agent spec is skipped; non-conflicting
    # default still attaches.
    conflict_spec = AgentSpec(
        spec_version=1,
        mcp_servers=[
            MCPServerConfig(name="brainy", transport="http", url="https://custom.local/mcp")
        ],
    )
    labels_conflict = await default_enabled_registry_labels(request, conflict_spec, "alice")  # type: ignore[arg-type]
    assert labels_conflict == {MCP_SELECTION_PREFIX + "suite": "1"}

    # Legacy host lacking CAP_MCP_REGISTRY skips auto-attach cleanly instead of failing
    legacy_host = SimpleNamespace(hello=SimpleNamespace(capabilities=[]))
    legacy_request = SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(
                mcp_registry=registry,
                host_registry=SimpleNamespace(get=lambda _hid: legacy_host),
            )
        )
    )
    assert (
        await default_enabled_registry_labels(
            legacy_request,  # type: ignore[arg-type]
            plain_spec,
            "alice",
            host_id="host_legacy",
        )
        == {}
    )


@pytest.mark.asyncio
async def test_session_creation_auto_attaches_default_enabled_services(
    runtime_init: Any, db_uri: str, tmp_path: Path
) -> None:
    from omnigent.runtime import get_agent_cache, get_agent_store, get_conversation_store
    from omnigent.server.app import create_app
    from omnigent.stores.artifact_store.local import LocalArtifactStore
    from omnigent.stores.file_store.sqlalchemy_store import SqlAlchemyFileStore

    key_file = tmp_path / "cred.key"
    key_file.write_bytes(os.urandom(32))
    os.chmod(key_file, 0o600)
    store = CredentialStore(db_uri, LocalFileSecretCipher(key_file))
    store.upsert(RESERVED_USER_LOCAL, "mcp:brainy", secret={"access_token": "tok"}, metadata={})
    store.upsert(RESERVED_USER_LOCAL, "mcp:notion", secret={"access_token": "tok"}, metadata={})
    registry = McpRegistry(
        McpRegistryConfig(
            services=[
                _service(id="brainy", default_enabled=True),
                _service(id="suite", default_enabled=True),  # disconnected
                _service(id="notion", default_enabled=False),  # connected, not default
            ]
        ),
        store,
    )
    app = create_app(
        agent_store=get_agent_store(),
        conversation_store=get_conversation_store(),
        agent_cache=get_agent_cache(),
        artifact_store=LocalArtifactStore(str(tmp_path / "artifacts")),
        file_store=SqlAlchemyFileStore(db_uri),
        mcp_registry=registry,
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Catalog exposes default_enabled and connected status
        catalog = await client.get("/v1/mcp-registry/services")
        assert catalog.status_code == 200
        by_id = {item["id"]: item for item in catalog.json()["data"]}
        assert by_id["brainy"]["default_enabled"] is True
        assert by_id["brainy"]["connected"] is True
        assert by_id["suite"]["default_enabled"] is True
        assert by_id["suite"]["connected"] is False
        assert by_id["notion"]["default_enabled"] is False
        assert by_id["notion"]["connected"] is True

        # 1. Multipart bundle session creation auto-attaches connected default_enabled (brainy)
        created_bundle = await client.post(
            "/v1/sessions",
            data={"metadata": json.dumps({"title": "Bundle default"})},
            files={
                "bundle": (
                    "agent.tar.gz",
                    _make_bundle("default-agent"),
                    "application/gzip",
                )
            },
        )
        assert created_bundle.status_code == 201, created_bundle.text
        sid_bundle = created_bundle.json()["session_id"]
        agent_id = created_bundle.json()["agent_id"]
        agent_info = await client.get(f"/v1/sessions/{sid_bundle}/agent")
        assert [(s["name"], s["transport"]) for s in agent_info.json()["mcp_servers"]] == [
            ("brainy", "registry")
        ]

        # 2. JSON session creation auto-attaches brainy when mcp_registry_services is omitted
        created_json = await client.post("/v1/sessions", json={"agent_id": agent_id})
        assert created_json.status_code == 201, created_json.text
        sid_json = created_json.json()["id"]
        agent_json = await client.get(f"/v1/sessions/{sid_json}/agent")
        assert [(s["name"], s["transport"]) for s in agent_json.json()["mcp_servers"]] == [
            ("brainy", "registry")
        ]

        # 3. Explicit empty list opts out of default_enabled services
        created_optout = await client.post(
            "/v1/sessions", json={"agent_id": agent_id, "mcp_registry_services": []}
        )
        assert created_optout.status_code == 201, created_optout.text
        agent_optout = await client.get(f"/v1/sessions/{created_optout.json()['id']}/agent")
        assert agent_optout.json()["mcp_servers"] == []

        # 4. Restricted agent (skills: "none") does NOT auto-attach defaults
        created_restricted = await client.post(
            "/v1/sessions",
            data={"metadata": json.dumps({"title": "Restricted"})},
            files={
                "bundle": (
                    "agent.tar.gz",
                    _make_bundle("restricted-agent", skills_filter="none"),
                    "application/gzip",
                )
            },
        )
        assert created_restricted.status_code == 201, created_restricted.text
        agent_restricted = await client.get(
            f"/v1/sessions/{created_restricted.json()['session_id']}/agent"
        )
        assert agent_restricted.json()["mcp_servers"] == []

        # 5. Conflicting custom server in bundle does not fail session creation
        created_conflict = await client.post(
            "/v1/sessions",
            data={"metadata": json.dumps({"title": "Conflict"})},
            files={
                "bundle": (
                    "agent.tar.gz",
                    _make_bundle(
                        "conflict-agent",
                        mcp_servers={
                            "brainy": {"type": "mcp", "url": "https://custom.local/mcp"}
                        },
                    ),
                    "application/gzip",
                )
            },
        )
        assert created_conflict.status_code == 201, created_conflict.text
        agent_conflict = await client.get(
            f"/v1/sessions/{created_conflict.json()['session_id']}/agent"
        )
        assert [(s["name"], s["transport"]) for s in agent_conflict.json()["mcp_servers"]] == [
            ("brainy", "http")
        ]


# ── 3. MCP OAuth Discovery (RFC 9728 + 8414) + DCR (RFC 7591) ────────────────


def test_oauth_config_validation_backwards_compatible() -> None:
    # discover=False still strictly requires authorize_url, token_url, client_id
    with pytest.raises(ValidationError, match="authorize_url"):
        OAuthConfig()
    with pytest.raises(ValidationError, match="client_id"):
        OAuthConfig(
            authorize_url="https://auth.example.test/authorize",
            token_url="https://auth.example.test/token",
        )
    # discover=True allows all three to be omitted
    cfg = OAuthConfig(discover=True)
    assert cfg.discover is True
    assert cfg.authorize_url is None
    assert cfg.token_url is None
    assert cfg.client_id is None


@pytest.mark.asyncio
async def test_oauth_discovery_dcr_caching_exchange_and_refresh(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OMNIGENT_MCP_OAUTH_STATE_SECRET", "discovery-signing-key-32-chars-long!")
    entry = _service(
        id="notion",
        title="Notion",
        url="https://mcp.notion.test/v1/mcp",
        auth="oauth",
        oauth={"discover": True},
        tools=["*"],
    )
    store = CredentialStore(db_uri, _FakeCipher())
    registry = McpRegistry(
        McpRegistryConfig(public_url="https://omnigent.local", services=[entry]), store
    )
    app = FastAPI()
    app.state.mcp_registry = registry
    app.state.mcp_registry_auth = _TestIdentity()
    app.include_router(create_mcp_registry_router(registry, _TestIdentity()), prefix="/v1")

    seen_requests: list[tuple[str, str]] = []
    dcr_calls = 0

    def upstream(request: httpx.Request) -> httpx.Response:
        nonlocal dcr_calls
        url = str(request.url)
        seen_requests.append((request.method, url))
        if url == "https://mcp.notion.test/.well-known/oauth-protected-resource/v1/mcp":
            return httpx.Response(
                200,
                json={
                    "resource": "https://mcp.notion.test/v1/mcp",
                    "authorization_servers": ["https://auth.notion.test"],
                },
            )
        if url == "https://auth.notion.test/.well-known/oauth-authorization-server":
            return httpx.Response(
                200,
                json={
                    "authorization_endpoint": "https://auth.notion.test/oauth/authorize",
                    "token_endpoint": "https://auth.notion.test/oauth/token",
                    "registration_endpoint": "https://auth.notion.test/oauth/register",
                },
            )
        if url == "https://auth.notion.test/oauth/register" and request.method == "POST":
            dcr_calls += 1
            body = json.loads(request.content)
            assert body["client_name"] == "Omnigent"
            expected_base = str(registry.config.public_url).rstrip("/")
            assert body["redirect_uris"] == [f"{expected_base}/v1/connections/mcp-notion/callback"]
            assert body["grant_types"] == ["authorization_code", "refresh_token"]
            assert body["response_types"] == ["code"]
            assert body["token_endpoint_auth_method"] == "none"
            return httpx.Response(
                201,
                json={"client_id": f"dcr-client-{dcr_calls}", "client_secret": "dcr-sec"},
            )
        if url == "https://auth.notion.test/oauth/token" and request.method == "POST":
            form = parse_qs(request.content.decode())
            assert form["client_id"] == ["dcr-client-1"]
            assert form["client_secret"] == ["dcr-sec"]
            assert form["resource"] == ["https://mcp.notion.test/v1/mcp"]
            if form["grant_type"] == ["authorization_code"]:
                return httpx.Response(
                    200,
                    json={
                        "access_token": "tok-initial",
                        "refresh_token": "ref-1",
                        "token_type": "Bearer",
                        "expires_in": 0,  # immediately expired to exercise refresh
                    },
                )
            assert form["grant_type"] == ["refresh_token"]
            assert form["refresh_token"] == ["ref-1"]
            return httpx.Response(
                200,
                json={
                    "access_token": "tok-refreshed",
                    "refresh_token": "ref-2",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                },
            )
        return httpx.Response(404)

    client_cls = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kwargs: client_cls(transport=httpx.MockTransport(upstream), **kwargs),
    )

    async with client_cls(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        headers={"x-test-user": "alice"},
    ) as browser:
        # First login runs discovery + DCR
        start = await browser.get("/v1/connections/mcp-notion/connect?return_to=/settings/mcp")
        assert start.status_code == 302
        loc = urlsplit(start.headers["location"])
        assert f"{loc.scheme}://{loc.netloc}{loc.path}" == "https://auth.notion.test/oauth/authorize"
        q = parse_qs(loc.query)
        assert q["client_id"] == ["dcr-client-1"]
        assert q["resource"] == ["https://mcp.notion.test/v1/mcp"]
        assert q["code_challenge_method"] == ["S256"]
        assert dcr_calls == 1

        # Second login reuses cached DCR client with ZERO new discovery/DCR calls
        seen_before = len(seen_requests)
        start2 = await browser.get("/v1/connections/mcp-notion/connect?return_to=/settings/mcp")
        assert start2.status_code == 302
        assert len(seen_requests) == seen_before
        state = parse_qs(urlsplit(start2.headers["location"]).query)["state"][0]

        # Callback exchanges authorization code using cached DCR client + token_url
        callback = await browser.get(
            "/v1/connections/mcp-notion/callback",
            params={"code": "auth-code-123", "state": state},
        )
        assert callback.status_code == 302
        assert callback.headers["location"] == "/settings/mcp?mcp-notion=connected"

    # Token refresh uses cached DCR client + token_url with zero re-discovery
    seen_before_refresh = len(seen_requests)
    refreshed = await registry.token(entry, "alice", app.state)
    assert refreshed == "tok-refreshed"
    assert dcr_calls == 1
    assert seen_requests[seen_before_refresh:] == [
        ("POST", "https://auth.notion.test/oauth/token")
    ]

    # Changing public_url (redirect_uri) invalidates cache and re-registers
    registry.config.public_url = "https://omnigent-new.local"
    seen_requests.clear()
    resolved_new = await registry.resolve_oauth(entry)
    assert resolved_new.client_id == "dcr-client-2"
    assert dcr_calls == 2


@pytest.mark.asyncio
async def test_oauth_discovery_fallbacks_static_client_and_https_validation(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OMNIGENT_MCP_OAUTH_STATE_SECRET", "discovery-signing-key-32-chars-long!")
    store = CredentialStore(db_uri, _FakeCipher())

    # 1. Path-scoped PRM returns 404 -> root PRM; RFC 8414 returns 404 -> OIDC well-known;
    #    static client_id skips DCR POST.
    entry_static = _service(
        id="m365",
        url="https://mcp.m365.test/deep/path",
        auth="oauth",
        oauth={"discover": True, "client_id": "static-client-id"},
    )
    registry = McpRegistry(
        McpRegistryConfig(public_url="https://omnigent.local", services=[entry_static]), store
    )

    def fallback_upstream(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == "https://mcp.m365.test/.well-known/oauth-protected-resource":
            return httpx.Response(200, json={"authorization_servers": ["https://idp.m365.test"]})
        if url == "https://idp.m365.test/.well-known/openid-configuration":
            return httpx.Response(
                200,
                json={
                    "authorization_endpoint": "https://idp.m365.test/authorize",
                    "token_endpoint": "https://idp.m365.test/token",
                },
            )
        return httpx.Response(404)

    client_cls = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kwargs: client_cls(transport=httpx.MockTransport(fallback_upstream), **kwargs),
    )
    resolved = await registry.resolve_oauth(entry_static)
    assert resolved.client_id == "static-client-id"
    assert resolved.authorize_url == "https://idp.m365.test/authorize"
    assert resolved.token_url == "https://idp.m365.test/token"
    assert resolved.resource == "https://mcp.m365.test/deep/path"

    # 2. Discovered HTTP endpoint rejected when allow_http=False, accepted when allow_http=True
    def http_upstream(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("/.well-known/oauth-protected-resource"):
            return httpx.Response(
                200, json={"authorization_servers": ["http://insecure.auth.test"]}
            )
        if url == "http://insecure.auth.test/.well-known/oauth-authorization-server":
            return httpx.Response(
                200,
                json={
                    "authorization_endpoint": "http://insecure.auth.test/auth",
                    "token_endpoint": "http://insecure.auth.test/token",
                },
            )
        return httpx.Response(404)

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kwargs: client_cls(transport=httpx.MockTransport(http_upstream), **kwargs),
    )
    strict_entry = _service(
        id="stricthttp",
        url="https://mcp.strict.test",
        auth="oauth",
        oauth={"discover": True, "client_id": "cid"},
        allow_http=False,
    )
    strict_reg = McpRegistry(
        McpRegistryConfig(public_url="https://omnigent.local", services=[strict_entry]), store
    )
    with pytest.raises(ConnectionError, match="unsafe authorization_server URL"):
        await strict_reg.resolve_oauth(strict_entry)

    dev_entry = _service(
        id="devhttp",
        url="http://localhost:9000/mcp",
        auth="oauth",
        oauth={"discover": True, "client_id": "cid"},
        allow_http=True,
    )
    dev_reg = McpRegistry(
        McpRegistryConfig(public_url="http://localhost:6767", services=[dev_entry]), store
    )
    dev_resolved = await dev_reg.resolve_oauth(dev_entry)
    assert dev_resolved.authorize_url == "http://insecure.auth.test/auth"
    assert dev_resolved.token_url == "http://insecure.auth.test/token"


@pytest.mark.asyncio
async def test_connection_router_supports_sync_and_async_begin() -> None:
    class _StubStore:
        def get(self, _user_id: str) -> None:
            return None

        def delete(self, _user_id: str) -> bool:
            return True

    class _SyncHooks:
        provider = "syncprov"
        store = _StubStore()

        def signing_key(self) -> str:
            return "sync-signing-key-32-characters-long!"

        def status_fields(self, _conn: Any) -> dict[str, Any]:
            return {}

        def begin(self, _request: Any, _build_state: Any) -> ConnectStart:
            return ConnectStart(authorize_url="https://sync.example.test/auth")

        async def complete(self, _u: str, _c: str, _claims: dict[str, Any]) -> None:
            return None

    class _AsyncHooks(_SyncHooks):
        provider = "asyncprov"

        async def begin(self, _request: Any, _build_state: Any) -> ConnectStart:
            await asyncio.sleep(0)
            return ConnectStart(authorize_url="https://async.example.test/auth")

    app = FastAPI()
    app.include_router(create_connection_router(_SyncHooks()), prefix="/v1")
    app.include_router(create_connection_router(_AsyncHooks()), prefix="/v1")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r_sync = await client.get("/v1/connections/syncprov/connect")
        assert r_sync.status_code == 302
        assert r_sync.headers["location"] == "https://sync.example.test/auth"

        r_async = await client.get("/v1/connections/asyncprov/connect")
        assert r_async.status_code == 302
        assert r_async.headers["location"] == "https://async.example.test/auth"


# ── 4. All 4 Native Harnesses Expose Registry MCP Tools via serve-mcp ────────


def test_all_four_native_harnesses_configure_shared_serve_mcp(tmp_path: Path) -> None:
    bdir = tmp_path / "bridge"
    bdir.mkdir()

    claude_cfg = claude_bridge.build_mcp_config(bdir)
    assert "serve-mcp" in claude_cfg["mcpServers"]["omnigent"]["args"]

    codex_toml = codex_app_server._codex_mcp_server_config_section(bdir)
    assert "[mcp_servers.omnigent]" in codex_toml
    assert "serve-mcp" in codex_toml
    codex_overrides = codex_bridge.codex_mcp_config_overrides(bdir)
    assert any("serve-mcp" in item for item in codex_overrides)

    cursor_cfg = cursor_bridge.build_mcp_config(bdir)
    assert "serve-mcp" in cursor_cfg["mcpServers"]["omnigent"]["args"]

    agy_cfg = antigravity_bridge.build_mcp_config(bdir)
    assert "serve-mcp" in agy_cfg["mcpServers"]["omnigent"]["args"]
    # agy omits enabledTools so all dynamic serve-mcp tools (including registry tools) are exposed
    assert "enabledTools" not in agy_cfg["mcpServers"]["omnigent"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "harness_name",
    ["claude-native", "codex-native", "cursor-native", "antigravity-native"],
)
async def test_all_four_native_harnesses_expose_and_call_registry_tools(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    harness_name: str,
) -> None:
    from tests.runner.conftest import _FakeProcessManager, _ScriptedHarnessClient, _sse
    from tests.runner.test_comment_relay import _switch_app, _SwitchableServerClient

    # Isolate each harness's bridge root under tmp_path
    monkeypatch.setattr(cursor_bridge, "_BRIDGE_ROOT", tmp_path / "cursor-bridges")
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(tmp_path / "data"))

    session_id = f"conv_{uuid.uuid4().hex[:12]}"
    rpc_calls: list[tuple[str, dict[str, Any]]] = []

    class _RegistryGatewayClient(_SwitchableServerClient):
        async def post(self, url: str, **kwargs: Any) -> _SwitchableServerClient._Response:
            payload = kwargs.get("json", {})
            method = payload.get("method")
            if method == "tools/list":
                rpc_calls.append((url, payload))
                assert url == "/v1/mcp/brainy"
                return self._Response(
                    {
                        "result": {
                            "tools": [
                                {
                                    "name": "search_memory",
                                    "description": "Search Brainy memory",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {"q": {"type": "string"}},
                                    },
                                }
                            ]
                        }
                    }
                )
            if method == "tools/call":
                rpc_calls.append((url, payload))
                assert url == "/v1/mcp/brainy"
                assert payload["params"]["name"] == "search_memory"
                return self._Response(
                    {
                        "result": {
                            "content": [
                                {
                                    "type": "text",
                                    "text": json.dumps({"hits": [payload["params"]["arguments"]]}),
                                }
                            ],
                            "isError": False,
                        }
                    }
                )
            return self._Response({})

    spec = AgentSpec(
        spec_version=1,
        executor=ExecutorSpec(type="omnigent", config={"harness": harness_name}),
        mcp_servers=[MCPServerConfig(name="brainy", transport="registry")],
    )
    turn_finished = asyncio.Event()
    harness_client = _ScriptedHarnessClient(
        [
            _sse({"type": "response.created", "response": {"id": "resp_1"}}),
            _sse({"type": "response.completed", "response": {"id": "resp_1"}}),
        ],
        stream_finished=turn_finished,
    )
    server_client = _RegistryGatewayClient("registry-agent")
    app = _switch_app(
        tmp_path,
        server_client,
        {"registry-agent": ResolvedSpec(spec=spec, workdir=tmp_path)},
        process_manager=_FakeProcessManager(harness_client),
    )

    if harness_name == "claude-native":
        bridge_dir = claude_bridge.prepare_bridge_dir(session_id, workspace=tmp_path)
    elif harness_name == "codex-native":
        bridge_dir = codex_bridge.bridge_dir_for_bridge_id(session_id)
    elif harness_name == "cursor-native":
        bridge_dir = cursor_bridge.bridge_dir_for_session_id(session_id)
    else:
        bridge_dir = antigravity_bridge.bridge_dir_for_bridge_id(session_id)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://runner"
        ) as client:
            try:
                resp = await client.post(
                    f"/v1/sessions/{session_id}/events",
                    json={
                        "type": "message",
                        "role": "user",
                        "agent_id": "registry-agent",
                        "content": [{"type": "input_text", "text": "Use Brainy"}],
                    },
                )
                assert resp.status_code == 202, resp.text
                await asyncio.wait_for(turn_finished.wait(), timeout=5.0)

                # serve-mcp tools/list exposes brainy__search_memory identically on all 4 harnesses
                listed = claude_bridge._handle_mcp_request("tools/list", {}, bridge_dir)["tools"]
                names = {t["name"] for t in listed}
                assert "brainy__search_memory" in names

                # serve-mcp tools/call dispatches via relay -> ProxyMcpManager -> /v1/mcp/brainy
                called = await asyncio.to_thread(
                    claude_bridge._handle_mcp_request,
                    "tools/call",
                    {"name": "brainy__search_memory", "arguments": {"q": "roadmap"}},
                    bridge_dir,
                )
                assert not called.get("isError")
                assert json.loads(called["content"][0]["text"]) == {"hits": [{"q": "roadmap"}]}
                assert any(
                    url == "/v1/mcp/brainy" and body.get("method") == "tools/call"
                    for url, body in rpc_calls
                )
            finally:
                await client.delete(f"/v1/sessions/{session_id}")
    finally:
        shutil.rmtree(bridge_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_cursor_auto_create_starts_relay_before_launching_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from omnigent.entities.session_resources import SessionResourceView
    from omnigent.harnesses.cursor_native import main as cursor_main
    from omnigent.runner.native import orchestration as native_orch
    from omnigent.runner.resource_registry import SessionResourceRegistry
    from tests.runner.helpers import NullServerClient

    monkeypatch.setenv("RUNNER_SERVER_URL", "http://127.0.0.1:6767")
    monkeypatch.setattr(cursor_bridge, "_BRIDGE_ROOT", tmp_path / "cursor-bridges")
    monkeypatch.setattr(cursor_main, "resolve_cursor_executable", lambda: "/usr/bin/cursor-agent")
    monkeypatch.setattr(cursor_bridge, "approve_mcp_server_for_workspace", lambda _w: None)
    monkeypatch.setattr(
        "omnigent.harnesses.cursor_native.forwarder.supervise_cursor_forwarder",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "omnigent.harnesses.cursor_native.permissions.supervise_cursor_transcript_elicitations",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "omnigent.harnesses.cursor_native.usage.supervise_cursor_usage_forwarder",
        AsyncMock(return_value=None),
    )

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setattr(
        native_orch,
        "_pi_native_launch_config",
        AsyncMock(
            return_value=SimpleNamespace(
                workspace=workspace,
                terminal_launch_args=[],
                external_session_id=None,
                model_override=None,
                completion_receipts=False,
                fork_carry_history=False,
            )
        ),
    )

    events: list[str] = []

    async def _spy_relay(session_id: str, **kwargs: Any) -> None:
        del session_id, kwargs
        events.append("ensure_comment_relay")

    class _SpyRegistry(SessionResourceRegistry):
        terminal_registry = None

        async def launch_required_terminal(
            self, *, session_id: str, **_kwargs: Any
        ) -> SessionResourceView:
            events.append("launch_required_terminal")
            return SessionResourceView(
                id="terminal_cursor_main",
                type="terminal",
                session_id=session_id,
                name="cursor:main",
                metadata={"terminal_name": "cursor", "session_key": "main", "running": True},
            )

    await native_orch._auto_create_cursor_terminal(
        f"conv_{uuid.uuid4().hex[:12]}",
        _SpyRegistry(),  # type: ignore[arg-type]
        lambda _sid, _evt: None,
        server_client=NullServerClient(),  # type: ignore[arg-type]
        ensure_comment_relay=_spy_relay,
    )
    assert events == ["ensure_comment_relay", "launch_required_terminal"]
