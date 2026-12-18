"""Tests for the builtin agents discovery route (``GET /v1/agents``).

The app fixture does not trigger the lifespan event that seeds
built-in agents, so the test database starts empty. We seed a
test agent directly via the agent_store to verify the endpoint works.
"""

from __future__ import annotations

import httpx
import pytest_asyncio
from fastapi import FastAPI

from omnigent.db.utils import builtin_agent_id, generate_agent_id
from omnigent.stores.agent_store.sqlalchemy_store import SqlAlchemyAgentStore


@pytest_asyncio.fixture()
async def _seeded_agent(db_uri: str) -> str:
    """Seed a built-in (session_id=None) agent and return its ID."""
    agent_store = SqlAlchemyAgentStore(db_uri)
    agent_id = generate_agent_id()
    agent_store.create(agent_id, name="test-builtin", bundle_location="test:///bundle")
    return agent_id


async def test_list_builtin_agents_empty(client: httpx.AsyncClient) -> None:
    """GET /v1/agents with no agents returns an empty paginated list."""
    resp = await client.get("/v1/agents")
    assert resp.status_code == 200
    body = resp.json()
    assert "data" in body
    assert isinstance(body["data"], list)
    assert "has_more" in body


async def test_list_builtin_agents_with_limit(client: httpx.AsyncClient) -> None:
    """Limit parameter constrains the result size."""
    resp = await client.get("/v1/agents?limit=1")
    assert resp.status_code == 200
    body = resp.json()
    assert len(body["data"]) <= 1


async def test_list_builtin_agents_seeded(
    client: httpx.AsyncClient,
    _seeded_agent: str,
) -> None:
    """A seeded agent appears in the list."""
    resp = await client.get("/v1/agents?limit=100")
    assert resp.status_code == 200
    ids = [a["id"] for a in resp.json()["data"]]
    assert _seeded_agent in ids


async def test_list_builtin_agents_response_shape(
    client: httpx.AsyncClient,
    _seeded_agent: str,
) -> None:
    """Each agent object has the expected fields."""
    resp = await client.get("/v1/agents?limit=100")
    assert resp.status_code == 200
    for agent in resp.json()["data"]:
        assert "id" in agent
        assert "name" in agent
        assert "created_at" in agent
    # An untrimmed deployment reports an empty list, never a missing field.
    assert resp.json()["suppressed_agent_names"] == []


async def test_builtin_flag_distinguishes_seeded_from_registered(
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    ``builtin`` is True only for a server-seeded agent (deterministic,
    name-derived id); an operator/user-registered template (random id)
    reports False. The Web UI picker keys its supersession policy on this:
    a same-named upload may shadow a registered template but never a seeded
    built-in.
    """
    agent_store = SqlAlchemyAgentStore(db_uri)
    seeded_id = builtin_agent_id("polly")
    agent_store.create(seeded_id, name="polly", bundle_location="test:///polly")
    registered_id = generate_agent_id()
    agent_store.create(registered_id, name="my-agent", bundle_location="test:///mine")

    resp = await client.get("/v1/agents?limit=100")
    assert resp.status_code == 200
    by_id = {a["id"]: a for a in resp.json()["data"]}
    assert by_id[seeded_id]["builtin"] is True
    assert by_id[registered_id]["builtin"] is False


async def test_suppressed_agents_are_hidden_and_named(
    app: FastAPI,
    client: httpx.AsyncClient,
    db_uri: str,
) -> None:
    """
    A suppressed packaged built-in is left out of the list, named, and kept.

    The names let a client that also discovers agents from session history
    (the web picker) drop a hidden built-in instead of resurfacing it as a
    custom agent. An operator's own agent is never suppressed.
    """
    agent_store = SqlAlchemyAgentStore(db_uri)
    agent_store.create(builtin_agent_id("polly"), name="polly", bundle_location="test:///p")
    agent_store.create(
        builtin_agent_id("house-agent"), name="house-agent", bundle_location="test:///h"
    )
    app.state.suppressed_agent_names = frozenset({"polly", "debby"})

    resp = await client.get("/v1/agents?limit=100")

    assert resp.status_code == 200
    body = resp.json()
    names = [a["name"] for a in body["data"]]
    assert "polly" not in names
    assert "house-agent" in names
    assert body["suppressed_agent_names"] == ["debby", "polly"]
    # Hidden, not deleted: sessions bound to the row can still resolve it.
    assert agent_store.get_by_name("polly") is not None


async def test_agent_catalog_and_upload_strip_registry_servers_when_opted_out(
    db_uri: str,
    tmp_path,
) -> None:
    """Catalog GET and upload responses omit registry MCP declarations when mcp_registry=false."""
    import yaml

    from omnigent.runtime.agent_cache import AgentCache
    from omnigent.server.auth import UnifiedAuthProvider
    from omnigent.server.bundles import content_bundle_location
    from omnigent.server.routes.builtin_agents import create_builtin_agents_router
    from omnigent.stores.artifact_store.local import LocalArtifactStore
    from tests._helpers.session import bundle_files

    agent_store = SqlAlchemyAgentStore(db_uri)
    artifact_store = LocalArtifactStore(str(tmp_path / "artifacts"))
    agent_cache = AgentCache(artifact_store=artifact_store, cache_dir=tmp_path / "cache")
    app = FastAPI()
    app.include_router(
        create_builtin_agents_router(
            agent_store,
            agent_cache,
            artifact_store=artifact_store,
            auth_provider=UnifiedAuthProvider(source="header", local_single_user=False),
        ),
        prefix="/v1",
    )
    alice = {"X-Forwarded-Email": "alice@example.com"}

    def _bundle(name: str, *, mcp_registry: bool) -> bytes:
        config = yaml.safe_dump(
            {
                "spec_version": 1,
                "name": name,
                "mcp_registry": mcp_registry,
                "executor": {"model": "test-model", "config": {"harness": "claude-native"}},
                "tools": {
                    "docs": {"type": "mcp", "transport": "registry"},
                    "custom": {
                        "type": "mcp",
                        "transport": "http",
                        "url": "https://example.com/mcp",
                    },
                },
            }
        ).encode()
        return bundle_files({"config.yaml": config})

    opted_out_bundle = _bundle("contained-agent", mcp_registry=False)
    server_id = builtin_agent_id("contained-builtin")
    location = content_bundle_location(server_id, opted_out_bundle)
    artifact_store.put(location, opted_out_bundle)
    agent_store.create(server_id, name="contained-builtin", bundle_location=location)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        upload = await c.post(
            "/v1/agents",
            headers=alice,
            files={"bundle": ("bundle.tar.gz", opted_out_bundle, "application/gzip")},
        )
        assert upload.status_code == 200, upload.text
        uploaded = upload.json()
        assert [srv["name"] for srv in uploaded["mcp_servers"]] == ["custom"]

        user_list = await c.get("/v1/agents", params={"scope": "user"}, headers=alice)
        assert user_list.status_code == 200, user_list.text
        assert [srv["name"] for srv in user_list.json()["data"][0]["mcp_servers"]] == ["custom"]

        detail = await c.get(f"/v1/agents/{uploaded['id']}", headers=alice)
        assert detail.status_code == 200, detail.text
        assert [srv["name"] for srv in detail.json()["mcp_servers"]] == ["custom"]

        catalog = await c.get("/v1/agents", headers=alice)
        assert catalog.status_code == 200, catalog.text
        by_id = {row["id"]: row for row in catalog.json()["data"]}
        assert [srv["name"] for srv in by_id[server_id]["mcp_servers"]] == ["custom"]

        builtin_detail = await c.get(f"/v1/agents/{server_id}", headers=alice)
        assert builtin_detail.status_code == 200, builtin_detail.text
        assert [srv["name"] for srv in builtin_detail.json()["mcp_servers"]] == ["custom"]

        opted_in_bundle = _bundle("open-agent", mcp_registry=True)
        opted_in_upload = await c.post(
            "/v1/agents",
            headers=alice,
            files={"bundle": ("bundle.tar.gz", opted_in_bundle, "application/gzip")},
        )
        assert opted_in_upload.status_code == 200, opted_in_upload.text
        assert {srv["name"] for srv in opted_in_upload.json()["mcp_servers"]} == {
            "docs",
            "custom",
        }
