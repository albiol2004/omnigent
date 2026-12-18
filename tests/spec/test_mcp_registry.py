"""Catalog declarations survive spec translation without creating local transports."""

from __future__ import annotations

import pytest
import yaml

from omnigent.errors import OmnigentError
from omnigent.inner.loader import load_agent_def
from omnigent.runner.mcp_manager import RunnerMcpManager
from omnigent.spec import load
from omnigent.spec.omnigent import agent_def_to_agent_spec, agent_spec_to_agent_def
from omnigent.spec.parser import _parse_inline_mcp_servers, _parse_registry_mcp_server


def registry_spec(tmp_path):
    (tmp_path / "config.yaml").write_text(
        yaml.safe_dump(
            {
                "spec_version": 1,
                "name": "catalog-agent",
                "executor": {"model": "test-model", "config": {"harness": "openai-agents"}},
                "tools": {
                    "tracker": {"type": "mcp", "transport": "registry", "tools": ["whoami"]}
                },
            }
        )
    )
    return load(tmp_path, expand_env=False)


def test_registry_round_trip_keeps_reference_and_tool_restriction(tmp_path):
    spec = registry_spec(tmp_path)
    config = spec.mcp_servers[0]
    assert config.name == "tracker"
    assert config.transport == "registry"
    assert config.tools == ["whoami"]
    assert config.url is None
    assert config.command is None
    restored = agent_def_to_agent_spec(agent_spec_to_agent_def(spec))
    assert restored.mcp_servers == spec.mcp_servers


@pytest.mark.parametrize("override", ["url", "command", "env", "headers", "auth", "profile"])
def test_inline_registry_rejects_connection_overrides(override):
    with pytest.raises(OmnigentError, match="cannot override"):
        _parse_inline_mcp_servers(
            {"tracker": {"type": "mcp", "transport": "registry", override: "override"}}
        )


def test_native_registry_keeps_an_empty_allowlist():
    config = _parse_registry_mcp_server("tracker", {"tools": []}, "test")
    assert config.tools == []


@pytest.mark.parametrize("nested", [False, True])
def test_legacy_registry_references_require_native_config(nested):
    tools = {"tracker": {"type": "mcp", "transport": "registry"}}
    if nested:
        tools = {"child": {"type": "agent", "tools": tools}}
    with pytest.raises(ValueError, match=r"require native config\.yaml"):
        load_agent_def({"name": "legacy", "tools": tools})


@pytest.mark.asyncio
async def test_runner_does_not_start_a_local_transport_for_catalog_services(tmp_path):
    manager = RunnerMcpManager()
    spec = registry_spec(tmp_path)
    await manager.prewarm(spec)
    result = await manager.schemas_for(spec)
    assert result.schemas == []
    assert result.failures == {}


def test_registry_selection_is_isolated_and_preserves_authored_restrictions(tmp_path):
    from omnigent.mcp_selection import registry_selection_labels, selected_mcp_spec
    from omnigent.server.runtime_compatibility import registry_services
    from omnigent.spec.types import AgentSpec, MCPServerConfig

    source = registry_spec(tmp_path)
    source.sub_agents = [
        AgentSpec(
            spec_version=1,
            name="child",
            mcp_servers=[MCPServerConfig(name="nested", transport="registry")],
        )
    ]
    services = ["service" + str(i).zfill(33) for i in range(40)]
    labels = registry_selection_labels(source, services)
    assert all(len(k) <= 128 and len(v) <= 256 for k, v in labels.items())
    selected = selected_mcp_spec(source, labels)
    assert registry_services(selected) == {"tracker", "nested", *services}
    assert selected.mcp_servers[0].tools == ["whoami"]
    assert registry_services(source) == {"tracker", "nested"}
    assert registry_services(selected_mcp_spec(source, dict.fromkeys(labels, "0"))) == {
        "tracker",
        "nested",
    }
    for transport in ["http", "stdio"]:
        plain = AgentSpec(
            spec_version=1,
            name="custom",
            mcp_servers=[MCPServerConfig(name="custom", transport=transport)],
        )
        assert not registry_services(plain)


def test_mcp_registry_opt_out_strips_registry_selections_and_refuses_explicit(tmp_path):
    from omnigent.mcp_selection import registry_selection_labels, selected_mcp_spec
    from omnigent.server.runtime_compatibility import registry_services
    from omnigent.spec.types import AgentSpec, MCPServerConfig

    (tmp_path / "config.yaml").write_text(
        yaml.safe_dump(
            {
                "spec_version": 1,
                "name": "contained",
                "mcp_registry": False,
                "executor": {"model": "test-model", "config": {"harness": "claude-native"}},
                "tools": {
                    "context": {
                        "type": "mcp",
                        "command": "/bin/true",
                        "args": [],
                        "tools": ["search_items"],
                    }
                },
            }
        )
    )
    spec = load(tmp_path, expand_env=False)
    assert spec.mcp_registry is False
    assert spec.loads_user_settings is True

    selected = selected_mcp_spec(spec, {"omnigent.mcp_service.brainy": "1"})
    assert [s.name for s in selected.mcp_servers] == ["context"]

    with pytest.raises(OmnigentError, match="does not use the MCP registry"):
        registry_selection_labels(spec, ["brainy"])

    mixed = AgentSpec(
        spec_version=1,
        name="contained",
        mcp_registry=False,
        mcp_servers=[
            MCPServerConfig(name="context", transport="stdio"),
            MCPServerConfig(name="brainy", transport="registry"),
        ],
    )
    assert [s.name for s in selected_mcp_spec(mixed, {}).mcp_servers] == ["context"]
    assert registry_services(mixed) == set()

    (tmp_path / "config.yaml").write_text(
        yaml.safe_dump({"spec_version": 1, "name": "bad", "mcp_registry": "no"})
    )
    with pytest.raises(OmnigentError, match="mcp_registry must be a boolean"):
        load(tmp_path, expand_env=False)


def test_legacy_loader_preserves_mcp_registry_opt_out(tmp_path):
    from omnigent.mcp_selection import registry_selection_labels, selected_mcp_spec

    legacy_path = tmp_path / "contained.yaml"
    legacy_path.write_text(
        yaml.safe_dump(
            {
                "name": "contained",
                "prompt": "Stay contained.",
                "mcp_registry": False,
                "executor": {"model": "test-model", "harness": "claude-native"},
            }
        )
    )
    spec = load(legacy_path, expand_env=False)
    assert spec.mcp_registry is False
    assert selected_mcp_spec(spec, {"omnigent.mcp_service.docs": "1"}).mcp_servers == []
    with pytest.raises(OmnigentError, match="does not use the MCP registry"):
        registry_selection_labels(spec, ["docs"])


@pytest.mark.parametrize("mcp_registry", [False, True])
def test_mcp_registry_flag_round_trips_both_directions(mcp_registry: bool):
    from omnigent.inner.datamodel import AgentDef
    from omnigent.inner.datamodel import ExecutorSpec as OmniExecutorSpec
    from omnigent.spec.types import AgentSpec, ExecutorSpec

    native = AgentSpec(
        spec_version=1,
        name="roundtrip",
        instructions="Follow rules.",
        mcp_registry=mcp_registry,
        executor=ExecutorSpec(
            type="omnigent",
            model="test-model",
            config={"harness": "claude-native"},
        ),
    )
    agent_def = agent_spec_to_agent_def(native)
    assert agent_def.mcp_registry is mcp_registry
    assert agent_def_to_agent_spec(agent_def).mcp_registry is mcp_registry

    legacy_def = AgentDef(
        name="roundtrip",
        prompt="Follow rules.",
        mcp_registry=mcp_registry,
        executor=OmniExecutorSpec(model="test-model", harness="claude-native"),
    )
    translated_spec = agent_def_to_agent_spec(legacy_def)
    assert translated_spec.mcp_registry is mcp_registry
    assert agent_spec_to_agent_def(translated_spec).mcp_registry is mcp_registry
