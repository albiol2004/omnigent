"""Tests for the typed session/turn config contract on ``omnigent.runner.harnessd``."""

from __future__ import annotations

import asyncio
from dataclasses import FrozenInstanceError
from typing import Any

import pytest

from omnigent.runner.harnessd import (
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
    PluginSpec,
    SessionLaunchConfig,
    SkillSpec,
    TurnRequestConfig,
    UsageSnapshot,
)
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from tests.runner.harnessd._fake_daemon import FakeClock, FakeHarnessdServer


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


def _sample_launch_config(
    session_id: str = "sess-contract",
    harness: str = "claude",
    cwd: str = "/tmp/project",
) -> SessionLaunchConfig:
    return SessionLaunchConfig(
        session_id=session_id,
        harness=harness,
        cwd=cwd,
        env={"XDG_CONFIG_HOME": "/tmp/iso/xdg"},
        model="claude-sonnet-4-5",
        reasoning_effort="high",
        account_key="acct-1",
        tools_key="tools-1",
        mcp_config={"srv": {"url": "http://127.0.0.1:8123"}},
        native_usage_baseline=UsageSnapshot(
            model="claude-sonnet-4-5",
            input_tokens=10,
            output_tokens=20,
            cache_read_tokens=5,
            cache_write_tokens=2,
            cost_usd=0.01,
            usage_seq=3,
        ),
        cost_control_mode="balanced",
        external_session_id="ext-123",
        system_prompt="You are a concise assistant.",
        append_system_prompt="Follow repo style rules.",
        instructions=("Rule one.", "Rule two."),
        skills=(
            SkillSpec(name="review"),
            SkillSpec(
                name="deploy",
                description="Deploy service",
                path="/tmp/skills/deploy",
                content="# Deploy",
            ),
        ),
        plugins=(
            PluginSpec(path="/tmp/plugins/a"),
            PluginSpec(path="/tmp/plugins/b", type="local"),
        ),
        setting_sources=("user", "project", "local"),
        permission_mode="acceptEdits",
        sandbox_mode="workspace-write",
        approval_policy="on-request",
        additional_dirs=("/tmp/extra-a", "/tmp/extra-b"),
    )


def _sample_turn_config(
    session_id: str = "sess-contract",
    turn_id: str = "turn-contract",
    prompt: str = "run checks",
) -> TurnRequestConfig:
    return TurnRequestConfig(
        session_id=session_id,
        turn_id=turn_id,
        prompt=prompt,
        input_items=({"type": "text", "text": "extra"},),
        model="claude-opus-4-1",
        reasoning_effort="medium",
        permission_mode="plan",
        idempotency_key="idem-1",
        resend=False,
    )


def test_skill_and_plugin_specs_omit_none_and_are_frozen() -> None:
    minimal_skill = SkillSpec(name="alpha")
    assert minimal_skill.to_dict() == {"name": "alpha"}
    with pytest.raises(FrozenInstanceError):
        minimal_skill.name = "beta"  # type: ignore[misc]

    full_skill = SkillSpec(
        name="alpha",
        description="desc",
        path="/tmp/alpha",
        content="body",
    )
    assert full_skill.to_dict() == {
        "name": "alpha",
        "description": "desc",
        "path": "/tmp/alpha",
        "content": "body",
    }

    minimal_plugin = PluginSpec(path="/tmp/p1")
    assert minimal_plugin.to_dict() == {"path": "/tmp/p1"}
    with pytest.raises(FrozenInstanceError):
        minimal_plugin.path = "/tmp/p2"  # type: ignore[misc]

    full_plugin = PluginSpec(path="/tmp/p1", type="local")
    assert full_plugin.to_dict() == {"path": "/tmp/p1", "type": "local"}


def test_session_launch_config_wire_params_minimal_full_and_empty_tuples() -> None:
    minimal = SessionLaunchConfig(session_id="s1", harness="opencode", cwd="/tmp/w")
    assert minimal.to_wire_params() == {
        "session_id": "s1",
        "harness": "opencode",
        "cwd": "/tmp/w",
    }

    full = _sample_launch_config()
    assert full.to_wire_params() == {
        "session_id": "sess-contract",
        "harness": "claude",
        "cwd": "/tmp/project",
        "env": {"XDG_CONFIG_HOME": "/tmp/iso/xdg"},
        "model": "claude-sonnet-4-5",
        "reasoning_effort": "high",
        "account_key": "acct-1",
        "tools_key": "tools-1",
        "mcp_config": {"srv": {"url": "http://127.0.0.1:8123"}},
        "native_usage_baseline": {
            "model": "claude-sonnet-4-5",
            "input_tokens": 10,
            "output_tokens": 20,
            "cache_read_tokens": 5,
            "cache_write_tokens": 2,
            "cost_usd": 0.01,
            "usage_seq": 3,
        },
        "cost_control_mode": "balanced",
        "external_session_id": "ext-123",
        "system_prompt": "You are a concise assistant.",
        "append_system_prompt": "Follow repo style rules.",
        "instructions": ["Rule one.", "Rule two."],
        "skills": [
            {"name": "review"},
            {
                "name": "deploy",
                "description": "Deploy service",
                "path": "/tmp/skills/deploy",
                "content": "# Deploy",
            },
        ],
        "plugins": [
            {"path": "/tmp/plugins/a"},
            {"path": "/tmp/plugins/b", "type": "local"},
        ],
        "setting_sources": ["user", "project", "local"],
        "permission_mode": "acceptEdits",
        "sandbox_mode": "workspace-write",
        "approval_policy": "on-request",
        "additional_dirs": ["/tmp/extra-a", "/tmp/extra-b"],
    }

    empty_lists = SessionLaunchConfig(
        session_id="s-empty",
        harness="claude",
        cwd="/tmp/w",
        native_usage_baseline={"model": "m", "input_tokens": 1},
        instructions=(),
        skills=(),
        plugins=(),
        setting_sources=(),
        additional_dirs=(),
    )
    assert empty_lists.to_wire_params() == {
        "session_id": "s-empty",
        "harness": "claude",
        "cwd": "/tmp/w",
        "native_usage_baseline": {"model": "m", "input_tokens": 1},
        "instructions": [],
        "skills": [],
        "plugins": [],
        "setting_sources": [],
        "additional_dirs": [],
    }

    # Real broker baseline has no model and uses cumulative_* names; never emit model: "".
    broker_baseline = SessionLaunchConfig(
        session_id="s-broker-base",
        harness="claude",
        cwd="/tmp/w",
        native_usage_baseline={
            "cumulative_input_tokens": 1328,
            "cumulative_output_tokens": 21,
            "cumulative_cache_read_input_tokens": 0,
            "cumulative_cost_usd": 0.0001433,
        },
    )
    base_wire = broker_baseline.to_wire_params()["native_usage_baseline"]
    assert "model" not in base_wire
    assert base_wire["input_tokens"] == 1328
    assert base_wire["output_tokens"] == 21
    assert base_wire["cache_read_tokens"] == 0
    assert base_wire["cost_usd"] == pytest.approx(0.0001433)


def test_turn_request_config_wire_params_minimal_and_full() -> None:
    minimal = TurnRequestConfig(session_id="s1", turn_id="t1", prompt="hi")
    assert minimal.to_wire_params() == {
        "session_id": "s1",
        "turn_id": "t1",
        "prompt": "hi",
    }

    full = _sample_turn_config()
    assert full.to_wire_params() == {
        "session_id": "sess-contract",
        "turn_id": "turn-contract",
        "prompt": "run checks",
        "input_items": [{"type": "text", "text": "extra"}],
        "model": "claude-opus-4-1",
        "reasoning_effort": "medium",
        "permission_mode": "plan",
        "idempotency_key": "idem-1",
        "resend": False,
    }


async def test_client_forwards_session_and_turn_config_contract() -> None:
    server = FakeHarnessdServer()
    await server.start()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            cfg = _sample_launch_config(session_id="sess-cli-cfg")
            await client.session_open_config(cfg)
            await client.session_open(
                "sess-cli-kw",
                cfg.harness,
                cfg.cwd,
                env=cfg.env,
                model=cfg.model,
                reasoning_effort=cfg.reasoning_effort,
                account_key=cfg.account_key,
                tools_key=cfg.tools_key,
                mcp_config=cfg.mcp_config,
                native_usage_baseline=cfg.native_usage_baseline,
                cost_control_mode=cfg.cost_control_mode,
                external_session_id=cfg.external_session_id,
                system_prompt=cfg.system_prompt,
                append_system_prompt=cfg.append_system_prompt,
                instructions=cfg.instructions,
                skills=cfg.skills,
                plugins=cfg.plugins,
                setting_sources=cfg.setting_sources,
                permission_mode=cfg.permission_mode,
                sandbox_mode=cfg.sandbox_mode,
                approval_policy=cfg.approval_policy,
                additional_dirs=cfg.additional_dirs,
            )
            await client.session_open("sess-cli-min", "claude", "/tmp/min")

            turn_cfg = _sample_turn_config(session_id="sess-cli-cfg", turn_id="t-cfg")
            await client.turn_start_config(turn_cfg)
            await client.turn_start(
                "sess-cli-kw",
                "t-kw",
                turn_cfg.prompt,
                input_items=turn_cfg.input_items,
                model=turn_cfg.model,
                reasoning_effort=turn_cfg.reasoning_effort,
                permission_mode=turn_cfg.permission_mode,
                idempotency_key=turn_cfg.idempotency_key,
                resend=turn_cfg.resend,
            )
            await client.turn_steer(
                "sess-cli-cfg",
                "adjust",
                turn_id="t-cfg",
                model="claude-sonnet-4-5",
                reasoning_effort="low",
                permission_mode="default",
            )
            await client.turn_steer("sess-cli-min", "plain steer")

        open_calls = [p for m, p in server.received_calls if m == "session.open"]
        assert open_calls[0] == cfg.to_wire_params()
        expected_kw = cfg.to_wire_params()
        expected_kw["session_id"] = "sess-cli-kw"
        assert open_calls[1] == expected_kw
        assert open_calls[2] == {
            "session_id": "sess-cli-min",
            "harness": "claude",
            "cwd": "/tmp/min",
        }

        start_calls = [p for m, p in server.received_calls if m == "turn.start"]
        assert start_calls[0] == turn_cfg.to_wire_params()
        expected_start_kw = turn_cfg.to_wire_params()
        expected_start_kw["session_id"] = "sess-cli-kw"
        expected_start_kw["turn_id"] = "t-kw"
        assert start_calls[1] == expected_start_kw

        steer_calls = [p for m, p in server.received_calls if m == "turn.steer"]
        assert steer_calls[0] == {
            "session_id": "sess-cli-cfg",
            "prompt": "adjust",
            "turn_id": "t-cfg",
            "model": "claude-sonnet-4-5",
            "reasoning_effort": "low",
            "permission_mode": "default",
        }
        assert steer_calls[1] == {"session_id": "sess-cli-min", "prompt": "plain steer"}
    finally:
        await server.stop()


async def test_bridge_forwards_session_and_turn_config_contract() -> None:
    server = FakeHarnessdServer()
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                cfg = _sample_launch_config(session_id="sess-br-cfg")
                await bridge.open_session_config(cfg)
                await bridge.open_session(
                    "sess-br-kw",
                    cfg.harness,
                    cfg.cwd,
                    env=cfg.env,
                    model=cfg.model,
                    reasoning_effort=cfg.reasoning_effort,
                    account_key=cfg.account_key,
                    tools_key=cfg.tools_key,
                    mcp_config=cfg.mcp_config,
                    native_usage_baseline=cfg.native_usage_baseline,
                    cost_control_mode=cfg.cost_control_mode,
                    external_session_id=cfg.external_session_id,
                    system_prompt=cfg.system_prompt,
                    append_system_prompt=cfg.append_system_prompt,
                    instructions=cfg.instructions,
                    skills=cfg.skills,
                    plugins=cfg.plugins,
                    setting_sources=cfg.setting_sources,
                    permission_mode=cfg.permission_mode,
                    sandbox_mode=cfg.sandbox_mode,
                    approval_policy=cfg.approval_policy,
                    additional_dirs=cfg.additional_dirs,
                )

                turn_cfg = _sample_turn_config(session_id="sess-br-cfg", turn_id="t-br-cfg")
                await bridge.start_turn_config(turn_cfg)
                await bridge.start_turn(
                    "sess-br-kw",
                    "t-br-kw",
                    turn_cfg.prompt,
                    input_items=turn_cfg.input_items,
                    model=turn_cfg.model,
                    reasoning_effort=turn_cfg.reasoning_effort,
                    permission_mode=turn_cfg.permission_mode,
                    idempotency_key=turn_cfg.idempotency_key,
                    resend=turn_cfg.resend,
                )

                state = bridge.get_session("sess-br-cfg")
                assert state is not None
                assert state.last_usage is not None
                assert state.last_usage.input_tokens == 10
                assert state.active_turn_id == "t-br-cfg"
            finally:
                await bridge.close()

        open_calls = [p for m, p in server.received_calls if m == "session.open"]
        assert open_calls[0] == cfg.to_wire_params()
        expected_kw = cfg.to_wire_params()
        expected_kw["session_id"] = "sess-br-kw"
        assert open_calls[1] == expected_kw

        start_calls = [p for m, p in server.received_calls if m == "turn.start"]
        assert start_calls[0] == turn_cfg.to_wire_params()
        expected_start_kw = turn_cfg.to_wire_params()
        expected_start_kw["session_id"] = "sess-br-kw"
        expected_start_kw["turn_id"] = "t-br-kw"
        assert start_calls[1] == expected_start_kw
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_runner_forwards_config_contract_and_set_model_effort_with_reconnect() -> None:
    server = FakeHarnessdServer()
    await server.start()
    replacement: FakeHarnessdServer | None = None
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                cfg = _sample_launch_config(session_id="sess-run-cfg", harness="claude-native")
                await runner.open_session_config(cfg)
                await runner.open_session(
                    "sess-run-kw",
                    "claude-native",
                    cfg.cwd,
                    env=cfg.env,
                    model=cfg.model,
                    reasoning_effort=cfg.reasoning_effort,
                    mcp_config=cfg.mcp_config,
                    external_session_id=cfg.external_session_id,
                    account_key=cfg.account_key,
                    tools_key=cfg.tools_key,
                    native_usage_baseline=cfg.native_usage_baseline,
                    cost_control_mode=cfg.cost_control_mode,
                    system_prompt=cfg.system_prompt,
                    append_system_prompt=cfg.append_system_prompt,
                    instructions=cfg.instructions,
                    skills=cfg.skills,
                    plugins=cfg.plugins,
                    setting_sources=cfg.setting_sources,
                    permission_mode=cfg.permission_mode,
                    sandbox_mode=cfg.sandbox_mode,
                    approval_policy=cfg.approval_policy,
                    additional_dirs=cfg.additional_dirs,
                )

                turn_cfg = _sample_turn_config(session_id="sess-run-cfg", turn_id="t-run-cfg")
                run_task = asyncio.create_task(runner.run_turn_config(turn_cfg))
                await client.ping()
                await runner.steer_turn(
                    "sess-run-cfg",
                    "focus on tests",
                    turn_id="t-run-cfg",
                    model="claude-sonnet-4-5",
                    reasoning_effort="low",
                    permission_mode="acceptEdits",
                )
                await server.emit_session_event(
                    "sess-run-cfg",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "t-run-cfg",
                        "status": "completed",
                        "turn_edge_id": "edge-cfg-1",
                    },
                )
                done_env = await run_task
                assert done_env.event_type == "turn.done"

                kw_task = asyncio.create_task(
                    runner.run_turn(
                        "sess-run-kw",
                        "t-run-kw",
                        "hi",
                        model="claude-opus-4-1",
                        reasoning_effort="high",
                        permission_mode="plan",
                    )
                )
                await client.ping()
                await server.emit_session_event(
                    "sess-run-kw",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "t-run-kw",
                        "status": "completed",
                        "turn_edge_id": "edge-cfg-2",
                    },
                )
                await kw_task

                model_res = await runner.set_model("sess-run-cfg", "claude-opus-4-1")
                effort_res = await runner.set_effort("sess-run-cfg", "high")
                assert model_res["model"] == "claude-opus-4-1"
                assert effort_res["reasoning_effort"] == "high"

                open_calls: list[dict[str, Any]] = [
                    p for m, p in server.received_calls if m == "session.open"
                ]
                expected_cfg = cfg.to_wire_params()
                expected_cfg["harness"] = "claude"
                assert open_calls[0] == expected_cfg
                expected_kw = dict(expected_cfg)
                expected_kw["session_id"] = "sess-run-kw"
                assert open_calls[1] == expected_kw

                start_calls = [p for m, p in server.received_calls if m == "turn.start"]
                assert start_calls[0] == turn_cfg.to_wire_params()
                assert start_calls[1] == {
                    "session_id": "sess-run-kw",
                    "turn_id": "t-run-kw",
                    "prompt": "hi",
                    "model": "claude-opus-4-1",
                    "reasoning_effort": "high",
                    "permission_mode": "plan",
                }
                steer_call = next(p for m, p in server.received_calls if m == "turn.steer")
                assert steer_call == {
                    "session_id": "sess-run-cfg",
                    "prompt": "focus on tests",
                    "turn_id": "t-run-cfg",
                    "model": "claude-sonnet-4-5",
                    "reasoning_effort": "low",
                    "permission_mode": "acceptEdits",
                }

                # Verify set_model / set_effort reconnect after daemon restart.
                runtime_dir = server.runtime_dir
                await server.stop()
                replacement = FakeHarnessdServer(runtime_dir=runtime_dir)
                await replacement.start()
                reconnected_model = await runner.set_model("sess-run-cfg", "claude-sonnet-4-5")
                reconnected_effort = await runner.set_effort("sess-run-cfg", "low")
                assert reconnected_model["model"] == "claude-sonnet-4-5"
                assert reconnected_effort["reasoning_effort"] == "low"
                assert (
                    "session.set_model",
                    {"session_id": "sess-run-cfg", "model": "claude-sonnet-4-5"},
                ) in replacement.received_calls
                assert (
                    "session.set_effort",
                    {"session_id": "sess-run-cfg", "reasoning_effort": "low"},
                ) in replacement.received_calls
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        if replacement is not None:
            await replacement.stop()
        await server.stop()
