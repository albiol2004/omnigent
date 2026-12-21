"""Tests for M2 v2 routing gates, BrokerPolicyEvaluator, and HarnessdV2SessionRunner."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from omnigent.runner.harness_v2_config import (
    DSH_ACP_FLAG_ENV_VAR,
    HARNESS_V2_ENV_VAR,
    is_dsh_acp_flag_enabled,
)
from omnigent.runner.harnessd import (
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    BrokerPolicyEvaluator,
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
    LegacyTuiFallbackRequiredError,
    should_route_harness_v2,
)
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from tests.runner.harnessd._fake_daemon import FakeClock, FakeHarnessdServer


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


@pytest.mark.parametrize(
    "harness_id",
    ["opencode", "opencode-native", "deepseek", "dsh", "claude", "codex"],
)
def test_should_route_harness_v2_defaults_off_for_every_harness(harness_id: str) -> None:
    assert should_route_harness_v2(harness_id, env={}) is False


def test_should_route_harness_v2_opencode_flag_does_not_route_deepseek_or_claude() -> None:
    env = {HARNESS_V2_ENV_VAR: "opencode"}
    assert should_route_harness_v2("opencode", env=env) is True
    assert should_route_harness_v2("opencode-native", env=env) is True
    assert should_route_harness_v2("deepseek", env=env) is False
    assert should_route_harness_v2("claude", env=env) is False


def test_should_route_harness_v2_deepseek_requires_own_dsh_acp_opt_in_flag() -> None:
    env_without_dsh_flag = {HARNESS_V2_ENV_VAR: "deepseek"}
    assert should_route_harness_v2("deepseek", env=env_without_dsh_flag) is False
    assert should_route_harness_v2("dsh", env=env_without_dsh_flag) is False

    for truthy in ("1", "true", "TRUE", "yes", "on"):
        env_with_dsh_flag = {
            HARNESS_V2_ENV_VAR: "deepseek",
            DSH_ACP_FLAG_ENV_VAR: truthy,
        }
        assert is_dsh_acp_flag_enabled(env=env_with_dsh_flag) is True
        assert should_route_harness_v2("deepseek", env=env_with_dsh_flag) is True
        assert should_route_harness_v2("dsh", env=env_with_dsh_flag) is True

    for falsy in ("", "0", "false", "no", "off", "maybe"):
        env_with_false_flag = {
            HARNESS_V2_ENV_VAR: "deepseek",
            DSH_ACP_FLAG_ENV_VAR: falsy,
        }
        assert is_dsh_acp_flag_enabled(env=env_with_false_flag) is False
        assert should_route_harness_v2("deepseek", env=env_with_false_flag) is False


def test_should_route_harness_v2_all_only_routes_m2_shipped_harnesses() -> None:
    env = {HARNESS_V2_ENV_VAR: "all"}
    assert should_route_harness_v2("opencode", env=env) is True
    assert should_route_harness_v2("deepseek", env=env) is False
    assert should_route_harness_v2("claude", env=env) is False
    assert should_route_harness_v2("codex", env=env) is False

    env_with_dsh = {HARNESS_V2_ENV_VAR: "all", DSH_ACP_FLAG_ENV_VAR: "1"}
    assert should_route_harness_v2("deepseek", env=env_with_dsh) is True
    assert should_route_harness_v2("claude", env=env_with_dsh) is False


async def test_broker_policy_evaluator_posts_matching_wire_shape_and_returns_verdict() -> None:
    captured: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append((request.url.path, json.loads(request.content.decode("utf-8"))))
        return httpx.Response(
            200,
            json={
                "result": POLICY_ACTION_ALLOW,
                "reason": "ok",
                "data": {"sanitized": True},
            },
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=transport,
    ) as http_client:
        evaluator = BrokerPolicyEvaluator(http_client)
        verdict = await evaluator(
            "sess-1",
            "eval-1",
            "PHASE_TOOL_CALL",
            {"target": "shell", "command": "ls"},
        )

    assert captured == [
        (
            "/v1/sessions/sess-1/policies/evaluate",
            {
                "event": {
                    "type": "PHASE_TOOL_CALL",
                    "target": "shell",
                    "data": {"target": "shell", "command": "ls"},
                }
            },
        )
    ]
    assert verdict.action == POLICY_ACTION_ALLOW
    assert verdict.reason == "ok"
    assert verdict.data == {"sanitized": True}


@pytest.mark.parametrize("phase", ["PHASE_REQUEST", "PHASE_TOOL_CALL", "PHASE_TOOL_RESULT"])
@pytest.mark.parametrize("failure_mode", ["http_500", "timeout", "invalid_json", "missing_result"])
async def test_broker_policy_evaluator_fails_closed_for_m2_phases(
    phase: str,
    failure_mode: str,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        if failure_mode == "http_500":
            return httpx.Response(500, json={"error": "boom"})
        if failure_mode == "timeout":
            raise httpx.ReadTimeout("broker timed out")
        if failure_mode == "invalid_json":
            return httpx.Response(200, content=b"{not-json")
        return httpx.Response(200, json={"unexpected": "shape"})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=transport,
    ) as http_client:
        evaluator = BrokerPolicyEvaluator(http_client)
        verdict = await evaluator("sess-fail", "eval-fail", phase, {"target": "bash"})

    assert verdict.action == POLICY_ACTION_DENY


async def test_broker_policy_evaluator_fails_open_for_advisory_llm_request() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"error": "down"})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=transport,
    ) as http_client:
        evaluator = BrokerPolicyEvaluator(http_client)
        verdict = await evaluator("sess-llm", "eval-llm", "PHASE_LLM_REQUEST", {})

    assert verdict.action == POLICY_ACTION_ALLOW


async def test_runner_executes_turn_steer_cancel_and_resume_against_fake_daemon() -> None:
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
            runner = HarnessdV2SessionRunner(bridge)
            try:
                open_res = await runner.open_session(
                    "sess-oc-1",
                    "opencode-native",
                    "/tmp/project",
                    env={
                        "OPENCODE_DB": "/tmp/oc/db.sqlite",
                        "XDG_CONFIG_HOME": "/tmp/oc/xdg",
                        "UNRELATED": "ignore",
                    },
                    model="opencode/test-model",
                    external_session_id="ext-prev-123",
                )
                assert open_res.external_session_id == "ext-prev-123"
                open_call = next(p for m, p in server.received_calls if m == "session.open")
                assert open_call["harness"] == "opencode"
                assert open_call["external_session_id"] == "ext-prev-123"

                # Turn runs to completion on turn.done.
                turn_task = asyncio.create_task(
                    runner.run_turn("sess-oc-1", "turn-1", "hello world")
                )
                for _ in range(10):
                    state = bridge.get_session("sess-oc-1")
                    if state is not None and state.active_turn_id == "turn-1":
                        break
                    await client.ping()
                await runner.steer_turn("sess-oc-1", "keep it short")
                await server.emit_session_event(
                    "sess-oc-1",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "turn-1",
                        "status": "completed",
                        "turn_edge_id": "edge-1",
                    },
                )
                done_env = await turn_task
                assert done_env.event_type == "turn.done"
                assert done_env.event["turn_id"] == "turn-1"

                steer_call = next(p for m, p in server.received_calls if m == "turn.steer")
                assert steer_call == {
                    "session_id": "sess-oc-1",
                    "turn_id": "turn-1",
                    "prompt": "keep it short",
                }

                # Cancel unwinds cleanly when daemon emits turn.cancelled.
                await bridge.start_turn("sess-oc-1", "turn-2", "long task")
                cancel_task = asyncio.create_task(
                    runner.cancel_turn("sess-oc-1", "turn-2", reason="user")
                )
                await clock.wait_until_sleeping()
                await server.emit_session_event(
                    "sess-oc-1",
                    2,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "turn-2",
                        "turn_edge_id": "edge-2",
                        "reason": "user",
                    },
                )
                await client.ping()
                await client.flush_events()
                cancel_res = await cancel_task
                assert cancel_res.stage == "interrupted"

                # Unsupported non-M2 harness is rejected up front.
                with pytest.raises(ValueError, match="Unsupported M2 v2 harness"):
                    await runner.open_session("sess-bad", "claude", "/tmp/project")
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_tui_attach_opens_detached_pty_and_requires_legacy_opt_out() -> None:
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
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(
                    "sess-tui",
                    "opencode",
                    "/tmp/tui-work",
                    env={
                        "OPENCODE_DB": "/tmp/iso/opencode.db",
                        "XDG_CONFIG_HOME": "/tmp/iso/xdg-config",
                        "XDG_DATA_HOME": "/tmp/iso/xdg-data",
                        "NOT_FORWARDED": "secret",
                    },
                    external_session_id="oc-ext-99",
                )

                with pytest.raises(LegacyTuiFallbackRequiredError):
                    await runner.open_tui_attach("sess-tui", legacy_server_url_required=True)

                handle = await runner.open_tui_attach("sess-tui", cols=120, rows=40)
                assert handle.pid == 9001
                assert handle.cols == 120
                assert handle.rows == 40
                pty_call = next(p for m, p in server.received_calls if m == "pty.open")
                assert pty_call["command"] == "opencode"
                assert pty_call["args"] == ["--session", "oc-ext-99"]
                assert pty_call["cwd"] == "/tmp/tui-work"
                assert pty_call["env"] == {
                    "OPENCODE_DB": "/tmp/iso/opencode.db",
                    "XDG_CONFIG_HOME": "/tmp/iso/xdg-config",
                    "XDG_DATA_HOME": "/tmp/iso/xdg-data",
                }
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_tui_attach_without_external_session_id_raises() -> None:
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
            runner = HarnessdV2SessionRunner(bridge)
            try:
                with pytest.raises(ValueError, match="external_session_id"):
                    await runner.open_tui_attach("sess-no-ext")
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
