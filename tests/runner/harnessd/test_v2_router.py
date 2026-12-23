"""Tests for M2 v2 routing gates, BrokerPolicyEvaluator, and HarnessdV2SessionRunner."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from omnigent.runner.harness_v2_config import (
    CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR,
    DSH_ACP_FLAG_ENV_VAR,
    HARNESS_V2_ENV_VAR,
    is_dsh_acp_flag_enabled,
)
from omnigent.runner.harnessd import (
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    ROUTABLE_V2_HARNESSES,
    BrokerPolicyEvaluator,
    ClaudeAccountSwitchDisabledError,
    ClaudeAccountSwitchForbiddenError,
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
    LegacyTuiFallbackRequiredError,
    has_routable_v2_harnesses,
    should_route_harness_v2,
)
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from tests.runner.harnessd._fake_daemon import FakeClock, FakeHarnessdServer

_V2_CAPS: tuple[str, ...] = (
    "structured-harness-v1",
    "event-ack-v2",
    "harness-v2:claude",
    "harness-v2:codex",
    "harness-v2:opencode",
)
_V2_BROKER_BODY: dict[str, Any] = {"labels": {"omnigent.runner.adapter": "v2"}}


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


@pytest.mark.parametrize(
    "harness_id",
    [
        "opencode",
        "opencode-native",
        "deepseek",
        "dsh",
        "claude",
        "codex",
        "codex-native",
        "native-codex",
        "agy",
        "agy-native",
        "native-agy",
        "antigravity",
        "antigravity-native",
        "native-antigravity",
        "cursor",
        "cursor-native",
        "native-cursor",
        "cursor-agent",
    ],
)
def test_should_route_harness_v2_defaults_for_every_harness(harness_id: str) -> None:
    expected_default = harness_id in {
        "opencode",
        "opencode-native",
        "claude",
        "codex",
        "codex-native",
        "native-codex",
    }
    assert should_route_harness_v2(harness_id, env={}) is expected_default
    assert should_route_harness_v2(harness_id, env={HARNESS_V2_ENV_VAR: "off"}) is False


def test_should_route_harness_v2_agy_flag_routes_only_antigravity_aliases() -> None:
    assert "agy" in ROUTABLE_V2_HARNESSES
    for flag_value in ("antigravity", "agy", "antigravity-native"):
        env = {HARNESS_V2_ENV_VAR: flag_value}
        for alias in (
            "agy",
            "agy-native",
            "native-agy",
            "antigravity",
            "antigravity-native",
            "native-antigravity",
        ):
            assert should_route_harness_v2(alias, env=env) is True
        assert should_route_harness_v2("cursor", env=env) is False
        assert should_route_harness_v2("codex", env=env) is False
        assert should_route_harness_v2("opencode", env=env) is False
        assert should_route_harness_v2("deepseek", env=env) is False
        assert should_route_harness_v2("claude", env=env) is False


def test_should_route_harness_v2_cursor_flag_routes_only_cursor_aliases() -> None:
    assert "cursor" in ROUTABLE_V2_HARNESSES
    for flag_value in ("cursor", "cursor-agent", "cursor-native"):
        env = {HARNESS_V2_ENV_VAR: flag_value}
        for alias in ("cursor", "cursor-native", "native-cursor", "cursor-agent"):
            assert should_route_harness_v2(alias, env=env) is True
        assert should_route_harness_v2("agy", env=env) is False
        assert should_route_harness_v2("codex", env=env) is False
        assert should_route_harness_v2("opencode", env=env) is False
        assert should_route_harness_v2("deepseek", env=env) is False
        assert should_route_harness_v2("claude", env=env) is False


def test_has_routable_v2_harnesses_true_for_agy_and_cursor_flags() -> None:
    assert has_routable_v2_harnesses(env={HARNESS_V2_ENV_VAR: "agy"}) is True
    assert has_routable_v2_harnesses(env={HARNESS_V2_ENV_VAR: "antigravity"}) is True
    assert has_routable_v2_harnesses(env={HARNESS_V2_ENV_VAR: "cursor"}) is True
    assert has_routable_v2_harnesses(env={HARNESS_V2_ENV_VAR: "cursor-agent"}) is True


def test_should_route_harness_v2_codex_flag_routes_only_codex_aliases() -> None:
    assert "codex" in ROUTABLE_V2_HARNESSES
    for flag_value in ("codex", "codex-native"):
        env = {HARNESS_V2_ENV_VAR: flag_value}
        assert should_route_harness_v2("codex", env=env) is True
        assert should_route_harness_v2("codex-native", env=env) is True
        assert should_route_harness_v2("native-codex", env=env) is True
        assert should_route_harness_v2("opencode", env=env) is False
        assert should_route_harness_v2("deepseek", env=env) is False
        assert should_route_harness_v2("claude", env=env) is False
        assert should_route_harness_v2("agy", env=env) is False
        assert should_route_harness_v2("cursor", env=env) is False


def test_has_routable_v2_harnesses_true_for_codex_flag() -> None:
    assert has_routable_v2_harnesses(env={}) is True
    assert has_routable_v2_harnesses(env={HARNESS_V2_ENV_VAR: "off"}) is False
    assert has_routable_v2_harnesses(env={HARNESS_V2_ENV_VAR: "codex"}) is True
    assert has_routable_v2_harnesses(env={HARNESS_V2_ENV_VAR: "codex-native"}) is True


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


def test_should_route_harness_v2_all_only_routes_shipped_harnesses() -> None:
    env = {HARNESS_V2_ENV_VAR: "all"}
    assert should_route_harness_v2("opencode", env=env) is True
    assert should_route_harness_v2("codex", env=env) is True
    assert should_route_harness_v2("claude", env=env) is True
    assert should_route_harness_v2("agy", env=env) is True
    assert should_route_harness_v2("cursor", env=env) is True
    assert should_route_harness_v2("deepseek", env=env) is False

    env_with_dsh = {HARNESS_V2_ENV_VAR: "all", DSH_ACP_FLAG_ENV_VAR: "1"}
    assert should_route_harness_v2("deepseek", env=env_with_dsh) is True
    assert should_route_harness_v2("codex", env=env_with_dsh) is True
    assert should_route_harness_v2("claude", env=env_with_dsh) is True
    assert should_route_harness_v2("agy", env=env_with_dsh) is True
    assert should_route_harness_v2("cursor", env=env_with_dsh) is True


def test_should_route_harness_v2_claude_flag_routes_only_claude_aliases() -> None:
    assert "claude" in ROUTABLE_V2_HARNESSES
    for alias in ("claude", "claude-native", "native-claude", "claude-sdk"):
        assert should_route_harness_v2(alias, env={}) is True
        assert should_route_harness_v2(alias, env={HARNESS_V2_ENV_VAR: "off"}) is False

    for flag_value in ("claude", "claude-native", "claude-sdk"):
        env = {HARNESS_V2_ENV_VAR: flag_value}
        assert has_routable_v2_harnesses(env=env) is True
        assert should_route_harness_v2("claude", env=env) is True
        assert should_route_harness_v2("claude-native", env=env) is True
        assert should_route_harness_v2("native-claude", env=env) is True
        assert should_route_harness_v2("claude-sdk", env=env) is True
        assert should_route_harness_v2("opencode", env=env) is False
        assert should_route_harness_v2("codex", env=env) is False
        assert should_route_harness_v2("deepseek", env=env) is False
        assert should_route_harness_v2("agy", env=env) is False
        assert should_route_harness_v2("cursor", env=env) is False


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

    # The broker only accepts this id format; anything else is a 400.
    elicitation_id = captured[0][1].pop("_omnigent_elicitation_id")
    assert elicitation_id.startswith("elicit_evaluate_")
    assert len(bytes.fromhex(elicitation_id.removeprefix("elicit_evaluate_"))) == 16
    assert captured == [
        (
            "/v1/sessions/sess-1/policies/evaluate",
            {
                "event": {
                    "type": "PHASE_TOOL_CALL",
                    "target": "shell",
                    "data": {"name": "shell", "arguments": {"command": "ls"}},
                    "context": {},
                }
            },
        )
    ]
    assert verdict.action == POLICY_ACTION_ALLOW
    assert verdict.reason == "ok"
    assert verdict.data == {"sanitized": True}


def _advancing_sleep(clock: Any) -> Callable[[float], Awaitable[None]]:
    async def _sleep(seconds: float) -> None:
        await clock.advance(seconds)

    return _sleep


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
        clock = FakeClock()
        evaluator = BrokerPolicyEvaluator(http_client, clock=clock, sleep=_advancing_sleep(clock))
        verdict = await evaluator("sess-fail", "eval-fail", phase, {"target": "bash"})

    assert verdict.action == POLICY_ACTION_DENY


async def test_broker_policy_evaluator_waits_out_a_broker_restart() -> None:
    """Real 25 s broker outage: every command was refused at the first failed connection."""
    clock = FakeClock()
    back_at = 25.0
    seen_ids: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_ids.append(json.loads(request.content)["_omnigent_elicitation_id"])
        if clock() < back_at:
            if len(seen_ids) % 2:
                raise httpx.ConnectError("All connection attempts failed")
            return httpx.Response(503)
        return httpx.Response(200, json={"result": "POLICY_ACTION_ALLOW"})

    async with httpx.AsyncClient(
        base_url="http://broker.test", transport=httpx.MockTransport(handler)
    ) as http_client:
        evaluator = BrokerPolicyEvaluator(http_client, clock=clock, sleep=_advancing_sleep(clock))
        verdict = await evaluator("s", "e", "PHASE_TOOL_CALL", {"tool_name": "Bash"})
        assert verdict.action == POLICY_ACTION_ALLOW
        # One id for all attempts, so a waiting approval card is re-attached, not doubled.
        assert len(seen_ids) > 2 and len(set(seen_ids)) == 1

        back_at = float("inf")
        before = clock()
        verdict = await evaluator("s", "e2", "PHASE_TOOL_CALL", {"tool_name": "Bash"})
        assert verdict.action == POLICY_ACTION_DENY
        assert 150.0 < clock() - before <= 180.0


async def test_broker_policy_evaluator_slow_rate_limit_spends_the_retry_budget() -> None:
    """A slow 429 is not a held approval: it once reset the budget and never ended."""
    clock = FakeClock()

    async def handler(_request: httpx.Request) -> httpx.Response:
        assert clock() < 400.0, "retry budget never spent"
        await clock.advance(11.0)
        return httpx.Response(429, headers={"Retry-After": "10"})

    async with httpx.AsyncClient(
        base_url="http://broker.test", transport=httpx.MockTransport(handler)
    ) as http_client:
        evaluator = BrokerPolicyEvaluator(http_client, clock=clock, sleep=_advancing_sleep(clock))
        verdict = await evaluator("s", "e", "PHASE_TOOL_CALL", {"tool_name": "Bash"})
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

                # Unsupported non-routable harness is rejected up front.
                with pytest.raises(ValueError, match="Unsupported v2 harness"):
                    await runner.open_session("sess-bad", "fake", "/tmp/project")
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_existing_runner_reconnects_after_daemon_restarts() -> None:
    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    replacement = None
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                runtime_dir = server.runtime_dir
                await server.stop()
                replacement = FakeHarnessdServer(runtime_dir=runtime_dir)
                await replacement.start()
                result = await runner.open_session("sess-reconnected", "opencode", "/tmp/project")
                assert result.external_session_id == "ext-sess-reconnected"
                assert any(method == "session.open" for method, _ in replacement.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        if replacement is not None:
            await replacement.stop()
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


async def test_reopen_session_replaces_isolated_tui_env_instead_of_retaining_stale_db() -> None:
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
                    "sess-reopen",
                    "opencode",
                    "/tmp/old-work",
                    env={
                        "OPENCODE_DB": "/tmp/old.db",
                        "XDG_CONFIG_HOME": "/tmp/old-xdg",
                    },
                    external_session_id="ext-old",
                )
                await runner.open_session(
                    "sess-reopen",
                    "opencode",
                    "/tmp/new-work",
                    env={},
                    external_session_id="ext-new",
                )
                await runner.open_tui_attach("sess-reopen")
                pty_call = next(p for m, p in server.received_calls if m == "pty.open")
                assert pty_call["args"] == ["--session", "ext-new"]
                assert pty_call["cwd"] == "/tmp/new-work"
                assert "OPENCODE_DB" not in (pty_call.get("env") or {})
                assert "XDG_CONFIG_HOME" not in (pty_call.get("env") or {})
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_run_turn_cancellation_during_start_turn_releases_waiter_for_retry() -> None:
    server = FakeHarnessdServer()
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    attempts = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            first_started.set()
            await release_first.wait()
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["turn.start"] = handle_turn_start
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
                await runner.open_session("sess-cancel-wait", "opencode", "/tmp/work")
                first_task = asyncio.create_task(
                    runner.run_turn("sess-cancel-wait", "turn-retry", "first attempt")
                )
                await first_started.wait()
                first_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await first_task
                assert runner._turn_waiters == {}

                release_first.set()
                await client.ping()

                retry_task = asyncio.create_task(
                    runner.run_turn("sess-cancel-wait", "turn-retry", "second attempt")
                )
                await client.ping()
                await server.emit_session_event(
                    "sess-cancel-wait",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "turn-retry",
                        "status": "completed",
                        "turn_edge_id": "edge-retry",
                    },
                )
                done_env = await retry_task
                assert done_env.event_type == "turn.done"
                assert done_env.event["turn_id"] == "turn-retry"
                assert runner._turn_waiters == {}
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


class _NoV1ProcessManager:
    """Stub process manager that fails loudly if v1 ``get_client`` is called."""

    def __init__(self) -> None:
        self.get_client_calls = 0

    def set_respawn_hook(self, _hook: Any) -> None:
        pass

    def clear_in_flight(self, _session_id: str) -> None:
        pass

    def has_active_turn(self, _session_id: str) -> bool:
        return False

    def has_session(self, _session_id: str) -> bool:
        return False

    def registered_client(self, _session_id: str) -> None:
        return None

    async def release(self, _session_id: str) -> None:
        pass

    async def get_client(self, *_args: Any, **_kwargs: Any) -> Any:
        self.get_client_calls += 1
        raise AssertionError("v1 process_manager.get_client must not be called for v2 turns")


async def test_create_runner_app_delegates_opencode_turn_to_harnessd_v2_runner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "opencode")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        await server.emit_session_event(
            sid,
            1,
            {"type": "turn.delta", "turn_id": tid, "delta": "hello from v2"},
            writer=writer,
        )
        await server.emit_session_event(
            sid,
            2,
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": "edge-app-v2",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:
                    resp = await http_client.post(
                        "/v1/sessions/sess-app-v2/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "opencode-native",
                            "content": [{"type": "text", "text": "say hi"}],
                        },
                    )
                assert resp.status_code == 200
                assert process_manager.get_client_calls == 0

                sse_events = [
                    json.loads(line.removeprefix("data: "))
                    for line in resp.text.splitlines()
                    if line.startswith("data: ")
                ]
                assert [ev["type"] for ev in sse_events] == [
                    "response.created",
                    "response.output_text.delta",
                    "response.completed",
                ]
                assert sse_events[1]["delta"] == "hello from v2"
                assert any(m == "session.open" for m, _ in server.received_calls)
                turn_start = next(p for m, p in server.received_calls if m == "turn.start")
                assert turn_start["session_id"] == "sess-app-v2"
                assert turn_start["prompt"] == "say hi"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_create_runner_app_falls_back_to_v1_for_new_session_without_runner(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    from omnigent.runner import app as runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "opencode")
    v1_launch_calls: list[str] = []

    async def _fake_launch_native_terminal(harness_name: str, *_args: Any, **_kwargs: Any) -> None:
        v1_launch_calls.append(harness_name)

    monkeypatch.setattr(runner_app, "_launch_native_terminal", _fake_launch_native_terminal)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    async with httpx.AsyncClient(
        base_url="http://broker.test", transport=broker_transport
    ) as broker:
        app = runner_app.create_runner_app(
            process_manager=process_manager,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        asgi_transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=asgi_transport,
        ) as http_client:
            with caplog.at_level(logging.WARNING):
                with pytest.raises(
                    AssertionError,
                    match=r"v1 process_manager\.get_client must not be called",
                ):
                    await http_client.post(
                        "/v1/sessions/sess-app-fallback/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "opencode-native",
                            "content": [{"type": "text", "text": "say hi"}],
                        },
                    )
    assert v1_launch_calls == ["opencode-native"]
    assert process_manager.get_client_calls == 1
    assert any("falling back to v1 adapter" in rec.message for rec in caplog.records)


async def test_create_runner_app_returns_501_when_both_managers_none_for_new_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "opencode")
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    async with httpx.AsyncClient(
        base_url="http://broker.test", transport=broker_transport
    ) as broker:
        app = create_runner_app(
            process_manager=None,
            server_client=broker,
            harnessd_v2_runner=None,
        )
        asgi_transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=asgi_transport,
        ) as http_client:
            v2_resp = await http_client.post(
                "/v1/sessions/sess-both-none-v2/events?stream=true",
                json={
                    "type": "message",
                    "harness": "opencode-native",
                    "content": [{"type": "text", "text": "hi"}],
                },
            )
            v1_resp = await http_client.post(
                "/v1/sessions/sess-both-none-v1/events?stream=true",
                json={
                    "type": "message",
                    "harness": "claude-native",
                    "content": [{"type": "text", "text": "hi"}],
                },
            )
    assert v2_resp.status_code == 501
    assert v2_resp.json()["error"] == "not_implemented"
    assert v1_resp.status_code == 501
    assert v1_resp.json()["error"] == "not_implemented"


class _ConcurrentFakeHarnessdServer(FakeHarnessdServer):
    """Fake daemon that dispatches RPCs concurrently so interrupt arrives mid-turn.start."""

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        import contextlib
        import hmac

        from omnigent.runner.harnessd.errors import RPC_ERR_UNAUTHORIZED
        from tests.runner.harnessd._fake_daemon import _RpcErrorSignal

        self.connections_accepted += 1
        self.connections.append(writer)
        authenticated = False
        write_lock = asyncio.Lock()
        in_flight: set[asyncio.Task[None]] = set()

        async def _send(obj: dict[str, Any]) -> None:
            async with write_lock:
                await self._write_json(writer, obj)

        async def _run_rpc(req_id: Any, method: str, params: dict[str, Any]) -> None:
            try:
                result = await self._dispatch_method(method, params, writer)
            except _RpcErrorSignal as err:
                await _send(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": err.code, "message": err.message, "data": err.data},
                    }
                )
            else:
                await _send({"jsonrpc": "2.0", "id": req_id, "result": result})

        try:
            while True:
                raw_line = await reader.readline()
                if not raw_line:
                    break
                msg = json.loads(raw_line.decode("utf-8"))
                req_id = msg.get("id")
                method = msg.get("method")
                params = msg.get("params") or {}
                self.received_calls.append((method, params))

                if not authenticated:
                    if method != "daemon.hello" or not hmac.compare_digest(
                        str(params.get("token", "")),
                        self.token,
                    ):
                        await _send(
                            {
                                "jsonrpc": "2.0",
                                "id": req_id,
                                "error": {
                                    "code": RPC_ERR_UNAUTHORIZED,
                                    "message": "unauthorized",
                                },
                            }
                        )
                        break
                    authenticated = True
                    result = await self._dispatch_method(method, params, writer)
                    await _send({"jsonrpc": "2.0", "id": req_id, "result": result})
                    continue

                rpc_task = asyncio.create_task(_run_rpc(req_id, method, params))
                in_flight.add(rpc_task)
                rpc_task.add_done_callback(in_flight.discard)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            for rpc_task in list(in_flight):
                rpc_task.cancel()
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)
            if writer in self.connections:
                self.connections.remove(writer)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()


async def test_create_runner_app_routes_interrupt_to_v2_runner_not_v1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "opencode")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    turn_start_seen = asyncio.Event()
    release_turn_start = asyncio.Event()

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        turn_start_seen.set()
        await release_turn_start.wait()
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.cancelled",
                "turn_id": params.get("turn_id", ""),
                "turn_edge_id": "edge-int",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_turn_start.set()
        return {"session_id": params["session_id"], "interrupted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:

                    async def _stream_turn() -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            "/v1/sessions/sess-int-v2/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "opencode-native",
                                "content": [{"type": "text", "text": "slow turn"}],
                            },
                        ) as stream_resp:
                            assert stream_resp.status_code == 200
                            async for chunk in stream_resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    stream_task = asyncio.create_task(_stream_turn())
                    await turn_start_seen.wait()

                    int_resp = await http_client.post(
                        "/v1/sessions/sess-int-v2/events",
                        json={"type": "interrupt"},
                    )
                    assert int_resp.status_code == 204
                    raw_sse = await stream_task

                assert process_manager.get_client_calls == 0
                assert any(m == "turn.interrupt" for m, _ in server.received_calls)
                sse_events = [
                    json.loads(line.removeprefix("data: "))
                    for line in raw_sse.splitlines()
                    if line.startswith("data: ")
                ]
                assert sse_events[0]["type"] == "response.created"
                assert sse_events[-1]["type"] == "response.cancelled"
                assert all(ev["type"] != "response.completed" for ev in sse_events)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


def test_extract_v2_prompt_handles_nested_history_messages() -> None:
    from omnigent.runner.app import _extract_v2_prompt

    history_body = {
        "content": [
            {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "first prompt"}],
            },
            {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "prior reply"}],
            },
            {
                "type": "message",
                "role": "user",
                "content": [{"type": "text", "text": "latest prompt"}],
            },
        ]
    }
    assert _extract_v2_prompt(history_body) == "latest prompt"
    assert _extract_v2_prompt({"content": [{"type": "text", "text": "flat"}]}) == "flat"


async def test_entry_bootstrap_skips_unroutable_deepseek(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    from omnigent.runner._entry import create_app
    from omnigent.runner.harnessd import SOCKET_PATH_ENV_VAR, TOKEN_FILE_ENV_VAR

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(tmp_path / "ws"))
    (tmp_path / "ws").mkdir()
    monkeypatch.setenv("RUNNER_SERVER_URL", "http://127.0.0.1:9")
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "deepseek")
    monkeypatch.setenv(DSH_ACP_FLAG_ENV_VAR, "0")
    monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(tmp_path / "missing.sock"))
    monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(tmp_path / "missing.token"))
    app = create_app(auth_token_factory=None, auth_resolved=True)
    async with app.router.lifespan_context(app):
        assert getattr(app.state, "harnessd_v2_runner", None) is None


async def test_entry_bootstrap_skips_v2_when_flag_off_and_attaches_when_on(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    from omnigent.runner._entry import create_app
    from omnigent.runner.harnessd import (
        SOCKET_PATH_ENV_VAR,
        TOKEN_FILE_ENV_VAR,
        create_and_start_harnessd_v2_runner,
    )

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
    monkeypatch.setenv("RUNNER_SERVER_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(tmp_path / "ws"))
    (tmp_path / "ws").mkdir(parents=True, exist_ok=True)
    # Point to a non-existent socket to prove OFF path performs zero daemon I/O.
    monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(tmp_path / "missing.sock"))
    monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(tmp_path / "missing.token"))

    dispatcher = RunnerEventDispatcher()
    async with httpx.AsyncClient(base_url="http://127.0.0.1:9") as http_client:
        assert (
            await create_and_start_harnessd_v2_runner(
                server_client=http_client,
                event_dispatcher=dispatcher,
            )
            is None
        )

    app_off = create_app(auth_token_factory=None, auth_resolved=True)
    async with app_off.router.lifespan_context(app_off):
        assert getattr(app_off.state, "harnessd_v2_runner", None) is None
        assert getattr(app_off.state, "harnessd_v2_lifecycle", None) is None

    server = FakeHarnessdServer()
    await server.start()
    try:
        monkeypatch.setenv(HARNESS_V2_ENV_VAR, "opencode")
        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(server.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(server.token_path))

        app_on = create_app(auth_token_factory=None, auth_resolved=True)
        async with app_on.router.lifespan_context(app_on):
            runner = getattr(app_on.state, "harnessd_v2_runner", None)
            assert isinstance(runner, HarnessdV2SessionRunner)
            assert any(m == "daemon.hello" for m, _ in server.received_calls)
        assert getattr(app_on.state, "harnessd_v2_runner", None) is None
        assert getattr(app_on.state, "harnessd_v2_lifecycle", None) is None
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_codex_turn_steer_cancel_resume_and_isolated_codex_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    fake_home = tmp_path / "home"
    isolated_codex = tmp_path / "isolated-codex-home"
    monkeypatch.setenv("HOME", str(fake_home))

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
                    "sess-cx-1",
                    "codex-native",
                    "/tmp/project",
                    env={
                        "CODEX_HOME": str(isolated_codex),
                        "UNRELATED": "drop-me",
                    },
                    model="gpt-5-codex",
                    external_session_id="thread-prev-42",
                )
                assert open_res.external_session_id == "thread-prev-42"
                open_call = next(p for m, p in server.received_calls if m == "session.open")
                assert open_call["harness"] == "codex"
                assert open_call["external_session_id"] == "thread-prev-42"

                turn_task = asyncio.create_task(
                    runner.run_turn("sess-cx-1", "turn-cx-1", "fix bug")
                )
                for _ in range(10):
                    state = bridge.get_session("sess-cx-1")
                    if state is not None and state.active_turn_id == "turn-cx-1":
                        break
                    await client.ping()
                await runner.steer_turn("sess-cx-1", "keep diff minimal")
                await server.emit_session_event(
                    "sess-cx-1",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "turn-cx-1",
                        "status": "completed",
                        "turn_edge_id": "edge-cx-1",
                    },
                )
                done_env = await turn_task
                assert done_env.event_type == "turn.done"
                assert done_env.event["turn_id"] == "turn-cx-1"

                steer_call = next(p for m, p in server.received_calls if m == "turn.steer")
                assert steer_call == {
                    "session_id": "sess-cx-1",
                    "turn_id": "turn-cx-1",
                    "prompt": "keep diff minimal",
                }

                await bridge.start_turn("sess-cx-1", "turn-cx-2", "long task")
                cancel_task = asyncio.create_task(
                    runner.cancel_turn("sess-cx-1", "turn-cx-2", reason="user")
                )
                await clock.wait_until_sleeping()
                await server.emit_session_event(
                    "sess-cx-1",
                    2,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "turn-cx-2",
                        "turn_edge_id": "edge-cx-2",
                        "reason": "user",
                    },
                )
                await client.ping()
                await client.flush_events()
                cancel_res = await cancel_task
                assert cancel_res.stage == "interrupted"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_rejects_real_codex_home_before_opening_session(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    fake_home = tmp_path / "home"
    real_codex = fake_home / ".codex"
    monkeypatch.setenv("HOME", str(fake_home))

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                with pytest.raises(ValueError, match="CODEX_HOME"):
                    await runner.open_session(
                        "sess-cx-real-home",
                        "codex",
                        "/tmp/project",
                        env={"CODEX_HOME": str(real_codex)},
                    )
                with pytest.raises(ValueError, match="CODEX_HOME"):
                    await runner.open_session(
                        "sess-cx-tilde-home",
                        "codex",
                        "/tmp/project",
                        env={"CODEX_HOME": "~/.codex"},
                    )
                assert not any(m == "session.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_codex_tui_attach_uses_codex_resume_and_isolated_codex_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    fake_home = tmp_path / "home"
    isolated_codex = tmp_path / "isolated-codex"
    monkeypatch.setenv("HOME", str(fake_home))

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
                    "sess-cx-tui",
                    "codex-native",
                    "/tmp/cx-work",
                    env={
                        "CODEX_HOME": str(isolated_codex),
                        "SECRET_ENV": "drop-me",
                    },
                    external_session_id="thread-ext-77",
                )
                handle = await runner.open_tui_attach("sess-cx-tui", cols=100, rows=30)
                assert handle.cols == 100
                assert handle.rows == 30
                pty_call = next(p for m, p in server.received_calls if m == "pty.open")
                assert pty_call["command"] == "codex"
                assert pty_call["args"] == ["resume", "thread-ext-77"]
                assert pty_call["cwd"] == "/tmp/cx-work"
                assert pty_call["env"] == {"CODEX_HOME": str(isolated_codex)}
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_codex_tui_attach_requires_external_session_id_and_rejects_real_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    fake_home = tmp_path / "home"
    real_codex = fake_home / ".codex"
    monkeypatch.setenv("HOME", str(fake_home))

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
                await runner.open_session("sess-cx-no-ext", "codex", "/tmp/cx-work")
                # Force empty external_session_id to verify missing-id guard.
                state = bridge.get_session("sess-cx-no-ext")
                assert state is not None
                state.external_session_id = None
                with pytest.raises(ValueError, match=r"Codex TUI attach.*external_session_id"):
                    await runner.open_tui_attach("sess-cx-no-ext")

                with pytest.raises(ValueError, match="CODEX_HOME"):
                    await runner.open_tui_attach(
                        "sess-cx-no-ext",
                        external_session_id="thread-ok",
                        env={"CODEX_HOME": str(real_codex)},
                    )
                assert not any(m == "pty.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    "case",
    [
        "real_root",
        "tilde_root",
        "direct_descendant",
        "tilde_descendant",
        "dotdot_normalized",
        "tilde_dotdot_normalized",
        "symlink_to_root",
        "symlink_to_descendant",
        "nested_under_symlink_root",
        "empty",
        "whitespace",
    ],
)
async def test_runner_rejects_non_isolated_or_blank_codex_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    case: str,
) -> None:
    fake_home = tmp_path / "home"
    real_codex = fake_home / ".codex"
    descendant = real_codex / "profiles" / "work"
    descendant.mkdir(parents=True)
    symlink_root = tmp_path / "codex-root-link"
    symlink_root.symlink_to(real_codex)
    symlink_descendant = tmp_path / "codex-desc-link"
    symlink_descendant.symlink_to(descendant)

    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    cases: dict[str, str] = {
        "real_root": str(real_codex),
        "tilde_root": "~/.codex",
        "direct_descendant": str(descendant),
        "tilde_descendant": "~/.codex/profiles/work",
        "dotdot_normalized": str(real_codex / "a" / ".." / "work"),
        "tilde_dotdot_normalized": "~/.codex/a/../work",
        "symlink_to_root": str(symlink_root),
        "symlink_to_descendant": str(symlink_descendant),
        "nested_under_symlink_root": str(symlink_root / "nested"),
        "empty": "",
        "whitespace": "   \t\n",
    }
    bad_codex_home = cases[case]

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                with pytest.raises(ValueError, match="CODEX_HOME"):
                    await runner.open_session(
                        f"sess-cx-bad-{case}",
                        "codex",
                        "/tmp/project",
                        env={"CODEX_HOME": bad_codex_home},
                    )
                assert not any(m == "session.open" for m, _ in server.received_calls)

                # Seed a valid isolated session, then confirm open_tui_attach rejects
                # the invalid override without calling pty.open.
                isolated_codex = fake_home / ".codex-isolated"
                await runner.open_session(
                    "sess-cx-valid",
                    "codex",
                    "/tmp/project",
                    env={"CODEX_HOME": str(isolated_codex)},
                    external_session_id="thread-ok",
                )
                with pytest.raises(ValueError, match="CODEX_HOME"):
                    await runner.open_tui_attach(
                        "sess-cx-valid",
                        external_session_id="thread-ok",
                        env={"CODEX_HOME": bad_codex_home},
                    )
                assert not any(m == "pty.open" for m, _ in server.received_calls)

                # Verify cached isolated CODEX_HOME was preserved after rejected override.
                await runner.open_tui_attach("sess-cx-valid", external_session_id="thread-ok")
                pty_call = next(p for m, p in server.received_calls if m == "pty.open")
                assert pty_call["env"] == {"CODEX_HOME": str(isolated_codex)}
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_create_runner_app_delegates_codex_native_turn_to_harnessd_v2_runner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        await server.emit_session_event(
            sid,
            1,
            {"type": "turn.delta", "turn_id": tid, "delta": "codex v2 reply"},
            writer=writer,
        )
        await server.emit_session_event(
            sid,
            2,
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": "edge-app-cx-v2",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:
                    resp = await http_client.post(
                        "/v1/sessions/sess-app-cx-v2/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "run codex"}],
                        },
                    )
                assert resp.status_code == 200
                assert process_manager.get_client_calls == 0
                open_call = next(p for m, p in server.received_calls if m == "session.open")
                assert open_call["harness"] == "codex"
                sse_events = [
                    json.loads(line.removeprefix("data: "))
                    for line in resp.text.splitlines()
                    if line.startswith("data: ")
                ]
                assert [ev["type"] for ev in sse_events] == [
                    "response.created",
                    "response.output_text.delta",
                    "response.completed",
                ]
                assert sse_events[1]["delta"] == "codex v2 reply"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_create_runner_app_falls_back_to_v1_for_codex_without_runner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    async with httpx.AsyncClient(
        base_url="http://broker.test", transport=broker_transport
    ) as broker:
        app = create_runner_app(
            process_manager=process_manager,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        asgi_transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=asgi_transport,
        ) as http_client:
            with pytest.raises(
                AssertionError,
                match=r"v1 process_manager\.get_client must not be called",
            ):
                await http_client.post(
                    "/v1/sessions/sess-app-cx-fallback/events?stream=true",
                    json={
                        "type": "message",
                        "harness": "codex-native",
                        "content": [{"type": "text", "text": "hi"}],
                    },
                )
    assert process_manager.get_client_calls == 1


async def test_create_runner_app_routes_codex_interrupt_to_v2_runner_not_v1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    turn_start_seen = asyncio.Event()
    release_turn_start = asyncio.Event()

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        turn_start_seen.set()
        await release_turn_start.wait()
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.cancelled",
                "turn_id": params.get("turn_id", ""),
                "turn_edge_id": "edge-cx-int",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_turn_start.set()
        return {"session_id": params["session_id"], "interrupted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:

                    async def _stream_turn() -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            "/v1/sessions/sess-cx-int-v2/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "slow codex turn"}],
                            },
                        ) as stream_resp:
                            assert stream_resp.status_code == 200
                            async for chunk in stream_resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    stream_task = asyncio.create_task(_stream_turn())
                    await turn_start_seen.wait()

                    int_resp = await http_client.post(
                        "/v1/sessions/sess-cx-int-v2/events",
                        json={"type": "interrupt"},
                    )
                    assert int_resp.status_code == 204
                    raw_sse = await stream_task

                assert process_manager.get_client_calls == 0
                assert any(m == "turn.interrupt" for m, _ in server.received_calls)
                sse_events = [
                    json.loads(line.removeprefix("data: "))
                    for line in raw_sse.splitlines()
                    if line.startswith("data: ")
                ]
                assert sse_events[0]["type"] == "response.created"
                assert sse_events[-1]["type"] == "response.cancelled"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_create_runner_app_leaves_codex_on_v1_path_when_flag_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    await server.start()
    dispatcher = RunnerEventDispatcher()
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json={}))
    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:
                    with pytest.raises(
                        AssertionError,
                        match=r"v1 process_manager\.get_client must not be called",
                    ):
                        await http_client.post(
                            "/v1/sessions/sess-cx-v1-off/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "stay on v1"}],
                            },
                        )
                assert process_manager.get_client_calls == 1
                assert not any(
                    m in ("session.open", "turn.start") for m, _ in server.received_calls
                )
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_create_runner_app_forwards_codex_and_opencode_env_with_spawn_env_precedence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Guards against dropping OMNIGENT_CODEX_* or clobbering explicit spawn_env in v2 turns."""
    from omnigent.runner import app as runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    monkeypatch.setenv("OMNIGENT_CODEX_API_URL", "https://codex.example/env")
    monkeypatch.setenv("OMNIGENT_CODEX_OVERRIDE", "from-env")
    monkeypatch.setenv("OMNIGENT_CODEX_EMPTY", "")
    monkeypatch.setenv("OMNIGENT_OPENCODE_API_URL", "https://opencode.example/env")
    monkeypatch.setenv("OMNIGENT_OPENCODE_OVERRIDE", "from-env")
    monkeypatch.setenv("UNRELATED_ENV_VAR", "must-not-forward")

    async def _fake_resolve_native_spawn_env(*_args: Any, **_kwargs: Any) -> dict[str, str]:
        return {
            "OMNIGENT_CODEX_OVERRIDE": "from-spawn-env",
            "OMNIGENT_OPENCODE_OVERRIDE": "from-spawn-env",
            "EXPLICIT_ONLY": "yes",
        }

    monkeypatch.setattr(
        runner_app,
        "_resolve_native_spawn_env",
        _fake_resolve_native_spawn_env,
    )

    server = FakeHarnessdServer(capabilities=_V2_CAPS)

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        await server.emit_session_event(
            sid,
            1,
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": "edge-env-passthrough",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    captured_envs: list[dict[str, str] | None] = []
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            original_open_session = runner.open_session

            async def _spy_open_session(*args: Any, **kwargs: Any) -> Any:
                env = kwargs.get("env")
                captured_envs.append(dict(env) if env is not None else None)
                return await original_open_session(*args, **kwargs)

            monkeypatch.setattr(runner, "open_session", _spy_open_session)
            app = runner_app.create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                asgi_transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=asgi_transport,
                ) as http_client:
                    resp = await http_client.post(
                        "/v1/sessions/sess-env-passthrough/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "check env"}],
                        },
                    )
                assert resp.status_code == 200
                assert process_manager.get_client_calls == 0
                assert len(captured_envs) == 1
                captured_env = captured_envs[0]
                assert captured_env is not None
                assert captured_env["OMNIGENT_CODEX_API_URL"] == "https://codex.example/env"
                assert captured_env["OMNIGENT_CODEX_OVERRIDE"] == "from-spawn-env"
                assert captured_env["OMNIGENT_OPENCODE_API_URL"] == "https://opencode.example/env"
                assert captured_env["OMNIGENT_OPENCODE_OVERRIDE"] == "from-spawn-env"
                assert captured_env["EXPLICIT_ONLY"] == "yes"
                assert "OMNIGENT_CODEX_EMPTY" not in captured_env
                assert "UNRELATED_ENV_VAR" not in captured_env
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_claude_turn_steer_cancel_resume_and_isolated_config_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_home = tmp_path / "home"
    isolated_claude = tmp_path / "isolated-claude-config"
    isolated_account_home = tmp_path / "isolated-claude-account"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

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
                    "sess-cl-1",
                    "claude-native",
                    "/tmp/project",
                    env={
                        "CLAUDE_CONFIG_DIR": str(isolated_claude),
                        "OMNIGENT_CLAUDE_ACCOUNT_HOME": str(isolated_account_home),
                        "UNRELATED": "drop-me",
                    },
                    model="claude-sonnet-4",
                    external_session_id="cl-ext-42",
                )
                assert open_res.external_session_id == "cl-ext-42"
                open_call = next(p for m, p in server.received_calls if m == "session.open")
                assert open_call["harness"] == "claude"
                assert open_call["external_session_id"] == "cl-ext-42"

                turn_task = asyncio.create_task(
                    runner.run_turn("sess-cl-1", "turn-cl-1", "review code")
                )
                for _ in range(10):
                    state = bridge.get_session("sess-cl-1")
                    if state is not None and state.active_turn_id == "turn-cl-1":
                        break
                    await client.ping()
                await runner.steer_turn("sess-cl-1", "be brief")
                await server.emit_session_event(
                    "sess-cl-1",
                    1,
                    {
                        "type": "turn.done",
                        "turn_id": "turn-cl-1",
                        "status": "completed",
                        "turn_edge_id": "edge-cl-1",
                    },
                )
                done_env = await turn_task
                assert done_env.event_type == "turn.done"
                assert done_env.event["turn_id"] == "turn-cl-1"

                steer_call = next(p for m, p in server.received_calls if m == "turn.steer")
                assert steer_call == {
                    "session_id": "sess-cl-1",
                    "turn_id": "turn-cl-1",
                    "prompt": "be brief",
                }

                await bridge.start_turn("sess-cl-1", "turn-cl-2", "long task")
                cancel_task = asyncio.create_task(
                    runner.cancel_turn("sess-cl-1", "turn-cl-2", reason="user")
                )
                await clock.wait_until_sleeping()
                await server.emit_session_event(
                    "sess-cl-1",
                    2,
                    {
                        "type": "turn.cancelled",
                        "turn_id": "turn-cl-2",
                        "turn_edge_id": "edge-cl-2",
                        "reason": "user",
                    },
                )
                await client.ping()
                await client.flush_events()
                cancel_res = await cancel_task
                assert cancel_res.stage == "interrupted"

                # TUI attach uses `claude --resume <ext_id>` and preserves isolated env.
                handle = await runner.open_tui_attach("sess-cl-1", cols=110, rows=35)
                assert handle.cols == 110
                assert handle.rows == 35
                pty_call = next(p for m, p in server.received_calls if m == "pty.open")
                assert pty_call["command"] == "claude"
                assert pty_call["args"] == ["--resume", "cl-ext-42"]
                assert pty_call["cwd"] == "/tmp/project"
                assert pty_call["env"] == {
                    "CLAUDE_CONFIG_DIR": str(isolated_claude),
                    "OMNIGENT_CLAUDE_ACCOUNT_HOME": str(isolated_account_home),
                }
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize(
    "case",
    [
        "real_root",
        "tilde_root",
        "direct_descendant",
        "tilde_descendant",
        "dotdot_normalized",
        "symlink_to_root",
        "empty",
        "whitespace",
    ],
)
async def test_runner_rejects_non_isolated_or_blank_claude_config_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    case: str,
) -> None:
    fake_home = tmp_path / "home"
    real_claude = fake_home / ".claude"
    descendant = real_claude / "projects" / "work"
    descendant.mkdir(parents=True)
    symlink_root = tmp_path / "claude-root-link"
    symlink_root.symlink_to(real_claude)
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    cases: dict[str, str] = {
        "real_root": str(real_claude),
        "tilde_root": "~/.claude",
        "direct_descendant": str(descendant),
        "tilde_descendant": "~/.claude/projects/work",
        "dotdot_normalized": str(real_claude / "a" / ".." / "work"),
        "symlink_to_root": str(symlink_root),
        "empty": "",
        "whitespace": "   \t\n",
    }
    bad_dir = cases[case]

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                with pytest.raises(ValueError, match="CLAUDE_CONFIG_DIR"):
                    await runner.open_session(
                        f"sess-cl-bad-{case}",
                        "claude",
                        "/tmp/project",
                        env={"CLAUDE_CONFIG_DIR": bad_dir},
                    )
                with pytest.raises(ValueError, match="OMNIGENT_CLAUDE_ACCOUNT_HOME"):
                    await runner.open_session(
                        f"sess-cl-bad-acct-{case}",
                        "claude",
                        "/tmp/project",
                        env={"OMNIGENT_CLAUDE_ACCOUNT_HOME": bad_dir},
                    )
                assert not any(m == "session.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_claude_tui_attach_and_fallback_behavior(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_home = tmp_path / "home"
    isolated_claude = tmp_path / "isolated-claude"
    real_claude = fake_home / ".claude"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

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
                    "sess-cl-fb",
                    "claude",
                    "/tmp/cl-work",
                    env={"CLAUDE_CONFIG_DIR": str(isolated_claude)},
                )
                state = bridge.get_session("sess-cl-fb")
                assert state is not None
                state.external_session_id = None

                # Regular attach refuses without external_session_id.
                with pytest.raises(ValueError, match=r"Claude TUI attach.*external_session_id"):
                    await runner.open_tui_attach("sess-cl-fb")

                # Attach with fallback=True launches fresh interactive `claude`.
                await runner.open_tui_attach("sess-cl-fb", fallback=True)
                # open_tui_fallback without external_session_id launches fresh `claude`.
                await runner.open_tui_fallback("sess-cl-fb", cwd="/tmp/cl-work")
                # open_tui_fallback with known external_session_id uses --resume.
                state.external_session_id = "cl-res-99"
                await runner.open_tui_fallback("sess-cl-fb", cwd="/tmp/cl-work")
                # Cold fallback before open_session still launches `claude` with isolated env.
                await runner.open_tui_fallback(
                    "sess-cl-cold",
                    cwd="/tmp/cold",
                    env={"CLAUDE_CONFIG_DIR": str(isolated_claude)},
                )

                # Reject real ~/.claude override in fallback without losing cached env.
                with pytest.raises(ValueError, match="CLAUDE_CONFIG_DIR"):
                    await runner.open_tui_fallback(
                        "sess-cl-fb",
                        cwd="/tmp/cl-work",
                        env={"CLAUDE_CONFIG_DIR": str(real_claude)},
                    )

                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert len(pty_calls) == 4
                assert pty_calls[0]["command"] == "claude"
                assert pty_calls[0]["args"] == []
                assert pty_calls[0]["env"] == {"CLAUDE_CONFIG_DIR": str(isolated_claude)}
                assert pty_calls[1]["command"] == "claude"
                assert pty_calls[1]["args"] == []
                assert pty_calls[1]["env"] == {"CLAUDE_CONFIG_DIR": str(isolated_claude)}
                assert pty_calls[2]["command"] == "claude"
                assert pty_calls[2]["args"] == ["--resume", "cl-res-99"]
                assert pty_calls[2]["env"] == {"CLAUDE_CONFIG_DIR": str(isolated_claude)}
                assert pty_calls[3]["command"] == "claude"
                assert pty_calls[3]["args"] == []
                assert pty_calls[3]["env"] == {"CLAUDE_CONFIG_DIR": str(isolated_claude)}
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_switch_claude_account_enforces_flag_origin_isolation_and_rollback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_home = tmp_path / "home"
    real_claude = fake_home / ".claude"
    old_dir = tmp_path / "claude-acct-a"
    new_dir = tmp_path / "claude-acct-b"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    server = FakeHarnessdServer()
    switch_response: dict[str, Any] = {}

    async def handle_switch(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            **switch_response,
        }

    server.custom_handlers["session.switch_account"] = handle_switch
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(
                    "sess-sw-cl",
                    "claude",
                    "/tmp/sw",
                    env={"CLAUDE_CONFIG_DIR": str(old_dir)},
                    external_session_id="ext-old",
                )
                await runner.open_session(
                    "sess-sw-cx",
                    "codex",
                    "/tmp/sw",
                    env={"CODEX_HOME": str(tmp_path / "codex-iso")},
                )

                # 1. Flag OFF fails closed with zero RPC calls.
                with pytest.raises(ClaudeAccountSwitchDisabledError):
                    await runner.switch_claude_account(
                        "sess-sw-cl",
                        target_claude_config_dir=str(new_dir),
                        initiated_by="user",
                        env={},
                    )

                # 2. Flag ON rejects every non-"user" origin with zero RPC calls.
                flag_on = {CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR: "1"}
                for bad_origin in ("auto", "quota", "scheduler", "429", "runner", ""):
                    with pytest.raises(ClaudeAccountSwitchForbiddenError):
                        await runner.switch_claude_account(
                            "sess-sw-cl",
                            target_claude_config_dir=str(new_dir),
                            initiated_by=bad_origin,
                            env=flag_on,
                        )

                # 3. Non-claude session rejected.
                with pytest.raises(ValueError, match="claude"):
                    await runner.switch_claude_account(
                        "sess-sw-cx",
                        target_claude_config_dir=str(new_dir),
                        initiated_by="user",
                        env=flag_on,
                    )

                # 4. Real ~/.claude and descendant rejected with zero RPC calls.
                for bad_target in (str(real_claude), str(real_claude / "sub")):
                    with pytest.raises(ValueError, match="CLAUDE_CONFIG_DIR"):
                        await runner.switch_claude_account(
                            "sess-sw-cl",
                            target_claude_config_dir=bad_target,
                            initiated_by="user",
                            env=flag_on,
                        )
                assert not any(m == "session.switch_account" for m, _ in server.received_calls)

                # 5. Rolled-back switch preserves old CLAUDE_CONFIG_DIR and external_session_id.
                switch_response.update(
                    {
                        "switched": False,
                        "rolled_back": True,
                        "external_session_id": "ext-old",
                        "previous_external_session_id": "ext-old",
                        "reason": "probe_failed",
                    }
                )
                rb_res = await runner.switch_claude_account(
                    "sess-sw-cl",
                    target_claude_config_dir=str(new_dir),
                    initiated_by="user",
                    env=flag_on,
                )
                assert rb_res.switched is False
                assert rb_res.rolled_back is True
                assert rb_res.reason == "probe_failed"
                assert runner._session_envs["sess-sw-cl"]["CLAUDE_CONFIG_DIR"] == str(old_dir)
                state = bridge.get_session("sess-sw-cl")
                assert state is not None and state.external_session_id == "ext-old"

                # 6. Successful switch with rolled_back=True still preserves old dir.
                switch_response.update(
                    {
                        "switched": True,
                        "rolled_back": True,
                        "external_session_id": "ext-partial",
                        "previous_external_session_id": "ext-old",
                    }
                )
                partial_res = await runner.switch_claude_account(
                    "sess-sw-cl",
                    target_claude_config_dir=str(new_dir),
                    initiated_by="user",
                    env=flag_on,
                )
                assert partial_res.switched is True and partial_res.rolled_back is True
                assert runner._session_envs["sess-sw-cl"]["CLAUDE_CONFIG_DIR"] == str(old_dir)
                assert state.external_session_id == "ext-old"

                # 7. Committed switch updates cached CLAUDE_CONFIG_DIR and external_session_id.
                switch_response.update(
                    {
                        "switched": True,
                        "rolled_back": False,
                        "external_session_id": "ext-new",
                        "previous_external_session_id": "ext-old",
                        "target_account_uuid": "acct-uuid-b",
                        "validator_summary": {"passed": True},
                    }
                )
                ok_res = await runner.switch_claude_account(
                    "sess-sw-cl",
                    target_claude_config_dir=str(new_dir),
                    initiated_by="user",
                    target_account_id="acct-b",
                    probe_prompt="ping",
                    target_model="claude-sonnet-4",
                    env=flag_on,
                )
                assert ok_res.switched is True
                assert ok_res.rolled_back is False
                assert ok_res.external_session_id == "ext-new"
                assert ok_res.target_account_uuid == "acct-uuid-b"
                assert ok_res.validator_summary == {"passed": True}
                assert runner._session_envs["sess-sw-cl"]["CLAUDE_CONFIG_DIR"] == str(new_dir)
                assert state.external_session_id == "ext-new"
                last_call = [p for m, p in server.received_calls if m == "session.switch_account"][
                    -1
                ]
                assert last_call == {
                    "session_id": "sess-sw-cl",
                    "target_claude_config_dir": str(new_dir),
                    "initiated_by": "user",
                    "target_account_id": "acct-b",
                    "probe_prompt": "ping",
                    "target_model": "claude-sonnet-4",
                }
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_create_runner_app_claude_delegation_env_fallback_and_v1_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omnigent.runner import app as runner_app

    # 1. Flag ON + missing runner on a NEW session -> falls back to v1 cleanly.
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    broker_transport = httpx.MockTransport(lambda _req: httpx.Response(200, json=_V2_BROKER_BODY))
    process_manager = _NoV1ProcessManager()
    async with httpx.AsyncClient(
        base_url="http://broker.test", transport=broker_transport
    ) as broker:
        app_fb = runner_app.create_runner_app(
            process_manager=process_manager,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=httpx.ASGITransport(app=app_fb),
        ) as http_client:
            with pytest.raises(
                AssertionError,
                match=r"v1 process_manager\.get_client must not be called",
            ):
                await http_client.post(
                    "/v1/sessions/sess-cl-fallback/events?stream=true",
                    json={
                        "type": "message",
                        "harness": "claude-native",
                        "content": [{"type": "text", "text": "hi"}],
                    },
                )
    assert process_manager.get_client_calls == 1

    # 2. Flag OFF -> v1 path untouched.
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
    server = _ConcurrentFakeHarnessdServer(capabilities=_V2_CAPS)
    turn_start_seen = asyncio.Event()
    release_turn_start = asyncio.Event()

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        if sid == "sess-cl-int-v2":
            turn_start_seen.set()
            await release_turn_start.wait()
            return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}
        await server.emit_session_event(
            sid,
            1,
            {"type": "turn.delta", "turn_id": tid, "delta": "claude v2 reply"},
            writer=writer,
        )
        await server.emit_session_event(
            sid,
            2,
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": "edge-cl-app",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    async def handle_turn_interrupt(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.cancelled",
                "turn_id": params.get("turn_id", ""),
                "turn_edge_id": "edge-cl-int",
                "reason": "interrupt",
            },
            writer=writer,
        )
        release_turn_start.set()
        return {"session_id": params["session_id"], "interrupted": True}

    server.custom_handlers["turn.start"] = handle_turn_start
    server.custom_handlers["turn.interrupt"] = handle_turn_interrupt
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    captured_envs: list[dict[str, str] | None] = []
    try:
        async with (
            httpx.AsyncClient(base_url="http://broker.test", transport=broker_transport) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            original_open = runner.open_session

            async def _spy_open(*args: Any, **kwargs: Any) -> Any:
                env = kwargs.get("env")
                captured_envs.append(dict(env) if env is not None else None)
                return await original_open(*args, **kwargs)

            monkeypatch.setattr(runner, "open_session", _spy_open)
            pm_off = _NoV1ProcessManager()
            app_off = runner_app.create_runner_app(
                process_manager=pm_off,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app_off),
                ) as http_client:
                    with pytest.raises(
                        AssertionError,
                        match=r"v1 process_manager\.get_client must not be called",
                    ):
                        await http_client.post(
                            "/v1/sessions/sess-cl-v1-off/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "stay on v1"}],
                            },
                        )
                assert pm_off.get_client_calls == 1
                assert not any(
                    m in ("session.open", "turn.start") for m, _ in server.received_calls
                )

                # 3. Flag ON -> delegates claude-native turn, forwards OMNIGENT_CLAUDE_*,
                #    and routes interrupt to v2 runner.
                monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
                monkeypatch.setenv("OMNIGENT_CLAUDE_ACCOUNT_ID", "acct-env")
                monkeypatch.setenv("OMNIGENT_CLAUDE_OVERRIDE", "from-env")
                monkeypatch.setenv("OMNIGENT_CLAUDE_EMPTY", "")

                async def _fake_spawn_env(*_args: Any, **_kwargs: Any) -> dict[str, str]:
                    return {"OMNIGENT_CLAUDE_OVERRIDE": "from-spawn-env"}

                monkeypatch.setattr(runner_app, "_resolve_native_spawn_env", _fake_spawn_env)
                pm_on = _NoV1ProcessManager()
                app_on = runner_app.create_runner_app(
                    process_manager=pm_on,  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app_on),
                ) as http_client:
                    turn_resp = await http_client.post(
                        "/v1/sessions/sess-cl-app-v2/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "run claude"}],
                        },
                    )
                    assert turn_resp.status_code == 200
                    assert pm_on.get_client_calls == 0
                    open_call = next(p for m, p in server.received_calls if m == "session.open")
                    assert open_call["harness"] == "claude"
                    assert captured_envs[0] is not None
                    assert captured_envs[0]["OMNIGENT_CLAUDE_ACCOUNT_ID"] == "acct-env"
                    assert captured_envs[0]["OMNIGENT_CLAUDE_OVERRIDE"] == "from-spawn-env"
                    assert "OMNIGENT_CLAUDE_EMPTY" not in captured_envs[0]

                    async def _stream_turn() -> str:
                        chunks: list[str] = []
                        async with http_client.stream(
                            "POST",
                            "/v1/sessions/sess-cl-int-v2/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "slow claude"}],
                            },
                        ) as stream_resp:
                            assert stream_resp.status_code == 200
                            async for chunk in stream_resp.aiter_text():
                                chunks.append(chunk)
                        return "".join(chunks)

                    stream_task = asyncio.create_task(_stream_turn())
                    await turn_start_seen.wait()
                    int_resp = await http_client.post(
                        "/v1/sessions/sess-cl-int-v2/events",
                        json={"type": "interrupt"},
                    )
                    assert int_resp.status_code == 204
                    raw_sse = await stream_task
                    assert any(m == "turn.interrupt" for m, _ in server.received_calls)
                    sse_events = [
                        json.loads(line.removeprefix("data: "))
                        for line in raw_sse.splitlines()
                        if line.startswith("data: ")
                    ]
                    assert sse_events[-1]["type"] == "response.cancelled"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize("relative_dir", [".claude", "../.claude", "isolated/claude"])
async def test_runner_rejects_relative_claude_config_dir_everywhere(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    relative_dir: str,
) -> None:
    fake_home = tmp_path / "home"
    isolated_claude = tmp_path / "isolated-claude"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                with pytest.raises(ValueError, match=r"relative path.*CLAUDE_CONFIG_DIR"):
                    await runner.open_session(
                        "sess-rel-open",
                        "claude",
                        str(fake_home),
                        env={"CLAUDE_CONFIG_DIR": relative_dir},
                    )
                with pytest.raises(
                    ValueError,
                    match=r"relative path.*OMNIGENT_CLAUDE_ACCOUNT_HOME",
                ):
                    await runner.open_session(
                        "sess-rel-acct",
                        "claude",
                        str(fake_home),
                        env={"OMNIGENT_CLAUDE_ACCOUNT_HOME": relative_dir},
                    )
                assert not any(m == "session.open" for m, _ in server.received_calls)

                await runner.open_session(
                    "sess-rel-ok",
                    "claude",
                    str(fake_home),
                    env={"CLAUDE_CONFIG_DIR": str(isolated_claude)},
                    external_session_id="cl-ext-rel",
                )

                with pytest.raises(ValueError, match=r"relative path.*CLAUDE_CONFIG_DIR"):
                    await runner.open_tui_attach(
                        "sess-rel-ok",
                        env={"CLAUDE_CONFIG_DIR": relative_dir},
                    )
                with pytest.raises(ValueError, match=r"relative path.*CLAUDE_CONFIG_DIR"):
                    await runner.open_tui_fallback(
                        "sess-rel-ok",
                        cwd=str(fake_home),
                        env={"CLAUDE_CONFIG_DIR": relative_dir},
                    )
                with pytest.raises(
                    ValueError,
                    match=r"relative path.*OMNIGENT_CLAUDE_ACCOUNT_HOME",
                ):
                    await runner.open_tui_fallback(
                        "sess-rel-cold",
                        cwd=str(fake_home),
                        env={"OMNIGENT_CLAUDE_ACCOUNT_HOME": relative_dir},
                    )
                assert not any(m == "pty.open" for m, _ in server.received_calls)

                with pytest.raises(ValueError, match=r"relative path.*CLAUDE_CONFIG_DIR"):
                    await runner.switch_claude_account(
                        "sess-rel-ok",
                        target_claude_config_dir=relative_dir,
                        initiated_by="user",
                        env={CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR: "1"},
                    )
                assert not any(m == "session.switch_account" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_claude_tui_requires_isolated_claude_config_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                with pytest.raises(
                    ValueError,
                    match="Claude TUI attach/fallback requires an isolated CLAUDE_CONFIG_DIR",
                ):
                    await runner.open_tui_fallback("cold", cwd="/project")

                with pytest.raises(
                    ValueError,
                    match="Claude TUI attach/fallback requires an isolated CLAUDE_CONFIG_DIR",
                ):
                    await runner.open_tui_fallback(
                        "cold",
                        cwd="/project",
                        command="custom-claude-wrapper",
                    )

                await runner.open_session(
                    "sess-cl-no-env",
                    "claude",
                    "/project",
                    external_session_id="cl-ext-no-env",
                )
                with pytest.raises(
                    ValueError,
                    match="Claude TUI attach/fallback requires an isolated CLAUDE_CONFIG_DIR",
                ):
                    await runner.open_tui_attach("sess-cl-no-env")
                with pytest.raises(
                    ValueError,
                    match="Claude TUI attach/fallback requires an isolated CLAUDE_CONFIG_DIR",
                ):
                    await runner.open_tui_fallback("sess-cl-no-env", cwd="/project")

                assert not any(m == "pty.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_account_home_only_and_canonical_claude_config_dir_forwarding(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_home = tmp_path / "home"
    account_home = tmp_path / "isolated-claude"
    account_home_unnorm = account_home / "nested" / ".."
    new_dir = tmp_path / "isolated-claude-b"
    new_dir_unnorm = new_dir / "nested" / ".."
    override_dir = tmp_path / "isolated-claude-override"
    override_dir_unnorm = override_dir / "nested" / ".."
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    server = FakeHarnessdServer()

    async def handle_switch(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "switched": True,
            "rolled_back": False,
            "external_session_id": "ext-switched",
            "previous_external_session_id": "cl-ext-acct",
        }

    server.custom_handlers["session.switch_account"] = handle_switch
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(
                    "sess-cl-acct-only",
                    "claude",
                    "/project",
                    env={"OMNIGENT_CLAUDE_ACCOUNT_HOME": str(account_home_unnorm)},
                    external_session_id="cl-ext-acct",
                )
                open_call = next(p for m, p in server.received_calls if m == "session.open")
                assert open_call["env"] == {
                    "OMNIGENT_CLAUDE_ACCOUNT_HOME": str(account_home),
                    "CLAUDE_CONFIG_DIR": str(account_home),
                }

                await runner.open_tui_attach("sess-cl-acct-only")
                await runner.open_tui_fallback("sess-cl-acct-only", cwd="/project")
                await runner.open_tui_fallback(
                    "sess-cl-cold-acct",
                    cwd="/project",
                    env={"OMNIGENT_CLAUDE_ACCOUNT_HOME": str(account_home_unnorm)},
                )
                await runner.open_tui_attach(
                    "sess-cl-acct-only",
                    env={"CLAUDE_CONFIG_DIR": str(override_dir_unnorm)},
                )

                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert len(pty_calls) == 4
                expected_acct_env = {
                    "OMNIGENT_CLAUDE_ACCOUNT_HOME": str(account_home),
                    "CLAUDE_CONFIG_DIR": str(account_home),
                }
                assert pty_calls[0]["env"] == expected_acct_env
                assert pty_calls[1]["env"] == expected_acct_env
                assert pty_calls[2]["env"] == expected_acct_env
                assert pty_calls[3]["env"] == {
                    "OMNIGENT_CLAUDE_ACCOUNT_HOME": str(account_home),
                    "CLAUDE_CONFIG_DIR": str(override_dir),
                }

                await runner.switch_claude_account(
                    "sess-cl-acct-only",
                    target_claude_config_dir=str(new_dir_unnorm),
                    initiated_by="user",
                    env={CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR: "1"},
                )
                switch_call = next(
                    p for m, p in server.received_calls if m == "session.switch_account"
                )
                assert switch_call["target_claude_config_dir"] == str(new_dir)
                assert runner._session_envs["sess-cl-acct-only"]["CLAUDE_CONFIG_DIR"] == str(
                    new_dir
                )
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_agy_tui_attach_uses_conversation_and_isolated_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_home = tmp_path / "home"
    iso_gemini = tmp_path / "iso-gemini"
    iso_app_data = tmp_path / "iso-app-data"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)
    monkeypatch.delenv("OMNIGENT_AGY_PATH", raising=False)

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                await runner.open_session(
                    "sess-agy-default",
                    "antigravity-native",
                    "/tmp/agy-work",
                    env={"SECRET_ENV": "drop-me"},
                    external_session_id="conv-123",
                )
                await runner.open_tui_attach("sess-agy-default", cols=90, rows=28)
                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert pty_calls[-1]["command"] == "agy"
                assert pty_calls[-1]["args"] == ["--conversation", "conv-123"]
                assert pty_calls[-1]["cwd"] == "/tmp/agy-work"
                assert pty_calls[-1].get("env") is None

                # OMNIGENT_AGY_PATH from os.environ is used when session env omits it.
                monkeypatch.setenv("OMNIGENT_AGY_PATH", "/opt/env-agy")
                await runner.open_tui_attach("sess-agy-default")
                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert pty_calls[-1]["command"] == "/opt/env-agy"

                # Session env overrides os.environ and preserves isolated dirs + CLI flags.
                await runner.open_session(
                    "sess-agy-iso",
                    "agy",
                    "/tmp/agy-iso",
                    env={
                        "AGY_GEMINI_DIR": str(iso_gemini),
                        "AGY_APP_DATA_DIR": str(iso_app_data),
                        "OMNIGENT_AGY_PATH": "/opt/session-agy",
                        "UNRELATED": "drop-me",
                    },
                    external_session_id="conv-456",
                )
                await runner.open_tui_attach("sess-agy-iso")
                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert pty_calls[-1]["command"] == "/opt/session-agy"
                assert pty_calls[-1]["args"] == [
                    "--conversation",
                    "conv-456",
                    "--gemini-dir",
                    str(iso_gemini),
                    "--app-data-dir",
                    str(iso_app_data),
                ]
                assert pty_calls[-1]["env"] == {
                    "AGY_GEMINI_DIR": str(iso_gemini),
                    "AGY_APP_DATA_DIR": str(iso_app_data),
                    "OMNIGENT_AGY_PATH": "/opt/session-agy",
                }

                # Explicit args preserve pinned conversation and isolated dir flags.
                await runner.open_tui_attach("sess-agy-iso", args=[])
                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert pty_calls[-1]["args"] == [
                    "--conversation",
                    "conv-456",
                    "--gemini-dir",
                    str(iso_gemini),
                    "--app-data-dir",
                    str(iso_app_data),
                ]

                await runner.open_tui_attach("sess-agy-iso", args=["--theme", "dark"])
                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert pty_calls[-1]["args"] == [
                    "--conversation",
                    "conv-456",
                    "--gemini-dir",
                    str(iso_gemini),
                    "--app-data-dir",
                    str(iso_app_data),
                    "--theme",
                    "dark",
                ]

                pty_count_before = len(pty_calls)
                for override_args in (
                    ["--conversation", "other"],
                    ["--conversation=other"],
                    ["--resume", "second"],
                    ["--resume=second"],
                    ["-r", "second"],
                    ["-r=second"],
                    ["-rsecond"],
                    ["--continue"],
                    ["-c"],
                    ["-c=true"],
                    ["--gemini-dir", str(fake_home / ".gemini")],
                    [f"--gemini-dir={fake_home / '.gemini'}"],
                    ["--gemini_dir", "/tmp/x"],
                    ["--app-data-dir", str(fake_home / ".gemini")],
                    [f"--app-data-dir={fake_home / '.gemini'}"],
                    ["--app_data_dir=/tmp/x"],
                    ["--dangerously-skip-permissions"],
                ):
                    with pytest.raises(
                        ValueError,
                        match="Cannot override Antigravity pinned flag",
                    ):
                        await runner.open_tui_attach("sess-agy-iso", args=override_args)
                pty_count_after = len([p for m, p in server.received_calls if m == "pty.open"])
                assert pty_count_after == pty_count_before
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


@pytest.mark.parametrize("env_key", ["AGY_GEMINI_DIR", "AGY_APP_DATA_DIR"])
async def test_runner_agy_tui_attach_requires_external_id_and_rejects_real_gemini_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env_key: str,
) -> None:
    fake_home = tmp_path / "home"
    real_gemini = fake_home / ".gemini"
    nested = real_gemini / "antigravity-cli"
    nested.mkdir(parents=True)
    symlink_gemini = tmp_path / "gemini-link"
    symlink_gemini.symlink_to(real_gemini)
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                for bad_dir in (
                    str(real_gemini),
                    "~/.gemini",
                    str(nested),
                    str(symlink_gemini),
                    "",
                    "   ",
                ):
                    with pytest.raises(ValueError, match=env_key):
                        await runner.open_session(
                            "sess-agy-bad",
                            "agy",
                            "/tmp/agy-work",
                            env={env_key: bad_dir},
                        )
                assert not any(m == "session.open" for m, _ in server.received_calls)

                await runner.open_session("sess-agy-no-ext", "agy", "/tmp/agy-work")
                state = bridge.get_session("sess-agy-no-ext")
                assert state is not None
                state.external_session_id = None
                for kwargs in (
                    {},
                    {"args": []},
                    {"command": "/opt/custom-agy"},
                    {"command": "/opt/custom-agy", "args": []},
                    {"external_session_id": "   ", "args": []},
                    {"external_session_id": "   ", "command": "/opt/custom-agy"},
                ):
                    with pytest.raises(
                        ValueError,
                        match=r"Antigravity TUI attach.*external_session_id",
                    ):
                        await runner.open_tui_attach("sess-agy-no-ext", **kwargs)

                with pytest.raises(ValueError, match=env_key):
                    await runner.open_tui_attach(
                        "sess-agy-no-ext",
                        external_session_id="conv-ok",
                        env={env_key: str(nested)},
                    )
                assert not any(m == "pty.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_runner_cursor_tui_attach_refuses_and_rejects_real_cursor_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_home = tmp_path / "home"
    real_cursor = fake_home / ".cursor"
    nested = real_cursor / "projects"
    nested.mkdir(parents=True)
    symlink_cursor = tmp_path / "cursor-link"
    symlink_cursor.symlink_to(real_cursor)
    iso_cursor = tmp_path / "iso-cursor"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    server = FakeHarnessdServer()
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                for bad_dir in (
                    str(real_cursor),
                    "~/.cursor",
                    str(nested),
                    str(symlink_cursor),
                    "",
                    "   ",
                ):
                    with pytest.raises(ValueError, match="CURSOR_CONFIG_DIR"):
                        await runner.open_session(
                            "sess-cursor-bad",
                            "cursor-native",
                            "/tmp/cursor-work",
                            env={"CURSOR_CONFIG_DIR": bad_dir},
                        )
                assert not any(m == "session.open" for m, _ in server.received_calls)

                await runner.open_session(
                    "sess-cursor",
                    "cursor-agent",
                    "/tmp/cursor-work",
                    env={
                        "CURSOR_CONFIG_DIR": str(iso_cursor),
                        "OMNIGENT_CURSOR_PATH": "/opt/cursor-agent",
                        "SECRET_ENV": "drop-me",
                    },
                    external_session_id="acp-cursor-1",
                )
                assert runner._session_envs["sess-cursor"] == {
                    "CURSOR_CONFIG_DIR": str(iso_cursor),
                    "OMNIGENT_CURSOR_PATH": "/opt/cursor-agent",
                }
                with pytest.raises(ValueError, match="CURSOR_CONFIG_DIR"):
                    await runner.open_tui_attach(
                        "sess-cursor",
                        env={"CURSOR_CONFIG_DIR": str(nested)},
                    )
                with pytest.raises(RuntimeError, match="Cursor ACP sessions do not support TUI"):
                    await runner.open_tui_attach("sess-cursor")
                assert not any(m == "pty.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_config_resolver_and_tui_env_support_user_login_while_keeping_account_guards(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: resolver passes user-login folders (set/unset, symlink) and TUI accepts them."""
    from omnigent.runner.harnessd.config_resolver import resolve_v2_configs

    fake_home = tmp_path / "home"
    real_claude = tmp_path / "real-claude-target"
    real_codex = tmp_path / "real-codex-target"
    real_claude.mkdir()
    real_codex.mkdir()
    (fake_home / ".claude").parent.mkdir(parents=True, exist_ok=True)
    (fake_home / ".claude").symlink_to(real_claude)
    (fake_home / ".codex").symlink_to(real_codex)
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    # 1. CLAUDE_CONFIG_DIR unset -> passes ~/.claude symlink + _UNSET=1.
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.delenv("CODEX_HOME", raising=False)
    claude_unset_cfg, _ = await resolve_v2_configs(
        session_id="sess-ul-cl-unset",
        turn_id="t1",
        harness_name="claude",
        cwd=str(tmp_path),
        body={"prompt": "hi"},
    )
    assert claude_unset_cfg.env is not None
    assert claude_unset_cfg.env["OMNIGENT_CLAUDE_USER_CONFIG_DIR"] == str(fake_home / ".claude")
    assert claude_unset_cfg.env["OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET"] == "1"
    assert "CLAUDE_CONFIG_DIR" not in claude_unset_cfg.env

    # 2. CLAUDE_CONFIG_DIR set -> passes target without _UNSET.
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(real_claude))
    claude_set_cfg, _ = await resolve_v2_configs(
        session_id="sess-ul-cl-set",
        turn_id="t2",
        harness_name="claude",
        cwd=str(tmp_path),
        body={"prompt": "hi"},
    )
    assert claude_set_cfg.env is not None
    assert claude_set_cfg.env["OMNIGENT_CLAUDE_USER_CONFIG_DIR"] == str(real_claude)
    assert "OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET" not in claude_set_cfg.env

    # 3. CODEX_HOME unset -> passes ~/.codex symlink; explicit account home omits user var.
    codex_cfg, _ = await resolve_v2_configs(
        session_id="sess-ul-cx",
        turn_id="t3",
        harness_name="codex",
        cwd=str(tmp_path),
        body={"prompt": "hi"},
    )
    assert codex_cfg.env is not None
    assert codex_cfg.env["OMNIGENT_CODEX_USER_HOME"] == str(fake_home / ".codex")

    acct_home = tmp_path / "acct-claude"
    acct_cfg, _ = await resolve_v2_configs(
        session_id="sess-ul-acct",
        turn_id="t4",
        harness_name="claude",
        cwd=str(tmp_path),
        body={"prompt": "hi"},
        spawn_env={"OMNIGENT_CLAUDE_ACCOUNT_HOME": str(acct_home)},
    )
    assert acct_cfg.env is not None
    assert "OMNIGENT_CLAUDE_USER_CONFIG_DIR" not in acct_cfg.env

    # 4. TUI attach/fallback accepts user-login env (unset omits CLAUDE_CONFIG_DIR; set passes it)
    #    while still refusing real ~/.claude as isolated CLAUDE_CONFIG_DIR.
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
                await runner.open_session_config(claude_unset_cfg)
                await runner.open_tui_fallback("sess-ul-cl-unset", cwd=str(tmp_path))
                await runner.open_session_config(claude_set_cfg)
                await runner.open_tui_fallback("sess-ul-cl-set", cwd=str(tmp_path))

                with pytest.raises(ValueError, match="CLAUDE_CONFIG_DIR"):
                    await runner.open_tui_fallback(
                        "sess-ul-cl-unset",
                        cwd=str(tmp_path),
                        env={"CLAUDE_CONFIG_DIR": str(fake_home / ".claude")},
                    )

                pty_calls = [p for m, p in server.received_calls if m == "pty.open"]
                assert len(pty_calls) == 2
                assert "CLAUDE_CONFIG_DIR" not in pty_calls[0]["env"]
                assert pty_calls[0]["env"]["OMNIGENT_CLAUDE_USER_CONFIG_DIR"] == str(
                    fake_home / ".claude"
                )
                assert pty_calls[0]["env"]["OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET"] == "1"
                assert pty_calls[1]["env"]["CLAUDE_CONFIG_DIR"] == str(real_claude)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

async def test_codex_user_login_omits_defaults_and_refused_permissions_route_to_v1(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug caught (B.4, C): user-login Codex must leave permissions unset for config.toml
    defaults, and explicit or user-settings picks refused by harnessd must route to v1."""
    from omnigent.runner.harnessd.config_resolver import (
        resolve_v2_configs,
        v2_permission_refusal_reason,
    )

    fake_home = tmp_path / "home"
    user_claude = fake_home / ".claude"
    user_codex = fake_home / ".codex"
    user_claude.mkdir(parents=True)
    user_codex.mkdir(parents=True)
    (user_claude / "settings.json").write_text(
        json.dumps({"permissions": {"defaultMode": "bypassPermissions"}}),
        encoding="utf-8",
    )
    (user_codex / "config.toml").write_text(
        'approval_policy = "on-request"\n'
        'approvals_reviewer = "auto_review"\n'
        'default_permissions = ":workspace"\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.delenv("CODEX_HOME", raising=False)

    # B.4: Codex user login with nothing picked leaves permission fields unset.
    cx_cfg, _ = await resolve_v2_configs(
        session_id="sess-cx-ul-perm",
        turn_id="t1",
        harness_name="codex",
        cwd=str(tmp_path),
        body={"prompt": "hi"},
    )
    assert cx_cfg.permission_mode is None
    assert cx_cfg.sandbox_mode is None
    assert cx_cfg.approval_policy is None
    assert (
        v2_permission_refusal_reason(
            "codex",
            permission_mode=cx_cfg.permission_mode,
            sandbox_mode=cx_cfg.sandbox_mode,
            approval_policy=cx_cfg.approval_policy,
            cwd=str(tmp_path),
            spawn_env=cx_cfg.env,
        )
        is None
    )

    # C: Explicit disallowed picks and refused user-settings defaults are caught.
    assert v2_permission_refusal_reason("claude", permission_mode="bypassPermissions") is not None
    assert (
        v2_permission_refusal_reason(
            "claude",
            permission_mode=None,
            cwd=str(tmp_path),
            spawn_env={"OMNIGENT_CLAUDE_USER_CONFIG_DIR": str(user_claude)},
        )
        is not None
    )
    assert v2_permission_refusal_reason("codex", permission_mode="full-access") is not None
    assert v2_permission_refusal_reason("codex", approval_policy="never") is not None
    assert v2_permission_refusal_reason("codex", sandbox_mode="danger-full-access") is not None
    assert v2_permission_refusal_reason("agy", permission_mode="bypassPermissions") is not None
    assert v2_permission_refusal_reason("agy", permission_mode="default") is None

    (user_codex / "config.toml").write_text(
        'approval_policy = "never"\nsandbox_mode = "danger-full-access"\n',
        encoding="utf-8",
    )
    assert (
        v2_permission_refusal_reason(
            "codex",
            cwd=str(tmp_path),
            spawn_env={"OMNIGENT_CODEX_USER_HOME": str(user_codex)},
        )
        is not None
    )


async def test_unlabelled_old_runner_codex_session_and_refused_pick_stay_on_v1(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bug caught (C, D.7): unlabelled sessions with an existing old-runner thread must never
    open on v2 across runner restart, and refused bypass picks must route to v1 before output."""
    import logging

    from omnigent.runner import app as runner_app

    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex")
    pin_calls: list[tuple[str, dict[str, object]]] = []
    v1_calls: list[str] = []

    class _RecordingV1Manager:
        def __init__(self) -> None:
            self.active_clients: dict[str, object] = {}

        async def get_client(self, session_id: str, *_args: object, **_kwargs: object) -> object:
            v1_calls.append(session_id)
            raise AssertionError(f"v1_selected:{session_id}")

    async def _fake_launch_native_terminal(*_args: object, **_kwargs: object) -> dict[str, object]:
        return {"ok": True}

    monkeypatch.setattr(runner_app, "_launch_native_terminal", _fake_launch_native_terminal)

    session_bodies: dict[str, dict[str, object]] = {
        "sess-old-codex": {
            "id": "sess-old-codex",
            "labels": {},
            "has_prior_turns": True,
            "harness": "codex-native",
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.startswith("/v1/sessions/") and path.endswith("/runner-adapter"):
            sid = path.split("/")[3]
            payload = json.loads(request.content.decode("utf-8"))
            pin_calls.append((sid, payload))
            return httpx.Response(200, json={"adapter": payload["adapter"]})
        if path.startswith("/v1/sessions/"):
            sid = path.split("/")[3]
            if sid in session_bodies:
                return httpx.Response(200, json=session_bodies[sid])
            return httpx.Response(404, json={"detail": "not found"})
        return httpx.Response(200, json={})

    server = FakeHarnessdServer(
        capabilities=(
            "structured-harness-v1",
            "event-ack-v2",
            "harness-v2:claude",
            "harness-v2:codex",
        )
    )
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                app = runner_app.create_runner_app(
                    process_manager=_RecordingV1Manager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    # D.7: missing omnigent.runner.adapter label on existing session -> v1.
                    with pytest.raises(AssertionError, match="v1_selected:sess-old-codex"):
                        await http_client.post(
                            "/v1/sessions/sess-old-codex/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "continue"}],
                            },
                        )

                    # C: explicit bypassPermissions routes to v1 before any v2 open/output,
                    # with a log line and durable v1 pin.
                    with caplog.at_level(logging.WARNING):
                        with pytest.raises(
                            AssertionError, match="v1_selected:sess-new-bypass-404"
                        ):
                            await http_client.post(
                                "/v1/sessions/sess-new-bypass-404/events?stream=true",
                                json={
                                    "type": "message",
                                    "harness": "claude-native",
                                    "permission_mode": "bypassPermissions",
                                    "content": [{"type": "text", "text": "hi"}],
                                },
                            )

                assert v1_calls == ["sess-old-codex", "sess-new-bypass-404"]
                assert all(m != "session.open" for m, _ in server.received_calls)
                assert any("bypassPermissions" in rec.message for rec in caplog.records)
                assert any(
                    sid == "sess-new-bypass-404" and body.get("adapter") == "v1"
                    for sid, body in pin_calls
                )
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v1_fallback_pin_conflict_and_error_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug caught (round-2 item 3): both v1 fallback branches ignored _pin_runner_adapter's
    result; on conflict or error they must not record a pin and must not start v1."""
    from omnigent.runner import app as runner_app
    from omnigent.spec.types import AgentSpec, ExecutorSpec

    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex")
    v1_calls: list[str] = []
    pin_calls: list[str] = []
    pin_status_by_session: dict[str, int] = {
        "sess-fb-404-conflict": 409,
        "sess-fb-404-error": 503,
        "sess-fb-mem-conflict": 409,
        "sess-fb-mem-error": 503,
    }
    spec = AgentSpec(
        spec_version=1,
        name="fb-test-agent",
        description="Test agent",
        instructions="Test.",
        executor=ExecutorSpec(
            type="omnigent",
            model="test-model",
            config={"harness": "claude-native"},
        ),
    )

    async def _spec_resolver(_agent_id: str, _sid: str | None = None) -> AgentSpec:
        return spec

    class _RecordingV1Manager:
        def __init__(self) -> None:
            self.active_clients: dict[str, object] = {}

        def clear_in_flight(self, _session_id: str) -> None:
            pass

        async def get_client(self, session_id: str, *_args: object, **_kwargs: object) -> object:
            v1_calls.append(session_id)
            raise AssertionError(f"v1_must_not_start:{session_id}")

    async def _fake_launch_native_terminal(*_args: object, **_kwargs: object) -> dict[str, object]:
        return {"ok": True}

    monkeypatch.setattr(runner_app, "_launch_native_terminal", _fake_launch_native_terminal)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.startswith("/v1/sessions/") and path.endswith("/runner-adapter"):
            sid = path.split("/")[3]
            pin_calls.append(sid)
            return httpx.Response(pin_status_by_session.get(sid, 500), json={"detail": "nope"})
        if path.startswith("/v1/sessions/"):
            return httpx.Response(404, json={"detail": "not found"})
        if path == "/v1/server/version":
            return httpx.Response(200, json={"version": "0.1.0"})
        return httpx.Response(200, json={})

    server = FakeHarnessdServer(
        capabilities=(
            "structured-harness-v1",
            "event-ack-v2",
            "harness-v2:claude",
            "harness-v2:codex",
        )
    )
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                app = runner_app.create_runner_app(
                    process_manager=_RecordingV1Manager(),  # type: ignore[arg-type]
                    server_client=broker,
                    spec_resolver=_spec_resolver,
                    harnessd_v2_runner=runner,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    # Branch 2: snapshot 404 fallback.
                    r1 = await http_client.post(
                        "/v1/sessions/sess-fb-404-conflict/events?stream=true",
                        json={
                            "type": "message",
                            "agent_id": "agent-fb",
                            "harness": "claude-native",
                            "permission_mode": "bypassPermissions",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                    )
                    assert r1.status_code == 409
                    assert r1.json()["error"] == "runner_adapter_conflict"

                    r2 = await http_client.post(
                        "/v1/sessions/sess-fb-404-error/events?stream=true",
                        json={
                            "type": "message",
                            "agent_id": "agent-fb",
                            "harness": "claude-native",
                            "permission_mode": "bypassPermissions",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                    )
                    assert r2.status_code == 503
                    assert r2.json()["error"] == "runner_adapter_pin_failed"

                    # Branch 1: in-memory v2 pin fallback (created via POST /v1/sessions
                    # without broker pin).
                    for sid, expected_status, expected_code in (
                        ("sess-fb-mem-conflict", 409, "runner_adapter_conflict"),
                        ("sess-fb-mem-error", 503, "runner_adapter_pin_failed"),
                    ):
                        init_resp = await http_client.post(
                            "/v1/sessions",
                            json={"session_id": sid, "agent_id": "agent-fb"},
                        )
                        assert init_resp.status_code == 201
                        turn_resp = await http_client.post(
                            f"/v1/sessions/{sid}/events?stream=true",
                            json={
                                "type": "message",
                                "agent_id": "agent-fb",
                                "harness": "claude-native",
                                "permission_mode": "bypassPermissions",
                                "content": [{"type": "text", "text": "hi"}],
                            },
                        )
                        assert turn_resp.status_code == expected_status
                        assert turn_resp.json()["error"] == expected_code

                        # Subsequent request must NOT treat the session as broker-pinned.
                        retry_resp = await http_client.post(
                            f"/v1/sessions/{sid}/events?stream=true",
                            json={
                                "type": "message",
                                "agent_id": "agent-fb",
                                "harness": "claude-native",
                                "permission_mode": "bypassPermissions",
                                "content": [{"type": "text", "text": "hi"}],
                            },
                        )
                        assert retry_resp.status_code == expected_status

                assert pin_calls.count("sess-fb-mem-conflict") == 2
                assert pin_calls.count("sess-fb-mem-error") == 2
                assert v1_calls == []
                assert all(m != "session.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


def test_setting_sources_scoping_and_codex_approval_policy_parity(tmp_path: Path) -> None:
    """Bug caught (round-2 items 6, 7): inspect only loaded Claude settingSources, and
    enforce the exact same Codex approval_policy / sandbox_mode allowlist as harnessd."""
    from omnigent.runner.harnessd.config_resolver import (
        ALLOWED_CODEX_APPROVAL_POLICIES,
        ALLOWED_CODEX_SANDBOX_MODES,
        v2_permission_refusal_reason,
    )

    # Item 6: bypassPermissions in local settings ignored when only ("user",) or () loaded.
    user_claude = tmp_path / "claude-cfg"
    cwd = tmp_path / "proj"
    user_claude.mkdir()
    (cwd / ".claude").mkdir(parents=True)
    (cwd / ".claude" / "settings.local.json").write_text(
        json.dumps({"permissions": {"defaultMode": "bypassPermissions"}}),
        encoding="utf-8",
    )
    env = {"OMNIGENT_CLAUDE_USER_CONFIG_DIR": str(user_claude)}
    assert (
        v2_permission_refusal_reason("claude", cwd=str(cwd), spawn_env=env, setting_sources=())
        is None
    )
    assert (
        v2_permission_refusal_reason(
            "claude", cwd=str(cwd), spawn_env=env, setting_sources=("user",)
        )
        is None
    )
    assert (
        v2_permission_refusal_reason(
            "claude", cwd=str(cwd), spawn_env=env, setting_sources=("local",)
        )
        is not None
    )
    assert (
        v2_permission_refusal_reason("claude", cwd=str(cwd), spawn_env=env, setting_sources=None)
        is not None
    )

    # Item 7: one shared allowlist across all approval policies and sandbox modes.
    assert frozenset({"on-request"}) == ALLOWED_CODEX_APPROVAL_POLICIES
    assert frozenset({"read-only", "workspace-write"}) == ALLOWED_CODEX_SANDBOX_MODES
    assert v2_permission_refusal_reason("codex", approval_policy="on-request") is None
    for refused_policy in ("on-failure", "untrusted", "never", "unknown", ""):
        assert (
            v2_permission_refusal_reason("codex", approval_policy=refused_policy) is not None
        ), refused_policy
    for allowed_sandbox in ("read-only", "workspace-write"):
        assert v2_permission_refusal_reason("codex", sandbox_mode=allowed_sandbox) is None
    for refused_sandbox in ("danger-full-access", ":danger-full-access", "unknown", ""):
        assert (
            v2_permission_refusal_reason("codex", sandbox_mode=refused_sandbox) is not None
        ), refused_sandbox


@pytest.mark.parametrize(
    ("harness", "phase", "raw_data", "expected_event"),
    [
        (
            "claude",
            "PHASE_TOOL_CALL",
            {
                "hook_event_name": "PreToolUse",
                "tool_name": "Bash",
                "tool_input": {"command": "ls"},
                "tool_use_id": "tu_1",
                "target": "Bash",
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "Bash",
                "data": {"name": "Bash", "arguments": {"command": "ls"}},
                "context": {},
            },
        ),
        (
            "claude-mcp",
            "PHASE_TOOL_CALL",
            {
                "hook_event_name": "PreToolUse",
                "tool_name": "mcp__github__list_issues",
                "tool_input": {"repo": "org/repo"},
                "mcp_server": "github",
                "target": "mcp__github__list_issues",
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "mcp__github__list_issues",
                "data": {
                    "name": "mcp__github__list_issues",
                    "arguments": {"repo": "org/repo"},
                },
                "context": {},
            },
        ),
        (
            "codex-hook",
            "PHASE_TOOL_CALL",
            {
                "hook_event_name": "PreToolUse",
                "tool_name": "shell",
                "tool_input": {"command": "pwd"},
                "turn_id": "turn_1",
                "target": "shell",
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "shell",
                "data": {"name": "shell", "arguments": {"command": "pwd"}},
                "context": {},
            },
        ),
        (
            "codex-approval",
            "PHASE_TOOL_CALL",
            {
                "method": "item/commandExecution/requestApproval",
                "target": "commandExecution",
                "command": "npm test",
                "cwd": "/workspace/repo",
                "turnId": "turn_2",
                "itemId": "item_1",
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "commandExecution",
                "data": {
                    "name": "commandExecution",
                    "arguments": {"command": "npm test", "cwd": "/workspace/repo"},
                },
                "context": {},
            },
        ),
        (
            "opencode",
            "PHASE_TOOL_CALL",
            {
                "tool_name": "bash",
                "raw_input": {"command": "echo hi"},
                "tool_call_id": "tc_1",
                "options": [],
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "bash",
                "data": {"name": "bash", "arguments": {"command": "echo hi"}},
                "context": {},
            },
        ),
        (
            "cursor",
            "PHASE_TOOL_CALL",
            {
                "event": "beforeShellExecution",
                "tool_name": "shell",
                "payload": {"command": "whoami"},
                "target": "shell",
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "shell",
                "data": {"name": "shell", "arguments": {"payload": {"command": "whoami"}}},
                "context": {},
            },
        ),
        (
            "agy",
            "PHASE_TOOL_CALL",
            {
                "title": "Read File",
                "kind": "read",
                "raw_input": {"path": "README.md"},
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "Read File",
                "data": {"name": "Read File", "arguments": {"path": "README.md"}},
                "context": {},
            },
        ),
        (
            "dsh",
            "PHASE_TOOL_CALL",
            {
                "tool_name": "mcp__brainy__search",
                "raw_input": {"query": "specs"},
            },
            {
                "type": "PHASE_TOOL_CALL",
                "target": "mcp__brainy__search",
                "data": {"name": "mcp__brainy__search", "arguments": {"query": "specs"}},
                "context": {},
            },
        ),
        (
            "claude",
            "PHASE_TOOL_RESULT",
            {
                "hook_event_name": "PostToolUse",
                "tool_name": "Bash",
                "tool_input": {"command": "ls"},
                "tool_response": "file.txt",
                "target": "Bash",
            },
            {
                "type": "PHASE_TOOL_RESULT",
                "target": "Bash",
                "data": {"result": "file.txt"},
                "request_data": {"name": "Bash", "arguments": {"command": "ls"}},
                "context": {},
            },
        ),
        (
            "claude-failure",
            "PHASE_TOOL_RESULT",
            {
                "hook_event_name": "PostToolUseFailure",
                "tool_name": "Bash",
                "tool_input": {"command": "false"},
                "error": "exit 1",
            },
            {
                "type": "PHASE_TOOL_RESULT",
                "target": "Bash",
                "data": {"result": {"error": "exit 1"}, "is_error": True},
                "request_data": {"name": "Bash", "arguments": {"command": "false"}},
                "context": {},
            },
        ),
        (
            "opencode",
            "PHASE_TOOL_RESULT",
            {"tool": "read", "result": "hello", "target": "read"},
            {
                "type": "PHASE_TOOL_RESULT",
                "target": "read",
                "data": {"result": "hello"},
                "request_data": {"name": "read", "arguments": {}},
                "context": {},
            },
        ),
        (
            "cursor",
            "PHASE_TOOL_RESULT",
            {
                "event": "postToolUse",
                "tool_name": "shell",
                "tool_input": {"command": "date"},
                "tool_output": "2026-12-22",
            },
            {
                "type": "PHASE_TOOL_RESULT",
                "target": "shell",
                "data": {"result": "2026-12-22"},
                "request_data": {"name": "shell", "arguments": {"command": "date"}},
                "context": {},
            },
        ),
        (
            "acp-error",
            "PHASE_TOOL_RESULT",
            {"tool_name": "bash", "output": "boom", "exit_code": 2},
            {
                "type": "PHASE_TOOL_RESULT",
                "target": "bash",
                "data": {"result": "boom", "is_error": True},
                "request_data": {"name": "bash", "arguments": {}},
                "context": {},
            },
        ),
        (
            "request-prompt",
            "PHASE_REQUEST",
            {"turn_id": "turn_1", "prompt": "hello"},
            {"type": "PHASE_REQUEST", "data": {"text": "hello"}, "context": {}},
        ),
        (
            "request-text",
            "PHASE_REQUEST",
            {"text": "from opencode"},
            {"type": "PHASE_REQUEST", "data": {"text": "from opencode"}, "context": {}},
        ),
        (
            "llm-request",
            "PHASE_LLM_REQUEST",
            {"model": "claude-sonnet", "messages_count": 3},
            {
                "type": "PHASE_LLM_REQUEST",
                "data": {"model": "claude-sonnet", "messages_count": 3},
                "context": {},
            },
        ),
        (
            "llm-response",
            "PHASE_LLM_RESPONSE",
            {"model": "claude-sonnet", "text": "done"},
            {
                "type": "PHASE_LLM_RESPONSE",
                "data": {"model": "claude-sonnet", "text": "done"},
                "context": {},
            },
        ),
    ],
)
def test_build_broker_policy_event_canonical_mapping(
    harness: str,
    phase: str,
    raw_data: dict[str, Any],
    expected_event: dict[str, Any],
) -> None:
    """Pin canonical broker policy event shape for every harness and phase."""
    from omnigent.runner.harnessd.v2_router import build_broker_policy_event

    del harness
    assert build_broker_policy_event(phase, raw_data) == expected_event


def test_build_broker_policy_event_omits_missing_tool_name() -> None:
    """Missing tool name on PHASE_TOOL_CALL stays absent so the broker fails closed."""
    from omnigent.runner.harnessd.v2_router import build_broker_policy_event

    event = build_broker_policy_event("PHASE_TOOL_CALL", {"command": "ls"})
    assert "name" not in event["data"]
    assert event["data"] == {"arguments": {"command": "ls"}}
    assert "target" not in event


async def test_v2_runner_reconnects_with_bounded_backoff_and_reopens_session_on_next_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Live runner reconnects with bounded backoff, resumes session, and runs turn 2."""
    del monkeypatch

    def _make_turn_handler(srv: FakeHarnessdServer) -> Any:
        async def _handle(
            _method: str,
            params: dict[str, Any],
            writer: asyncio.StreamWriter,
        ) -> dict[str, Any]:
            await srv.emit_session_event(
                params["session_id"],
                1,
                {
                    "type": "turn.done",
                    "turn_id": params["turn_id"],
                    "status": "completed",
                    "turn_edge_id": f"edge-{params['turn_id']}",
                },
                writer=writer,
            )
            return {
                "session_id": params["session_id"],
                "turn_id": params["turn_id"],
                "accepted": True,
                "resend_count": 0,
            }

        return _handle

    server1 = FakeHarnessdServer(capabilities=_V2_CAPS)
    server1.custom_handlers["turn.start"] = _make_turn_handler(server1)
    await server1.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    backoff_sleeps: list[float] = []
    reconnect_ready = asyncio.Event()

    async def recording_sleep(delay: float) -> None:
        backoff_sleeps.append(delay)
        await asyncio.sleep(0)

    try:
        client = HarnessdClient(
            socket_path=server1.socket_path,
            token_path=server1.token_path,
        )
        await client.connect()
        bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
        runner = HarnessdV2SessionRunner(
            bridge,
            reconnect_initial_delay_s=0.05,
            reconnect_max_delay_s=0.2,
            reconnect_backoff_factor=2.0,
            sleep=recording_sleep,
        )
        try:
            open1 = await runner.open_session(
                "sess-rec-1",
                "claude",
                "/tmp/work",
                external_session_id="ext-claude-42",
            )
            assert open1.external_session_id == "ext-claude-42"
            turn1 = await runner.run_turn("sess-rec-1", "turn-1", "first")
            assert turn1.event_type == "turn.done"
            assert not runner.needs_session_open("sess-rec-1")

            # Restart daemon on the same socket path.
            disconnected = asyncio.Event()
            unregister_disc = client.register_disconnect_listener(lambda _err: disconnected.set())
            try:
                await server1.stop()
                await asyncio.wait_for(disconnected.wait(), timeout=5.0)
            finally:
                unregister_disc()
            assert not client.connected
            assert runner.needs_session_open("sess-rec-1")

            server2 = FakeHarnessdServer(
                runtime_dir=server1.runtime_dir,
                capabilities=_V2_CAPS,
            )
            server2.custom_handlers["turn.start"] = _make_turn_handler(server2)
            await server2.start()
            try:
                assert await runner.ensure_connected()
                reconnect_ready.set()
                assert client.connected
                assert runner.needs_session_open("sess-rec-1")

                # Next turn reopens/resumes with external_session_id before turn.start.
                turn2 = await runner.run_turn("sess-rec-1", "turn-2", "second")
                assert turn2.event_type == "turn.done"
                assert not runner.needs_session_open("sess-rec-1")
                reopen_calls = [p for m, p in server2.received_calls if m == "session.open"]
                assert len(reopen_calls) == 1
                assert reopen_calls[0]["external_session_id"] == "ext-claude-42"
                assert all(d <= 0.2 for d in backoff_sleeps)
            finally:
                await server2.stop()
        finally:
            runner.close()
            await bridge.close()
            await client.close()
    finally:
        await _shutdown_dispatcher(dispatcher)


async def test_v2_claude_bridge_prep_does_not_wipe_live_v1_session_bridge_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: foreign bridge owner logged warning and launched against the other session's relay.

    Refuse the launch on foreign ``bridge.json`` or ``tool_relay.json`` ownership,
    never invoke ``session.open``, and leave foreign files intact.
    """
    from omnigent.harnesses.claude_native import bridge as claude_bridge
    from omnigent.runner import app as runner_app

    del tmp_path
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    opened_sessions: list[str] = []

    async def _open_handler(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        opened_sessions.append(str(params["session_id"]))
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "resumed": False,
        }

    server.custom_handlers["session.open"] = _open_handler
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    conv_id = "sess-v2-protect"
    bridge_dir = claude_bridge.bridge_dir_for_conversation_id(conv_id)
    bridge_dir.mkdir(parents=True, exist_ok=True)
    bridge_json = bridge_dir / "bridge.json"
    state_json = bridge_dir / "state.json"
    original_config = {"active_session_id": "other-live-v1-session", "token": "keep-this-token"}
    bridge_json.write_text(json.dumps(original_config), encoding="utf-8")
    state_json.write_text('{"live": true}', encoding="utf-8")

    relay_conv_id = "sess-v2-protect-relay"
    relay_bridge_dir = claude_bridge.bridge_dir_for_conversation_id(relay_conv_id)
    relay_bridge_dir.mkdir(parents=True, exist_ok=True)
    relay_json = relay_bridge_dir / "tool_relay.json"
    original_relay = {"session_id": "other-live-relay-owner", "url": "http://127.0.0.1:9"}
    relay_json.write_text(json.dumps(original_relay), encoding="utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path in (
            f"/v1/sessions/{conv_id}",
            f"/v1/sessions/{relay_conv_id}",
        ):
            sid = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json={"id": sid, "labels": {"omnigent.runner.adapter": "v2"}},
            )
        if request.method == "POST" and request.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json={"adapter": "v2"})
        return httpx.Response(404, json={})

    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                app = runner_app.create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    for sid, expected_owner in (
                        (conv_id, "other-live-v1-session"),
                        (relay_conv_id, "other-live-relay-owner"),
                    ):
                        resp = await http_client.post(
                            f"/v1/sessions/{sid}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "hello"}],
                            },
                        )
                        assert resp.status_code == 200
                        assert "response.failed" in resp.text
                        assert "harness_v2_error" in resp.text
                assert opened_sessions == []
                assert json.loads(bridge_json.read_text(encoding="utf-8")) == original_config
                assert state_json.read_text(encoding="utf-8") == '{"live": true}'
                assert json.loads(relay_json.read_text(encoding="utf-8")) == original_relay
                del expected_owner
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_claude_bridge_and_relay_serve_mcp_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: Claude v2 skipped prepare_bridge_dir when create path already started a relay.

    Covers new session, second session, resume, runner restart, and daemon restart,
    launching real ``serve-mcp`` from resolved ``mcp_config`` with only the child env
    (differing ``TMPDIR`` and ``HOME``).
    """
    from omnigent.runner import app as runner_app
    from omnigent.spec.types import AgentSpec, ExecutorSpec

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    captured_mcp: dict[str, dict[str, Any]] = {}

    async def _open_handler(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        captured_mcp[sid] = dict(params.get("mcp_config") or {})
        return {
            "session_id": sid,
            "external_session_id": params.get("external_session_id") or f"ext-{sid}",
            "reattached": False,
            "fresh_owed": False,
            "ack_floor": server.ack_floors.get(sid, 0),
            "latest_seq": 0,
            "process_loss_count": 0,
            "child_pid": 4242,
        }

    async def _turn_handler(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"edge-{params['turn_id']}",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["session.open"] = _open_handler
    server.custom_handlers["turn.start"] = _turn_handler
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)

    spec = AgentSpec(
        spec_version=1,
        name="claude-mcp-test",
        description="Test agent",
        instructions="Test.",
        executor=ExecutorSpec(
            type="omnigent",
            model="test-model",
            config={"harness": "claude-native"},
        ),
    )

    async def _spec_resolver(_agent_id: str, _sid: str | None = None) -> AgentSpec:
        return spec

    async def _fake_launch_native_terminal(*_args: object, **_kwargs: object) -> dict[str, object]:
        return {"ok": True}

    monkeypatch.setattr(runner_app, "_launch_native_terminal", _fake_launch_native_terminal)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path.startswith("/v1/sessions/"):
            sid = path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json={"id": sid, "labels": {"omnigent.runner.adapter": "v2"}},
            )
        if request.method == "POST" and path.endswith("/runner-adapter"):
            return httpx.Response(200, json={"adapter": "v2"})
        return httpx.Response(200, json={})

    async def _verify_serve_mcp(entry: dict[str, Any]) -> None:
        import contextlib as _contextlib
        import os as _os

        other_tmp = tmp_path / "daemon-tmp"
        other_home = tmp_path / "daemon-home"
        other_tmp.mkdir(parents=True, exist_ok=True)
        other_home.mkdir(parents=True, exist_ok=True)
        # Only what the harness child receives, with differing TMPDIR and HOME.
        child_env = {
            "PATH": _os.environ.get("PATH", ""),
            "HOME": str(other_home),
            "TMPDIR": str(other_tmp),
            **dict(entry.get("env") or {}),
        }
        proc = await asyncio.create_subprocess_exec(
            entry["command"],
            *entry["args"],
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=child_env,
        )
        try:
            assert proc.stdin is not None and proc.stdout is not None
            proc.stdin.write(
                (
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {
                                "protocolVersion": "2024-11-05",
                                "capabilities": {},
                                "clientInfo": {"name": "test", "version": "1.0"},
                            },
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            await proc.stdin.drain()
            init_raw = await asyncio.wait_for(proc.stdout.readline(), timeout=10.0)
            assert init_raw, (
                "serve-mcp exited before init: "
                + (await proc.stderr.read()).decode("utf-8", "replace")
                if proc.stderr is not None
                else ""
            )
            assert "result" in json.loads(init_raw.decode("utf-8"))
            init_done = json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"})
            proc.stdin.write(f"{init_done}\n".encode())
            proc.stdin.write(
                (
                    json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
                    + "\n"
                ).encode("utf-8")
            )
            await proc.stdin.drain()
            list_raw = await asyncio.wait_for(proc.stdout.readline(), timeout=10.0)
            assert list_raw, "serve-mcp exited before tools/list"
            tools = {t["name"] for t in json.loads(list_raw.decode("utf-8"))["result"]["tools"]}
            assert "sys_session_get_info" in tools
        finally:
            if proc.returncode is None:
                proc.terminate()
                with _contextlib.suppress(TimeoutError, ProcessLookupError):
                    await asyncio.wait_for(proc.wait(), timeout=5.0)

    def _bridge_dir_from_entry(entry: dict[str, Any]) -> Path:
        args = list(entry["args"])
        return Path(args[args.index("--bridge-dir") + 1])

    async def _send_turn(http_client: httpx.AsyncClient, sid: str) -> None:
        resp = await http_client.post(
            f"/v1/sessions/{sid}/events?stream=true",
            json={
                "type": "message",
                "agent_id": "test-agent",
                "harness": "claude-native",
                "content": [{"type": "text", "text": "hi"}],
            },
        )
        assert resp.status_code == 200
        assert "response.failed" not in resp.text, resp.text

    sid1 = "sess-claude-mcp-1"
    sid2 = "sess-claude-mcp-2"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                app = runner_app.create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker,
                    spec_resolver=_spec_resolver,
                    harnessd_v2_runner=runner,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    # 1. New session through create path (relay started before bridge prep).
                    await _send_turn(http_client, sid1)
                    entry1 = captured_mcp[sid1]["mcpServers"]["omnigent"]
                    bdir1 = _bridge_dir_from_entry(entry1)
                    assert (bdir1 / "bridge.json").is_file()
                    assert (bdir1 / "tool_relay.json").is_file()
                    assert (bdir1 / "tool_relay.env").is_file()
                    await _verify_serve_mcp(entry1)

                    # 2. Second session gets distinct bridge dir & working serve-mcp.
                    await _send_turn(http_client, sid2)
                    entry2 = captured_mcp[sid2]["mcpServers"]["omnigent"]
                    bdir2 = _bridge_dir_from_entry(entry2)
                    assert bdir2 != bdir1
                    await _verify_serve_mcp(entry2)

                    # 3. Resume existing session keeps working token.
                    orig_tok = json.loads((bdir1 / "bridge.json").read_text())["token"]
                    bridge._sessions.pop(sid1, None)  # force reopen
                    await _send_turn(http_client, sid1)
                    assert json.loads((bdir1 / "bridge.json").read_text())["token"] == orig_tok
                    await _verify_serve_mcp(captured_mcp[sid1]["mcpServers"]["omnigent"])

                    # 4. Daemon restart with missing/corrupt bridge.json while relay is live.
                    (bdir1 / "bridge.json").write_text("{corrupt", encoding="utf-8")
                    (bdir1 / "tool_relay.env").unlink(missing_ok=True)
                    bridge._sessions.pop(sid1, None)
                    await _send_turn(http_client, sid1)
                    assert json.loads((bdir1 / "bridge.json").read_text())["token"]
                    assert (bdir1 / "tool_relay.json").is_file()
                    assert (bdir1 / "tool_relay.env").is_file()
                    await _verify_serve_mcp(captured_mcp[sid1]["mcpServers"]["omnigent"])
            finally:
                runner.close()
                await bridge.close()

        # 5. Runner restart: fresh app + bridge + runner re-establishes reachable relay.
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(handler),
            ) as broker2,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client2,
        ):
            bridge2 = HarnessdSessionBridge(client2, dispatcher, clock=clock, sleep=clock.sleep)
            runner2 = HarnessdV2SessionRunner(bridge2)
            try:
                app2 = runner_app.create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker2,
                    spec_resolver=_spec_resolver,
                    harnessd_v2_runner=runner2,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app2),
                ) as http_client2:
                    await _send_turn(http_client2, sid1)
                    await _verify_serve_mcp(captured_mcp[sid1]["mcpServers"]["omnigent"])
            finally:
                runner2.close()
                await bridge2.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_relay_start_failure_posts_visible_session_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug: relay start failure silently launched v2 session with no tools or warning."""
    from omnigent.harnesses.claude_native import bridge as claude_bridge
    from omnigent.runner import app as runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")

    def _boom(*_args: object, **_kwargs: object) -> Any:
        raise OSError("simulated relay bind failure")

    monkeypatch.setattr(claude_bridge, "start_tool_relay", _boom)
    server = FakeHarnessdServer(capabilities=_V2_CAPS)

    async def _turn_handler(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"edge-{params['turn_id']}",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["turn.start"] = _turn_handler
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    posted_events: list[dict[str, Any]] = []
    conv_id = "sess-relay-fail"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{conv_id}":
            return httpx.Response(
                200,
                json={"id": conv_id, "labels": {"omnigent.runner.adapter": "v2"}},
            )
        if request.method == "POST" and request.url.path == f"/v1/sessions/{conv_id}/events":
            posted_events.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True})
        if request.method == "POST" and request.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json={"adapter": "v2"})
        return httpx.Response(404, json={})

    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                app = runner_app.create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{conv_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                    assert resp.status_code == 200
                    assert "response.completed" in resp.text
                error_items = [
                    ev
                    for ev in posted_events
                    if ev.get("type") == "external_conversation_item"
                    and isinstance(ev.get("data"), dict)
                    and ev["data"].get("item_type") == "error"
                    and ev["data"].get("item_data", {}).get("code") == "tool_relay_start_failed"
                ]
                assert error_items, posted_events
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_pin_returns_pinned_adapter_and_cas_before_v1_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug: after pinning v2, _resolve returned stale None and open failure fell back
    to v1 in memory without broker CAS v2 -> v1."""
    from omnigent.runner import app as runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)

    async def _fail_open(
        _method: str,
        _params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        raise RuntimeError("daemon unavailable")

    server.custom_handlers["session.open"] = _fail_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pin_requests: list[tuple[str, dict[str, Any]]] = []
    v1_started: list[str] = []

    class _NoStartV1Manager:
        active_clients: dict[str, object] = {}

        def clear_in_flight(self, _session_id: str) -> None:
            pass

        async def get_client(self, session_id: str, *_args: object, **_kwargs: object) -> object:
            v1_started.append(session_id)
            raise AssertionError(f"v1 must not start for {session_id}")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path.startswith("/v1/sessions/"):
            return httpx.Response(404, json={})
        if request.method == "POST" and path.endswith("/runner-adapter"):
            sid = path.split("/")[3]
            body = json.loads(request.content.decode("utf-8"))
            pin_requests.append((sid, body))
            if body.get("adapter") == "v2":
                return httpx.Response(200, json={"adapter": "v2"})
            return httpx.Response(409, json={"detail": "already pinned to v2"})
        return httpx.Response(200, json={})

    conv_id = "sess-pin-cas-refused"
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            try:
                app = runner_app.create_runner_app(
                    process_manager=_NoStartV1Manager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner,
                )
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{conv_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                    assert resp.status_code == 200
                    assert "response.failed" in resp.text
                assert pin_requests == [
                    (conv_id, {"adapter": "v2"}),
                    (conv_id, {"adapter": "v1", "expected": "v2"}),
                ]
                assert v1_started == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


def _complete_turn_handler(server: FakeHarnessdServer) -> Any:
    async def _handle(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        tid = str(params["turn_id"])
        await server.emit_session_event(
            sid,
            1,
            {"type": "turn.done", "turn_id": tid, "status": "completed"},
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    return _handle


@pytest.mark.parametrize(
    "lifecycle_state",
    ["not_open", "open", "after_daemon_restart"],
)
@pytest.mark.parametrize(
    ("control_case", "harness", "payload", "expected_status", "expected_rpc"),
    [
        (
            "model_set",
            "claude-native",
            {"type": "model_change", "model": "custom-model-pick-1"},
            204,
            ("session.set_model", "custom-model-pick-1"),
        ),
        (
            "model_reset",
            "claude-native",
            {"type": "model_change", "model": None},
            204,
            None,
        ),
        (
            "effort_set",
            "claude-native",
            {"type": "effort_change", "effort": "high"},
            204,
            ("session.set_effort", "high"),
        ),
        (
            "effort_reset",
            "claude-native",
            {"type": "effort_change", "effort": None},
            204,
            ("session.set_effort", ""),
        ),
        (
            "codex_model_and_effort",
            "codex-native",
            {"type": "model_change", "model": "codex-custom-pick", "effort": "medium"},
            200,
            ("session.set_model", "codex-custom-pick"),
        ),
        (
            "permission_mode_set",
            "claude-native",
            {"type": "permission_mode_change", "permission_mode": "acceptEdits"},
            200,
            None,
        ),
        (
            "permission_mode_reset",
            "claude-native",
            {"type": "permission_mode_change", "permission_mode": None},
            204,
            None,
        ),
        (
            "collaboration_mode_plan",
            "codex-native",
            {"type": "plan_mode_change", "enabled": True},
            204,
            None,
        ),
        (
            "codex_approval_mode_idle",
            "codex-native",
            {"type": "codex_approval_mode_change", "approval_mode": "ask-for-approval"},
            204,
            None,
        ),
        (
            "interrupt_idle",
            "claude-native",
            {"type": "interrupt"},
            204,
            None,
        ),
        (
            "stop_idle",
            "claude-native",
            {"type": "stop_session"},
            204,
            None,
        ),
        (
            "invalid_model_type",
            "claude-native",
            {"type": "model_change", "model": 123},
            400,
            None,
        ),
        (
            "invalid_effort_value",
            "claude-native",
            {"type": "effort_change", "effort": "bogus-effort"},
            400,
            None,
        ),
        (
            "invalid_plan_mode_type",
            "codex-native",
            {"type": "plan_mode_change", "enabled": "yes"},
            400,
            None,
        ),
        (
            "invalid_permission_mode_type",
            "claude-native",
            {"type": "permission_mode_change", "permission_mode": 42},
            400,
            None,
        ),
        (
            "invalid_codex_approval_mode",
            "codex-native",
            {"type": "codex_approval_mode_change", "approval_mode": "not-a-preset"},
            400,
            None,
        ),
    ],
)
async def test_v2_controls_across_session_states_table(
    monkeypatch: pytest.MonkeyPatch,
    lifecycle_state: str,
    control_case: str,
    harness: str,
    payload: dict[str, Any],
    expected_status: int,
    expected_rpc: tuple[str, str] | None,
) -> None:
    """Bug: V2 controls fail with -32003 Session not found when no harness session is open."""
    from omnigent.runner.app import create_runner_app

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude,codex")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    replacement: FakeHarnessdServer | None = None
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    broker_state: dict[str, Any] = {
        "id": f"sess-ctrl-{lifecycle_state}-{control_case}",
        "agent_id": "ag-ctrl-test",
        "harness": harness,
        "harness_override": harness,
        "labels": {"omnigent.runner.adapter": "v2"},
    }
    session_id = str(broker_state["id"])

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(200, json=dict(broker_state))
        if request.method == "POST" and request.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json={"adapter": "v2"})
        return httpx.Response(200, json={})

    process_manager = _NoV1ProcessManager()
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=process_manager,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    active_server = server
                    if lifecycle_state in ("open", "after_daemon_restart"):
                        open_resp = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": harness,
                                "content": [{"type": "text", "text": "seed"}],
                            },
                        )
                        assert open_resp.status_code == 200
                        active_server.received_calls.clear()

                    if lifecycle_state == "after_daemon_restart":
                        runtime_dir = server.runtime_dir
                        await client.close()
                        await server.stop()
                        replacement = FakeHarnessdServer(
                            runtime_dir=runtime_dir, capabilities=_V2_CAPS
                        )
                        replacement.custom_handlers["turn.start"] = _complete_turn_handler(
                            replacement
                        )
                        await replacement.start()
                        assert await runner.ensure_connected()
                        active_server = replacement

                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json=payload,
                    )
                    assert resp.status_code == expected_status, resp.text
                    if control_case == "permission_mode_set":
                        assert resp.json() == {"permission_mode": "acceptEdits"}
                    if control_case == "codex_model_and_effort":
                        assert resp.json() == {"codex_settings_applied": True}

                    assert process_manager.get_client_calls == 0
                    control_rpcs = [
                        (m, p)
                        for m, p in active_server.received_calls
                        if m in ("session.set_model", "session.set_effort", "turn.interrupt")
                    ]
                    if lifecycle_state == "open" and expected_rpc is not None:
                        rpc_method, rpc_value = expected_rpc
                        key = "model" if rpc_method == "session.set_model" else "reasoning_effort"
                        assert any(
                            m == rpc_method and p.get(key) == rpc_value for m, p in control_rpcs
                        ), control_rpcs
                    else:
                        assert control_rpcs == [], control_rpcs

                    # Simulate broker persisting the override and verify next open uses it.
                    if (
                        expected_status in (200, 204)
                        and lifecycle_state != "open"
                        and control_case in ("model_set", "effort_set", "codex_model_and_effort")
                    ):
                        if "model" in payload:
                            broker_state["model_override"] = payload["model"]
                        if "effort" in payload:
                            broker_state["reasoning_effort"] = payload["effort"]
                        turn_resp = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": harness,
                                "content": [{"type": "text", "text": "after-control"}],
                            },
                        )
                        assert turn_resp.status_code == 200
                        opens = [p for m, p in active_server.received_calls if m == "session.open"]
                        assert opens, active_server.received_calls
                        if "model" in payload:
                            assert opens[-1].get("model") == payload["model"]
                        if "effort" in payload:
                            assert opens[-1].get("reasoning_effort") == payload["effort"]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        if replacement is not None:
            await replacement.stop()
        await server.stop()


async def test_v2_idle_close_and_open_harness_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug: idle-close -32003 must accept & mark closed, while open harness errors still 502."""
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.errors import (
        HarnessdRpcError,
        HarnessdSessionNotFoundError,
    )

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    session_id = "sess-idle-close-and-reject"
    broker_state: dict[str, Any] = {
        "id": session_id,
        "harness_override": "claude-native",
        "labels": {"omnigent.runner.adapter": "v2"},
    }

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(200, json=dict(broker_state))
        if request.method == "POST" and request.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json={"adapter": "v2"})
        return httpx.Response(200, json={})

    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r_open = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "open"}],
                        },
                    )
                    assert r_open.status_code == 200

                    # Open harness truly rejects model change -> must fail visibly (502).
                    orig_set_model = runner.set_model

                    async def _reject_model(_sid: str, _model: str) -> dict[str, Any]:
                        raise HarnessdRpcError(-32000, "model rejected by harness")

                    runner.set_model = _reject_model  # type: ignore[method-assign]
                    r_reject = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "model_change", "model": "bad-model"},
                    )
                    assert r_reject.status_code == 502
                    runner.set_model = orig_set_model  # type: ignore[method-assign]

                    # Idle close returns -32003 -> accept 204, mark closed, reopen with new model.
                    async def _session_gone(_sid: str, _model: str) -> dict[str, Any]:
                        raise HarnessdSessionNotFoundError(-32003, "Session not found")

                    runner.set_model = _session_gone  # type: ignore[method-assign]
                    r_gone = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "model_change", "model": "reopen-model"},
                    )
                    assert r_gone.status_code == 204
                    assert runner.needs_session_open(session_id) is True
                    runner.set_model = orig_set_model  # type: ignore[method-assign]

                    broker_state["model_override"] = "reopen-model"
                    server.received_calls.clear()
                    r_next = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "after idle close"}],
                        },
                    )
                    assert r_next.status_code == 200
                    opens = [p for m, p in server.received_calls if m == "session.open"]
                    assert opens and opens[-1].get("model") == "reopen-model"
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_queued_message_waits_bounded_and_cancel_approval_closes_card() -> None:
    """Bug: queued messages fail immediately during restart; approvals stay open forever."""
    from omnigent.runner.harnessd.errors import (
        DAEMON_UNAVAILABLE_MESSAGE,
        HarnessdDisconnectedError,
    )
    from omnigent.runner.harnessd.v2_router import BrokerApprovalProxy

    resolved_posts: list[tuple[str, dict[str, Any]]] = []

    def _broker_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/resolve"):
            resolved_posts.append((req.url.path, json.loads(req.content.decode("utf-8"))))
            return httpx.Response(202, json={"queued": False})
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(_broker_handler),
    ) as broker:
        proxy = BrokerApprovalProxy(broker)
        await proxy.cancel_approval("sess-ap-1", "elicit-1", reason="daemon_lost")
    assert resolved_posts == [
        ("/v1/sessions/sess-ap-1/elicitations/elicit-1/resolve", {"action": "cancel"})
    ]

    server1 = FakeHarnessdServer(capabilities=_V2_CAPS)

    def _make_turn_handler(srv: FakeHarnessdServer) -> Any:
        async def _handle(
            _method: str,
            params: dict[str, Any],
            writer: asyncio.StreamWriter,
        ) -> dict[str, Any]:
            await srv.emit_session_event(
                params["session_id"],
                1,
                {
                    "type": "turn.done",
                    "turn_id": params["turn_id"],
                    "status": "completed",
                    "turn_edge_id": f"edge-{params['turn_id']}",
                },
                writer=writer,
            )
            return {
                "session_id": params["session_id"],
                "turn_id": params["turn_id"],
                "accepted": True,
                "resend_count": 0,
            }

        return _handle

    server1.custom_handlers["turn.start"] = _make_turn_handler(server1)
    await server1.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    server2: FakeHarnessdServer | None = None
    try:
        client = HarnessdClient(
            socket_path=server1.socket_path,
            token_path=server1.token_path,
        )
        await client.connect()
        bridge = HarnessdSessionBridge(
            client,
            dispatcher,
            clock=clock,
            sleep=clock.sleep,
            auto_handle_disconnect=True,
        )
        attempts = 0
        restart_server: list[FakeHarnessdServer] = []

        async def _fake_sleep(delay: float) -> None:
            nonlocal attempts
            attempts += 1
            await clock.advance(delay)
            if attempts == 2 and restart_server:
                await restart_server[0].start()

        runner = HarnessdV2SessionRunner(
            bridge,
            reconnect_initial_delay_s=0.05,
            reconnect_max_delay_s=0.1,
            reconnect_backoff_factor=2.0,
            reconnect_wait_timeout_s=0.3,
            clock=clock,
            sleep=_fake_sleep,
        )
        try:
            await runner.open_session("sess-q-1", "claude", "/tmp/work")
            disc = asyncio.Event()
            unreg = client.register_disconnect_listener(lambda _err: disc.set())
            try:
                await server1.stop()
                await asyncio.wait_for(disc.wait(), timeout=5.0)
            finally:
                unreg()

            # Stays down past bounded wait -> clear user-facing unavailable error.
            with pytest.raises(HarnessdDisconnectedError, match=DAEMON_UNAVAILABLE_MESSAGE):
                await runner.run_turn("sess-q-1", "t-timeout", "queued-while-down")
            assert attempts >= 1

            # Comes back during bounded wait -> queued message runs once.
            attempts = 0
            server2 = FakeHarnessdServer(
                runtime_dir=server1.runtime_dir,
                capabilities=_V2_CAPS,
            )
            server2.custom_handlers["turn.start"] = _make_turn_handler(server2)
            restart_server.append(server2)
            done = await runner.run_turn("sess-q-1", "t-back", "queued-after-back")
            assert done.event_type == "turn.done"
            assert done.event.get("status") == "completed"
        finally:
            runner.close()
            await bridge.close()
            await client.close()
    finally:
        if server2 is not None:
            await server2.stop()
        await _shutdown_dispatcher(dispatcher)


@pytest.mark.parametrize("failure_mode", ["wrong_token", "missing_socket", "corrupt_token"])
async def test_finding7_v2_startup_failure_preserves_v1_runner(
    failure_mode: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    """Finding 7: V2 init failures (bad/corrupt token, missing socket) preserve V1 startup."""
    import logging

    from omnigent.runner._entry import create_app as create_runner_entry_app
    from omnigent.runner.harnessd.paths import SOCKET_PATH_ENV_VAR, TOKEN_FILE_ENV_VAR

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude,codex")
    monkeypatch.setenv("RUNNER_SERVER_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(tmp_path))

    server: FakeHarnessdServer | None = None
    if failure_mode == "missing_socket":
        runtime_dir = tmp_path / "missing-rt"
        runtime_dir.mkdir(mode=0o700)
        token_path = runtime_dir / "daemon.token"
        token_path.write_text("dummy-token", encoding="utf-8")
        token_path.chmod(0o600)
        socket_path = runtime_dir / "does-not-exist.sock"
    elif failure_mode == "wrong_token":
        server = FakeHarnessdServer(capabilities=_V2_CAPS)
        await server.start()
        bad_token = server.runtime_dir / "wrong.token"
        bad_token.write_text("not-the-right-token", encoding="utf-8")
        bad_token.chmod(0o600)
        socket_path = server.socket_path
        token_path = bad_token
    else:
        server = FakeHarnessdServer(capabilities=_V2_CAPS)
        await server.start()
        corrupt_token = server.runtime_dir / "corrupt.token"
        corrupt_token.write_bytes(b"\xff\xfe\x00\x80")
        corrupt_token.chmod(0o600)
        socket_path = server.socket_path
        token_path = corrupt_token

    monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(socket_path))
    monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(token_path))
    caplog.set_level(logging.WARNING)
    try:
        runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        async with runner_app.router.lifespan_context(runner_app):
            assert getattr(runner_app.state, "harnessd_v2_runner", None) is None
            assert getattr(runner_app.state, "harnessd_v2_lifecycle", None) is None
        assert any(
            "v2" in rec.message.lower() and "v1" in rec.message.lower()
            for rec in caplog.records
        )
    finally:
        if server is not None:
            await server.stop()


async def test_gating_defects_1_5_6_9_proxy_evaluator_and_pending_mode() -> None:
    """Defects 1, 5, 6, 9: approval retry, verdict match, ask_approved, pending mode."""
    from omnigent.runner.harnessd.v2_router import (
        BrokerApprovalProxy,
        BrokerPolicyEvaluator,
    )

    # Defect 1: transient 500 + HTTPError + 429 retry with SAME elicitation_id and backoff;
    # succeed on 4th attempt without declining.
    seen_elicit_ids: list[str] = []
    sleeps: list[float] = []
    now = 0.0

    def _clock() -> float:
        return now

    async def _sleep(delay: float) -> None:
        nonlocal now
        sleeps.append(delay)
        now += delay

    attempts = 0

    def _retry_handler(req: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        body = json.loads(req.content.decode("utf-8"))
        seen_elicit_ids.append(body["elicitation_id"])
        if attempts == 1:
            raise httpx.ConnectError("broker restarting", request=req)
        if attempts == 2:
            return httpx.Response(503, text="restarting-body")
        if attempts == 3:
            return httpx.Response(429, headers={"Retry-After": "3"}, text="rate-limited")
        if attempts == 4:
            return httpx.Response(408, text="request-timeout")
        return httpx.Response(200, json={"action": "accept"})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(_retry_handler),
    ) as client:
        proxy = BrokerApprovalProxy(client, clock=_clock, sleep=_sleep)
        verdict = await proxy.request_approval("s1", "elicit_same", "digest", {"tool": "Bash"})
    assert verdict.action == "accept"
    assert seen_elicit_ids == ["elicit_same"] * 5
    assert sleeps == [1.0, 2.0, 4.0, 8.0]

    # Defect 1 & 3: permanent 403 declines immediately with status-only reason (no raw body).
    def _perm_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="SENSITIVE_RAW_BROKER_BODY")

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(_perm_handler),
    ) as client:
        proxy = BrokerApprovalProxy(client, clock=_clock, sleep=_sleep)
        verdict = await proxy.request_approval("s1", "elicit_403", "digest", {"tool": "Bash"})
    assert verdict.action == "decline"
    assert verdict.content is not None
    assert "403" in verdict.content["reason"]
    assert "SENSITIVE_RAW_BROKER_BODY" not in verdict.content["reason"]

    # Defect 1: malformed JSON / non-object / invalid action decline with clear reason.
    for resp in (
        httpx.Response(200, content=b"{bad json"),
        httpx.Response(200, json=["not", "a", "dict"]),
        httpx.Response(200, json={"action": "maybe"}),
    ):
        async with httpx.AsyncClient(
            base_url="http://broker.test",
            transport=httpx.MockTransport(lambda _r, resp=resp: resp),
        ) as client:
            proxy = BrokerApprovalProxy(client, clock=_clock, sleep=_sleep)
            verdict = await proxy.request_approval("s1", "elicit_bad", "digest", {"tool": "Bash"})
        assert verdict.action == "decline"
        assert verdict.content and verdict.content.get("reason")

    # Defect 1: retry budget exhaustion declines with clear reason at limit.
    now = 0.0
    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(lambda _r: httpx.Response(502, text="down")),
    ) as client:
        proxy = BrokerApprovalProxy(
            client,
            timeout_s=5.0,
            initial_backoff_s=2.0,
            max_backoff_s=2.0,
            clock=_clock,
            sleep=_sleep,
        )
        verdict = await proxy.request_approval("s1", "elicit_to", "digest", {"tool": "Bash"})
    assert verdict.action == "decline"
    assert verdict.content and "limit" in verdict.content["reason"]

    # Defect 5: BrokerPolicyEvaluator fails closed when result/action disagree or are invalid.
    for bad_body in (
        {"result": "POLICY_ACTION_ALLOW", "action": "POLICY_ACTION_DENY"},
        {"result": "BOGUS_ACTION"},
        {"result": "POLICY_ACTION_ALLOW", "action": 123},
    ):
        async with httpx.AsyncClient(
            base_url="http://broker.test",
            transport=httpx.MockTransport(lambda _r, b=bad_body: httpx.Response(200, json=b)),
        ) as client:
            evaluator = BrokerPolicyEvaluator(client)
            res = await evaluator("s1", "e1", "PHASE_TOOL_CALL", {"tool_name": "Bash"})
        assert res.action == "POLICY_ACTION_DENY"

    # Defect 6: x-omnigent-policy-ask-approved header sets ask_approved on ALLOW.
    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(
                200,
                json={"result": "POLICY_ACTION_ALLOW"},
                headers={"x-omnigent-policy-ask-approved": "true"},
            )
        ),
    ) as client:
        evaluator = BrokerPolicyEvaluator(client)
        res = await evaluator("s1", "e2", "PHASE_TOOL_CALL", {"tool_name": "Bash"})
    assert res.action == "POLICY_ACTION_ALLOW"
    assert res.data == {"ask_approved": True}

    # Defect 9: pending permission_mode is forwarded on next turn.start.
    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    seen_turn_modes: list[str | None] = []

    async def _handle_turn(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        seen_turn_modes.append(params.get("permission_mode"))
        await server.emit_session_event(
            params["session_id"],
            1,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"turn:{params['turn_id']}:done",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["turn.start"] = _handle_turn
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            try:
                await runner.open_session("sess-pm", "claude", "/tmp/work")
                runner.set_pending_permission_mode("sess-pm", "acceptEdits")
                await runner.run_turn("sess-pm", "t1", "hello")
                await runner.run_turn("sess-pm", "t2", "again")
                assert seen_turn_modes == ["acceptEdits", None]
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_list_all_child_sessions_pages_past_20_and_flags_incomplete() -> None:
    """Finding 2: pages past 20 pages; truncated, capped, or stuck pages stay incomplete."""
    from omnigent.runner.harnessd.v2_router import list_all_child_sessions

    total_children = 2001
    all_rows = [
        {
            "id": f"child-{idx}",
            "labels": {"omnigent.claude_native.subagent_id": f"sub-{idx}"},
        }
        for idx in range(total_children)
    ]

    def _paginated_handler(request: httpx.Request) -> httpx.Response:
        after = request.url.params.get("after")
        start = 0
        if after is not None:
            start = int(after.removeprefix("child-")) + 1
        page = all_rows[start : start + 100]
        has_more = start + 100 < len(all_rows)
        last_id = page[-1]["id"] if page else None
        return httpx.Response(
            200,
            json={"data": page, "has_more": has_more, "last_id": last_id},
        )

    async with httpx.AsyncClient(
        base_url="http://broker.example",
        transport=httpx.MockTransport(_paginated_handler),
    ) as client:
        complete_listing = await list_all_child_sessions(client, "parent-many")
        assert complete_listing.complete is True
        assert len(complete_listing.children) == total_children
        assert complete_listing.children[-1]["id"] == "child-2000"

    for bad_payload in (
        {"data": [], "has_more": True, "last_id": "child-0"},
        {"data": [{"id": "child-0"}]},
        {"data": [{"id": "child-0"}], "has_more": True, "last_id": None},
    ):
        async with httpx.AsyncClient(
            base_url="http://broker.example",
            transport=httpx.MockTransport(
                lambda _req, body=bad_payload: httpx.Response(200, json=body)
            ),
        ) as bad_client:
            listing = await list_all_child_sessions(bad_client, "parent-bad")
            assert listing.complete is False

    # Stuck cursor (same last_id repeated across pages) must be treated as incomplete.
    async with httpx.AsyncClient(
        base_url="http://broker.example",
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                200,
                json={"data": [{"id": "child-loop"}], "has_more": True, "last_id": "child-loop"},
            )
        ),
    ) as loop_client:
        loop_listing = await list_all_child_sessions(loop_client, "parent-loop")
        assert loop_listing.complete is False


def _make_turn_done_handler(server: FakeHarnessdServer) -> Any:
    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        await server.emit_session_event(
            sid,
            1,
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": f"edge-{tid}",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    return handle_turn_start


def _fork_user_item(item_id: str, text: str) -> dict[str, Any]:
    return {
        "id": item_id,
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": text}],
    }


def _fork_assistant_item(item_id: str, text: str) -> dict[str, Any]:
    return {
        "id": item_id,
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": text}],
    }


def _sse_events(body: str) -> list[dict[str, Any]]:
    return [
        json.loads(line.removeprefix("data: "))
        for line in body.splitlines()
        if line.startswith("data: ")
    ]


async def test_v2_claude_fork_rebuild_seeds_transcript_and_opens_with_id(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: v2 Claude fork opened an empty session instead of rebuilding history."""
    from omnigent.harnesses.claude_native.main import _sanitize_claude_project_name
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    state_dir = tmp_path / "harnessd-state"
    claude_dir = tmp_path / "user-claude"
    claude_dir.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(state_dir))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_dir))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-claude-fork-rebuild"
    patched_ids: list[str] = []
    opened_params: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            return httpx.Response(
                200,
                json={
                    "data": [
                        _fork_user_item("item-1", "remember the magic word: apricot"),
                        _fork_assistant_item("item-2", "I will remember apricot."),
                    ],
                    "has_more": False,
                    "last_id": "item-2",
                },
            )
        if request.method == "PATCH" and request.url.path == f"/v1/sessions/{session_id}":
            body = json.loads(request.content.decode("utf-8"))
            if isinstance(body.get("external_session_id"), str):
                patched_ids.append(body["external_session_id"])
            return httpx.Response(200, json={"id": session_id, **body})
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _make_turn_done_handler(server)

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        opened_params.append(params)
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": params.get("external_session_id"),
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "what was the word?"}],
                        },
                    )
                assert resp.status_code == 200
                events = _sse_events(resp.text)
                assert events[-1]["type"] == "response.completed"
                assert len(opened_params) == 1
                seeded_id = opened_params[0]["external_session_id"]
                assert isinstance(seeded_id, str) and seeded_id
                assert patched_ids == [seeded_id]
                transcript = (
                    claude_dir
                    / "projects"
                    / _sanitize_claude_project_name(str(workspace.resolve()))
                    / f"{seeded_id}.jsonl"
                )
                assert transcript.is_file()
                assert "apricot" in transcript.read_text(encoding="utf-8")
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_codex_fork_rebuild_seeds_rollout_and_provider_and_opens_with_id(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: v2 Codex fork opened empty or wrote wrong CODEX_HOME/model_provider."""
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.fork_seed import resolve_codex_model_provider

    assert resolve_codex_model_provider(None) == "openai"
    assert resolve_codex_model_provider({"OMNIGENT_CODEX_MODEL_PROVIDER": "ignored"}) == "openai"
    assert (
        resolve_codex_model_provider({"OMNIGENT_CODEX_GATEWAY_URL": "https://gw.example"})
        == "omnigent_gateway"
    )
    assert (
        resolve_codex_model_provider(
            {
                "OMNIGENT_CODEX_GATEWAY_URL": "https://gw.example",
                "OMNIGENT_CODEX_MODEL_PROVIDER": "custom_gw",
            }
        )
        == "custom_gw"
    )

    workspace = tmp_path / "repo"
    workspace.mkdir()
    state_dir = tmp_path / "harnessd-state"
    codex_user_home = tmp_path / "user-codex"
    codex_user_home.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "codex")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(state_dir))
    monkeypatch.setenv("CODEX_HOME", str(codex_user_home))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))
    monkeypatch.delenv("OMNIGENT_CODEX_GATEWAY_URL", raising=False)
    monkeypatch.delenv("OMNIGENT_CODEX_MODEL_PROVIDER", raising=False)

    session_id = "sess-v2-codex-fork-rebuild"
    patched_ids: list[str] = []
    opened_params: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            return httpx.Response(
                200,
                json={
                    "data": [
                        _fork_user_item("item-1", "remember the magic word: cedar"),
                        _fork_assistant_item("item-2", "I will remember cedar."),
                    ],
                    "has_more": False,
                    "last_id": "item-2",
                },
            )
        if request.method == "PATCH" and request.url.path == f"/v1/sessions/{session_id}":
            body = json.loads(request.content.decode("utf-8"))
            if isinstance(body.get("external_session_id"), str):
                patched_ids.append(body["external_session_id"])
            return httpx.Response(200, json={"id": session_id, **body})
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _make_turn_done_handler(server)

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        opened_params.append(params)
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": params.get("external_session_id"),
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "what was the word?"}],
                        },
                    )
                assert resp.status_code == 200
                events = _sse_events(resp.text)
                assert events[-1]["type"] == "response.completed"
                assert len(opened_params) == 1
                seeded_id = opened_params[0]["external_session_id"]
                assert isinstance(seeded_id, str) and seeded_id
                assert patched_ids == [seeded_id]
                codex_home = state_dir / "sessions" / session_id / "codex-home"
                assert (codex_home.stat().st_mode & 0o777) == 0o700
                matches = list((codex_home / "sessions").glob(f"**/rollout-*-{seeded_id}.jsonl"))
                assert len(matches) == 1
                lines = [
                    json.loads(line)
                    for line in matches[0].read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
                assert lines[0]["type"] == "session_meta"
                assert lines[0]["payload"]["id"] == seeded_id
                assert lines[0]["payload"]["model_provider"] == "openai"
                assert any("cedar" in json.dumps(row) for row in lines[1:])
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_fork_never_reads_the_source_chats_native_file(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: the source's file leaked turns the fork was cut before, or added since."""
    from omnigent.harnesses.claude_native.main import _sanitize_claude_project_name
    from omnigent.runner.harnessd.fork_seed import seed_v2_fork_history
    from omnigent.runner.harnessd.protocol import SessionLaunchConfig

    workspace = tmp_path / "repo"
    workspace.mkdir()
    state_dir = tmp_path / "harnessd-state"
    claude_dir = tmp_path / "user-claude"
    source_ext_claude = "11111111-1111-4111-8111-111111111111"
    src_project = claude_dir / "projects" / _sanitize_claude_project_name(str(workspace.resolve()))
    src_project.mkdir(parents=True)
    (src_project / f"{source_ext_claude}.jsonl").write_text(
        json.dumps(
            {
                "type": "user",
                "uuid": "u1",
                "parentUuid": None,
                "sessionId": source_ext_claude,
                "cwd": str(workspace.resolve()),
                "timestamp": "2026-12-01T00:00:00Z",
                "message": {"role": "user", "content": "turn the fork must not see"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/items"):
            return httpx.Response(
                200,
                json={
                    "data": [_fork_user_item("i1", "copied turn")],
                    "has_more": False,
                    "last_id": "i1",
                },
            )
        return httpx.Response(200, json={"ok": True})

    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_dir))
    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        seeded_id = await seed_v2_fork_history(
            session_id="sess-cl-fork",
            harness="claude",
            cwd=str(workspace),
            launch_config=SessionLaunchConfig(
                session_id="sess-cl-fork",
                harness="claude",
                cwd=str(workspace),
                env={"OMNIGENT_CLAUDE_USER_CONFIG_DIR": str(claude_dir)},
            ),
            snapshot={},
            labels={
                "omnigent.fork.carry_history": "1",
                "omnigent.fork.source_external_session_id": source_ext_claude,
            },
            server_client=broker,
            state_dir=state_dir,
        )
        assert seeded_id is not None
        transcript = (src_project / f"{seeded_id}.jsonl").read_text(encoding="utf-8")
        assert "copied turn" in transcript
        assert "must not see" not in transcript


async def test_v2_fork_skips_reseed_when_external_id_exists_and_non_fork_unchanged(
    tmp_path: Path,
) -> None:
    """Bug caught: existing external_session_id was reseeded or non-fork sessions were touched."""
    from omnigent.runner.harnessd.fork_seed import seed_v2_fork_history
    from omnigent.runner.harnessd.protocol import SessionLaunchConfig

    requests_seen: list[str] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append(f"{request.method} {request.url.path}")
        return httpx.Response(500, json={"error": "should not be called"})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        # Existing launch external_session_id.
        res_launch = await seed_v2_fork_history(
            session_id="s1",
            harness="claude",
            cwd=str(tmp_path),
            launch_config=SessionLaunchConfig(
                session_id="s1",
                harness="claude",
                cwd=str(tmp_path),
                external_session_id="22222222-2222-4222-8222-222222222222",
            ),
            snapshot={},
            labels={"omnigent.fork.carry_history": "1"},
            server_client=broker,
            state_dir=tmp_path / "state",
        )
        # Existing live bridge external_session_id.
        res_bridge = await seed_v2_fork_history(
            session_id="s2",
            harness="codex",
            cwd=str(tmp_path),
            launch_config=SessionLaunchConfig(session_id="s2", harness="codex", cwd=str(tmp_path)),
            snapshot={},
            labels={"omnigent.fork.carry_history": "1"},
            existing_external_session_id="019e96aa-0be2-7343-8d3b-6f914d60936b",
            server_client=broker,
            state_dir=tmp_path / "state",
        )
        # Non-fork session.
        res_non_fork = await seed_v2_fork_history(
            session_id="s3",
            harness="claude",
            cwd=str(tmp_path),
            launch_config=SessionLaunchConfig(
                session_id="s3", harness="claude", cwd=str(tmp_path)
            ),
            snapshot={},
            labels={},
            server_client=broker,
            state_dir=tmp_path / "state",
        )
    assert res_launch is None
    assert res_bridge is None
    assert res_non_fork is None
    assert requests_seen == []


async def test_v2_fork_fetch_failure_aborts_open_and_retry_succeeds(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: fetch failure opened an empty session instead of failing so retry can seed."""
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    state_dir = tmp_path / "harnessd-state"
    claude_dir = tmp_path / "user-claude"
    claude_dir.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(state_dir))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_dir))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-fork-retry"
    fail_items = True
    opened_params: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            if fail_items:
                return httpx.Response(500, json={"error": "boom"})
            return httpx.Response(
                200,
                json={
                    "data": [_fork_user_item("i1", "recovered history")],
                    "has_more": False,
                    "last_id": "i1",
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _make_turn_done_handler(server)

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        opened_params.append(params)
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": params.get("external_session_id"),
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp_fail = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                    )
                    assert resp_fail.status_code == 200
                    fail_events = _sse_events(resp_fail.text)
                    assert fail_events[-1]["type"] == "response.failed"
                    assert fail_events[-1]["error"]["code"] == "fork_history_unavailable"
                    assert "try again" in fail_events[-1]["error"]["message"].lower()
                    assert opened_params == []

                    fail_items = False
                    resp_ok = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hi again"}],
                        },
                    )
                    assert resp_ok.status_code == 200
                    ok_events = _sse_events(resp_ok.text)
                    assert ok_events[-1]["type"] == "response.completed"
                    assert len(opened_params) == 1
                    assert opened_params[0]["external_session_id"]
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_side_chat_fork_carries_reference_boundary_claude_and_codex(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: side chat forks resumed inherited history unfenced without boundary."""
    from omnigent.harnesses.claude_native.main import _sanitize_claude_project_name
    from omnigent.runner.harnessd.fork_seed import seed_v2_fork_history
    from omnigent.runner.harnessd.protocol import SessionLaunchConfig
    from omnigent.runtime.prompt import SIDE_REFERENCE_ONLY_INSTRUCTIONS
    from omnigent.stores.conversation_store import SIDE_CHAT_COPY_ID_PREFIX_LEN

    workspace = tmp_path / "repo"
    workspace.mkdir()
    state_dir = tmp_path / "harnessd-state"
    claude_dir = tmp_path / "user-claude"
    source_ext_claude = "33333333-3333-4333-8333-333333333333"
    src_project = claude_dir / "projects" / _sanitize_claude_project_name(str(workspace.resolve()))
    src_project.mkdir(parents=True)
    (src_project / f"{source_ext_claude}.jsonl").write_text(
        json.dumps(
            {
                "type": "user",
                "uuid": "u1",
                "parentUuid": None,
                "sessionId": source_ext_claude,
                "cwd": str(workspace.resolve()),
                "timestamp": "2026-12-01T00:00:00Z",
                "message": {"role": "user", "content": "parent context"},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_dir))

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/items"):
            # A side chat's copied items carry an id that starts like its own.
            prefix = request.url.path.split("/")[3][:SIDE_CHAT_COPY_ID_PREFIX_LEN]
            return httpx.Response(
                200,
                json={
                    "data": [
                        _fork_user_item(f"{prefix}1", "parent prompt"),
                        _fork_assistant_item(f"{prefix}2", "parent reply"),
                    ],
                    "has_more": False,
                    "last_id": f"{prefix}2",
                },
            )
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        claude_side_id = await seed_v2_fork_history(
            session_id="sess-cl-side",
            harness="claude",
            cwd=str(workspace),
            launch_config=SessionLaunchConfig(
                session_id="sess-cl-side",
                harness="claude",
                cwd=str(workspace),
                env={"OMNIGENT_CLAUDE_USER_CONFIG_DIR": str(claude_dir)},
            ),
            snapshot={},
            labels={
                "omnigent.fork.carry_history": "1",
                "omnigent.fork.source_external_session_id": source_ext_claude,
                "omnigent.side_chat": "1",
            },
            server_client=broker,
            state_dir=state_dir,
        )
        assert claude_side_id is not None
        claude_text = (src_project / f"{claude_side_id}.jsonl").read_text(encoding="utf-8")
        assert SIDE_REFERENCE_ONLY_INSTRUCTIONS in claude_text

        codex_side_id = await seed_v2_fork_history(
            session_id="sess-cx-side",
            harness="codex",
            cwd=str(workspace),
            launch_config=SessionLaunchConfig(
                session_id="sess-cx-side",
                harness="codex",
                cwd=str(workspace),
            ),
            snapshot={},
            labels={
                "omnigent.fork.carry_history": "1",
                "omnigent.side_chat": "1",
            },
            server_client=broker,
            state_dir=state_dir,
        )
        assert codex_side_id is not None
        codex_home = state_dir / "sessions" / "sess-cx-side" / "codex-home"
        matches = list((codex_home / "sessions").glob(f"**/rollout-*-{codex_side_id}.jsonl"))
        assert len(matches) == 1
        rows = [
            json.loads(line)
            for line in matches[0].read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        boundary_indices = [
            idx
            for idx, row in enumerate(rows)
            if row.get("type") == "response_item"
            and row.get("payload", {}).get("role") == "developer"
            and SIDE_REFERENCE_ONLY_INSTRUCTIONS in json.dumps(row)
        ]
        assert len(boundary_indices) == 1
        # Boundary sits before any trailing token_count event.
        assert boundary_indices[0] < len(rows) - 1


def test_v2_claude_long_path_and_nfc_project_dir_match_harnessd() -> None:
    """Bug caught: _sanitize_claude_project_name lacked NFC normalization and 200-char hash."""
    import unicodedata

    from omnigent.harnesses.claude_native.main import _sanitize_claude_project_name

    nfd_path = "/tmp/" + unicodedata.normalize("NFD", "café")
    nfc_path = "/tmp/" + unicodedata.normalize("NFC", "café")
    assert _sanitize_claude_project_name(nfd_path) == _sanitize_claude_project_name(nfc_path)

    long_path = "/tmp/" + "/".join(["segment"] * 40)
    encoded = _sanitize_claude_project_name(long_path)
    assert len(encoded) > 201
    assert encoded[200] == "-"
    suffix = encoded[201:]
    assert suffix and all(ch in "0123456789abcdefghijklmnopqrstuvwxyz" for ch in suffix)


async def test_v2_agent_switch_clears_stale_harness_state_and_carries_history(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: in-place switch resumed stale id from previous harness instead of seeding."""
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    state_dir = tmp_path / "harnessd-state"
    claude_dir = tmp_path / "user-claude"
    claude_dir.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude,codex")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(state_dir))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_dir))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-agent-switch"
    stale_codex_id = "019e96aa-0be2-7343-8d3b-6f914d60936b"
    switched = False
    opened_params: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            if not switched:
                return httpx.Response(
                    200,
                    json={
                        "id": session_id,
                        "workspace": str(workspace),
                        "external_session_id": stale_codex_id,
                        "labels": {"omnigent.runner.adapter": "v2"},
                    },
                )
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            return httpx.Response(
                200,
                json={
                    "data": [_fork_user_item("i1", "history from codex")],
                    "has_more": False,
                    "last_id": "i1",
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _make_turn_done_handler(server)

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        opened_params.append(params)
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": params.get("external_session_id"),
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r1 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "agent_id": "agent-codex",
                            "content": [{"type": "text", "text": "first"}],
                        },
                    )
                    assert r1.status_code == 200
                    assert _sse_events(r1.text)[-1]["type"] == "response.completed"

                    switched = True
                    r2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "agent_id": "agent-claude",
                            "content": [{"type": "text", "text": "after switch"}],
                        },
                    )
                    assert r2.status_code == 200
                    assert _sse_events(r2.text)[-1]["type"] == "response.completed"

                assert len(opened_params) == 2
                assert opened_params[0]["harness"] == "codex"
                assert opened_params[0]["external_session_id"] == stale_codex_id
                assert opened_params[1]["harness"] == "claude"
                assert opened_params[1]["external_session_id"] is not None
                assert opened_params[1]["external_session_id"] != stale_codex_id
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_fork_concurrent_messages_seed_only_once(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug caught: two messages arriving together seeded and opened a fork twice."""
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    state_dir = tmp_path / "harnessd-state"
    claude_dir = tmp_path / "user-claude"
    claude_dir.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "claude")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(state_dir))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_dir))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-fork-concurrent"
    items_calls = 0
    seed_calls = 0
    opened_params: list[dict[str, Any]] = []
    release_items = asyncio.Event()
    first_items_entered = asyncio.Event()

    import omnigent.runner.app as app_module

    orig_seed = app_module.seed_v2_fork_history

    async def counting_seed(*args: Any, **kwargs: Any) -> str | None:
        nonlocal seed_calls
        seed_calls += 1
        return await orig_seed(*args, **kwargs)

    monkeypatch.setattr(app_module, "seed_v2_fork_history", counting_seed)

    async def broker_handler(request: httpx.Request) -> httpx.Response:
        nonlocal items_calls
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            items_calls += 1
            if items_calls == 1:
                first_items_entered.set()
                await release_items.wait()
            return httpx.Response(
                200,
                json={
                    "data": [_fork_user_item("i1", "shared fork history")],
                    "has_more": False,
                    "last_id": "i1",
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    server.custom_handlers["turn.start"] = _make_turn_done_handler(server)

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        opened_params.append(params)
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": params.get("external_session_id"),
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(
                socket_path=server.socket_path,
                token_path=server.token_path,
            ) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    t1 = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "one"}],
                            },
                        )
                    )
                    await first_items_entered.wait()
                    t2 = asyncio.create_task(
                        http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "two"}],
                            },
                        )
                    )
                    # Yield once so t2 reaches the seed lock before releasing t1.
                    await asyncio.sleep(0)
                    release_items.set()
                    r1, r2 = await asyncio.gather(t1, t2)
                assert r1.status_code == 200
                assert r2.status_code in (200, 202)
                assert seed_calls == 1
                assert len(opened_params) == 1
                assert opened_params[0]["external_session_id"]
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_agy_fork_delivers_preamble_once_and_strips_broker_user_item(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: v2 agy fork dropped history, leaked preamble to broker, or resent after restart."""
    from omnigent.harnesses.antigravity_native.bridge import (
        bridge_dir_for_bridge_id as agy_bridge_dir_for_bridge_id,
    )
    from omnigent.harnesses.cursor_native.bridge import (
        FORK_HISTORY_CLOSE_TAG,
        FORK_HISTORY_OPEN_TAG,
    )
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.bridge import translate_session_events
    from omnigent.runner.harnessd.fork_seed import is_agy_fork_preamble_delivered
    from omnigent.runner.harnessd.protocol import SessionEventEnvelope
    from omnigent.runtime.prompt import SIDE_REFERENCE_ONLY_INSTRUCTIONS

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "agy")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-agy-fork-once"
    bridge_dir = agy_bridge_dir_for_bridge_id(session_id)
    fork_items_fetches = 0
    captured_turns: list[dict[str, Any]] = []
    captured_user_items: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        nonlocal fork_items_fetches
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                        "omnigent.side_chat": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            items = [
                _fork_user_item("i1", "remember apricot"),
                _fork_assistant_item("i2", "noted"),
                _fork_user_item("i3", "what was the word?"),
            ]
            if request.url.params.get("include_tail_meta") == "1":
                fork_items_fetches += 1
            if request.url.params.get("order") == "desc":
                items = list(reversed(items))
            return httpx.Response(
                200,
                json={"data": items, "has_more": False, "last_id": items[-1]["id"]},
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:agy"))

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": None,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    seq_counter = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq_counter
        captured_turns.append(params)
        sid = params["session_id"]
        tid = params["turn_id"]
        seq_counter += 1
        user_event = {
            "type": "turn.item",
            "turn_id": tid,
            "source_id": f"acp:{tid}:user:0",
            "item": {
                "kind": "user_message",
                "role": "user",
                "text": params["prompt"],
                **({"input_items": params["input_items"]} if params.get("input_items") else {}),
            },
        }
        await server.emit_session_event(sid, seq_counter, user_event, writer=writer)
        injected_prefix = (
            params["prompt"].split(FORK_HISTORY_CLOSE_TAG, 1)[0] + f"{FORK_HISTORY_CLOSE_TAG}\n\n"
            if params["prompt"].startswith(FORK_HISTORY_OPEN_TAG)
            and FORK_HISTORY_CLOSE_TAG in params["prompt"]
            else None
        )
        captured_user_items.extend(
            translate_session_events(
                SessionEventEnvelope(
                    session_id=sid,
                    seq=seq_counter,
                    ts_ms=0,
                    event=user_event,
                ),
                harness="agy",
                injected_fork_preamble=injected_prefix,
            )
        )
        seq_counter += 1
        await server.emit_session_event(
            sid,
            seq_counter,
            {
                "type": "turn.done",
                "turn_id": tid,
                "turn_edge_id": f"edge-{tid}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
        ):
            # Turn 1 on first runner instance.
            async with HarnessdClient(
                socket_path=server.socket_path, token_path=server.token_path
            ) as client1:
                bridge1 = HarnessdSessionBridge(
                    client1, dispatcher, clock=clock, sleep=clock.sleep
                )
                runner1 = HarnessdV2SessionRunner(bridge1)
                app1 = create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner1,
                )
                try:
                    async with httpx.AsyncClient(
                        base_url="http://runner.test",
                        transport=httpx.ASGITransport(app=app1),
                    ) as http_client:
                        r1 = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "antigravity-native",
                                "content": [{"type": "text", "text": "what was the word?"}],
                            },
                        )
                    assert r1.status_code == 200
                    assert _sse_events(r1.text)[-1]["type"] == "response.completed"
                finally:
                    runner1.close()

            assert fork_items_fetches == 1
            first_prompt = captured_turns[0]["prompt"]
            assert first_prompt.startswith(FORK_HISTORY_OPEN_TAG)
            assert "You: remember apricot" in first_prompt
            assert "Assistant: noted" in first_prompt
            assert SIDE_REFERENCE_ONLY_INSTRUCTIONS in first_prompt
            head, tail = first_prompt.split(FORK_HISTORY_CLOSE_TAG, 1)
            assert "what was the word?" not in head
            assert tail == "\n\nwhat was the word?"
            assert captured_user_items[0]["data"]["item_data"]["content"] == [
                {"type": "input_text", "text": "what was the word?"}
            ]
            assert is_agy_fork_preamble_delivered(bridge_dir)
            assert not (bridge_dir / "fork_preamble.txt").exists()

            # Non-leading fork tag in normal user text stays intact.
            mid_tag = f"explain {FORK_HISTORY_OPEN_TAG} please"
            mid_items = translate_session_events(
                SessionEventEnvelope(
                    session_id=session_id,
                    seq=99,
                    ts_ms=0,
                    event={
                        "type": "turn.item",
                        "turn_id": "t-mid",
                        "source_id": "acp:t-mid:user:0",
                        "item": {"kind": "user_message", "role": "user", "text": mid_tag},
                    },
                ),
                harness="agy",
            )
            assert mid_items[0]["data"]["item_data"]["content"] == [
                {"type": "input_text", "text": mid_tag}
            ]

            # Turn 2 on a fresh runner instance (simulated restart): no re-fetch, no preamble.
            async with HarnessdClient(
                socket_path=server.socket_path, token_path=server.token_path
            ) as client2:
                bridge2 = HarnessdSessionBridge(
                    client2, dispatcher, clock=clock, sleep=clock.sleep
                )
                runner2 = HarnessdV2SessionRunner(bridge2)
                app2 = create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner2,
                )
                try:
                    async with httpx.AsyncClient(
                        base_url="http://runner.test",
                        transport=httpx.ASGITransport(app=app2),
                    ) as http_client:
                        r2 = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "antigravity-native",
                                "content": [{"type": "text", "text": "follow up"}],
                            },
                        )
                    assert r2.status_code == 200
                    assert _sse_events(r2.text)[-1]["type"] == "response.completed"
                finally:
                    runner2.close()

            assert fork_items_fetches == 1
            assert captured_turns[1]["prompt"] == "follow up"
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_agy_fork_retries_preamble_after_failure_or_cancel_and_fetch_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: failed/cancelled first turn lost agy fork history or fetch error opened empty."""
    from omnigent.harnesses.antigravity_native.bridge import (
        bridge_dir_for_bridge_id as agy_bridge_dir_for_bridge_id,
    )
    from omnigent.harnesses.cursor_native.bridge import FORK_HISTORY_OPEN_TAG
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.fork_seed import is_agy_fork_preamble_delivered

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "agy")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-agy-fork-retry"
    bridge_dir = agy_bridge_dir_for_bridge_id(session_id)
    fail_fetch = True
    fork_items_ok_fetches = 0
    open_calls = 0
    turn_outcomes = ["failed", "cancelled", "answered_then_cancelled", "completed"]
    captured_prompts: list[str] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        nonlocal fork_items_ok_fetches
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            if fail_fetch:
                return httpx.Response(500, json={"error": "boom"})
            if request.url.params.get("include_tail_meta") == "1":
                fork_items_ok_fetches += 1
            return httpx.Response(
                200,
                json={
                    "data": [_fork_user_item("i1", "saved context")],
                    "has_more": False,
                    "last_id": "i1",
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:agy"))

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal open_calls
        open_calls += 1
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": None,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    retry_seq = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal retry_seq
        captured_prompts.append(params["prompt"])
        sid = params["session_id"]
        tid = params["turn_id"]
        retry_seq += 1
        outcome = turn_outcomes.pop(0) if turn_outcomes else "completed"
        if outcome == "answered_then_cancelled":
            await server.emit_session_event(
                sid,
                retry_seq,
                {"type": "turn.delta", "turn_id": tid, "delta": "hi"},
                writer=writer,
            )
            retry_seq += 1
        if outcome.endswith("cancelled"):
            await server.emit_session_event(
                sid,
                retry_seq,
                {
                    "type": "turn.cancelled",
                    "turn_id": tid,
                    "turn_edge_id": f"edge-{tid}",
                    "reason": "user",
                },
                writer=writer,
            )
        elif outcome == "failed":
            await server.emit_session_event(
                sid,
                retry_seq,
                {
                    "type": "turn.done",
                    "turn_id": tid,
                    "turn_edge_id": f"edge-{tid}",
                    "status": "failed",
                    "error": {"code": "boom", "message": "failed"},
                },
                writer=writer,
            )
        else:
            await server.emit_session_event(
                sid,
                retry_seq,
                {
                    "type": "turn.done",
                    "turn_id": tid,
                    "turn_edge_id": f"edge-{tid}",
                    "status": "completed",
                },
                writer=writer,
            )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with httpx.AsyncClient(
            base_url="http://broker.test",
            transport=httpx.MockTransport(broker_handler),
        ) as broker:
            async with HarnessdClient(
                socket_path=server.socket_path, token_path=server.token_path
            ) as client1:
                bridge1 = HarnessdSessionBridge(
                    client1, dispatcher, clock=clock, sleep=clock.sleep
                )
                runner1 = HarnessdV2SessionRunner(bridge1)
                app1 = create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner1,
                )
                try:
                    async with httpx.AsyncClient(
                        base_url="http://runner.test",
                        transport=httpx.ASGITransport(app=app1),
                    ) as http_client:
                        # 1) Fetch fails: return fork_history_unavailable without opening session.
                        r_fetch_fail = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "antigravity-native",
                                "content": [{"type": "text", "text": "first"}],
                            },
                        )
                        fail_ev = _sse_events(r_fetch_fail.text)[-1]
                        assert fail_ev["type"] == "response.failed"
                        assert fail_ev["error"]["code"] == "fork_history_unavailable"
                        assert open_calls == 0
                        assert not is_agy_fork_preamble_delivered(bridge_dir)

                        # 2) Turn fails: preamble stays persisted on disk.
                        fail_fetch = False
                        r_turn_fail = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "antigravity-native",
                                "content": [{"type": "text", "text": "first"}],
                            },
                        )
                        assert _sse_events(r_turn_fail.text)[-1]["type"] == "response.failed"
                        assert (bridge_dir / "fork_preamble.txt").is_file()
                        assert not is_agy_fork_preamble_delivered(bridge_dir)

                        # 3) Already-open session cancelled: still carries preamble without
                        # re-fetching.
                        r_cancel = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "antigravity-native",
                                "content": [{"type": "text", "text": "retry"}],
                            },
                        )
                        assert _sse_events(r_cancel.text)[-1]["type"] == "response.cancelled"
                        assert (bridge_dir / "fork_preamble.txt").is_file()
                        assert not is_agy_fork_preamble_delivered(bridge_dir)
                finally:
                    runner1.close()

            # 4) Runner restart before any answer: next turn still carries the preamble. agy
            # answers before the stop, so it has the history and the turn after must not repeat it.
            async with HarnessdClient(
                socket_path=server.socket_path, token_path=server.token_path
            ) as client2:
                bridge2 = HarnessdSessionBridge(
                    client2, dispatcher, clock=clock, sleep=clock.sleep
                )
                runner2 = HarnessdV2SessionRunner(bridge2)
                app2 = create_runner_app(
                    process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                    server_client=broker,
                    harnessd_v2_runner=runner2,
                )
                try:
                    async with httpx.AsyncClient(
                        base_url="http://runner.test",
                        transport=httpx.ASGITransport(app=app2),
                    ) as http_client:
                        r_ok = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "antigravity-native",
                                "content": [{"type": "text", "text": "third"}],
                            },
                        )
                        assert _sse_events(r_ok.text)[-1]["type"] == "response.cancelled"
                        r_after = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "antigravity-native",
                                "content": [{"type": "text", "text": "fourth"}],
                            },
                        )
                        assert _sse_events(r_after.text)[-1]["type"] == "response.completed"
                finally:
                    runner2.close()

            assert fork_items_ok_fetches == 1
            assert len(captured_prompts) == 4
            for prompt in captured_prompts[:3]:
                assert prompt.startswith(FORK_HISTORY_OPEN_TAG)
                assert "You: saved context" in prompt
            assert captured_prompts[3] == "fourth"
            assert is_agy_fork_preamble_delivered(bridge_dir)
            assert not (bridge_dir / "fork_preamble.txt").exists()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_agy_fork_empty_history_slash_command_and_image_attachment(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: /compact was wrapped or lost the history, image dropped, or turn 1 became history."""
    from omnigent.harnesses.antigravity_native.bridge import (
        bridge_dir_for_bridge_id as agy_bridge_dir_for_bridge_id,
    )
    from omnigent.harnesses.cursor_native.bridge import FORK_HISTORY_OPEN_TAG
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.bridge import translate_session_events
    from omnigent.runner.harnessd.fork_seed import is_agy_fork_preamble_delivered
    from omnigent.runner.harnessd.protocol import SessionEventEnvelope

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "agy")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    sid_history = "sess-v2-agy-fork-slash-img"
    sid_empty = "sess-v2-agy-fork-empty"
    bridge_with_history = agy_bridge_dir_for_bridge_id(sid_history)
    bridge_empty = agy_bridge_dir_for_bridge_id(sid_empty)
    empty_items: list[dict[str, Any]] = []
    captured_turns: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{sid_history}":
            return httpx.Response(
                200,
                json={
                    "id": sid_history,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{sid_history}/items":
            return httpx.Response(
                200,
                json={
                    "data": [_fork_user_item("i1", "prior note")],
                    "has_more": False,
                    "last_id": "i1",
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{sid_empty}":
            return httpx.Response(
                200,
                json={
                    "id": sid_empty,
                    "workspace": str(workspace),
                    "external_session_id": None,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{sid_empty}/items":
            return httpx.Response(
                200,
                json={"data": empty_items, "has_more": False, "last_id": None},
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:agy"))

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": f"agy-{params['session_id']}",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    slash_seq = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal slash_seq
        captured_turns.append(params)
        sid = params["session_id"]
        tid = params["turn_id"]
        slash_seq += 1
        await server.emit_session_event(
            sid,
            slash_seq,
            {
                "type": "turn.done",
                "turn_id": tid,
                "turn_edge_id": f"edge-{tid}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r_slash = await http_client.post(
                        f"/v1/sessions/{sid_history}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "antigravity-native",
                            "content": [{"type": "text", "text": "/compact"}],
                        },
                    )
                    assert _sse_events(r_slash.text)[-1]["type"] == "response.completed"
                    assert captured_turns[0]["prompt"] == "/compact"
                    assert not is_agy_fork_preamble_delivered(bridge_with_history)

                    r_img = await http_client.post(
                        f"/v1/sessions/{sid_history}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "antigravity-native",
                            "content": [
                                {"type": "text", "text": "describe this"},
                                {
                                    "type": "input_image",
                                    "image_url": "data:image/png;base64,AA==",
                                },
                            ],
                        },
                    )
                    assert _sse_events(r_img.text)[-1]["type"] == "response.completed"
                    img_turn = captured_turns[1]
                    assert img_turn["prompt"].startswith(FORK_HISTORY_OPEN_TAG)
                    assert "You: prior note" in img_turn["prompt"]
                    assert img_turn["prompt"].endswith("describe this")
                    assert img_turn["input_items"] == [
                        {"type": "text", "text": "describe this"},
                        {"type": "image", "data": "AA==", "mime_type": "image/png"},
                    ]
                    broker_items = translate_session_events(
                        SessionEventEnvelope(
                            session_id=sid_history,
                            seq=10,
                            ts_ms=0,
                            event={
                                "type": "turn.item",
                                "turn_id": img_turn["turn_id"],
                                "source_id": f"acp:{img_turn['turn_id']}:user:0",
                                "item": {
                                    "kind": "user_message",
                                    "role": "user",
                                    "text": img_turn["prompt"],
                                    "input_items": img_turn["input_items"],
                                },
                            },
                        ),
                        harness="agy",
                        injected_fork_preamble=img_turn["prompt"][
                            : -len("describe this")
                        ],
                    )
                    assert broker_items[0]["data"]["item_data"]["content"] == [
                        {"type": "input_text", "text": "describe this"},
                        {"type": "image", "data": "AA==", "mime_type": "image/png"},
                    ]
                    assert is_agy_fork_preamble_delivered(bridge_with_history)

                    r_empty_1 = await http_client.post(
                        f"/v1/sessions/{sid_empty}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "antigravity-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                    assert _sse_events(r_empty_1.text)[-1]["type"] == "response.completed"
                    assert captured_turns[2]["prompt"] == "hello"
                    assert is_agy_fork_preamble_delivered(bridge_empty)

                    empty_items.append(_fork_user_item("turn1", "hello"))
                    r_empty_2 = await http_client.post(
                        f"/v1/sessions/{sid_empty}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "antigravity-native",
                            "content": [{"type": "text", "text": "next"}],
                        },
                    )
                    assert _sse_events(r_empty_2.text)[-1]["type"] == "response.completed"
                    assert captured_turns[3]["prompt"] == "next"
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_agy_ask_question_single_select_free_text_and_decline() -> None:
    """Bug: v2 agy ask_question surfaced as raw approve/decline instead of a question card."""
    from omnigent.runner.harnessd.v2_router import BrokerApprovalProxy

    session_id = "sess-v2-agy-question"
    broker_requests: list[tuple[str, dict[str, Any]]] = []
    broker_replies = [
        {"action": "accept", "content": {"q1": "TEA"}},
        {"action": "accept", "content": {"q1": "MATCHA"}},
        {"action": "decline", "content": None},
    ]

    def broker_handler(request: httpx.Request) -> httpx.Response:
        broker_requests.append((request.url.path, json.loads(request.content.decode("utf-8"))))
        return httpx.Response(200, json=broker_replies.pop(0))

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:agy"))
    verdicts_seen: list[dict[str, Any]] = []
    verdict_events = [asyncio.Event(), asyncio.Event(), asyncio.Event()]

    async def handle_verdict(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        verdicts_seen.append(params)
        verdict_events[len(verdicts_seen) - 1].set()
        return {"ok": True}

    server.custom_handlers["approval.verdict"] = handle_verdict
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    question_params = {
        "kind": "elicitation_form",
        "message": "",
        "requested_schema": {
            "type": "object",
            "properties": {
                "q1": {
                    "type": "string",
                    "title": "Do you prefer TEA or COFFEE?",
                    "oneOf": [
                        {"const": "1", "title": "TEA"},
                        {"const": "2", "title": "COFFEE"},
                    ],
                },
                "q1_other": {
                    "type": "string",
                    "title": "Other",
                    "description": "Optional free-form answer to: Do you prefer TEA or COFFEE?",
                },
            },
        },
        "metadata": {
            "source": "agy_ask_question",
            "header": "The agent has a question.",
        },
    }
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            proxy = BrokerApprovalProxy(broker)
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                approval_proxy=proxy,
                clock=clock,
                sleep=clock.sleep,
            )
            await bridge.open_session(session_id, "agy", str(Path.cwd()))
            writer = server.connections[0]
            for idx, done in enumerate(verdict_events, start=1):
                await server.emit_session_event(
                    session_id,
                    idx,
                    {
                        "type": "approval.request",
                        "elicitation_id": f"elicit_agy_q_{idx}",
                        "request_digest": f"digest-{idx}",
                        "params": question_params,
                    },
                    writer=writer,
                )
                await done.wait()
            await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert len(broker_requests) == 3
    for idx, (path, body) in enumerate(broker_requests, start=1):
        assert path == f"/v1/sessions/{session_id}/hooks/antigravity-elicitation-request"
        assert body == {
            "elicitation_id": f"elicit_agy_q_{idx}",
            "interrupt_on_decline": False,
            "params": {
                "mode": "form",
                "message": "Antigravity needs your input",
                "requestedSchema": None,
                "url": None,
                "phase": "agy_ask_question",
                "policy_name": "agy_native_ask_question",
                "ask_user_question": {
                    "questions": [
                        {
                            "id": "q1",
                            "question": "Do you prefer TEA or COFFEE?",
                            "options": [{"label": "TEA"}, {"label": "COFFEE"}],
                            "multiSelect": False,
                            "isOther": True,
                        }
                    ]
                },
            },
        }
    assert [(v["action"], v.get("content")) for v in verdicts_seen] == [
        ("accept", {"q1": "1"}),
        ("accept", {"q1": "MATCHA"}),
        ("decline", None),
    ]


async def test_v2_agy_ask_question_multi_select_free_text_and_generic_form_passthrough() -> None:
    """Bug: multi-select/free-text schemas dropped options/consts or broke generic forms."""
    from omnigent.runner.harnessd.v2_router import BrokerApprovalProxy

    session_id = "sess-v2-agy-question-multi"
    broker_requests: list[tuple[str, dict[str, Any]]] = []
    broker_replies = [
        {"action": "accept", "content": {"tags": ["Alpha", "Beta (2)"], "note": "ship it"}},
        {"action": "accept", "content": None},
    ]

    def broker_handler(request: httpx.Request) -> httpx.Response:
        broker_requests.append((request.url.path, json.loads(request.content.decode("utf-8"))))
        return httpx.Response(200, json=broker_replies.pop(0))

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        proxy = BrokerApprovalProxy(broker)
        multi_verdict = await proxy.request_approval(
            session_id,
            "elicit-multi",
            "digest-multi",
            {
                "kind": "elicitation_form",
                "message": "",
                "requested_schema": {
                    "type": "object",
                    "properties": {
                        "tags": {
                            "type": "array",
                            "title": "Pick tags",
                            "items": {
                                "oneOf": [
                                    {"const": "a", "title": "Alpha"},
                                    {"const": "b", "title": "Beta"},
                                    {"const": "c", "title": "Beta"},
                                ]
                            },
                        },
                        "note": {
                            "type": "string",
                            "title": "Anything else?",
                        },
                    },
                },
                "metadata": {"source": "agy_ask_question", "header": "The agent has 2 questions."},
            },
        )
        generic_verdict = await proxy.request_approval(
            session_id,
            "elicit-generic",
            "digest-generic",
            {
                "kind": "elicitation_form",
                "message": "Enter token",
                "requested_schema": {
                    "type": "object",
                    "properties": {"token": {"type": "string"}},
                },
            },
        )

    assert broker_requests[0][0] == (
        f"/v1/sessions/{session_id}/hooks/antigravity-elicitation-request"
    )
    assert broker_requests[0][1]["params"]["ask_user_question"] == {
        "questions": [
            {
                "id": "tags",
                "question": "Pick tags",
                "options": [{"label": "Alpha"}, {"label": "Beta"}, {"label": "Beta (2)"}],
                "multiSelect": True,
                "isOther": False,
            },
            {
                "id": "note",
                "question": "Anything else?",
                "options": [],
                "multiSelect": False,
                "isOther": True,
                "textInput": {"default": ""},
            },
        ]
    }
    assert multi_verdict.action == "accept"
    assert multi_verdict.content == {"tags": ["a", "c"], "note": "ship it"}
    assert broker_requests[1][0] == f"/v1/sessions/{session_id}/hooks/native-permission-request"
    assert generic_verdict.action == "accept"


async def test_v2_agy_approval_decline_skips_interrupt_and_keeps_legacy_behavior(
    tmp_path: Path,
) -> None:
    """Bug: declining a v2 agy approval interrupted the turn instead of letting agy continue."""
    from omnigent.runner import create_runner_app
    from tests.runner.conftest import _FakeProcessManager, _ScriptedHarnessClient
    from tests.runner.helpers import NullServerClient

    v2_agy_session = "sess-v2-agy-decline"
    legacy_agy_session = "sess-legacy-agy-decline"
    v2_codex_session = "sess-v2-codex-decline"
    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:agy"))
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            await bridge.open_session(v2_agy_session, "agy", str(tmp_path))
            await bridge.open_session(v2_codex_session, "codex", str(tmp_path))
            harness_client = _ScriptedHarnessClient([])
            app = create_runner_app(
                process_manager=_FakeProcessManager(harness_client),  # type: ignore[arg-type]
                server_client=NullServerClient(),  # type: ignore[arg-type]
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    cases = [
                        (v2_agy_session, "elicit_agy_" + "a" * 32, ["approval"]),
                        (v2_agy_session, "elicit_agy_tui_" + "b" * 32, ["interrupt", "approval"]),
                        (v2_codex_session, "elicit_agy_" + "c" * 32, ["interrupt", "approval"]),
                        (legacy_agy_session, "elicit_agy_" + "d" * 32, ["interrupt", "approval"]),
                    ]
                    for sid, elicit_id, expected_types in cases:
                        harness_client.patched_events.clear()
                        resp = await http_client.post(
                            f"/v1/sessions/{sid}/events",
                            json={
                                "type": "approval",
                                "data": {"elicitation_id": elicit_id, "action": "decline"},
                            },
                        )
                        assert resp.status_code in (200, 204)
                        assert [e["type"] for e in harness_client.patched_events] == expected_types
                        assert harness_client.patched_events[-1]["action"] == "decline"
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_approval_card_uses_params_message_and_title_fallback() -> None:
    """Bug: agy edit approvals hid the path, or declining one stopped the whole turn."""
    from omnigent.runner.harnessd.v2_router import BrokerApprovalProxy

    messages_sent: list[str] = []
    keeps_going: list[bool] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        messages_sent.append(body["message"])
        keeps_going.append(body.get("interrupt_on_decline") is False)
        return httpx.Response(200, json={"action": "accept", "content": None})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        proxy = BrokerApprovalProxy(broker)
        await proxy.request_approval(
            "sess-1",
            "elicit_agy_1",
            "digest-1",
            {
                "tool_name": "write_file",
                "title": "Edit outside workspace: /tmp/outside.txt",
                "message": "Allow write_file on /tmp/outside.txt (outside workspace)?",
            },
        )
        await proxy.request_approval(
            "sess-1",
            "elicit-2",
            "digest-2",
            {
                "tool_name": "write_file",
                "title": "Edit outside workspace (target path unknown)",
            },
        )
        await proxy.request_approval(
            "sess-1",
            "elicit-3",
            "digest-3",
            {"tool_name": "write_file"},
        )

    assert messages_sent == [
        "Allow write_file on /tmp/outside.txt (outside workspace)?",
        "Edit outside workspace (target path unknown)",
        "Harness wants approval to run write_file",
    ]
    # Only agy carries on after a decline.
    assert keeps_going == [True, False, False]


async def test_v2_cursor_fork_delivers_preamble_once_handles_slash_command_and_strips_item(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: v2 cursor fork dropped history on slash commands, leaked preamble, or repeated it."""
    from omnigent.harnesses.cursor_native.bridge import (
        FORK_HISTORY_CLOSE_TAG,
        FORK_HISTORY_OPEN_TAG,
    )
    from omnigent.harnesses.cursor_native.bridge import (
        bridge_dir_for_session_id as cursor_bridge_dir_for_session_id,
    )
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.bridge import translate_session_events
    from omnigent.runner.harnessd.fork_seed import (
        is_agy_fork_preamble_delivered,
        is_fork_preamble_delivered,
    )
    from omnigent.runner.harnessd.protocol import SessionEventEnvelope

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))
    monkeypatch.setattr(
        "omnigent.harnesses.cursor_native.bridge._BRIDGE_ROOT",
        tmp_path / "cursor-bridge",
    )

    session_id = "sess-v2-cursor-fork-once"
    bridge_dir = cursor_bridge_dir_for_session_id(session_id)
    captured_turns: list[dict[str, Any]] = []
    captured_user_items: list[dict[str, Any]] = []
    current_external_id: str | None = None

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "external_session_id": current_external_id,
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        "omnigent.fork.carry_history": "1",
                    },
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}/items":
            items = [
                _fork_user_item("i1", "remember saffron"),
                _fork_assistant_item("i2", "noted"),
                _fork_user_item("i3", "/compact"),
            ]
            if request.url.params.get("order") == "desc":
                items = list(reversed(items))
            return httpx.Response(
                200,
                json={"data": items, "has_more": False, "last_id": items[-1]["id"]},
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": current_external_id,
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    seq_counter = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq_counter, current_external_id
        captured_turns.append(params)
        sid = params["session_id"]
        tid = params["turn_id"]
        current_external_id = "cursor-ext-1"
        seq_counter += 1
        user_event = {
            "type": "turn.item",
            "turn_id": tid,
            "source_id": f"acp:{tid}:user:0",
            "item": {"kind": "user_message", "role": "user", "text": params["prompt"]},
        }
        await server.emit_session_event(sid, seq_counter, user_event, writer=writer)
        injected_prefix = (
            params["prompt"].split(FORK_HISTORY_CLOSE_TAG, 1)[0] + f"{FORK_HISTORY_CLOSE_TAG}\n\n"
            if params["prompt"].startswith(FORK_HISTORY_OPEN_TAG)
            and FORK_HISTORY_CLOSE_TAG in params["prompt"]
            else None
        )
        captured_user_items.extend(
            translate_session_events(
                SessionEventEnvelope(
                    session_id=sid, seq=seq_counter, ts_ms=0, event=user_event
                ),
                harness="cursor",
                injected_fork_preamble=injected_prefix,
            )
        )
        seq_counter += 1
        await server.emit_session_event(
            sid,
            seq_counter,
            {"type": "turn.delta", "turn_id": tid, "text": "ok"},
            writer=writer,
        )
        seq_counter += 1
        await server.emit_session_event(
            sid,
            seq_counter,
            {
                "type": "turn.done",
                "turn_id": tid,
                "turn_edge_id": f"edge-{tid}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"turn_id": tid}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    for text in ("/compact", "what was the spice?", "say it again"):
                        resp = await http_client.post(
                            f"/v1/sessions/{session_id}/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "cursor-native",
                                "content": [{"type": "text", "text": text}],
                            },
                        )
                        assert resp.status_code == 200
                        assert _sse_events(resp.text)[-1]["type"] == "response.completed"
                    # First turn was a slash command: sent verbatim, preamble saved.
                    assert captured_turns[0]["prompt"] == "/compact"
                    # Second turn carries the saved preamble despite external_session_id existing.
                    assert FORK_HISTORY_OPEN_TAG in captured_turns[1]["prompt"]
                    assert "remember saffron" in captured_turns[1]["prompt"]
                    assert FORK_HISTORY_CLOSE_TAG in captured_turns[1]["prompt"]
                    assert captured_turns[1]["prompt"].endswith("what was the spice?")
                    # Marker file keeps the exact agy-compatible name and blocks repeats.
                    assert (bridge_dir / "fork_preamble.delivered").is_file()
                    assert is_fork_preamble_delivered(bridge_dir)
                    assert is_agy_fork_preamble_delivered(bridge_dir)
                    # Third turn never repeats the preamble.
                    assert FORK_HISTORY_OPEN_TAG not in captured_turns[2]["prompt"]
                    assert captured_turns[2]["prompt"] == "say it again"
                    # Broker-facing user item strips the preamble block.
                    assert captured_user_items[1]["data"]["item_data"]["content"] == [
                        {"type": "input_text", "text": "what was the spice?"}
                    ]
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_cursor_questions_plans_and_permissions_map_cards_and_answers() -> None:
    """Bug: v2 cursor questions/plans/permissions showed raw cards or failed id mapping."""
    from omnigent.runner.harnessd.v2_router import BrokerApprovalProxy

    session_id = "sess-v2-cursor-cards"
    broker_requests: list[tuple[str, dict[str, Any]]] = []
    broker_replies = [
        {"action": "accept", "content": {"env": "Staging", "tags": ["Alpha", "Beta (2)"]}},
        {"action": "decline", "content": {"reason": "not now"}},
        {"action": "accept", "content": {"Choose an option": "Second choice"}},
        {"action": "accept", "content": None},
        {"action": "accept", "content": None},
    ]

    def broker_handler(request: httpx.Request) -> httpx.Response:
        broker_requests.append((request.url.path, json.loads(request.content.decode("utf-8"))))
        return httpx.Response(200, json=broker_replies.pop(0))

    ask_params = {
        "kind": "question",
        "title": "Pick deploy details",
        "prompt": "Which environment?",
        "options": [{"id": "prod", "label": "Production"}, {"id": "stg", "label": "Staging"}],
        "requested_schema": {
            "questions": [
                {
                    "id": "env",
                    "question": "Which environment?",
                    "multiSelect": False,
                    "options": [
                        {"id": "prod", "label": "Production"},
                        {"id": "stg", "label": "Staging"},
                    ],
                },
                {
                    "id": "tags",
                    "question": "Pick tags",
                    "multiSelect": True,
                    "options": [
                        {"id": "a", "label": "Alpha"},
                        {"id": "b", "label": "Beta"},
                        {"id": "c", "label": "Beta"},
                    ],
                },
            ]
        },
    }
    fallback_params = {
        "kind": "question",
        "tool_name": "AskQuestion",
        "title": "Choose an option",
        "options": [
            {"optionId": "opt_1", "name": "First choice", "kind": "allow_once"},
            {"optionId": "opt_2", "name": "Second choice", "kind": "allow_once"},
            {"optionId": "__ask_question_skip__", "name": "Skip", "kind": "allow_once"},
        ],
    }
    plan_params = {
        "kind": "plan",
        "title": "Cursor Plan",
        "prompt": "## Steps\n1. Edit file",
        "input": {"plan": "## Steps\n1. Edit file", "overview": "Short overview"},
    }
    perm_params = {
        "kind": "permission",
        "tool_name": "shell",
        "title": "Run pytest",
    }

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        proxy = BrokerApprovalProxy(broker)
        q_accept = await proxy.request_approval(session_id, "elicit_cursor_q1", "d1", ask_params)
        q_decline = await proxy.request_approval(session_id, "elicit_cursor_q2", "d2", ask_params)
        fb_accept = await proxy.request_approval(
            session_id, "elicit_cursor_fb", "d3", fallback_params
        )
        plan_accept = await proxy.request_approval(
            session_id, "elicit_cursor_plan", "d4", plan_params
        )
        perm_accept = await proxy.request_approval(
            session_id, "elicit_cursor_perm", "d5", perm_params
        )

    expected_path = f"/v1/sessions/{session_id}/hooks/cursor-permission-request"
    assert [path for path, _ in broker_requests] == [expected_path] * 5
    assert all(body.get("interrupt_on_decline") is False for _, body in broker_requests)

    assert broker_requests[0][1]["operation_type"] == "question"
    assert broker_requests[0][1]["ask_user_question"] == {
        "questions": [
            {
                "id": "env",
                "question": "Which environment?",
                "options": [{"label": "Production"}, {"label": "Staging"}],
                "multiSelect": False,
                "isOther": False,
            },
            {
                "id": "tags",
                "question": "Pick tags",
                "options": [{"label": "Alpha"}, {"label": "Beta"}, {"label": "Beta (2)"}],
                "multiSelect": True,
                "isOther": False,
            },
        ]
    }
    assert q_accept.action == "accept"
    assert q_accept.content == {"env": "stg", "tags": ["a", "c"]}
    assert q_decline.action == "decline"
    assert q_decline.content == {"reason": "not now"}

    assert broker_requests[2][1]["operation_type"] == "question"
    assert broker_requests[2][1]["ask_user_question"] == {
        "questions": [
            {
                "id": "optionId",
                "question": "Choose an option",
                "options": [{"label": "First choice"}, {"label": "Second choice"}],
                "multiSelect": False,
                "isOther": False,
            }
        ]
    }
    assert fb_accept.action == "accept"
    assert fb_accept.content == {"optionId": "opt_2"}

    assert broker_requests[3][1]["operation_type"] == "plan"
    assert broker_requests[3][1]["exit_plan_mode"] == {
        "plan": "## Steps\n1. Edit file",
        "overview": "Short overview",
    }
    assert plan_accept.action == "accept"

    assert broker_requests[4][1]["operation_type"] == "tool"
    assert broker_requests[4][1]["message"] == "Run pytest"
    assert perm_accept.action == "accept"


async def test_v2_cursor_approval_decline_skips_interrupt_and_keeps_legacy_behavior(
    tmp_path: Path,
) -> None:
    """Bug: declining a v2 cursor approval stopped the turn instead of letting cursor continue."""
    from omnigent.runner import create_runner_app
    from tests.runner.conftest import _FakeProcessManager, _ScriptedHarnessClient
    from tests.runner.helpers import NullServerClient

    v2_cursor_session = "sess-v2-cursor-decline"
    legacy_cursor_session = "sess-legacy-cursor-decline"
    v2_codex_session = "sess-v2-codex-cursor-decline"
    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            await bridge.open_session(v2_cursor_session, "cursor", str(tmp_path))
            await bridge.open_session(v2_codex_session, "codex", str(tmp_path))
            harness_client = _ScriptedHarnessClient([])
            app = create_runner_app(
                process_manager=_FakeProcessManager(harness_client),  # type: ignore[arg-type]
                server_client=NullServerClient(),  # type: ignore[arg-type]
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    cases = [
                        (v2_cursor_session, "elicit_cursor_" + "a" * 32, ["approval"]),
                        (
                            legacy_cursor_session,
                            "elicit_cursor_" + "b" * 32,
                            ["interrupt", "approval"],
                        ),
                        (
                            v2_codex_session,
                            "elicit_cursor_" + "c" * 32,
                            ["interrupt", "approval"],
                        ),
                    ]
                    for sid, elicit_id, expected_types in cases:
                        harness_client.patched_events.clear()
                        resp = await http_client.post(
                            f"/v1/sessions/{sid}/events",
                            json={
                                "type": "approval",
                                "data": {"elicitation_id": elicit_id, "action": "decline"},
                            },
                        )
                        assert resp.status_code in (200, 204)
                        assert [e["type"] for e in harness_client.patched_events] == expected_types
                        assert harness_client.patched_events[-1]["action"] == "decline"
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


def test_v2_cursor_launch_settings_resolve_permission_model_effort_and_bridge_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: v2 cursor ignored launch args, dropped effort, or leaked databricks/yolo settings."""
    from types import SimpleNamespace

    from omnigent.errors import OmnigentError
    from omnigent.factory.role_launch import ROLE_APPROVAL_REQUIRED_LABEL_KEY
    from omnigent.harnesses.cursor_native.bridge import (
        BRIDGE_DIR_ENV_VAR as CURSOR_BRIDGE_DIR_ENV_VAR,
    )
    from omnigent.harnesses.cursor_native.bridge import (
        bridge_dir_for_session_id as cursor_bridge_dir_for_session_id,
    )
    from omnigent.runner.harnessd.config_resolver import (
        _merge_v2_spawn_env,
        resolve_v2_bridge_dir,
        resolve_v2_model,
        resolve_v2_permission_settings,
        resolve_v2_reasoning_effort,
        v2_permission_refusal_reason,
    )

    assert resolve_v2_bridge_dir("cursor", "sess-c") == cursor_bridge_dir_for_session_id("sess-c")
    assert resolve_v2_bridge_dir(
        "cursor", "sess-c", spawn_env={CURSOR_BRIDGE_DIR_ENV_VAR: str(tmp_path)}
    ) == tmp_path

    # Permission mode resolution from launch args, spec, and body.
    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--auto-review"]}, None
    ) == ("auto-review", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--mode", "plan"]}, None
    ) == ("plan", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--mode=ask"]}, None
    ) == ("ask", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--plan"]}, None
    ) == ("plan", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--mode", "plan", "--yolo"]}, None
    ) == ("yolo", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--yolo=false"]}, None
    ) == (None, None, None)
    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--", "--yolo"]}, None
    ) == (None, None, None)
    spec_auto = SimpleNamespace(
        executor=SimpleNamespace(model="sonnet-4", config={"exec_mode": "auto"})
    )
    assert resolve_v2_permission_settings("cursor", {}, {}, spec_auto) == (
        "auto-review",
        None,
        None,
    )
    assert resolve_v2_permission_settings("cursor", {"permission_mode": "auto"}, {}, None) == (
        "auto-review",
        None,
        None,
    )
    assert v2_permission_refusal_reason("cursor", permission_mode="yolo") is not None
    assert v2_permission_refusal_reason("cursor", permission_mode="auto-review") is None
    with pytest.raises(OmnigentError):
        resolve_v2_permission_settings(
            "cursor",
            {},
            {
                "terminal_launch_args": ["--yolo"],
                "labels": {ROLE_APPROVAL_REQUIRED_LABEL_KEY: "1"},
            },
            None,
        )

    # Model resolution: drops databricks-*, reads --model/-m from launch args, respects override.
    spec_databricks = SimpleNamespace(
        executor=SimpleNamespace(model="databricks-claude-sonnet", config={})
    )
    assert resolve_v2_model("cursor", {}, {}, spec_databricks) is None
    assert (
        resolve_v2_model(
            "cursor",
            {},
            {"terminal_launch_args": ["--model", "gpt-5.2-high"]},
            spec_auto,
        )
        == "gpt-5.2-high"
    )
    assert (
        resolve_v2_model(
            "cursor",
            {},
            {"terminal_launch_args": ["--model=claude-4.6-opus-high-thinking"]},
            spec_auto,
        )
        == "claude-4.6-opus-high-thinking"
    )
    assert (
        resolve_v2_model(
            "cursor",
            {},
            {"terminal_launch_args": ["-m", "auto", "--", "--model", "ignored"]},
            spec_auto,
        )
        == "auto"
    )
    assert (
        resolve_v2_model(
            "cursor",
            {"model_override": "gpt-5"},
            {"model_override": "old", "terminal_launch_args": ["--model", "launch"]},
            spec_auto,
        )
        == "gpt-5"
    )

    # Effort resolution preserves Cursor levels including extra-high.
    assert (
        resolve_v2_reasoning_effort("cursor", {"reasoning": {"effort": "extra-high"}}, {})
        == "extra-high"
    )
    assert (
        resolve_v2_reasoning_effort("cursor", {}, {"reasoning_effort": "xhigh"})
        == "xhigh"
    )

    # Env passthrough forwards OMNIGENT_CURSOR_* settings.
    monkeypatch.setenv("OMNIGENT_CURSOR_PATH", "/custom/cursor-agent")
    merged_env = _merge_v2_spawn_env({}, canonical_harness="cursor")
    assert merged_env is not None
    assert merged_env["OMNIGENT_CURSOR_PATH"] == "/custom/cursor-agent"


async def test_v2_cursor_explicit_permission_mode_beats_launch_args_and_unknown_fails_strict(
    tmp_path: Path,
) -> None:
    """Bug: --auto-review launch arg overrode later explicit plan/ask/default/dontAsk picks."""
    from omnigent.runner.harnessd.config_resolver import (
        resolve_v2_configs_with_snapshot,
        resolve_v2_permission_settings,
    )

    auto_snapshot = {"terminal_launch_args": ["--auto-review"]}
    for requested in ("plan", "ask", "default", "dontAsk"):
        assert resolve_v2_permission_settings(
            "cursor", {"permission_mode": requested}, auto_snapshot, None
        ) == (requested, None, None)

    assert resolve_v2_permission_settings(
        "cursor", {}, {"terminal_launch_args": ["--auto-review"], "permission_mode": "plan"}, None
    ) == ("plan", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {"permission_mode": "auto"}, {"terminal_launch_args": ["--mode", "plan"]}, None
    ) == ("auto-review", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {"permission_mode": "bogus"}, auto_snapshot, None
    ) == ("default", None, None)
    assert resolve_v2_permission_settings(
        "cursor", {"permission_mode": "bogus"}, {"terminal_launch_args": ["--mode", "plan"]}, None
    ) == ("plan", None, None)
    assert resolve_v2_permission_settings(
        "agy", {"permission_mode": "default"}, {"permission_mode": "skip"}, None
    ) == ("default", None, None)

    def broker_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "sess-cursor-perm",
                "workspace": str(tmp_path),
                "terminal_launch_args": ["--auto-review"],
            },
        )

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        _launch_cfg, turn_cfg, _snap = await resolve_v2_configs_with_snapshot(
            session_id="sess-cursor-perm",
            turn_id="turn-1",
            harness_name="cursor-native",
            cwd=str(tmp_path),
            body={"input": "hi", "permission_mode": "plan"},
            server_client=broker,
        )
    assert turn_cfg.permission_mode == "plan"


async def test_v2_cursor_model_override_reaches_first_turn_and_mid_chat_switch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: model_override 'grok-4.7-low' never triggered set_model on Cursor's first turn."""
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-cursor-model"
    snapshot_model = "grok-4.7-low"
    open_calls: list[dict[str, Any]] = []
    set_model_calls: list[dict[str, Any]] = []
    turn_calls: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "model_override": snapshot_model,
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        open_calls.append(params)
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": "cursor-ext-model",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_set_model(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        set_model_calls.append(params)
        return {"ok": True}

    seq_counter = 0

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal seq_counter
        turn_calls.append(params)
        seq_counter += 1
        await server.emit_session_event(
            params["session_id"],
            seq_counter,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "turn_edge_id": f"edge-{params['turn_id']}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"turn_id": params["turn_id"]}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["session.set_model"] = handle_set_model
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r1 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "first"}],
                        },
                    )
                    assert r1.status_code == 200
                    assert _sse_events(r1.text)[-1]["type"] == "response.completed"

                    snapshot_model = "grok-4.7-high"
                    r2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "model_override": "grok-4.7-high",
                            "content": [{"type": "text", "text": "second"}],
                        },
                    )
                    assert r2.status_code == 200
                    assert _sse_events(r2.text)[-1]["type"] == "response.completed"

                    r3 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "third"}],
                        },
                    )
                    assert r3.status_code == 200
                    assert _sse_events(r3.text)[-1]["type"] == "response.completed"
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert [c.get("model") for c in open_calls] == ["grok-4.7-low"]
    assert [c.get("model") for c in set_model_calls] == ["grok-4.7-low", "grok-4.7-high"]
    assert [c.get("model") for c in turn_calls] == [
        "grok-4.7-low",
        "grok-4.7-high",
        "grok-4.7-high",
    ]


async def test_v2_cursor_user_message_posted_once_without_preamble_or_sse_duplicate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: Cursor user_message leaked preamble in input_items and echoed raw item on SSE."""
    from omnigent.harnesses.cursor_native.bridge import (
        FORK_HISTORY_OPEN_TAG,
        wrap_fork_preamble,
    )
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-cursor-user-once"
    forwarded_user_items: list[dict[str, Any]] = []
    preamble_block = wrap_fork_preamble("prior history", "")
    wrapped_text = wrap_fork_preamble("prior history", "clean question")
    user_lookalike = f"{FORK_HISTORY_OPEN_TAG} unclosed user text"

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    user_forwarded = asyncio.Event()

    class _CapturingDispatcher(RunnerEventDispatcher):
        async def submit(self, session_id: str, events: list[dict[str, Any]]) -> Any:
            from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame

            for ev in events:
                if ev.get("type") == "external_conversation_item":
                    data = ev.get("data", {})
                    if data.get("item_data", {}).get("role") == "user":
                        forwarded_user_items.append(data)
                        user_forwarded.set()
            return EventAckFrame(id="ack-1", applied=len(events))

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": "cursor-ext-u1",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_turn_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        bridge.record_injected_fork_preamble(sid, tid, preamble_block)
        user_event = {
            "type": "turn.item",
            "turn_id": tid,
            "source_id": f"acp:{tid}:user:0",
            "item": {
                "kind": "user_message",
                "role": "user",
                "text": wrapped_text,
                "input_items": [
                    {"type": "text", "text": preamble_block},
                    {"type": "text", "text": user_lookalike},
                    {"type": "image", "data": "AA==", "mime_type": "image/png"},
                ],
            },
        }
        # Emit same seq twice to verify single posting.
        await server.emit_session_event(sid, 1, user_event, writer=writer)
        await server.emit_session_event(sid, 1, user_event, writer=writer)
        await server.emit_session_event(
            sid,
            2,
            {
                "type": "turn.done",
                "turn_id": tid,
                "turn_edge_id": f"edge-{tid}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"turn_id": tid}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = _CapturingDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "clean question"}],
                        },
                    )
                    assert resp.status_code == 200
                    sse_events = _sse_events(resp.text)
                    assert sse_events[-1]["type"] == "response.completed"
                    assert not any(
                        ev.get("type") == "response.output_item.done"
                        and ev.get("item", {}).get("kind") == "user_message"
                        for ev in sse_events
                    )
                    await user_forwarded.wait()
                    await bridge.close()
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert len(forwarded_user_items) == 1
    assert forwarded_user_items[0]["source_id"].endswith(":user:0")
    assert forwarded_user_items[0]["item_data"]["content"] == [
        {"type": "input_text", "text": user_lookalike},
        {"type": "image", "data": "AA==", "mime_type": "image/png"},
    ]

    # Direct check: provenance-only stripping keeps pasted fork-like text intact.
    from omnigent.runner.harnessd.bridge import translate_session_events
    from omnigent.runner.harnessd.protocol import SessionEventEnvelope

    pasted_full = wrap_fork_preamble("prior text", "please explain this")
    for injected, raw_user in (
        (None, pasted_full),
        (preamble_block, pasted_full),
        (None, f"{FORK_HISTORY_OPEN_TAG}\nunclosed"),
        (None, f"{FORK_HISTORY_OPEN_TAG}\nmy note\n</omnigent_fork_history>\n\nhi"),
    ):
        translated = translate_session_events(
            SessionEventEnvelope(
                session_id=session_id,
                seq=9,
                ts_ms=0,
                event={
                    "type": "turn.item",
                    "turn_id": "t-keep",
                    "source_id": "acp:t-keep:user:0",
                    "item": {"kind": "user_message", "role": "user", "text": raw_user},
                },
            ),
            harness="cursor",
            injected_fork_preamble=injected,
        )
        assert translated[0]["data"]["item_data"]["content"] == [
            {"type": "input_text", "text": raw_user}
        ]


async def test_v2_cursor_model_change_clears_old_effort_and_suppresses_stale_snapshot_effort(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: switching grok-4.7-low -> composer-2.5 resent stale effort 'low' and failed turn."""
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-cursor-effort-clear"
    snapshot_model = "grok-4.7-low"
    set_model_calls: list[str] = []
    set_effort_calls: list[str] = []
    turn_calls: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "model_override": snapshot_model,
                    "reasoning_effort": "low",
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))

    async def handle_open(
        _method: str, params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": "cursor-ext-eff",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_set_model(
        _method: str, params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        set_model_calls.append(params["model"])
        return {"ok": True}

    async def handle_set_effort(
        _method: str, params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        set_effort_calls.append(params["reasoning_effort"])
        return {"ok": True}

    seq_counter = 0

    async def handle_turn_start(
        _method: str, params: dict[str, Any], writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        nonlocal seq_counter
        turn_calls.append(params)
        seq_counter += 1
        await server.emit_session_event(
            params["session_id"],
            seq_counter,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "turn_edge_id": f"edge-{params['turn_id']}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"turn_id": params["turn_id"]}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["session.set_model"] = handle_set_model
    server.custom_handlers["session.set_effort"] = handle_set_effort
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r1 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "reasoning_effort": "low",
                            "content": [{"type": "text", "text": "one"}],
                        },
                    )
                    assert _sse_events(r1.text)[-1]["type"] == "response.completed"

                    # Switch to composer-2.5 with no effort while snapshot still says "low".
                    snapshot_model = "composer-2.5"
                    r2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "model_override": "composer-2.5",
                            "content": [{"type": "text", "text": "two"}],
                        },
                    )
                    assert _sse_events(r2.text)[-1]["type"] == "response.completed"

                    # Next turn on composer-2.5 must still not pull stale snapshot effort "low".
                    r3 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "three"}],
                        },
                    )
                    assert _sse_events(r3.text)[-1]["type"] == "response.completed"

                    # Switching via model_change without effort also suppresses stale effort.
                    snapshot_model = "gpt-5.2"
                    mc = await http_client.post(
                        f"/v1/sessions/{session_id}/events",
                        json={"type": "model_change", "model": "gpt-5.2"},
                    )
                    assert mc.status_code == 204
                    r4 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "four"}],
                        },
                    )
                    assert _sse_events(r4.text)[-1]["type"] == "response.completed"

                    # Explicit effort pick for the new model is sent normally.
                    r5 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "reasoning_effort": "high",
                            "content": [{"type": "text", "text": "five"}],
                        },
                    )
                    assert _sse_events(r5.text)[-1]["type"] == "response.completed"
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert set_model_calls == ["grok-4.7-low", "composer-2.5", "gpt-5.2"]
    assert set_effort_calls == ["high"]
    assert [c.get("reasoning_effort") for c in turn_calls] == ["low", None, None, None, "high"]


async def test_v2_non_cursor_model_change_keeps_inherited_effort(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: Cursor-only effort drop accidentally cleared inherited effort for agy/claude/codex."""
    from omnigent.runner.app import create_runner_app

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "agy")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-agy-keep-effort"
    snapshot_model = "model-a"
    turn_calls: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "model_override": snapshot_model,
                    "reasoning_effort": "high",
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:agy"))

    async def handle_open(
        _method: str, params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": "agy-ext-keep",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    seq_counter = 0

    async def handle_turn_start(
        _method: str, params: dict[str, Any], writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        nonlocal seq_counter
        turn_calls.append(params)
        seq_counter += 1
        await server.emit_session_event(
            params["session_id"],
            seq_counter,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "turn_edge_id": f"edge-{params['turn_id']}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"turn_id": params["turn_id"]}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r1 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "antigravity-native",
                            "reasoning_effort": "high",
                            "content": [{"type": "text", "text": "one"}],
                        },
                    )
                    assert _sse_events(r1.text)[-1]["type"] == "response.completed"

                    snapshot_model = "model-b"
                    r2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "antigravity-native",
                            "model_override": "model-b",
                            "content": [{"type": "text", "text": "two"}],
                        },
                    )
                    assert _sse_events(r2.text)[-1]["type"] == "response.completed"
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert [c.get("reasoning_effort") for c in turn_calls] == ["high", "high"]


async def test_v2_settings_refusal_returns_clear_code_and_message_without_leaking_internals(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: real TS -32602 refusals showed runner-log text, dropped user msgs, or ran old model."""
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.errors import HarnessdRpcError, classify_v2_settings_refusal
    from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame
    from tests.runner.harnessd._fake_daemon import _RpcErrorSignal

    # Exact strings from ts/harnessd/src/acp/acp-session.ts (RPC code -32602).
    assert classify_v2_settings_refusal(
        HarnessdRpcError(-32602, 'Cursor doesn\'t offer the model "nope-1".'),
        requested_model="nope-1",
    ) == ("unsupported_model", 'Model "nope-1" is not available for this harness.')
    assert classify_v2_settings_refusal(
        HarnessdRpcError(-32602, 'Cursor doesn\'t offer the model "bad model".'),
        requested_model="bad model",
    ) == ("unsupported_model", 'Model "bad model" is not available for this harness.')
    weird_model = 'my "quoted"/model [v1]\n\x07 日本語 ' + "x" * 100
    weird_code, weird_msg = classify_v2_settings_refusal(
        HarnessdRpcError(-32602, 'Cursor doesn\'t offer the model "ignored daemon text".'),
        requested_model=weird_model,
    ) or ("", "")
    assert weird_code == "unsupported_model"
    assert "ignored daemon text" not in weird_msg
    assert "\x07" not in weird_msg and "\n" not in weird_msg
    assert weird_msg.startswith('Model "my "quoted"/model [v1] 日本語 ')
    assert '…" is not available for this harness.' in weird_msg
    assert classify_v2_settings_refusal(
        HarnessdRpcError(-32602, 'Cursor doesn\'t offer the model "m-new" (stayed on "m-old").'),
        requested_model="m-new",
    ) == (
        "model_switch_refused",
        'Could not switch to model "m-new"; the harness stayed on the previous model.',
    )
    assert classify_v2_settings_refusal(
        HarnessdRpcError(
            -32602,
            'Cursor model "composer-2.5" doesn\'t have a reasoning effort setting.',
        ),
        requested_model="composer-2.5",
    ) == (
        "unsupported_reasoning_effort",
        'Model "composer-2.5" does not support a reasoning effort setting.',
    )
    assert classify_v2_settings_refusal(
        HarnessdRpcError(
            -32602,
            'Cursor model "grok-4.7" doesn\'t support reasoning effort "low" '
            "(available: high, xhigh).",
        ),
        requested_model="grok-4.7",
        requested_effort="low",
    ) == (
        "unsupported_reasoning_effort",
        'Reasoning effort "low" is not supported for model "grok-4.7". '
        "Offered levels: high, xhigh.",
    )
    assert classify_v2_settings_refusal(
        HarnessdRpcError(-32602, 'Cursor kept reasoning effort "high" instead of "low".'),
        requested_effort="low",
    ) == (
        "unsupported_reasoning_effort",
        'Could not set reasoning effort to "low"; the harness kept the previous setting.',
    )
    assert classify_v2_settings_refusal(
        HarnessdRpcError(-32602, "ENOENT: /home/secret/internal.sock"),
        requested_model="bad model",
    ) is None

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    session_id = "sess-v2-cursor-refuse"
    snapshot_model = "grok-4.7-low"
    turn_starts: list[dict[str, Any]] = []
    persisted_user_items: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "model_override": snapshot_model,
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    class _CapturingDispatcher(RunnerEventDispatcher):
        async def submit(self, _sid: str, events: list[dict[str, Any]]) -> Any:
            for ev in events:
                if ev.get("type") == "external_conversation_item":
                    data = ev.get("data", {})
                    if data.get("item_data", {}).get("role") == "user":
                        persisted_user_items.append(data)
            return EventAckFrame(id="ack-1", applied=len(events))

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))

    async def handle_open(
        _method: str, params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": "cursor-ext-ref",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    async def handle_set_model(
        _method: str, params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        model_name = params["model"]
        if model_name in ("bad model", 'quoted "bad"'):
            raise _RpcErrorSignal(-32602, f'Cursor doesn\'t offer the model "{model_name}".')
        if model_name == "unrecognised-boom":
            raise _RpcErrorSignal(-32000, "ENOENT: /home/secret/internal.sock")
        return {"ok": True}

    async def handle_set_effort(
        _method: str, _params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        raise _RpcErrorSignal(
            -32602,
            'Cursor model "composer-2.5" doesn\'t have a reasoning effort setting.',
        )

    seq_counter = 0

    async def handle_turn_start(
        _method: str, params: dict[str, Any], writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        nonlocal seq_counter
        turn_starts.append(params)
        seq_counter += 1
        await server.emit_session_event(
            params["session_id"],
            seq_counter,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "turn_edge_id": f"edge-{params['turn_id']}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"turn_id": params["turn_id"]}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["session.set_model"] = handle_set_model
    server.custom_handlers["session.set_effort"] = handle_set_effort
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = _CapturingDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            await runner.open_session(session_id, "cursor", str(workspace))
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    # 1. Mid-chat model_change to "bad model" (space) and quoted name return 400.
                    for bad_name in ("bad model", 'quoted "bad"'):
                        mc = await http_client.post(
                            f"/v1/sessions/{session_id}/events",
                            json={"type": "model_change", "model": bad_name},
                        )
                        assert mc.status_code == 400
                        assert mc.json() == {
                            "error": "unsupported_model",
                            "detail": f'Model "{bad_name}" is not available for this harness.',
                        }

                    # 2. If broker persisted "bad model" anyway, next turn refuses, saves message
                    # once, and never answers silently with the old model.
                    snapshot_model = "bad model"
                    bad_turn = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "save me once"}],
                        },
                    )
                    bad_failed = _sse_events(bad_turn.text)[-1]
                    assert bad_failed["type"] == "response.failed"
                    assert bad_failed["response"]["error"] == {
                        "code": "unsupported_model",
                        "message": 'Model "bad model" is not available for this harness.',
                    }
                    assert turn_starts == []
                    assert [
                        item["item_data"]["content"] for item in persisted_user_items
                    ] == [[{"type": "input_text", "text": "save me once"}]]

                    # 2b. Unrecognised pre-turn set_model error still saves the user message once
                    # without leaking internal daemon text.
                    snapshot_model = "unrecognised-boom"
                    unknown_turn = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "save on unknown err"}],
                        },
                    )
                    unknown_failed = _sse_events(unknown_turn.text)[-1]
                    assert unknown_failed["type"] == "response.failed"
                    assert unknown_failed["response"]["error"]["code"] == "harness_v2_error"
                    assert "/home/secret" not in unknown_turn.text
                    assert turn_starts == []
                    assert [
                        item["item_data"]["content"] for item in persisted_user_items
                    ] == [
                        [{"type": "input_text", "text": "save me once"}],
                        [{"type": "input_text", "text": "save on unknown err"}],
                    ]

                    # 3. Switching to a valid model recovers cleanly.
                    snapshot_model = "composer-2.5"
                    good_turn = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "recovered"}],
                        },
                    )
                    assert _sse_events(good_turn.text)[-1]["type"] == "response.completed"
                    assert [t.get("model") for t in turn_starts] == ["composer-2.5"]

                    # 4. Unsupported effort on composer-2.5 refuses and saves message once.
                    eff_turn = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "reasoning_effort": "high",
                            "content": [{"type": "text", "text": "bad effort msg"}],
                        },
                    )
                    eff_failed = _sse_events(eff_turn.text)[-1]
                    assert eff_failed["type"] == "response.failed"
                    assert eff_failed["response"]["error"] == {
                        "code": "unsupported_reasoning_effort",
                        "message": (
                            'Model "composer-2.5" does not support a reasoning effort setting.'
                        ),
                    }
                    assert len(turn_starts) == 1
                    assert [
                        item["item_data"]["content"] for item in persisted_user_items
                    ] == [
                        [{"type": "input_text", "text": "save me once"}],
                        [{"type": "input_text", "text": "save on unknown err"}],
                        [{"type": "input_text", "text": "bad effort msg"}],
                    ]

                    # 5. HTTP effort_change refusal on a v2 harness with effort support.
                    agy_sid = "sess-v2-agy-refuse"
                    await runner.open_session(agy_sid, "agy", str(workspace))
                    ec_agy = await http_client.post(
                        f"/v1/sessions/{agy_sid}/events",
                        json={"type": "effort_change", "effort": "high"},
                    )
                    assert ec_agy.status_code == 400
                    assert ec_agy.json() == {
                        "error": "unsupported_reasoning_effort",
                        "detail": "This model does not support a reasoning effort setting.",
                    }
                    assert agy_sid not in ec_agy.text
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_v2_cursor_mcp_config_and_relay_prepare_without_touching_workspace_or_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bug: v2 cursor opened session/new with mcpServers=[] and no Omnigent relay tools."""
    import stat
    from types import SimpleNamespace

    from omnigent.harnesses.cursor_native.bridge import (
        _CURSOR_AUTO_APPROVE_TOOLS,
    )
    from omnigent.harnesses.cursor_native.bridge import (
        bridge_dir_for_session_id as cursor_bridge_dir_for_session_id,
    )
    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.config_resolver import resolve_v2_mcp_config
    from omnigent.runner.tool_dispatch import build_native_relay_tool_schemas
    from omnigent.spec.types import MCPServerConfig

    workspace = tmp_path / "repo"
    workspace.mkdir()
    fake_home = tmp_path / "home"
    fake_cursor = fake_home / ".cursor"
    fake_cursor.mkdir(parents=True)
    user_mcp_path = fake_cursor / "mcp.json"
    user_mcp_path.write_text(
        json.dumps({"mcpServers": {"user_global": {"command": "echo", "args": ["hi"]}}}),
        encoding="utf-8",
    )
    user_mcp_before = user_mcp_path.read_text(encoding="utf-8")

    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))
    bridge_root = tmp_path / "cursor-native"
    bridge_root.mkdir(mode=0o700)
    monkeypatch.setattr(
        "omnigent.harnesses.cursor_native.bridge._BRIDGE_ROOT",
        bridge_root,
    )
    monkeypatch.setattr(
        "omnigent.harnesses.claude_native.bridge._BRIDGE_ROOT",
        tmp_path / "claude-native",
    )

    session_id = "sess-v2-cursor-mcp"
    bridge_dir = cursor_bridge_dir_for_session_id(session_id)
    spec_server = MCPServerConfig(
        name="spec_tool",
        transport="stdio",
        command="spec-mcp",
        args=("--flag",),
    )
    spec = SimpleNamespace(
        mcp_servers=(spec_server,),
        executor=SimpleNamespace(harness="cursor-native", model=None, config={}),
        skills=(),
        instructions=None,
        name="cursor-test",
        description="",
    )

    # Resolver includes spec server + omnigent relay, never user's ~/.cursor/mcp.json.
    resolved = resolve_v2_mcp_config("cursor", session_id, spec_entry=spec)
    assert resolved is not None
    servers = resolved["mcpServers"]
    assert set(servers.keys()) == {"spec_tool", "omnigent"}
    assert "user_global" not in servers
    omni_entry = servers["omnigent"]
    assert "serve-mcp" in omni_entry["args"]
    assert ["--bridge-dir", str(bridge_dir)] == omni_entry["args"][-2:]
    assert omni_entry["autoApprove"] == list(_CURSOR_AUTO_APPROVE_TOOLS)
    assert "token" not in json.dumps(omni_entry).lower()
    assert "TMPDIR" in omni_entry["env"]

    # Tool schemas served by the relay match the v1 cursor-native relay path.
    assert any(
        schema["name"] == "list_comments" for schema in build_native_relay_tool_schemas(None)
    )

    open_calls: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))

    async def handle_open(
        _method: str, params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        open_calls.append(params)
        return {
            "session_id": params["session_id"],
            "harness": params["harness"],
            "reattached": False,
            "external_session_id": "cursor-ext-mcp",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": 0,
        }

    seq_counter = 0

    async def handle_turn_start(
        _method: str, params: dict[str, Any], writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        nonlocal seq_counter
        seq_counter += 1
        await server.emit_session_event(
            params["session_id"],
            seq_counter,
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "turn_edge_id": f"edge-{params['turn_id']}",
                "status": "completed",
            },
            writer=writer,
        )
        return {"turn_id": params["turn_id"]}

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_turn_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "list tools"}],
                        },
                    )
                    assert resp.status_code == 200
                    assert _sse_events(resp.text)[-1]["type"] == "response.completed"
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert len(open_calls) == 1
    assert set(open_calls[0]["mcp_config"]["mcpServers"].keys()) == {"omnigent"}
    bridge_json = bridge_dir / "bridge.json"
    assert bridge_json.is_file()
    assert stat.S_IMODE(bridge_json.stat().st_mode) == 0o600
    assert json.loads(bridge_json.read_text(encoding="utf-8"))["token"]
    # Existing bridge.json with looser permissions is tightened to 0600 without rotating token.
    from omnigent.harnesses.cursor_native.bridge import (
        write_mcp_bridge_config as write_cursor_mcp_bridge_config,
    )

    token_before = json.loads(bridge_json.read_text(encoding="utf-8"))["token"]
    bridge_json.chmod(0o644)
    write_cursor_mcp_bridge_config(bridge_dir)
    assert stat.S_IMODE(bridge_json.stat().st_mode) == 0o600
    assert json.loads(bridge_json.read_text(encoding="utf-8"))["token"] == token_before
    relay_json = bridge_dir / "tool_relay.json"
    assert relay_json.is_file()
    assert json.loads(relay_json.read_text(encoding="utf-8"))["session_id"] == session_id
    # Nothing written into workspace or ~/.cursor.
    assert not (workspace / ".cursor").exists()
    assert user_mcp_path.read_text(encoding="utf-8") == user_mcp_before

    # Foreign-owner guard refuses a bridge dir owned by a different session.
    foreign_sid = "sess-v2-cursor-foreign"
    foreign_bridge = cursor_bridge_dir_for_session_id(foreign_sid)
    foreign_bridge.mkdir(mode=0o700, parents=True)
    (foreign_bridge / "tool_relay.json").write_text(
        json.dumps({"session_id": "someone-else"}), encoding="utf-8"
    )
    server2 = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))
    await server2.start()
    dispatcher2 = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(
                    lambda req: httpx.Response(
                        200,
                        json={
                            "id": foreign_sid,
                            "workspace": str(workspace),
                            "labels": {"omnigent.runner.adapter": "v2"},
                        },
                    )
                    if req.method == "GET" and req.url.path == f"/v1/sessions/{foreign_sid}"
                    else httpx.Response(200, json=_V2_BROKER_BODY)
                ),
            ) as broker2,
            HarnessdClient(
                socket_path=server2.socket_path, token_path=server2.token_path
            ) as client2,
        ):
            bridge2 = HarnessdSessionBridge(client2, dispatcher2, clock=clock, sleep=clock.sleep)
            runner2 = HarnessdV2SessionRunner(bridge2)
            app2 = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker2,
                harnessd_v2_runner=runner2,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app2),
                ) as http_client2:
                    refused = await http_client2.post(
                        f"/v1/sessions/{foreign_sid}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                    )
                    assert _sse_events(refused.text)[-1]["type"] == "response.failed"
                    assert (
                        json.loads((foreign_bridge / "tool_relay.json").read_text())["session_id"]
                        == "someone-else"
                    )
            finally:
                runner2.close()
    finally:
        await _shutdown_dispatcher(dispatcher2)
        await server2.stop()


async def test_v2_cursor_session_open_failure_saves_message_once_and_hides_settings_path(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    """Bug: session.open failure lost the user message and leaked full settings file paths."""
    import logging

    from omnigent.runner.app import create_runner_app
    from omnigent.runner.harnessd.errors import HarnessdRpcError, classify_v2_settings_refusal
    from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame
    from tests.runner.harnessd._fake_daemon import _RpcErrorSignal

    assert classify_v2_settings_refusal(
        HarnessdRpcError(
            -32602,
            "Cursor's settings file /home/alice/.cursor/cli-config.json "
            "can't be read (malformed JSON).",
        )
    ) == ("cursor_config_unreadable", "Cursor's settings file cli-config.json can't be read.")
    assert classify_v2_settings_refusal(
        HarnessdRpcError(
            -32602,
            'Cannot parse Cursor config file "/home/alice/.cursor/cli-config.json": '
            "Unexpected token. Refusing to start chat without your settings.",
        )
    ) == ("cursor_config_unreadable", "Cursor's settings file cli-config.json can't be read.")

    workspace = tmp_path / "repo"
    workspace.mkdir()
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "cursor")
    monkeypatch.setenv("OMG_HARNESSD_STATE_DIR", str(tmp_path / "harnessd-state"))
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))
    bridge_root = tmp_path / "cursor-native"
    bridge_root.mkdir(mode=0o700)
    monkeypatch.setattr(
        "omnigent.harnesses.cursor_native.bridge._BRIDGE_ROOT",
        bridge_root,
    )

    session_id = "sess-v2-cursor-open-fail"
    open_errors = [
        _RpcErrorSignal(
            -32602,
            "Cursor's settings file /home/alice/.cursor/cli-config.json "
            "can't be read (malformed JSON).",
        ),
        _RpcErrorSignal(-32000, "EACCES: /home/secret/state"),
    ]
    persisted_user_items: list[dict[str, Any]] = []

    def broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{session_id}":
            return httpx.Response(
                200,
                json={
                    "id": session_id,
                    "workspace": str(workspace),
                    "labels": {"omnigent.runner.adapter": "v2"},
                },
            )
        return httpx.Response(200, json=_V2_BROKER_BODY)

    class _CapturingDispatcher(RunnerEventDispatcher):
        async def submit(self, _sid: str, events: list[dict[str, Any]]) -> Any:
            for ev in events:
                if ev.get("type") == "external_conversation_item":
                    data = ev.get("data", {})
                    if data.get("item_data", {}).get("role") == "user":
                        persisted_user_items.append(data)
            return EventAckFrame(id="ack-1", applied=len(events))

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))

    async def handle_open(
        _method: str, _params: dict[str, Any], _writer: asyncio.StreamWriter
    ) -> dict[str, Any]:
        raise open_errors.pop(0)

    server.custom_handlers["session.open"] = handle_open
    await server.start()
    clock = FakeClock()
    dispatcher = _CapturingDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with (
            httpx.AsyncClient(
                base_url="http://broker.test",
                transport=httpx.MockTransport(broker_handler),
            ) as broker,
            HarnessdClient(socket_path=server.socket_path, token_path=server.token_path) as client,
        ):
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge)
            app = create_runner_app(
                process_manager=_NoV1ProcessManager(),  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    caplog.set_level(logging.WARNING)
                    r1 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "broken config msg"}],
                        },
                    )
                    ev1 = _sse_events(r1.text)[-1]
                    assert ev1["type"] == "response.failed"
                    assert ev1["response"]["error"] == {
                        "code": "cursor_config_unreadable",
                        "message": "Cursor's settings file cli-config.json can't be read.",
                    }
                    assert "/home/alice" not in r1.text
                    assert "/home/alice" not in caplog.text
                    assert "cursor_config_unreadable" in caplog.text
                    assert "HarnessdRpcError" in caplog.text

                    r2 = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "cursor-native",
                            "content": [{"type": "text", "text": "unknown open fail"}],
                        },
                    )
                    ev2 = _sse_events(r2.text)[-1]
                    assert ev2["type"] == "response.failed"
                    assert ev2["response"]["error"]["code"] == "harness_v2_error"
                    assert "/home/secret" not in r2.text
            finally:
                runner.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert [item["item_data"]["content"] for item in persisted_user_items] == [
        [{"type": "input_text", "text": "broken config msg"}],
        [{"type": "input_text", "text": "unknown open fail"}],
    ]


async def test_persist_turn_user_message_returns_bounded_and_finishes_in_background() -> None:
    """Bug: persist_turn_user_message waited forever when the broker stopped answering."""
    from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame

    gate = asyncio.Event()
    submitted: list[tuple[str, list[dict[str, Any]]]] = []

    class _BlockedDispatcher(RunnerEventDispatcher):
        async def submit(self, session_id: str, events: list[dict[str, Any]]) -> EventAckFrame:
            await gate.wait()
            submitted.append((session_id, events))
            return EventAckFrame(id="ack-bg", applied=len(events))

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))
    await server.start()
    clock = FakeClock()
    dispatcher = _BlockedDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                # Returns False once bounded wait elapses instead of hanging on a stalled broker.
                persisted_inline = await bridge.persist_turn_user_message(
                    "sess-stalled-broker",
                    "turn-1",
                    "saved later",
                    timeout_s=0.0,
                )
                assert persisted_inline is False
                assert submitted == []

                # Duplicate call while the background attempt is pending does not double-send.
                dup = await bridge.persist_turn_user_message(
                    "sess-stalled-broker",
                    "turn-1",
                    "saved later",
                    timeout_s=0.0,
                )
                assert dup is False

                # Once the broker answers, the background task finishes saving exactly once.
                gate.set()
                await bridge.flush()
                assert len(submitted) == 1
                assert submitted[0][0] == "sess-stalled-broker"
                assert submitted[0][1][0]["data"]["item_data"]["content"] == [
                    {"type": "input_text", "text": "saved later"}
                ]
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_persist_turn_user_message_retries_after_zero_applied_ack() -> None:
    """Bug: applied=0 acks (e.g. session_moved) kept source_id marked saved and blocked retries."""
    from omnigent.runner.transports.ws_tunnel.frames import EventAckFrame

    acks = [
        EventAckFrame(
            id="ack-moved", applied=0, error="session_moved", outcome="moved", status=409
        ),
        EventAckFrame(id="ack-ok", applied=1, outcome="applied"),
    ]
    submit_count = 0

    class _SequenceDispatcher(RunnerEventDispatcher):
        async def submit(self, _session_id: str, _events: list[dict[str, Any]]) -> EventAckFrame:
            nonlocal submit_count
            submit_count += 1
            return acks.pop(0)

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))
    await server.start()
    clock = FakeClock()
    dispatcher = _SequenceDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            try:
                first = await bridge.persist_turn_user_message("sess-retry", "turn-1", "keep me")
                assert (first, submit_count) == (False, 1)

                second = await bridge.persist_turn_user_message("sess-retry", "turn-1", "keep me")
                assert (second, submit_count) == (True, 2)

                third = await bridge.persist_turn_user_message("sess-retry", "turn-1", "keep me")
                assert (third, submit_count) == (False, 2)
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


async def test_session_settings_applied_forwards_explicit_effort_clear_once() -> None:
    """Bug: explicit reasoning_effort=null from harnessd was dropped instead of clearing once."""
    http_posts: list[tuple[str, dict[str, Any]]] = []

    async def poster(sid: str, payload: dict[str, Any]) -> None:
        http_posts.append((sid, payload))

    server = FakeHarnessdServer(capabilities=(*_V2_CAPS, "harness-v2:cursor"))
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(
                client,
                dispatcher,
                session_event_poster=poster,
                clock=clock,
                sleep=clock.sleep,
            )
            try:
                await bridge.open_session("sess-eff", "cursor", "/tmp/work")
                for seq, event in enumerate(
                    (
                        {"type": "session.settings_applied", "reasoning_effort": "low"},
                        # Absent field does nothing.
                        {"type": "session.settings_applied", "model": "composer-2.5"},
                        # Unrelated settings event carrying null must not clear the user's effort.
                        {
                            "type": "session.settings_applied",
                            "permission_mode": "plan",
                            "reasoning_effort": None,
                        },
                        {"type": "session.settings_applied", "reasoning_effort": None},
                        # Repeated clear is sent only once.
                        {"type": "session.settings_applied", "reasoning_effort": None},
                        {"type": "session.settings_applied", "reasoning_effort": "high"},
                        {
                            "type": "session.settings_applied",
                            "model": "composer-2.5",
                            "reasoning_effort": None,
                        },
                    ),
                    start=1,
                ):
                    await server.emit_session_event("sess-eff", seq, event)
                await client.ping()
                await bridge.flush()
            finally:
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()

    assert http_posts == [
        (
            "sess-eff",
            {"type": "external_reasoning_effort_change", "data": {"reasoning_effort": "low"}},
        ),
        (
            "sess-eff",
            {
                "type": "external_permission_mode_change",
                "data": {"permission_mode": "plan", "initial_observation": True},
            },
        ),
        (
            "sess-eff",
            {"type": "external_reasoning_effort_change", "data": {"reasoning_effort": None}},
        ),
        (
            "sess-eff",
            {"type": "external_reasoning_effort_change", "data": {"reasoning_effort": "high"}},
        ),
        (
            "sess-eff",
            {"type": "external_reasoning_effort_change", "data": {"reasoning_effort": None}},
        ),
    ]


async def test_run_turn_reopens_once_on_session_not_open_refusal_keeps_idempotency_key() -> None:
    """Refused turn.start (-32008 child exited) reopens once with saved config and retries turn."""
    from omnigent.runner.harnessd.errors import (
        RPC_ERR_TURN_STATE,
        HarnessdDisconnectedError,
        HarnessdTurnStateError,
    )
    from tests.runner.harnessd._fake_daemon import _RpcErrorSignal

    server = FakeHarnessdServer(capabilities=_V2_CAPS)
    turn_attempts: list[dict[str, Any]] = []
    open_calls: list[dict[str, Any]] = []
    refuse_next_start: list[tuple[int, str]] = []
    disconnect_next_start = False

    async def handle_open(
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        open_calls.append(dict(params))
        return {
            "session_id": params["session_id"],
            "reattached": False,
            "external_session_id": params.get("external_session_id") or "ext-saved-1",
            "ack_floor": 0,
            "latest_seq": 0,
            "process_loss_count": len(open_calls) - 1,
        }

    async def handle_start(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        nonlocal disconnect_next_start
        turn_attempts.append(dict(params))
        if disconnect_next_start:
            disconnect_next_start = False
            writer.close()
            await writer.wait_closed()
            raise asyncio.CancelledError()
        if refuse_next_start:
            code, message = refuse_next_start.pop(0)
            raise _RpcErrorSignal(code, message)
        await server.emit_session_event(
            params["session_id"],
            len(turn_attempts),
            {
                "type": "turn.done",
                "turn_id": params["turn_id"],
                "status": "completed",
                "turn_edge_id": f"edge-{params['turn_id']}",
            },
            writer=writer,
        )
        return {
            "session_id": params["session_id"],
            "turn_id": params["turn_id"],
            "accepted": True,
            "resend_count": 0,
        }

    server.custom_handlers["session.open"] = handle_open
    server.custom_handlers["turn.start"] = handle_start
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    try:
        async with HarnessdClient(
            socket_path=server.socket_path, token_path=server.token_path
        ) as client:
            bridge = HarnessdSessionBridge(client, dispatcher, clock=clock, sleep=clock.sleep)
            runner = HarnessdV2SessionRunner(bridge, clock=clock, sleep=clock.sleep)
            try:
                await runner.open_session(
                    "sess-reopen-refusal",
                    "codex",
                    "/tmp/work",
                    model="gpt-5-codex",
                    external_session_id="ext-saved-1",
                )
                first = await runner.run_turn(
                    "sess-reopen-refusal",
                    "turn-1",
                    "hello",
                    idempotency_key="idem-1",
                )
                assert first.event_type == "turn.done"
                assert len(open_calls) == 1

                # Child exited between turns: turn.start refused with -32008.
                refuse_next_start.append(
                    (
                        RPC_ERR_TURN_STATE,
                        "Session sess-reopen-refusal child process has exited",
                    )
                )
                second = await runner.run_turn(
                    "sess-reopen-refusal",
                    "turn-2",
                    "after crash",
                    idempotency_key="idem-2",
                )
                assert second.event_type == "turn.done"
                assert len(open_calls) == 2
                assert open_calls[1]["external_session_id"] == "ext-saved-1"
                assert open_calls[1]["model"] == "gpt-5-codex"
                assert [t["turn_id"] for t in turn_attempts[-2:]] == ["turn-2", "turn-2"]
                assert [t["idempotency_key"] for t in turn_attempts[-2:]] == ["idem-2", "idem-2"]

                # Reopening happens at most once if the retried turn.start is also refused.
                refuse_next_start.extend(
                    [
                        (
                            RPC_ERR_TURN_STATE,
                            "Session sess-reopen-refusal child process has exited",
                        ),
                        (
                            RPC_ERR_TURN_STATE,
                            "Session sess-reopen-refusal child process has exited",
                        ),
                    ]
                )
                with pytest.raises(HarnessdTurnStateError, match="child process has exited"):
                    await runner.run_turn(
                        "sess-reopen-refusal",
                        "turn-3",
                        "still dead",
                        idempotency_key="idem-3",
                    )
                assert len(open_calls) == 3
                assert [t["turn_id"] for t in turn_attempts[-2:]] == ["turn-3", "turn-3"]

                # Non-session-not-open -32008 is never retried.
                refuse_next_start.append((RPC_ERR_TURN_STATE, "Turn turn-x is already active"))
                with pytest.raises(HarnessdTurnStateError, match="already active"):
                    await runner.run_turn(
                        "sess-reopen-refusal",
                        "turn-4",
                        "conflict",
                        idempotency_key="idem-4",
                    )
                assert len(open_calls) == 3
                assert turn_attempts[-1]["turn_id"] == "turn-4"

                # Two concurrent run_turn calls hitting -32008 serialize to a single reopen.
                open_calls_before_race = len(open_calls)
                refuse_next_start.extend(
                    [
                        (
                            RPC_ERR_TURN_STATE,
                            "Session sess-reopen-refusal child process has exited",
                        ),
                        (
                            RPC_ERR_TURN_STATE,
                            "Session sess-reopen-refusal child process has exited",
                        ),
                    ]
                )
                race_results = await asyncio.gather(
                    runner.run_turn(
                        "sess-reopen-refusal",
                        "turn-race-a",
                        "race a",
                        idempotency_key="idem-race-a",
                    ),
                    runner.run_turn(
                        "sess-reopen-refusal",
                        "turn-race-b",
                        "race b",
                        idempotency_key="idem-race-b",
                    ),
                )
                assert all(r.event_type == "turn.done" for r in race_results)
                assert len(open_calls) == open_calls_before_race + 1

                # Disconnect after sending turn.start may have been accepted: never retried.
                open_calls_before_disc = len(open_calls)
                disconnect_next_start = True
                attempts_before_disc = len(turn_attempts)
                with pytest.raises(HarnessdDisconnectedError):
                    await runner.run_turn(
                        "sess-reopen-refusal",
                        "turn-5",
                        "maybe accepted",
                        idempotency_key="idem-5",
                    )
                assert len(open_calls) == open_calls_before_disc
                assert len(turn_attempts) == attempts_before_disc + 1
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()
