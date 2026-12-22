"""M6 Step 2 exit-gate tests: default flip, rollback, fallback, and durable route pins."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from omnigent.runner.app import create_runner_app
from omnigent.runner.harness_v2_config import (
    CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR,
    DEFAULT_V2_HARNESSES,
    DSH_ACP_FLAG_ENV_VAR,
    HARNESS_V2_ENV_VAR,
    enabled_v2_harnesses,
    harness_v2_capabilities,
    is_claude_account_switch_v2_enabled,
)
from omnigent.runner.harnessd import (
    DEFAULT_V2_HARNESSES as EXPORTED_DEFAULT_V2_HARNESSES,
)
from omnigent.runner.harnessd import (
    ClaudeAccountSwitchDisabledError,
    HarnessdClient,
    HarnessdDisconnectedError,
    HarnessdRpcError,
    HarnessdSessionBridge,
    HarnessdV2SessionRunner,
    create_and_start_harnessd_v2_runner,
    should_route_harness_v2,
)
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.stores.conversation_store import (
    CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY,
    ROLE_APPROVAL_REQUIRED_LABEL_KEY,
)
from tests.runner.harnessd._fake_daemon import FakeClock, FakeHarnessdServer

_ALL_DEFAULT_CAPS: tuple[str, ...] = (
    "structured-harness-v1",
    "event-ack-v2",
    "harness-v2:claude",
    "harness-v2:codex",
    "harness-v2:opencode",
)


class _RecordingV1Client:
    """Minimal v1 harness HTTP client fake returning a completed SSE turn."""

    def __init__(self, reply: str = "hello from v1") -> None:
        self._reply = reply
        self.stream_calls: list[dict[str, Any]] = []

    def stream(self, method: str, url: str, *, json: dict[str, Any], timeout: Any = None) -> Any:
        del method, url, timeout
        self.stream_calls.append(dict(json))
        reply = self._reply

        class _Ctx:
            status_code = 200

            async def __aenter__(self) -> _Handle:
                return _Handle()

            async def __aexit__(self, *_: Any) -> None:
                return None

        class _Handle:
            status_code = 200

            async def aiter_text(self) -> AsyncIterator[str]:
                for ev in (
                    {"type": "response.created", "response": {"id": "resp_v1"}},
                    {"type": "response.output_text.delta", "delta": reply},
                    {"type": "response.completed", "response": {"id": "resp_v1"}},
                ):
                    yield f"data: {json_mod_dumps(ev)}\n\n"

        return _Ctx()

    async def post(self, url: str, *, json: dict[str, Any], timeout: Any = None) -> Any:
        del url, json, timeout

        class _Resp:
            status_code = 200
            content = b""
            headers: dict[str, str] = {}

        return _Resp()


json_mod_dumps = json.dumps


class _RecordingV1ProcessManager:
    """Tracks v1 get_client calls and serves a scripted SSE client."""

    def __init__(self, reply: str = "hello from v1") -> None:
        self.client = _RecordingV1Client(reply=reply)
        self.get_client_calls: list[tuple[str, str]] = []
        self._live_sessions: set[str] = set()

    async def get_client(self, conversation_id: str, harness: str, env: Any = None) -> Any:
        del env
        self.get_client_calls.append((conversation_id, harness))
        self._live_sessions.add(conversation_id)
        return self.client

    def registered_client(self, conversation_id: str) -> Any:
        return self.client if conversation_id in self._live_sessions else None

    def has_session(self, conversation_id: str) -> bool:
        return conversation_id in self._live_sessions

    def mark_in_flight(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def clear_in_flight(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def note_activity(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    async def release(self, conversation_id: str, **_kwargs: Any) -> None:
        self._live_sessions.discard(conversation_id)


def _complete_turn_handler(server: FakeHarnessdServer, text: str = "hello from v2") -> Any:
    async def _handler(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = params["session_id"]
        tid = params["turn_id"]
        await server.emit_session_event(
            sid,
            1,
            {"type": "turn.delta", "turn_id": tid, "delta": text},
            writer=writer,
        )
        await server.emit_session_event(
            sid,
            2,
            {
                "type": "turn.done",
                "turn_id": tid,
                "status": "completed",
                "turn_edge_id": f"edge-{tid}",
            },
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    return _handler


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


def _parse_sse_events(body: str) -> list[dict[str, Any]]:
    return [
        json.loads(line.removeprefix("data: "))
        for line in body.splitlines()
        if line.startswith("data: ")
    ]


# Gate 1: Unset OMNIGENT_HARNESS_V2 routes claude/codex/opencode to v2, others to v1.
def test_gate1_unset_env_routes_default_v2_harnesses_and_leaves_opt_in_on_v1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert EXPORTED_DEFAULT_V2_HARNESSES == ("claude", "codex", "opencode")
    assert DEFAULT_V2_HARNESSES == ("claude", "codex", "opencode")
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)

    assert enabled_v2_harnesses() == ("claude", "codex", "opencode")
    assert harness_v2_capabilities() == [
        "structured-harness-v1",
        "harness-v2:claude",
        "harness-v2:codex",
        "harness-v2:opencode",
    ]
    for harness in ("claude", "claude-native", "codex", "codex-native", "opencode"):
        assert should_route_harness_v2(harness) is True
    for harness in ("agy", "antigravity", "cursor", "cursor-agent", "deepseek", "dsh"):
        assert should_route_harness_v2(harness) is False


# Gate 2: Explicit rollback values keep everything on v1.
@pytest.mark.parametrize("raw_value", ["", "   ", "0", "off", "false", "none"])
def test_gate2_explicit_rollback_keeps_everything_on_v1(raw_value: str) -> None:
    env = {HARNESS_V2_ENV_VAR: raw_value}
    assert enabled_v2_harnesses(env=env) == ()
    assert harness_v2_capabilities(env=env) == []
    for harness in ("claude", "codex", "opencode", "agy", "cursor", "deepseek"):
        assert should_route_harness_v2(harness, env=env) is False


# Gate 3: Per-harness opt-out rolls back opted-out harnesses while keeping the rest on v2.
@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ("-claude", ("codex", "opencode")),
        ("-claude-native", ("codex", "opencode")),
        ("default,-opencode", ("claude", "codex")),
        ("-claude,-codex", ("opencode",)),
        ("all,-cursor", ("agy", "claude", "codex", "deepseek", "fake", "opencode")),
    ],
)
def test_gate3_per_harness_opt_out(raw_value: str, expected: tuple[str, ...]) -> None:
    env = {HARNESS_V2_ENV_VAR: raw_value}
    assert enabled_v2_harnesses(env=env) == expected


# Gate 4: Missing omg-harnessd does not crash startup; new session falls back to v1 with warning.
async def test_gate4_missing_harnessd_returns_none_and_new_session_falls_back(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    dispatcher = RunnerEventDispatcher()
    try:
        async with httpx.AsyncClient(base_url="http://broker.test") as broker:
            # Case 4a: missing parent socket dir (socket security error wrapping ENOENT).
            missing_dir_sock = tmp_path / "does-not-exist" / "harnessd.sock"
            with caplog.at_level(logging.WARNING):
                lifecycle = await create_and_start_harnessd_v2_runner(
                    server_client=broker,
                    event_dispatcher=dispatcher,
                    socket_path=missing_dir_sock,
                    token_path=tmp_path / "does-not-exist" / "harnessd.token",
                )
            assert lifecycle is None
            assert any(
                "omg-harnessd unavailable at startup" in rec.message for rec in caplog.records
            )

            # Case 4b: valid 0700 dir + 0600 token, but no daemon listening on socket.
            caplog.clear()
            empty_dir = tmp_path / "empty-sock-dir"
            empty_dir.mkdir(mode=0o700)
            token_file = empty_dir / "harnessd.token"
            token_file.write_text("deadbeef\n", encoding="utf-8")
            token_file.chmod(0o600)
            with caplog.at_level(logging.WARNING):
                lifecycle_2 = await create_and_start_harnessd_v2_runner(
                    server_client=broker,
                    event_dispatcher=dispatcher,
                    socket_path=empty_dir / "harnessd.sock",
                    token_path=token_file,
                )
            assert lifecycle_2 is None
            assert any(
                "omg-harnessd unavailable at startup" in rec.message for rec in caplog.records
            )

        # New session with v2_runner=None falls back cleanly to v1 with warning.
        caplog.clear()
        pm = _RecordingV1ProcessManager(reply="v1 fallback ok")
        pin_calls: list[dict[str, Any]] = []

        def handler(req: httpx.Request) -> httpx.Response:
            if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
                pin_calls.append(json.loads(req.content.decode("utf-8")))
                return httpx.Response(200, json={"adapter": "v1"})
            return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

        async with httpx.AsyncClient(
            base_url="http://broker.test",
            transport=httpx.MockTransport(handler),
        ) as broker:
            app = create_runner_app(
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=None,
            )
            async with httpx.AsyncClient(
                base_url="http://runner.test",
                transport=httpx.ASGITransport(app=app),
            ) as http_client:
                with caplog.at_level(logging.WARNING):
                    resp = await http_client.post(
                        "/v1/sessions/sess-new-missing/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
        assert resp.status_code == 200
        events = _parse_sse_events(resp.text)
        assert any(e.get("delta") == "v1 fallback ok" for e in events)
        assert len(pm.get_client_calls) == 1
        assert pin_calls == [{"adapter": "v1", "expected": "v2"}]
        assert any(
            "falling back to v1 adapter" in rec.message
            and "sess-new-missing" in rec.message
            and "claude-native" in rec.message
            for rec in caplog.records
        )
    finally:
        await _shutdown_dispatcher(dispatcher)


# Gate 5: Old omg-harnessd (live v0.4.1 capabilities) -> new session falls back to v1 and pins v1.
async def test_gate5_old_daemon_v041_capabilities_falls_back_to_v1_and_pins(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    # Default FakeHarnessdServer capabilities match live v0.4.1:
    # ["structured-harness-v1", "event-ack-v2"].
    server = FakeHarnessdServer()
    assert server.capabilities == ["structured-harness-v1", "event-ack-v2"]
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="v1 after old daemon")
    pin_calls: list[tuple[str, dict[str, Any]]] = []

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append((req.url.path, json.loads(req.content.decode("utf-8"))))
            return httpx.Response(200, json={"adapter": "v1"})
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    with caplog.at_level(logging.WARNING):
                        resp = await http_client.post(
                            "/v1/sessions/sess-old-daemon/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "codex-native",
                                "content": [{"type": "text", "text": "hello"}],
                            },
                        )
                assert resp.status_code == 200
                assert any(
                    e.get("delta") == "v1 after old daemon" for e in _parse_sse_events(resp.text)
                )
                assert len(pm.get_client_calls) == 1
                assert not any(m == "session.open" for m, _ in server.received_calls)
                assert pin_calls == [
                    (
                        "/v1/sessions/sess-old-daemon/runner-adapter",
                        {"adapter": "v1", "expected": "v2"},
                    )
                ]
                assert any(
                    "falling back to v1 adapter" in rec.message
                    and "harness-v2:codex" in rec.message
                    for rec in caplog.records
                )
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Gate 6: Daemon lacking requested harness falls back for that harness; supported harness stays v2.
async def test_gate6_daemon_lacking_one_harness_routes_selectively(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=["structured-harness-v1", "harness-v2:opencode"])
    server.custom_handlers["turn.start"] = _complete_turn_handler(server, text="opencode v2 ok")
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="claude v1 ok")

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json=json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    with caplog.at_level(logging.WARNING):
                        r_claude = await http_client.post(
                            "/v1/sessions/sess-cl-lack/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "hi"}],
                            },
                        )
                    r_oc = await http_client.post(
                        "/v1/sessions/sess-oc-have/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "opencode-native",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                    )
                assert r_claude.status_code == 200
                assert any(
                    e.get("delta") == "claude v1 ok" for e in _parse_sse_events(r_claude.text)
                )
                assert len(pm.get_client_calls) == 1
                assert any(
                    "falling back to v1 adapter" in rec.message
                    and "harness-v2:claude" in rec.message
                    for rec in caplog.records
                )

                assert r_oc.status_code == 200
                assert any(
                    e.get("delta") == "opencode v2 ok" for e in _parse_sse_events(r_oc.text)
                )
                assert len(pm.get_client_calls) == 1
                assert any(
                    m == "session.open" and p["session_id"] == "sess-oc-have"
                    for m, p in server.received_calls
                )
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Gate 7: Policy failures & role-policy violations NEVER fall back to v1.
async def test_gate7_policy_and_role_policy_failures_never_fall_back_to_v1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)

    async def fail_open_policy(
        _method: str,
        _params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        # Simulate policy denial / non-harness RPC failure on session.open.
        from tests.runner.harnessd._fake_daemon import _RpcErrorSignal

        raise _RpcErrorSignal(-32007, "PHASE_REQUEST policy evaluation denied")

    server.custom_handlers["session.open"] = fail_open_policy
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="MUST NOT RUN V1")

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json=json.loads(req.content.decode("utf-8")))
        if "role-deny" in req.url.path:
            return httpx.Response(
                200,
                json={
                    "labels": {
                        "omnigent.runner.adapter": "v2",
                        ROLE_APPROVAL_REQUIRED_LABEL_KEY: "1",
                        CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY: "1",
                    }
                },
            )
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    # 7a: Role-policy OmnigentError -> HTTP 400, zero v1 fallback.
                    r_role = await http_client.post(
                        "/v1/sessions/sess-role-deny/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "bypass"}],
                        },
                    )
                    assert r_role.status_code == 400
                    assert pm.get_client_calls == []

                    # 7b: PHASE_REQUEST policy error during session.open -> fail closed, no v1!
                    r_policy = await http_client.post(
                        "/v1/sessions/sess-policy-deny/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "codex-native",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                    )
                    events = _parse_sse_events(r_policy.text)
                    assert any(e["type"] == "response.failed" for e in events)
                    assert pm.get_client_calls == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Gate 8: Existing v1 sessions stay on v1 across turns and simulated runner restart.
async def test_gate8_existing_v1_sessions_stay_on_v1_even_with_default_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server, text="WRONG V2")
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="stays on v1")

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            if "sess-409-race" in req.url.path:
                return httpx.Response(409, json={"error": "already pinned v1", "adapter": "v1"})
            return httpx.Response(200, json=json.loads(req.content.decode("utf-8")))
        if "sess-explicit-v1" in req.url.path:
            return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v1"}})
        if "sess-missing-label" in req.url.path:
            return httpx.Response(200, json={"labels": {}})
        if "sess-409-race" in req.url.path:
            return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    for sid in ("sess-explicit-v1", "sess-missing-label"):
                        for _turn in range(2):
                            resp = await http_client.post(
                                f"/v1/sessions/{sid}/events?stream=true",
                                json={
                                    "type": "message",
                                    "harness": "claude-native",
                                    "content": [{"type": "text", "text": "hi"}],
                                },
                            )
                            assert resp.status_code == 200
                            assert any(
                                e.get("delta") == "stays on v1"
                                for e in _parse_sse_events(resp.text)
                            )

                    # Simulated runner restart (fresh app instance, empty in-memory pins).
                    app_restarted = create_runner_app(
                        process_manager=pm,  # type: ignore[arg-type]
                        server_client=broker,
                        harnessd_v2_runner=runner,
                    )
                    async with httpx.AsyncClient(
                        base_url="http://runner.test",
                        transport=httpx.ASGITransport(app=app_restarted),
                    ) as restarted_client:
                        for sid in ("sess-explicit-v1", "sess-missing-label"):
                            resp = await restarted_client.post(
                                f"/v1/sessions/{sid}/events?stream=true",
                                json={
                                    "type": "message",
                                    "harness": "claude-native",
                                    "content": [{"type": "text", "text": "after restart"}],
                                },
                            )
                            assert resp.status_code == 200

                        # Broker 409 forbidding v1 -> v2 fails closed and never runs on v2.
                        r_409 = await restarted_client.post(
                            "/v1/sessions/sess-409-race/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "must not run v2"}],
                            },
                        )
                        assert r_409.status_code == 409
                assert not any(m == "session.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Gate 9: Already-started v2 session NEVER falls back to v1 if v2_runner disappears.
async def test_gate9_existing_v2_session_never_falls_back_when_runner_disappears(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server, text="turn1 v2")
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="MUST NOT FALL BACK")

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json=json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r1 = await http_client.post(
                        "/v1/sessions/sess-sticky-v2/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "opencode-native",
                            "content": [{"type": "text", "text": "first"}],
                        },
                    )
                    assert r1.status_code == 200
                    assert pm.get_client_calls == []

                    # Flip env OFF AND drop v2_runner -> must STILL fail closed (503), never v1.
                    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
                    app.state.harnessd_v2_runner = None
                    r2 = await http_client.post(
                        "/v1/sessions/sess-sticky-v2/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "opencode-native",
                            "content": [{"type": "text", "text": "second"}],
                        },
                    )
                    assert r2.status_code == 503
                    assert r2.json()["error"] == "harness_v2_unavailable"
                    assert pm.get_client_calls == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Gate 10: dsh stays behind OMNIGENT_DSH_ACP_ENABLED; Claude account switch stays behind flag.
async def test_gate10_dsh_and_claude_account_switch_stay_default_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)
    monkeypatch.delenv(CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR, raising=False)

    assert should_route_harness_v2("deepseek") is False
    assert should_route_harness_v2("dsh") is False
    assert is_claude_account_switch_v2_enabled() is False

    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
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
                with pytest.raises(ClaudeAccountSwitchDisabledError):
                    await runner.switch_claude_account(
                        "sess-switch",
                        target_claude_config_dir="/tmp/isolated-claude-target",
                        initiated_by="user",
                    )
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Bonus: open_session_config failing before any turn starts with disconnect/unknown-harness
# falls back cleanly to v1 for a NEW session.
@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: HarnessdDisconnectedError("socket vanished before open"),
        lambda: FileNotFoundError("omg-harnessd binary missing"),
        lambda: HarnessdRpcError(-32602, "unknown harness 'claude'"),
    ],
)
async def test_open_session_unavailable_error_falls_back_to_v1_before_first_turn(
    monkeypatch: pytest.MonkeyPatch,
    exc_factory: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="v1 after open failure")

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            return httpx.Response(200, json=json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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

            async def _fail_open(_config: Any) -> Any:
                raise exc_factory()

            monkeypatch.setattr(runner, "open_session_config", _fail_open)
            app = create_runner_app(
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    with caplog.at_level(logging.WARNING):
                        resp = await http_client.post(
                            "/v1/sessions/sess-open-fb/events?stream=true",
                            json={
                                "type": "message",
                                "harness": "claude-native",
                                "content": [{"type": "text", "text": "hello"}],
                            },
                        )
                assert resp.status_code == 200
                assert any(
                    e.get("delta") == "v1 after open failure" for e in _parse_sse_events(resp.text)
                )
                assert len(pm.get_client_calls) == 1
                assert any("falling back to v1 adapter" in rec.message for rec in caplog.records)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Regression 1a: Restarted previously-active v2 session (broker adapter="v2" + POST returns 409)
# with offline daemon fails closed with 503 harness_v2_unavailable and never migrates to v1.
async def test_restarted_v2_session_409_with_offline_daemon_fails_closed_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    pm = _RecordingV1ProcessManager(reply="MUST NOT MIGRATE TO V1")
    pin_calls: list[dict[str, Any]] = []

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(409, json={"error": "session already has committed output"})
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        app = create_runner_app(
            process_manager=pm,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=httpx.ASGITransport(app=app),
        ) as http_client:
            resp = await http_client.post(
                "/v1/sessions/sess-restarted-v2-offline/events?stream=true",
                json={
                    "type": "message",
                    "harness": "claude-native",
                    "content": [{"type": "text", "text": "continue"}],
                },
            )
    assert resp.status_code == 503
    assert resp.json()["error"] == "harness_v2_unavailable"
    assert pin_calls == [{"adapter": "v1", "expected": "v2"}]
    assert pm.get_client_calls == []


# Regression 1b: Restarted previously-active v2 session (broker adapter="v2" + POST returns 409)
# with online daemon and OMNIGENT_HARNESS_V2=off continues on v2.
async def test_restarted_v2_session_409_with_env_off_continues_on_v2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server, text="continued on v2")
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="MUST NOT MIGRATE TO V1")
    pin_calls: list[dict[str, Any]] = []

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(409, json={"error": "session already has committed output"})
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        "/v1/sessions/sess-restarted-v2-env-off/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "continue"}],
                        },
                    )
                assert resp.status_code == 200
                assert any(
                    e.get("delta") == "continued on v2" for e in _parse_sse_events(resp.text)
                )
                assert pin_calls == [{"adapter": "v1", "expected": "v2"}]
                assert pm.get_client_calls == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Regression 1c: Legacy broker returning 404/405 for /runner-adapter only allows v2 -> v1
# fallback when snapshot explicitly proves zero prior output.
@pytest.mark.parametrize(
    ("snapshot_extra", "status_code", "expect_v1_fallback"),
    [
        ({"last_event_seq": 5}, 404, False),
        ({"message_count": 2}, 405, False),
        ({"has_prior_turns": True}, 404, False),
        ({}, 404, False),
        ({"last_event_seq": 0}, 404, True),
        ({"message_count": 0}, 405, True),
        ({"has_prior_turns": False}, 404, True),
    ],
)
async def test_legacy_broker_404_405_fallback_checks_snapshot_history(
    monkeypatch: pytest.MonkeyPatch,
    snapshot_extra: dict[str, Any],
    status_code: int,
    expect_v1_fallback: bool,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    pm = _RecordingV1ProcessManager(reply="legacy v1 ok")

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            return httpx.Response(status_code)
        return httpx.Response(
            200,
            json={"labels": {"omnigent.runner.adapter": "v2"}, **snapshot_extra},
        )

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        app = create_runner_app(
            process_manager=pm,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=httpx.ASGITransport(app=app),
        ) as http_client:
            resp = await http_client.post(
                "/v1/sessions/sess-legacy-broker/events?stream=true",
                json={
                    "type": "message",
                    "harness": "claude-native",
                    "content": [{"type": "text", "text": "hello"}],
                },
            )
    if expect_v1_fallback:
        assert resp.status_code == 200
        assert any(e.get("delta") == "legacy v1 ok" for e in _parse_sse_events(resp.text))
        assert len(pm.get_client_calls) == 1
    else:
        assert resp.status_code == 503
        assert resp.json()["error"] == "harness_v2_unavailable"
        assert pm.get_client_calls == []


# Regression 2: Live v1 client already held by process_manager takes precedence over
# a readable broker "v2" snapshot (never migrates a live v1 process to v2).
async def test_live_v1_client_precedence_over_readable_v2_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server, text="WRONG V2")
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="stays on live v1")
    pm._live_sessions.add("sess-live-v1")
    pin_calls: list[dict[str, Any]] = []

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        "/v1/sessions/sess-live-v1/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                assert resp.status_code == 200
                assert any(
                    e.get("delta") == "stays on live v1" for e in _parse_sse_events(resp.text)
                )
                assert len(pm.client.stream_calls) == 1
                assert pin_calls == []
                assert not any(m == "session.open" for m, _ in server.received_calls)
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Regression 3: Failed broker POST /runner-adapter (500 / network error / 409) fails closed
# and never executes on v2 without durable confirmation.
@pytest.mark.parametrize(
    ("pin_mode", "expected_status", "expected_error"),
    [
        ("http_500", 503, "runner_adapter_pin_failed"),
        ("network_error", 503, "runner_adapter_pin_failed"),
        ("http_409", 409, "runner_adapter_conflict"),
    ],
)
async def test_failed_broker_v2_pin_fails_closed_without_executing_v2(
    monkeypatch: pytest.MonkeyPatch,
    pin_mode: str,
    expected_status: int,
    expected_error: str,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server, text="MUST NOT RUN V2")
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="MUST NOT FALL BACK")

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            if pin_mode == "http_500":
                return httpx.Response(500, json={"error": "db write failed"})
            if pin_mode == "network_error":
                raise httpx.ConnectError("broker unreachable", request=req)
            return httpx.Response(409, json={"error": "already pinned v1"})
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    resp = await http_client.post(
                        f"/v1/sessions/sess-pin-fail-{pin_mode}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                assert resp.status_code == expected_status
                assert resp.json()["error"] == expected_error
                assert not any(m == "session.open" for m, _ in server.received_calls)
                assert pm.get_client_calls == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Regression 4: Session init caches "v2", then first open_session_config fails with
# HarnessdDisconnectedError -> runner preserves broker snapshot adapter and CAS-checks
# POST /runner-adapter {"adapter": "v1", "expected": "v2"} (falls back on 200, fails on 409).
@pytest.mark.parametrize(
    ("downgrade_status", "expect_v1_fallback"),
    [
        (200, True),
        (409, False),
        (500, False),
    ],
)
async def test_init_cached_v2_preserves_snapshot_adapter_for_open_fallback_cas(
    monkeypatch: pytest.MonkeyPatch,
    downgrade_status: int,
    expect_v1_fallback: bool,
) -> None:
    from omnigent.spec.types import AgentSpec, ExecutorSpec

    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="v1 after init-to-open cas")
    pin_calls: list[dict[str, Any]] = []
    session_id = f"sess-init-open-{downgrade_status}"

    spec = AgentSpec(
        spec_version=1,
        name="init-cas-agent",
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

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            payload = json.loads(req.content.decode("utf-8"))
            pin_calls.append(payload)
            if payload["adapter"] == "v2":
                return httpx.Response(200, json={"adapter": "v2"})
            return httpx.Response(downgrade_status, json={"adapter": payload["adapter"]})
        if req.url.path == "/v1/server/version":
            return httpx.Response(200, json={"version": "0.1.0"})
        return httpx.Response(
            200,
            json={
                "id": session_id,
                "agent_id": "agent-cas",
                "labels": {"omnigent.runner.adapter": "v2"},
            },
        )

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

            async def _fail_open(_config: Any) -> Any:
                raise HarnessdDisconnectedError("daemon vanished during first open")

            monkeypatch.setattr(runner, "open_session_config", _fail_open)
            app = create_runner_app(
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                spec_resolver=_spec_resolver,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r_init = await http_client.post(
                        "/v1/sessions",
                        json={"session_id": session_id, "agent_id": "agent-cas"},
                    )
                    assert r_init.status_code == 201
                    assert pm.get_client_calls == []

                    r_turn = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                assert {"adapter": "v2", "expected": "v2"} in pin_calls
                assert {"adapter": "v1", "expected": "v2"} in pin_calls
                events = _parse_sse_events(r_turn.text)
                if expect_v1_fallback:
                    assert any(e.get("delta") == "v1 after init-to-open cas" for e in events)
                    assert len(pm.get_client_calls) == 1
                else:
                    assert any(e["type"] == "response.failed" for e in events)
                    assert pm.get_client_calls == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Regression 5: Broker GET /v1/sessions/{id} returning 503 or raising a network error
# with an offline omg-harnessd daemon fails closed without caching a v1 pin or calling CAS.
@pytest.mark.parametrize("snapshot_mode", ["http_503", "network_error"])
async def test_unavailable_broker_snapshot_with_offline_daemon_fails_closed_without_v1_pin(
    monkeypatch: pytest.MonkeyPatch,
    snapshot_mode: str,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    pm = _RecordingV1ProcessManager(reply="MUST NOT SPAWN V1")
    pin_calls: list[dict[str, Any]] = []
    broker_healthy = False
    session_id = f"sess-snapshot-unavailable-{snapshot_mode}"

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(409, json={"error": "session already committed on v2"})
        if not broker_healthy:
            if snapshot_mode == "http_503":
                return httpx.Response(503, json={"error": "broker temporarily unavailable"})
            raise httpx.ConnectError("broker unreachable", request=req)
        return httpx.Response(200, json={"labels": {"omnigent.runner.adapter": "v2"}})

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        app = create_runner_app(
            process_manager=pm,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=httpx.ASGITransport(app=app),
        ) as http_client:
            r1 = await http_client.post(
                f"/v1/sessions/{session_id}/events?stream=true",
                json={
                    "type": "message",
                    "harness": "claude-native",
                    "content": [{"type": "text", "text": "hello"}],
                },
            )
            assert r1.status_code == 503
            assert r1.json()["error"] == "runner_adapter_snapshot_unavailable"
            assert pm.get_client_calls == []
            assert pin_calls == []

            # Once the broker recovers, the session must not be stuck on a cached v1 pin.
            broker_healthy = True
            r2 = await http_client.post(
                f"/v1/sessions/{session_id}/events?stream=true",
                json={
                    "type": "message",
                    "harness": "claude-native",
                    "content": [{"type": "text", "text": "retry"}],
                },
            )
    assert r2.status_code == 503
    assert r2.json()["error"] == "harness_v2_unavailable"
    assert pin_calls == [{"adapter": "v1", "expected": "v2"}]
    assert pm.get_client_calls == []


# Regression 6: Unreadable broker snapshot during session init defers route resolution
# without spawning v1 or calling CAS; the first turn fails closed while unreadable, and
# once the broker recovers returning "v2" the session resolves cleanly on v2 (or fails
# closed with 503 harness_v2_unavailable when omg-harnessd is offline).
@pytest.mark.parametrize("snapshot_mode", ["http_503", "network_error"])
async def test_deferred_init_on_unavailable_snapshot_fails_first_turn_then_recovers_offline(
    monkeypatch: pytest.MonkeyPatch,
    snapshot_mode: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from omnigent.spec.types import AgentSpec, ExecutorSpec

    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    pm = _RecordingV1ProcessManager(reply="MUST NOT SPAWN V1")
    pin_calls: list[dict[str, Any]] = []
    broker_healthy = False
    session_id = f"sess-defer-init-offline-{snapshot_mode}"

    spec = AgentSpec(
        spec_version=1,
        name="defer-init-agent",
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

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(409, json={"error": "session already committed on v2"})
        if req.url.path == "/v1/server/version":
            return httpx.Response(200, json={"version": "0.1.0"})
        if not broker_healthy:
            if snapshot_mode == "http_503":
                return httpx.Response(503, json={"error": "broker temporarily unavailable"})
            raise httpx.ConnectError("broker unreachable", request=req)
        return httpx.Response(
            200,
            json={
                "id": session_id,
                "agent_id": "agent-defer",
                "labels": {"omnigent.runner.adapter": "v2"},
            },
        )

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        app = create_runner_app(
            process_manager=pm,  # type: ignore[arg-type]
            server_client=broker,
            spec_resolver=_spec_resolver,
            harnessd_v2_runner=None,
        )
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=httpx.ASGITransport(app=app),
        ) as http_client:
            with caplog.at_level(logging.WARNING):
                r_init = await http_client.post(
                    "/v1/sessions",
                    json={"session_id": session_id, "agent_id": "agent-defer"},
                )
            assert r_init.status_code == 201, r_init.text
            assert pm.get_client_calls == []
            assert pin_calls == []
            assert any(
                "deferring runner adapter resolution until first turn" in rec.message
                for rec in caplog.records
            )

            r_first = await http_client.post(
                f"/v1/sessions/{session_id}/events?stream=true",
                json={
                    "type": "message",
                    "harness": "claude-native",
                    "content": [{"type": "text", "text": "hello"}],
                },
            )
            assert r_first.status_code == 503
            assert r_first.json()["error"] == "runner_adapter_snapshot_unavailable"
            assert pm.get_client_calls == []
            assert pin_calls == []

            broker_healthy = True
            r_recovered = await http_client.post(
                f"/v1/sessions/{session_id}/events?stream=true",
                json={
                    "type": "message",
                    "harness": "claude-native",
                    "content": [{"type": "text", "text": "retry"}],
                },
            )
    assert r_recovered.status_code == 503
    assert r_recovered.json()["error"] == "harness_v2_unavailable"
    assert pin_calls == [{"adapter": "v1", "expected": "v2"}]
    assert pm.get_client_calls == []


@pytest.mark.parametrize("snapshot_mode", ["http_503", "network_error"])
async def test_deferred_init_on_unavailable_snapshot_recovers_onto_online_v2_daemon(
    monkeypatch: pytest.MonkeyPatch,
    snapshot_mode: str,
) -> None:
    from omnigent.spec.types import AgentSpec, ExecutorSpec, ToolGroupsConfig

    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    server = FakeHarnessdServer(capabilities=_ALL_DEFAULT_CAPS)
    server.custom_handlers["turn.start"] = _complete_turn_handler(server, text="recovered on v2")
    await server.start()
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    pm = _RecordingV1ProcessManager(reply="MUST NOT SPAWN V1")
    pin_calls: list[dict[str, Any]] = []
    broker_healthy = False
    session_id = f"sess-defer-init-online-{snapshot_mode}"

    spec = AgentSpec(
        spec_version=1,
        name="defer-init-online-agent",
        description="Test agent",
        instructions="Test.",
        skills_filter="none",
        tool_groups=ToolGroupsConfig(
            browser=False,
            scheduled_tasks=False,
            comments=False,
            policies=False,
            agent_discovery=False,
            journal=False,
            projects=False,
            user_inbox=False,
            memory=False,
            spaces=False,
            worktree_config=False,
            os=False,
        ),
        executor=ExecutorSpec(
            type="omnigent",
            model="test-model",
            config={"harness": "claude-native"},
        ),
    )

    async def _spec_resolver(_agent_id: str, _sid: str | None = None) -> AgentSpec:
        return spec

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            payload = json.loads(req.content.decode("utf-8"))
            pin_calls.append(payload)
            return httpx.Response(200, json={"adapter": payload["adapter"]})
        if req.url.path == "/v1/server/version":
            return httpx.Response(200, json={"version": "0.1.0"})
        if not broker_healthy:
            if snapshot_mode == "http_503":
                return httpx.Response(503, json={"error": "broker temporarily unavailable"})
            raise httpx.ConnectError("broker unreachable", request=req)
        return httpx.Response(
            200,
            json={
                "id": session_id,
                "agent_id": "agent-defer-online",
                "labels": {"omnigent.runner.adapter": "v2"},
            },
        )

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
                process_manager=pm,  # type: ignore[arg-type]
                server_client=broker,
                spec_resolver=_spec_resolver,
                harnessd_v2_runner=runner,
            )
            try:
                async with httpx.AsyncClient(
                    base_url="http://runner.test",
                    transport=httpx.ASGITransport(app=app),
                ) as http_client:
                    r_init = await http_client.post(
                        "/v1/sessions",
                        json={"session_id": session_id, "agent_id": "agent-defer-online"},
                    )
                    assert r_init.status_code == 201, r_init.text
                    assert pm.get_client_calls == []
                    assert pin_calls == []

                    r_first = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "hello"}],
                        },
                    )
                    assert r_first.status_code == 503
                    assert r_first.json()["error"] == "runner_adapter_snapshot_unavailable"
                    assert pm.get_client_calls == []
                    assert pin_calls == []

                    broker_healthy = True
                    r_recovered = await http_client.post(
                        f"/v1/sessions/{session_id}/events?stream=true",
                        json={
                            "type": "message",
                            "harness": "claude-native",
                            "content": [{"type": "text", "text": "retry"}],
                        },
                    )
                assert r_recovered.status_code == 200
                events = _parse_sse_events(r_recovered.text)
                assert any(e.get("delta") == "recovered on v2" for e in events)
                assert pin_calls == [{"adapter": "v2", "expected": "v2"}]
                assert pm.get_client_calls == []
            finally:
                runner.close()
                await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        await server.stop()


# Regression 7: Non-v2-capable harnesses skip the broker snapshot completely during both
# session init and turns, so broker 503 / network errors never block v1 execution.
@pytest.mark.parametrize("snapshot_mode", ["http_503", "network_error"])
@pytest.mark.parametrize("turn_harness", [None, "runner-test-default"])
async def test_non_v2_harnesses_skip_broker_snapshot_on_init_and_turn(
    monkeypatch: pytest.MonkeyPatch,
    snapshot_mode: str,
    turn_harness: str | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    pm = _RecordingV1ProcessManager(reply="non-v2 v1 ok")
    pin_calls: list[dict[str, Any]] = []
    session_id = f"sess-non-v2-{snapshot_mode}-{turn_harness or 'none'}"

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append(json.loads(req.content.decode("utf-8")))
        if snapshot_mode == "http_503":
            return httpx.Response(503, json={"error": "broker unavailable"})
        raise httpx.ConnectError("broker unreachable", request=req)

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        app = create_runner_app(
            process_manager=pm,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=httpx.ASGITransport(app=app),
        ) as http_client:
            with caplog.at_level(logging.WARNING):
                r_init = await http_client.post(
                    "/v1/sessions",
                    json={"session_id": session_id, "agent_id": "agent-non-v2"},
                )
                assert r_init.status_code == 201, r_init.text

                body: dict[str, Any] = {
                    "type": "message",
                    "content": [{"type": "text", "text": "hello"}],
                }
                if turn_harness is not None:
                    body["harness"] = turn_harness
                r_turn = await http_client.post(
                    f"/v1/sessions/{session_id}/events?stream=true",
                    json=body,
                )
    assert r_turn.status_code == 200, r_turn.text
    assert any(e.get("delta") == "non-v2 v1 ok" for e in _parse_sse_events(r_turn.text))
    assert pm.get_client_calls == [
        (session_id, "runner-test-default"),
        (session_id, "runner-test-default"),
    ]
    assert len(pm.client.stream_calls) == 1
    assert pin_calls == []
    assert not any("Broker snapshot unavailable" in rec.message for rec in caplog.records)


# Regression 8: Cold turns for non-v2-capable harnesses (no prior POST /v1/sessions,
# no live v1 client, no in-memory pin) skip the broker snapshot via app.py's harness check.
@pytest.mark.parametrize("snapshot_mode", ["http_503", "network_error"])
@pytest.mark.parametrize("harness", [None, "runner-test-default"])
async def test_non_v2_harnesses_skip_broker_snapshot_on_cold_turn(
    monkeypatch: pytest.MonkeyPatch,
    snapshot_mode: str,
    harness: str | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    pm = _RecordingV1ProcessManager(reply="non-v2 cold v1 ok")
    snapshot_requests: list[tuple[str, str]] = []
    pin_calls: list[dict[str, Any]] = []
    session_id = f"sess-non-v2-cold-{snapshot_mode}-{harness or 'none'}"

    def broker_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == f"/v1/sessions/{session_id}":
            snapshot_requests.append((req.method, req.url.path))
        if req.method == "POST" and req.url.path.endswith("/runner-adapter"):
            pin_calls.append(json.loads(req.content.decode("utf-8")))
        if snapshot_mode == "http_503":
            return httpx.Response(503, json={"error": "broker unavailable"})
        raise httpx.ConnectError("broker unreachable", request=req)

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(broker_handler),
    ) as broker:
        app = create_runner_app(
            process_manager=pm,  # type: ignore[arg-type]
            server_client=broker,
            harnessd_v2_runner=None,
        )
        async with httpx.AsyncClient(
            base_url="http://runner.test",
            transport=httpx.ASGITransport(app=app),
        ) as http_client:
            with caplog.at_level(logging.WARNING):
                body: dict[str, Any] = {
                    "type": "message",
                    "content": [{"type": "text", "text": "hello"}],
                }
                if harness is not None:
                    body["harness"] = harness
                assert pm.get_client_calls == []
                r_turn = await http_client.post(
                    f"/v1/sessions/{session_id}/events?stream=true",
                    json=body,
                )
    assert r_turn.status_code == 200, r_turn.text
    assert any(e.get("delta") == "non-v2 cold v1 ok" for e in _parse_sse_events(r_turn.text))
    if harness is not None:
        assert snapshot_requests == []
    assert pin_calls == []
    assert len(pm.get_client_calls) == 1
    assert len(pm.client.stream_calls) == 1
    assert not any("Broker snapshot unavailable" in rec.message for rec in caplog.records)
