"""Tests for the asyncio UDS JSON-RPC 2.0 + NDJSON ``HarnessdClient``."""

from __future__ import annotations

import asyncio
import os

import pytest

from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.errors import (
    RPC_ERR_ENDPOINT_LOST,
    RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED,
    RPC_ERR_RESEND_LIMIT_EXCEEDED,
    HarnessdDisconnectedError,
    HarnessdEndpointLostError,
    HarnessdProcessLossLimitError,
    HarnessdProtocolError,
    HarnessdResendLimitError,
    HarnessdSocketSecurityError,
    HarnessdUnauthorizedError,
)
from omnigent.runner.harnessd.protocol import SessionEventEnvelope, UsageSnapshot
from tests.runner.harnessd._fake_daemon import FakeHarnessdServer, _RpcErrorSignal, yield_loop


async def test_client_refuses_0755_socket_dir_before_connecting_or_sending_token() -> None:
    server = FakeHarnessdServer(dir_mode=0o755)
    await server.start()
    try:
        client = HarnessdClient(socket_path=server.socket_path, token_path=server.token_path)
        with pytest.raises(HarnessdSocketSecurityError, match="group/other"):
            await client.connect()
        assert server.connections_accepted == 0
        assert server.received_calls == []
    finally:
        await server.stop()


async def test_client_rejects_unauthorized_token_with_typed_error() -> None:
    server = FakeHarnessdServer(token="expected-secret-token")
    await server.start()
    try:
        client = HarnessdClient(
            socket_path=server.socket_path,
            token="wrong-secret-token",
        )
        with pytest.raises(HarnessdUnauthorizedError) as exc_info:
            await client.connect()
        assert exc_info.value.code == -32001
        assert not client.connected
        assert server.received_calls[0][0] == "daemon.hello"
    finally:
        await server.stop()


async def test_client_round_trips_all_protocol_rpcs_and_ordered_stream_events() -> None:
    server = FakeHarnessdServer(chunk_write_size=29)
    await server.start()
    global_events: list[SessionEventEnvelope] = []
    session_events: list[SessionEventEnvelope] = []
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
            client_id="runner-unit-test",
            client_pid=os.getpid(),
        ) as client:
            assert client.connected
            assert client.hello_result is not None
            assert "structured-harness-v1" in client.hello_result.capabilities
            assert server.received_calls[0][0] == "daemon.hello"

            client.register_event_listener(global_events.append)
            client.register_event_listener(session_events.append, session_id="sess-1")

            ping = await client.ping()
            assert ping.ok is True

            reconcile = await client.reconcile(
                known_sessions=[{"session_id": "sess-1", "status": "idle"}]
            )
            assert reconcile.live_sessions == ()

            opened = await client.session_open(
                "sess-1",
                "fake",
                "/tmp/work",
                model="fake-model",
                reasoning_effort="high",
                account_key="acct-1",
                tools_key="tools-1",
                native_usage_baseline=UsageSnapshot(model="fake-model", input_tokens=10),
                cost_control_mode="balanced",
            )
            assert opened.session_id == "sess-1"
            assert opened.external_session_id == "ext-sess-1"

            attached = await client.session_attach("sess-1", ack_floor=0)
            assert attached.reattached is True

            # Emit multiplexed notifications across sessions while RPCs run concurrently.
            await server.emit_session_event(
                "sess-1",
                1,
                {"type": "turn.delta", "turn_id": "t-1", "delta": "hel"},
            )
            await server.emit_session_event(
                "sess-2",
                1,
                {"type": "turn.delta", "turn_id": "t-2", "delta": "other"},
            )
            await server.emit_session_event(
                "sess-1",
                2,
                {"type": "turn.delta", "turn_id": "t-1", "delta": "lo"},
            )

            await client.session_set_model("sess-1", "fake-model-v2")
            await client.session_set_effort("sess-1", "medium")
            await client.turn_start("sess-1", "t-1", "hi", idempotency_key="k1")
            await client.turn_steer("sess-1", "steer", turn_id="t-1")
            await client.turn_interrupt("sess-1", turn_id="t-1")
            await client.turn_cancel("sess-1", turn_id="t-1", reason="user_stop")
            await client.approval_verdict(
                "sess-1",
                "elicit_fake_00000000000000000000000000000001",
                "digest-1",
                "accept",
                content={"ok": True},
                verdict_seq=1,
            )
            await client.approval_cancel(
                "sess-1",
                "elicit_fake_00000000000000000000000000000001",
                reason="timeout",
            )
            await client.policy_verdict(
                "sess-1",
                "eval-1",
                "PHASE_TOOL_CALL",
                "POLICY_ACTION_ALLOW",
            )
            await client.mcp_config_sync(
                "sess-1",
                {"relay": {"url": "http://127.0.0.1:9999"}},
                relay_url="http://127.0.0.1:9999",
                relay_token="tok",
            )
            pty = await client.pty_open("sess-1", "/bin/sh", "/tmp", 80, 24, pty_id="pty-9")
            assert pty.pty_id == "pty-9"
            await client.pty_write("sess-1", "pty-9", b"ls\n")
            await client.pty_resize("sess-1", "pty-9", 120, 40)
            await client.pty_close("sess-1", "pty-9")
            ack = await client.session_ack("sess-1", 2)
            assert ack.ack_floor == 2
            await client.session_close("sess-1", reason="done")

            await client.flush_events()

        assert [(e.session_id, e.seq) for e in global_events] == [
            ("sess-1", 1),
            ("sess-2", 1),
            ("sess-1", 2),
        ]
        assert [e.seq for e in session_events] == [1, 2]
        methods = [method for method, _ in server.received_calls]
        expected_methods = {
            "daemon.hello",
            "daemon.ping",
            "daemon.reconcile",
            "session.open",
            "session.attach",
            "session.set_model",
            "session.set_effort",
            "turn.start",
            "turn.steer",
            "turn.interrupt",
            "turn.cancel",
            "approval.verdict",
            "approval.cancel",
            "policy.verdict",
            "mcp.config_sync",
            "pty.open",
            "pty.write",
            "pty.resize",
            "pty.close",
            "session.ack",
            "session.close",
        }
        assert expected_methods.issubset(set(methods))
    finally:
        await server.stop()


async def test_client_maps_standard_rpc_error_codes() -> None:
    server = FakeHarnessdServer()

    async def fail_endpoint(
        _m: str,
        _p: dict[str, object],
        _w: asyncio.StreamWriter,
    ) -> dict[str, object]:
        raise _RpcErrorSignal(RPC_ERR_ENDPOINT_LOST, "endpoint lost")

    async def fail_loss(
        _m: str,
        _p: dict[str, object],
        _w: asyncio.StreamWriter,
    ) -> dict[str, object]:
        raise _RpcErrorSignal(RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED, "process loss >= 3")

    async def fail_resend(
        _m: str,
        _p: dict[str, object],
        _w: asyncio.StreamWriter,
    ) -> dict[str, object]:
        raise _RpcErrorSignal(RPC_ERR_RESEND_LIMIT_EXCEEDED, "resend >= 3")

    server.custom_handlers["daemon.ping"] = fail_endpoint
    server.custom_handlers["turn.start"] = fail_loss
    server.custom_handlers["turn.steer"] = fail_resend

    await server.start()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            with pytest.raises(HarnessdEndpointLostError) as endpoint_exc:
                await client.ping()
            assert endpoint_exc.value.code == RPC_ERR_ENDPOINT_LOST

            with pytest.raises(HarnessdProcessLossLimitError):
                await client.turn_start("sess-1", "t-1", "hi")

            with pytest.raises(HarnessdResendLimitError):
                await client.turn_steer("sess-1", "again")
    finally:
        await server.stop()


async def test_client_eof_fails_in_flight_rpcs_and_allows_reconnect() -> None:
    server = FakeHarnessdServer()
    entered_handler = asyncio.Event()
    stall = asyncio.Event()

    async def stall_ping(
        _m: str,
        _p: dict[str, object],
        _w: asyncio.StreamWriter,
    ) -> dict[str, object]:
        entered_handler.set()
        await stall.wait()
        return {"ok": True, "daemon_pid": 1, "now_ms": 0}

    server.custom_handlers["daemon.ping"] = stall_ping
    await server.start()
    disconnect_errors: list[BaseException | None] = []
    try:
        client = HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
            on_disconnect=disconnect_errors.append,
        )
        await client.connect()
        in_flight = asyncio.create_task(client.ping())
        await entered_handler.wait()

        # Abruptly drop server connection while RPC is in flight.
        await server.drop_all_connections()
        with pytest.raises(HarnessdDisconnectedError):
            await in_flight
        await yield_loop(3)
        assert len(disconnect_errors) == 1
        assert isinstance(disconnect_errors[0], HarnessdDisconnectedError)
        assert not client.connected

        # Clear stall handler and verify reconnect works cleanly on the same client.
        server.custom_handlers.pop("daemon.ping")
        await client.connect()
        assert (await client.ping()).ok is True
        await client.close()
    finally:
        stall.set()
        await server.stop()


async def test_client_enforces_max_ndjson_line_size_inbound_and_outbound() -> None:
    server = FakeHarnessdServer()
    await server.start()
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
            max_line_bytes=256,
        ) as client:
            # Outbound line exceeding limit fails immediately before writing.
            with pytest.raises(HarnessdProtocolError, match="byte limit"):
                await client.turn_start("sess-1", "t-1", "x" * 300)

            # Inbound oversized line fails in-flight RPCs cleanly.
            stalled = asyncio.Event()

            async def hold(
                _m: str,
                _p: dict[str, object],
                _w: asyncio.StreamWriter,
            ) -> dict[str, object]:
                await stalled.wait()
                return {"ok": True, "daemon_pid": 1, "now_ms": 0}

            server.custom_handlers["daemon.ping"] = hold
            pending_ping = asyncio.create_task(client.ping())
            await yield_loop(2)
            await server.send_raw_bytes(b"{" + b"a" * 300 + b"}\n")
            with pytest.raises(HarnessdProtocolError, match="byte limit"):
                await pending_ping
            stalled.set()
    finally:
        await server.stop()


async def test_client_hello_timeout_falls_back_in_runner_startup() -> None:
    """Bug caught: wedged daemon hanging daemon.hello must time out into v1 fallback."""
    import httpx

    from omnigent.runner.harnessd.v2_router import create_and_start_harnessd_v2_runner
    from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher

    server = FakeHarnessdServer()
    hang_hello = asyncio.Event()

    async def wedge_hello(
        _m: str,
        _p: dict[str, object],
        _w: asyncio.StreamWriter,
    ) -> dict[str, object]:
        await hang_hello.wait()
        return {"protocol_version": 1, "daemon_pid": 1, "daemon_version": "0.1.0"}

    server.custom_handlers["daemon.hello"] = wedge_hello
    await server.start()
    dispatcher = RunnerEventDispatcher()
    try:
        client = HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
            hello_timeout_s=0.05,
        )
        with pytest.raises(TimeoutError):
            await client.connect()
        assert not client.connected

        async with httpx.AsyncClient(
            base_url="http://broker.test",
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={})),
        ) as http_client:
            lifecycle = await create_and_start_harnessd_v2_runner(
                server_client=http_client,
                event_dispatcher=dispatcher,
                env={"OMNIGENT_HARNESS_V2": "claude"},
                socket_path=server.socket_path,
                token_path=server.token_path,
                hello_timeout_s=0.05,
            )
            assert lifecycle is None
    finally:
        hang_hello.set()
        for worker in list(dispatcher._workers):
            worker.cancel()
        if dispatcher._workers:
            await asyncio.gather(*dispatcher._workers, return_exceptions=True)
        await server.stop()


async def test_client_connect_cancel_during_hello_cleans_up_writer_and_tasks() -> None:
    """Bug caught (D.8): cancelling connect() during daemon.hello leaked writer and tasks."""
    server = FakeHarnessdServer()
    entered_hello = asyncio.Event()
    hang_hello = asyncio.Event()

    async def wedge_hello(
        _m: str,
        _p: dict[str, object],
        _w: asyncio.StreamWriter,
    ) -> dict[str, object]:
        entered_hello.set()
        await hang_hello.wait()
        return {"protocol_version": 1, "daemon_pid": 1, "daemon_version": "0.1.0"}

    server.custom_handlers["daemon.hello"] = wedge_hello
    await server.start()
    try:
        client = HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
            hello_timeout_s=30.0,
        )
        task = asyncio.create_task(client.connect())
        await entered_hello.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert client._writer is None
        assert client._reader_task is None
        assert client._dispatch_task is None
        assert not client.connected
    finally:
        hang_hello.set()
        await server.stop()
