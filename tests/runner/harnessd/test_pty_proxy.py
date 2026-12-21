"""Tests for ``HarnessdPtyProxy`` open/write/resize/output/exit round-trips."""

from __future__ import annotations

import base64

from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.pty_proxy import HarnessdPtyProxy
from tests.runner.harnessd._fake_daemon import FakeHarnessdServer


async def test_pty_proxy_round_trips_open_write_resize_output_exit_and_close() -> None:
    server = FakeHarnessdServer()
    await server.start()
    outputs: list[tuple[str, str, bytes]] = []
    exits: list[tuple[str, str, int | None, str | None]] = []
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            proxy = HarnessdPtyProxy(client)
            handle = await proxy.open(
                "sess-pty",
                "/bin/bash",
                "/tmp",
                cols=100,
                rows=30,
                pty_id="pty-main",
                args=["-l"],
                env={"TERM": "xterm-256color"},
            )
            assert handle.pty_id == "pty-main"
            assert handle.pid == 9001

            handle.subscribe(
                on_output=lambda sid, pid, data: outputs.append((sid, pid, data)),
                on_exit=lambda sid, pid, code, sig: exits.append((sid, pid, code, sig)),
            )

            await handle.write(b"echo hello\n")
            await handle.resize(120, 40)
            assert handle.cols == 120
            assert handle.rows == 40

            await server.emit_session_event(
                "sess-pty",
                1,
                {
                    "type": "pty.output",
                    "pty_id": "pty-main",
                    "data_b64": base64.b64encode(b"hello\r\n").decode("ascii"),
                },
            )
            await server.emit_session_event(
                "sess-pty",
                2,
                {
                    "type": "pty.exit",
                    "pty_id": "pty-main",
                    "exit_code": 0,
                    "signal": None,
                },
            )
            await client.ping()
            await client.flush_events()
            await handle.close()

        assert outputs == [("sess-pty", "pty-main", b"hello\r\n")]
        assert exits == [("sess-pty", "pty-main", 0, None)]
        assert handle.exited is True
        assert handle.exit_code == 0

        write_calls = [params for method, params in server.received_calls if method == "pty.write"]
        assert write_calls == [
            {
                "session_id": "sess-pty",
                "pty_id": "pty-main",
                "data_b64": base64.b64encode(b"echo hello\n").decode("ascii"),
            }
        ]
        resize_calls = [
            params for method, params in server.received_calls if method == "pty.resize"
        ]
        assert resize_calls == [
            {"session_id": "sess-pty", "pty_id": "pty-main", "cols": 120, "rows": 40}
        ]
    finally:
        await server.stop()


async def test_pty_proxy_emits_synthetic_exit_for_live_handles_on_daemon_loss() -> None:
    server = FakeHarnessdServer()
    await server.start()
    exits: list[tuple[str, str, int | None, str | None]] = []
    try:
        async with HarnessdClient(
            socket_path=server.socket_path,
            token_path=server.token_path,
        ) as client:
            proxy = HarnessdPtyProxy(client)
            handle = await proxy.open("sess-pty", "/bin/sh", "/tmp", 80, 24, pty_id="pty-live")
            handle.subscribe(
                on_exit=lambda sid, pid, code, sig: exits.append((sid, pid, code, sig))
            )
            affected = await proxy.handle_daemon_lost("daemon_crashed")
            assert affected == [("sess-pty", "pty-live")]
            assert handle.exited is True
            assert handle.signal == "daemon_crashed"
            assert exits == [("sess-pty", "pty-live", None, "daemon_crashed")]
    finally:
        await server.stop()
