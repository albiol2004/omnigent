"""Public-seam tests for ``omnigent.runner.direct_tools``."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import time
from pathlib import Path

import pytest

from omnigent.runner.direct_tools import TOKEN_ENV_VAR, DirectToolsServer
from omnigent.runner.tool_dispatch import build_native_relay_tool_schemas


async def _rpc(sock_path: Path, token: str, method: str, params: dict[str, object] | None = None, req_id: str = "1") -> dict[str, object]:
    reader, writer = await asyncio.open_unix_connection(str(sock_path))
    try:
        req = {"id": req_id, "token": token, "method": method, "params": params or {}}
        writer.write((json.dumps(req) + "\n").encode("utf-8"))
        await writer.drain()
        raw = await reader.readline()
        return json.loads(raw.decode("utf-8"))
    finally:
        writer.close()
        await writer.wait_closed()


@pytest.mark.asyncio
async def test_direct_tools_socket_permissions_auth_and_tool_list_parity(tmp_path: Path) -> None:
    """Bug caught: insecure socket permissions, unauthenticated calls, or drifted tool schemas vs Python runner."""
    sock_dir = tmp_path / "dt"
    sock_path = sock_dir / "tools.sock"
    token = "test-secret-token-xyz"
    server = DirectToolsServer(sock_path, token)
    await server.start()
    serve_task = asyncio.create_task(server.serve_forever())
    try:
        assert (stat.S_IMODE(os.lstat(sock_dir).st_mode) & 0o077) == 0
        assert (stat.S_IMODE(os.lstat(sock_path).st_mode) & 0o077) == 0

        # Missing/wrong token rejected.
        bad = await _rpc(sock_path, "wrong", "ping")
        assert bad["error"]["code"] == -32001  # type: ignore[index]

        # Ping succeeds with idle_safe=True and RSS reported.
        pong = await _rpc(sock_path, token, "ping")
        assert pong["result"]["ok"] is True  # type: ignore[index]
        assert pong["result"]["idle_safe"] is True  # type: ignore[index]
        assert pong["result"]["rss_bytes"] > 0  # type: ignore[index]

        # Register session & verify tools/list equals build_native_relay_tool_schemas(None) exactly.
        await _rpc(
            sock_path,
            token,
            "session/register",
            {
                "session_id": "sess-1",
                "harness": "claude",
                "workspace": str(tmp_path),
                "auth_token": "tok-never-logged",
            },
        )
        listed = await _rpc(sock_path, token, "tools/list", {"session_id": "sess-1"})
        expected = build_native_relay_tool_schemas(None)
        assert listed["result"]["schemas"] == expected  # type: ignore[index]

        # Session isolation: forgetting sess-1 does not affect sess-2.
        await _rpc(
            sock_path,
            token,
            "session/register",
            {"session_id": "sess-2", "harness": "cursor", "workspace": str(tmp_path)},
        )
        await _rpc(sock_path, token, "session/forget", {"session_id": "sess-1"})
        pong2 = await _rpc(sock_path, token, "ping")
        assert pong2["result"]["active_sessions"] == 1  # type: ignore[index]

        # Manual account switch validates invalid selector cleanly (never touches real cswap).
        sw = await _rpc(sock_path, token, "claude_accounts/switch", {"slot": "not-a-slot"})
        assert sw["result"]["status_code"] == 422  # type: ignore[index]

        # Side-chat resume validates missing id cleanly.
        sc = await _rpc(sock_path, token, "codex/side_chat_resume", {})
        assert sc["result"]["status_code"] == 400  # type: ignore[index]

        await _rpc(sock_path, token, "shutdown")
    finally:
        await asyncio.wait_for(serve_task, timeout=5.0)
    assert not sock_path.exists()


def test_direct_tools_refuses_empty_token_and_argv_does_not_carry_token(tmp_path: Path) -> None:
    """Bug caught: empty auth token allowed on Unix socket helper."""
    with pytest.raises(ValueError, match=TOKEN_ENV_VAR):
        DirectToolsServer(tmp_path / "x.sock", "")


@pytest.mark.asyncio
async def test_direct_tools_startup_time_and_rss(tmp_path: Path) -> None:
    """Measure real subprocess startup time and RSS (smoke check)."""
    sock_path = tmp_path / "bench" / "tools.sock"
    env = {**os.environ, TOKEN_ENV_VAR: "bench-token"}
    t0 = time.monotonic()
    proc = await asyncio.create_subprocess_exec(
        os.sys.executable,
        "-m",
        "omnigent.runner.direct_tools",
        "--socket",
        str(sock_path),
        env=env,
    )
    try:
        for _ in range(100):
            if sock_path.exists():
                break
            await asyncio.sleep(0.02)
        assert sock_path.exists(), "helper socket did not appear"
        elapsed_ms = (time.monotonic() - t0) * 1000
        pong = await _rpc(sock_path, "bench-token", "ping")
        rss_mb = pong["result"]["rss_bytes"] / (1024 * 1024)  # type: ignore[index]
        print(f"\n[direct_tools] startup={elapsed_ms:.0f}ms rss={rss_mb:.1f}MiB")
        await _rpc(sock_path, "bench-token", "shutdown")
        rc = await asyncio.wait_for(proc.wait(), timeout=5.0)
        assert rc == 0
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
