"""Real-broker contract E2E test for ``omg-harnessd`` v2 + Python runner + ``omnigentd``.

Exercises the real ``omnigentd`` binary (isolated temp data dir, ephemeral port)
with its real Python policy sidecar, real ``omg-harnessd`` spawning the scripted
``fake-harness-child.mjs``, and the real Python runner bridge/relay/MCP server:

1. Policy evaluation: ``PHASE_REQUEST``, ``PHASE_TOOL_CALL`` (allowed tool executes,
   denied tool is blocked by a real CEL policy), ``PHASE_TOOL_RESULT``, and
   ``PHASE_LLM_REQUEST`` all conform to the real broker contract.
2. Omnigent MCP server: ``bridge.json`` + ``tool_relay.json`` are prepared, real
   ``serve-mcp`` lists tools (including ``sys_session_*``), and a real tool call
   succeeds against the real broker.
3. Daemon restart: after restarting ``omg-harnessd`` on the same socket/state dir,
   the live runner reconnects with bounded backoff, reopens/resumes the session,
   and runs the next turn without duplicating turn-1 output.
4. Real broker ingest: ``turn.item``, ``turn.delta``, ``turn.done``, and
   ``usage.report`` (including ``cache_read_tokens`` / ``cache_write_tokens``)
   commit cleanly to ``omnigentd``'s SQLite DB.

To run in CI, set:
  - ``OMG_BROKER_BIN`` to the ``omnigentd`` binary path (with ``py/omg_policy_sidecar``
    alongside it under ``../py/omg_policy_sidecar`` or via ``OMG_POLICY_PACKAGE``).
  - ``OMG_HARNESSD_ENTRY`` to the built ``ts/harnessd/dist/harnessd.mjs`` bundle path.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
import re
import shutil
import signal
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

from omnigent.harnesses.claude_native import bridge as claude_bridge
from omnigent.runner._entry import create_app as create_runner_entry_app
from omnigent.runner.harnessd import (
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    SOCKET_PATH_ENV_VAR,
    TOKEN_FILE_ENV_VAR,
    BrokerPolicyEvaluator,
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2Lifecycle,
    HarnessdV2SessionRunner,
)
from omnigent.runner.identity import token_bound_runner_id
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.serve import serve_tunnel
from tests.runner.harnessd._broker_harness import (
    HarnessdProcess,
    _isolated_env,
    make_short_temp_dir,
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio,
]

_LISTEN_RE = re.compile(r"omnigentd: listening on (127\.0\.0\.1:(\d+))")
_REPO_ROOT = Path(__file__).resolve().parents[3]
_DEFAULT_TARBALL_ROOT = Path("/tmp/omnigentd-test-bin")
_DEFAULT_HARNESSD_CANDIDATES = (
    Path("/home/coder/personal/omnigent-rs-worktrees/m7-real-install/ts/harnessd/dist/harnessd.mjs"),
    _DEFAULT_TARBALL_ROOT / "harnessd" / "dist" / "harnessd.mjs",
)
_DEFAULT_BROKER_CANDIDATES = (
    _DEFAULT_TARBALL_ROOT / "bin" / "omnigentd",
)


def _find_broker_bin() -> Path | None:
    env_bin = os.environ.get("OMG_BROKER_BIN", "").strip()
    if env_bin:
        candidate = Path(env_bin)
        return candidate if candidate.is_file() else None
    found = shutil.which("omnigentd")
    if found:
        return Path(found)
    for candidate in _DEFAULT_BROKER_CANDIDATES:
        if candidate.is_file():
            return candidate
    return None


def _find_harnessd_entry() -> Path | None:
    env_entry = os.environ.get("OMG_HARNESSD_ENTRY", "").strip()
    if env_entry:
        candidate = Path(env_entry)
        return candidate if candidate.is_file() else None
    for candidate in _DEFAULT_HARNESSD_CANDIDATES:
        if candidate.is_file():
            return candidate
    return None


def _find_policy_package(broker_bin: Path) -> Path | None:
    env_pkg = os.environ.get("OMG_POLICY_PACKAGE", "").strip()
    if env_pkg:
        candidate = Path(env_pkg)
        return candidate if candidate.is_dir() else None
    for candidate in (
        broker_bin.resolve().parent.parent / "py" / "omg_policy_sidecar",
        _DEFAULT_TARBALL_ROOT / "py" / "omg_policy_sidecar",
    ):
        if candidate.is_dir():
            return candidate
    return None


async def _start_real_broker(
    root: Path,
    broker_bin: Path,
    policy_pkg: Path | None,
) -> tuple[asyncio.subprocess.Process, str, list[str], asyncio.Task[None], asyncio.Task[None]]:
    db_path = root / "chat.db"
    lock_dir = root / "locks"
    artifacts_dir = root / "artifacts"
    data_dir = root / "data"
    policy_dir = root / "policy"
    for directory in (lock_dir, artifacts_dir, data_dir, policy_dir):
        directory.mkdir(parents=True, exist_ok=True)
        os.chmod(directory, 0o700)

    env = _isolated_env(root)
    if policy_pkg is not None:
        env["OMG_POLICY_PYTHON"] = sys.executable
        env["OMG_POLICY_PACKAGE"] = str(policy_pkg)
        env["OMG_POLICY_PIN"] = str(_REPO_ROOT)
        env["OMG_POLICY_DIR"] = str(policy_dir)

    proc = await asyncio.create_subprocess_exec(
        str(broker_bin),
        "--listen",
        "127.0.0.1:0",
        "--db",
        str(db_path),
        "--lock-dir",
        str(lock_dir),
        "--artifacts",
        str(artifacts_dir),
        "--data-dir",
        str(data_dir),
        "--standalone",
        "--no-host",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    stderr_lines: list[str] = []
    ready: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    assert proc.stdout is not None and proc.stderr is not None

    async def _drain_out() -> None:
        while await proc.stdout.readline():  # type: ignore[union-attr]
            pass

    async def _drain_err() -> None:
        while True:
            raw = await proc.stderr.readline()  # type: ignore[union-attr]
            if not raw:
                if not ready.done():
                    ready.set_exception(
                        RuntimeError(
                            "omnigentd exited before listening:\n" + "\n".join(stderr_lines[-40:])
                        )
                    )
                return
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            stderr_lines.append(line)
            if not ready.done():
                match = _LISTEN_RE.search(line)
                if match is not None:
                    ready.set_result(match.group(1))

    out_task = asyncio.create_task(_drain_out())
    err_task = asyncio.create_task(_drain_err())
    host_port = await asyncio.wait_for(ready, timeout=20.0)
    return proc, f"http://{host_port}", stderr_lines, out_task, err_task


async def _stop_proc(
    proc: asyncio.subprocess.Process,
    *drain_tasks: asyncio.Task[None],
) -> None:
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.terminate()
        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()
    for task in drain_tasks:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task


async def _mcp_rpc(
    proc: asyncio.subprocess.Process,
    request: dict[str, Any],
    *,
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    assert proc.stdin is not None and proc.stdout is not None
    proc.stdin.write((json.dumps(request) + "\n").encode("utf-8"))
    await proc.stdin.drain()
    raw = await asyncio.wait_for(proc.stdout.readline(), timeout=timeout_s)
    assert raw, "serve-mcp exited before responding"
    return dict(json.loads(raw.decode("utf-8")))


async def test_real_broker_policy_mcp_and_harnessd_restart_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract test against real omnigentd + real omg-harnessd + real Python runner."""
    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip(
            "Real omnigentd binary not available. "
            "In CI, set OMG_BROKER_BIN=/path/to/omnigentd (with ../py/omg_policy_sidecar "
            "or OMG_POLICY_PACKAGE set)."
        )
    harnessd_entry = _find_harnessd_entry()
    if harnessd_entry is None:
        pytest.skip(
            "Real omg-harnessd bundle not available. "
            "In CI, build ts/harnessd and set OMG_HARNESSD_ENTRY=/path/to/dist/harnessd.mjs."
        )
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip(
            "omg_policy_sidecar package not available next to omnigentd. "
            "In CI, set OMG_POLICY_PACKAGE=/path/to/py/omg_policy_sidecar."
        )

    root = make_short_temp_dir("omg-real-")
    harnessd_root = root / "hd"
    harnessd_root.mkdir(mode=0o700)
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    monkeypatch.setenv("OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state"))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "opencode,claude,codex")

    broker_proc, base_url, _broker_logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    harnessd = HarnessdProcess(harnessd_root, harnessd_entry=harnessd_entry)
    tunnel_connected = asyncio.Event()
    idle_ack_applied = asyncio.Event()
    applied_events: list[dict[str, Any]] = []

    class _SignalingDispatcher(RunnerEventDispatcher):
        def ready(self, send: Any) -> None:
            super().ready(send)
            tunnel_connected.set()

    dispatcher = _SignalingDispatcher()

    async def _on_ack_applied(
        _sid: str,
        _batch_id: str,
        events: list[dict[str, Any]],
        ack: Any,
    ) -> None:
        if ack.outcome != "applied":
            return
        applied_events.extend(events)
        if any(
            ev.get("type") == "external_session_status"
            and isinstance(ev.get("data"), dict)
            and ev["data"].get("status") == "idle"
            for ev in events
        ):
            idle_ack_applied.set()

    dispatcher.register_applied_listener(_on_ack_applied)
    tunnel_task: asyncio.Task[None] | None = None
    lifespan_cm: Any = None
    mcp_proc: asyncio.subprocess.Process | None = None
    relay = None
    runner: HarnessdV2SessionRunner | None = None
    bridge: HarnessdSessionBridge | None = None
    client: HarnessdClient | None = None
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            agents_resp = await http.get("/v1/agents")
            assert agents_resp.status_code == 200, agents_resp.text
            agents_data = agents_resp.json()["data"]
            agent_id = str(
                next(
                    (a["id"] for a in agents_data if a.get("name") == "opencode-native-ui"),
                    agents_data[0]["id"],
                )
            )
            sess_resp = await http.post("/v1/sessions", json={"agent_id": agent_id})
            assert sess_resp.status_code in (200, 201), sess_resp.text
            session_id = str(sess_resp.json()["id"])

            # Install a real CEL policy blocking only BlockedTool.
            pol_resp = await http.post(
                "/v1/policies",
                json={
                    "name": "contract_block_tool",
                    "type": "python",
                    "handler": "omnigent.policies.builtins.cel.cel_policy",
                    "factory_params": {
                        "expression": (
                            'event.type == "tool_call" && event.data.name == "BlockedTool" '
                            '? {"result": "DENY", "reason": "blocked by contract test"} '
                            ': {"result": "ALLOW"}'
                        ),
                    },
                },
            )
            assert pol_resp.status_code in (200, 201), pol_resp.text

            # 1. Verify BrokerPolicyEvaluator normalizes every phase against REAL omnigentd.
            evaluator = BrokerPolicyEvaluator(http)
            req_verdict = await evaluator(
                session_id, "e-req", "PHASE_REQUEST", {"prompt": "hello broker"}
            )
            assert req_verdict.action == POLICY_ACTION_ALLOW

            allow_verdict = await evaluator(
                session_id,
                "e-allow",
                "PHASE_TOOL_CALL",
                {
                    "hook_event_name": "PreToolUse",
                    "tool_name": "AllowedTool",
                    "tool_input": {"x": 1},
                },
            )
            assert allow_verdict.action == POLICY_ACTION_ALLOW

            deny_verdict = await evaluator(
                session_id,
                "e-deny",
                "PHASE_TOOL_CALL",
                {
                    "hook_event_name": "PreToolUse",
                    "tool_name": "BlockedTool",
                    "tool_input": {"y": 2},
                },
            )
            assert deny_verdict.action == POLICY_ACTION_DENY

            result_verdict = await evaluator(
                session_id,
                "e-res",
                "PHASE_TOOL_RESULT",
                {
                    "hook_event_name": "PostToolUse",
                    "tool_name": "AllowedTool",
                    "tool_input": {"x": 1},
                    "tool_response": "ok",
                },
            )
            assert result_verdict.action == POLICY_ACTION_ALLOW

            llm_verdict = await evaluator(
                session_id,
                "e-llm",
                "PHASE_LLM_REQUEST",
                {"model": "test-model", "messages_count": 1},
            )
            assert llm_verdict.action == POLICY_ACTION_ALLOW

            # 2. Start real omg-harnessd and boot the REAL runner _entry app + tunnel.
            await harnessd.start()
            runner_token = "contract-runner-token"
            runner_id = token_bound_runner_id(runner_token)
            monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
            monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
            monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
            monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
            monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(harnessd.socket_path))
            monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(harnessd.token_path))

            shutdown_event = asyncio.Event()
            runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
            runner_app.state.runner_event_dispatcher = dispatcher
            lifespan_cm = runner_app.router.lifespan_context(runner_app)
            await lifespan_cm.__aenter__()
            lifecycle: HarnessdV2Lifecycle = runner_app.state.harnessd_v2_lifecycle
            client = lifecycle.client
            bridge = lifecycle.bridge
            runner = lifecycle.runner
            tunnel_task = asyncio.create_task(
                serve_tunnel(
                    runner_app,
                    server_url=base_url,
                    runner_id=runner_id,
                    runner_version="0.25.0",
                    tunnel_token=runner_token,
                    event_dispatcher=dispatcher,
                    shutdown_event=shutdown_event,
                )
            )
            await asyncio.wait_for(tunnel_connected.wait(), timeout=10.0)
            bind_resp = await http.patch(
                f"/v1/sessions/{session_id}",
                json={"runner_id": runner_id},
            )
            assert bind_resp.status_code == 200, bind_resp.text
            from omnigent.runner.harnessd import v2_router as _v2_router

            _orig_norm = _v2_router.normalize_v2_harness_id
            monkeypatch.setattr(
                _v2_router,
                "ROUTABLE_V2_HARNESSES",
                _v2_router.ROUTABLE_V2_HARNESSES | {"fake"},
            )
            monkeypatch.setattr(
                _v2_router,
                "normalize_v2_harness_id",
                lambda h: "fake" if h == "fake" else _orig_norm(h),
            )
            await runner.open_session(session_id, "fake", str(work_dir))

            turn1_script = {
                "steps": [
                    {
                        "op": "policy",
                        "evaluation_id": "eval_allowed",
                        "phase": "PHASE_TOOL_CALL",
                        "data": {"tool_name": "AllowedTool", "tool_input": {"x": 1}},
                        "emit_verdict_item": False,
                    },
                    {
                        "op": "item",
                        "source_id": "turn1-allowed-ran",
                        "item": {
                            "item_type": "message",
                            "item_data": {
                                "role": "assistant",
                                "agent": "fake",
                                "content": [{"type": "output_text", "text": "allowed-executed"}],
                            },
                        },
                    },
                    {
                        "op": "usage",
                        "model": "fake-model",
                        "input_tokens": 10,
                        "output_tokens": 5,
                        "cache_read_tokens": 3,
                        "cache_write_tokens": 2,
                        "cost_usd": 0.01,
                    },
                    {
                        "op": "policy",
                        "evaluation_id": "eval_blocked",
                        "phase": "PHASE_TOOL_CALL",
                        "data": {"tool_name": "BlockedTool", "tool_input": {"y": 2}},
                        "abort_on_deny": True,
                        "emit_verdict_item": False,
                    },
                    {
                        "op": "item",
                        "source_id": "turn1-should-not-run",
                        "item": {
                            "item_type": "message",
                            "item_data": {
                                "role": "assistant",
                                "agent": "fake",
                                "content": [{"type": "output_text", "text": "blocked-leaked"}],
                            },
                        },
                    },
                ],
            }
            idle_ack_applied.clear()
            turn1_done = await runner.run_turn(session_id, "turn-1", json.dumps(turn1_script))
            assert turn1_done.event_type == "turn.done"
            await bridge.flush()
            await asyncio.wait_for(idle_ack_applied.wait(), timeout=10.0)

            # Verify allowed tool executed, usage committed, and denied tool was blocked.
            items1 = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            texts1 = [
                block.get("text", "")
                for item in items1
                for block in (item.get("content") or [])
                if isinstance(block, dict)
            ]
            assert "allowed-executed" in texts1, (items1, applied_events)
            assert "blocked-leaked" not in texts1, items1
            usage_events = [
                ev for ev in applied_events if ev.get("type") == "external_session_usage"
            ]
            assert usage_events, applied_events
            assert usage_events[-1]["data"]["cumulative_cache_read_input_tokens"] == 3
            assert usage_events[-1]["data"]["cumulative_cache_creation_input_tokens"] == 2

            # 3. Verify Omnigent MCP server (bridge.json + tool_relay.json + serve-mcp).
            bridge_dir = claude_bridge.prepare_bridge_dir(session_id, workspace=work_dir)
            from omnigent.runner.tool_dispatch import build_native_relay_tool_schemas

            relay_schemas = build_native_relay_tool_schemas(None, resolution_failed=False)

            async def _relay_exec(name: str, _args: dict[str, Any]) -> dict[str, Any]:
                if name == "sys_session_get_info":
                    resp = await http.get(f"/v1/sessions/{session_id}")
                    return dict(resp.json())
                return {"tool": name, "ok": True}

            relay = claude_bridge.start_tool_relay(
                bridge_dir=bridge_dir,
                tools=relay_schemas,
                tool_executor=_relay_exec,
                loop=asyncio.get_running_loop(),
                policy_client=http,
                session_id=session_id,
            )
            mcp_cfg = claude_bridge.build_mcp_config(bridge_dir)["mcpServers"]["omnigent"]
            mcp_env = {**os.environ, **mcp_cfg.get("env", {})}
            mcp_proc = await asyncio.create_subprocess_exec(
                mcp_cfg["command"],
                *mcp_cfg["args"],
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=mcp_env,
            )
            init_resp = await _mcp_rpc(
                mcp_proc,
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                        "clientInfo": {"name": "contract-test", "version": "1.0"},
                    },
                },
            )
            assert "result" in init_resp
            assert mcp_proc.stdin is not None
            init_done = json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"})
            mcp_proc.stdin.write(f"{init_done}\n".encode())
            await mcp_proc.stdin.drain()
            list_resp = await _mcp_rpc(
                mcp_proc, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}
            )
            tool_names = {t["name"] for t in list_resp["result"]["tools"]}
            assert any(name.startswith("sys_session_") for name in tool_names), tool_names
            call_tool = (
                "sys_session_get_info"
                if "sys_session_get_info" in tool_names
                else sorted(tool_names)[0]
            )
            call_resp = await _mcp_rpc(
                mcp_proc,
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": call_tool, "arguments": {}},
                },
            )
            assert "result" in call_resp
            assert not call_resp["result"].get("isError", False), call_resp

            # 4. Restart real omg-harnessd; next turn reconnects, resumes, and does not duplicate.
            disconnected = asyncio.Event()
            unregister_disc = client.register_disconnect_listener(lambda _err: disconnected.set())
            try:
                await harnessd.stop()
                await asyncio.wait_for(disconnected.wait(), timeout=5.0)
            finally:
                unregister_disc()
            assert not client.connected
            assert runner.needs_session_open(session_id)

            await harnessd.start()
            assert await runner.ensure_connected()
            turn2_script = {
                "steps": [
                    {
                        "op": "item",
                        "source_id": "turn2-after-restart",
                        "item": {
                            "item_type": "message",
                            "item_data": {
                                "role": "assistant",
                                "agent": "fake",
                                "content": [{"type": "output_text", "text": "after-restart-ok"}],
                            },
                        },
                    }
                ]
            }
            idle_ack_applied.clear()
            turn2_done = await runner.run_turn(session_id, "turn-2", json.dumps(turn2_script))
            assert turn2_done.event_type == "turn.done"
            await bridge.flush()
            await asyncio.wait_for(idle_ack_applied.wait(), timeout=10.0)

            items2 = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            texts2 = [
                block.get("text", "")
                for item in items2
                for block in (item.get("content") or [])
                if isinstance(block, dict)
            ]
            assert texts2.count("allowed-executed") == 1
            assert texts2.count("after-restart-ok") == 1
            assert "blocked-leaked" not in texts2
    finally:
        if mcp_proc is not None and mcp_proc.returncode is None:
            mcp_proc.terminate()
            with contextlib.suppress(TimeoutError, ProcessLookupError):
                await asyncio.wait_for(mcp_proc.wait(), timeout=5.0)
        if relay is not None:
            with contextlib.suppress(Exception):
                relay.close()
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
        else:
            if runner is not None:
                runner.close()
            if bridge is not None:
                with contextlib.suppress(Exception):
                    await bridge.close()
            if client is not None:
                with contextlib.suppress(Exception):
                    await client.close()
        if tunnel_task is not None and not tunnel_task.done():
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        with contextlib.suppress(Exception):
            await harnessd.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_v2_transcript_parity_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify V2 transcript parity directly against the real omnigentd SQLite store.

    Covers bugs 1-7 using sanitised fixtures matching real Claude/Codex event shapes:
    1. Tools stored as paired function_call / function_call_output (no native_tool,
       no duplicate Codex started item).
    2. tool_input deltas dropped and message-scoped text deltas never produce a
       duplicate concatenated assistant message with model "".
    3. Claude user message stored once per prompt.
    4. session.model_reported journaled at open (reattached=False, latest_seq > ack_floor)
       reaches the real broker verbatim without overwriting model_override.
    5. Multi-model usage reports sharing usage_seq=1 and the same turn_edge_id both
       persist in usage_by_model, and context_tokens/context_window populate snapshot.
    6. switched=false never replaces model_override.
    7. Persisted idempotency_key prevents silent re-execution after daemon restart.
    """
    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    harnessd_entry = _find_harnessd_entry()
    if harnessd_entry is None:
        pytest.skip("Real omg-harnessd bundle not available (set OMG_HARNESSD_ENTRY).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    root = make_short_temp_dir("omg-tx-")
    harnessd_root = root / "hd"
    harnessd_root.mkdir(mode=0o700)
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    monkeypatch.setenv("OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state"))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "opencode,claude,codex")

    broker_proc, base_url, _broker_logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    harnessd = HarnessdProcess(harnessd_root, harnessd_entry=harnessd_entry)
    tunnel_connected = asyncio.Event()
    idle_ack_applied = asyncio.Event()

    class _SignalingDispatcher(RunnerEventDispatcher):
        def ready(self, send: Any) -> None:
            super().ready(send)
            tunnel_connected.set()

    dispatcher = _SignalingDispatcher()

    async def _on_ack_applied(
        _sid: str,
        _batch_id: str,
        events: list[dict[str, Any]],
        ack: Any,
    ) -> None:
        if ack.outcome != "applied":
            return
        if any(
            ev.get("type") == "external_session_status"
            and isinstance(ev.get("data"), dict)
            and ev["data"].get("status") == "idle"
            for ev in events
        ):
            idle_ack_applied.set()

    dispatcher.register_applied_listener(_on_ack_applied)
    tunnel_task: asyncio.Task[None] | None = None
    lifespan_cm: Any = None
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            agents_resp = await http.get("/v1/agents")
            assert agents_resp.status_code == 200, agents_resp.text
            agents_data = agents_resp.json()["data"]
            agent_id = str(
                next(
                    (a["id"] for a in agents_data if a.get("name") == "claude-native-ui"),
                    agents_data[0]["id"],
                )
            )
            sess_resp = await http.post("/v1/sessions", json={"agent_id": agent_id})
            assert sess_resp.status_code in (200, 201), sess_resp.text
            session_id = str(sess_resp.json()["id"])

            await harnessd.start()
            runner_token = "tx-contract-runner-token"
            runner_id = token_bound_runner_id(runner_token)
            monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
            monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
            monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
            monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
            monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(harnessd.socket_path))
            monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(harnessd.token_path))

            shutdown_event = asyncio.Event()
            runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
            runner_app.state.runner_event_dispatcher = dispatcher
            lifespan_cm = runner_app.router.lifespan_context(runner_app)
            await lifespan_cm.__aenter__()
            lifecycle: HarnessdV2Lifecycle = runner_app.state.harnessd_v2_lifecycle
            client = lifecycle.client
            bridge = lifecycle.bridge
            runner = lifecycle.runner
            tunnel_task = asyncio.create_task(
                serve_tunnel(
                    runner_app,
                    server_url=base_url,
                    runner_id=runner_id,
                    runner_version="0.25.0",
                    tunnel_token=runner_token,
                    event_dispatcher=dispatcher,
                    shutdown_event=shutdown_event,
                )
            )
            await asyncio.wait_for(tunnel_connected.wait(), timeout=10.0)
            bind_resp = await http.patch(
                f"/v1/sessions/{session_id}",
                json={"runner_id": runner_id},
            )
            assert bind_resp.status_code == 200, bind_resp.text
            from omnigent.runner.harnessd import v2_router as _v2_router

            _orig_norm = _v2_router.normalize_v2_harness_id
            monkeypatch.setattr(
                _v2_router,
                "ROUTABLE_V2_HARNESSES",
                _v2_router.ROUTABLE_V2_HARNESSES | {"fake"},
            )
            monkeypatch.setattr(
                _v2_router,
                "normalize_v2_harness_id",
                lambda h: "fake" if h == "fake" else _orig_norm(h),
            )
            await runner.open_session(session_id, "fake", str(work_dir))

            # Run a turn exercising bugs 1, 2, 3, 5, and 7 against the real broker.
            turn_script = {
                "steps": [
                    {
                        "op": "item",
                        "source_id": "claude:turn-tx-1:user:u1:text:0",
                        "item": {
                            "type": "text",
                            "role": "user",
                            "text": "Run echo and create sample.txt",
                            "item_id": "u1",
                        },
                    },
                    {
                        "op": "delta",
                        "item_id": "toolu_tx_1",
                        "delta": '{"command":"echo tx-ok"}',
                        "channel": "tool_input",
                    },
                    {
                        "op": "item",
                        "source_id": "claude:turn-tx-1:assistant:m1:tool_use:toolu_tx_1",
                        "item": {
                            "type": "tool_use",
                            "role": "assistant",
                            "tool_use_id": "toolu_tx_1",
                            "name": "Bash",
                            "input": {"command": "echo tx-ok"},
                            "item_id": "toolu_tx_1",
                            "message_id": "m1",
                        },
                    },
                    {
                        "op": "item",
                        "source_id": "claude:turn-tx-1:user:u2:tool_result:toolu_tx_1",
                        "item": {
                            "type": "tool_result",
                            "role": "user",
                            "tool_use_id": "toolu_tx_1",
                            "content": "tx-ok",
                            "is_error": False,
                            "item_id": "toolu_tx_1",
                        },
                    },
                    {
                        "op": "item",
                        "source_id": "codex:turn-tx-1:item:exec-tx-1:started",
                        "item": {
                            "type": "commandExecution",
                            "id": "exec-tx-1",
                            "command": "/bin/bash -lc 'echo codex-ok'",
                            "cwd": str(work_dir),
                            "aggregatedOutput": None,
                            "exitCode": None,
                            "phase": "started",
                        },
                    },
                    {
                        "op": "item",
                        "source_id": "codex:turn-tx-1:item:exec-tx-1:completed",
                        "item": {
                            "type": "commandExecution",
                            "id": "exec-tx-1",
                            "command": "/bin/bash -lc 'echo codex-ok'",
                            "cwd": str(work_dir),
                            "aggregatedOutput": "codex-ok\n",
                            "exitCode": 0,
                            "phase": "completed",
                        },
                    },
                    {
                        "op": "delta",
                        "item_id": "block_0",
                        "delta": "Final answer text.",
                        "channel": "text",
                    },
                    {
                        "op": "item",
                        "source_id": "claude:turn-tx-1:assistant:m2:text:0",
                        "item": {
                            "type": "text",
                            "role": "assistant",
                            "text": "Final answer text.",
                            "item_id": "0",
                            "message_id": "m2",
                        },
                    },
                    {
                        "op": "usage",
                        "model": "claude-haiku-test",
                        "input_tokens": 100,
                        "output_tokens": 10,
                        "cache_read_tokens": 0,
                        "cache_write_tokens": 0,
                        "cost_usd": 0.001,
                        "usage_seq": 1,
                        "turn_edge_id": "turn:turn-tx-1:done",
                    },
                    {
                        "op": "usage",
                        "model": "claude-opus-test",
                        "input_tokens": 200,
                        "output_tokens": 40,
                        "cache_read_tokens": 50,
                        "cache_write_tokens": 25,
                        "cost_usd": 0.05,
                        "usage_seq": 1,
                        "turn_edge_id": "turn:turn-tx-1:done",
                    },
                ],
            }
            idle_ack_applied.clear()
            done1 = await runner.run_turn(
                session_id,
                "turn-tx-1",
                json.dumps(turn_script),
                idempotency_key="stable-input-tx-1",
            )
            assert done1.event_type == "turn.done"
            await bridge.flush()
            await asyncio.wait_for(idle_ack_applied.wait(), timeout=10.0)

            # Assert real broker stored items.
            items = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            assert not [it for it in items if it.get("type") == "native_tool"], items
            calls = [it for it in items if it.get("type") == "function_call"]
            outputs = [it for it in items if it.get("type") == "function_call_output"]
            assert len(calls) == 2, items
            assert len(outputs) == 2, items
            assert {c["call_id"] for c in calls} == {"toolu_tx_1", "exec-tx-1"}
            assert {o["call_id"] for o in outputs} == {"toolu_tx_1", "exec-tx-1"}
            user_msgs = [
                it for it in items if it.get("type") == "message" and it.get("role") == "user"
            ]
            assert len(user_msgs) == 1, items
            asst_msgs = [
                it for it in items if it.get("type") == "message" and it.get("role") == "assistant"
            ]
            assert len(asst_msgs) == 1, items
            asst_text = asst_msgs[0]["content"][0]["text"]
            assert asst_text == "Final answer text.", asst_msgs
            assert "echo tx-ok" not in asst_text

            # Assert multi-model usage sharing usage_seq=1 and same turn_edge_id both persisted.
            session_snap = (await http.get(f"/v1/sessions/{session_id}")).json()
            usage_by_model = session_snap.get("usage_by_model") or {}
            assert "claude-haiku-test" in usage_by_model, session_snap
            assert "claude-opus-test" in usage_by_model, session_snap

            # Parity2 item 1: sub-agent start (Claude & Codex), child item stored in real broker,
            # and subagent.status idle accepted cleanly.
            sub_start = await http.post(
                f"/v1/sessions/{session_id}/events",
                json={
                    "type": "external_subagent_start",
                    "data": {
                        "subagent_id": "agent-contract-1",
                        "agent_type": "Explore",
                        "description": "Search contract repo",
                        "tool_use_id": "toolu_contract_spawn_1",
                    },
                },
            )
            assert sub_start.status_code in (200, 201, 202), sub_start.text
            child_claude_id = sub_start.json()["child_session_id"]
            assert child_claude_id and child_claude_id != session_id
            codex_sub_start = await http.post(
                f"/v1/sessions/{session_id}/events",
                json={
                    "type": "external_codex_subagent_start",
                    "data": {
                        "thread_id": "thread-contract-sub-1",
                        "parent_thread_id": "thread-contract-parent",
                        "agent_nickname": "Scout",
                        "agent_role": "default",
                    },
                },
            )
            assert codex_sub_start.status_code in (200, 201, 202), codex_sub_start.text
            child_codex_id = codex_sub_start.json()["child_session_id"]
            assert child_codex_id and child_codex_id != session_id
            sub_ack = await dispatcher.submit(
                child_claude_id,
                [
                    {
                        "type": "external_conversation_item",
                        "data": {
                            "item_type": "message",
                            "item_data": {
                                "role": "assistant",
                                "agent": "claude",
                                "content": [{"type": "output_text", "text": "Subagent stored"}],
                            },
                            "source_id": "claude:sub-1:msg:0",
                        },
                    }
                ],
            )
            assert sub_ack.outcome == "applied", sub_ack
            sub_items = (await http.get(f"/v1/sessions/{child_claude_id}/items")).json()["data"]
            assert any("Subagent stored" in json.dumps(it) for it in sub_items), sub_items
            sub_idle = await http.post(
                f"/v1/sessions/{child_claude_id}/events",
                json={"type": "subagent.status", "data": {"idle": True}},
            )
            assert sub_idle.status_code in (200, 201, 202), sub_idle.text

            # Parity2 item 2: external_session_interrupted + interrupt marker stored cleanly.
            int_resp = await http.post(
                f"/v1/sessions/{session_id}/events",
                json={
                    "type": "external_session_interrupted",
                    "data": {"response_id": "resp_turn-tx-int"},
                },
            )
            assert int_resp.status_code in (200, 201, 202), int_resp.text
            int_ack = await dispatcher.submit(
                session_id,
                [
                    {
                        "type": "external_conversation_item",
                        "data": {
                            "item_type": "message",
                            "item_data": {
                                "role": "user",
                                "content": [
                                    {
                                        "type": "input_text",
                                        "text": "[Request interrupted by user]",
                                    }
                                ],
                            },
                            "source_id": "interrupt:turn-tx-int",
                            "turn_id": "turn-tx-int",
                            "response_id": "resp_turn-tx-int",
                        },
                    }
                ],
            )
            assert int_ack.outcome == "applied", int_ack
            items_with_int = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            assert any(
                "[Request interrupted by user]" in json.dumps(it) for it in items_with_int
            ), items_with_int

            # Parity2 item 3: external_session_todos persisted in real broker snapshot.
            todo_payload = [
                {
                    "content": "Inspect broker",
                    "status": "completed",
                    "activeForm": "Inspecting broker",
                },
                {
                    "content": "Verify todos",
                    "status": "in_progress",
                    "activeForm": "Verifying todos",
                },
            ]
            todos_resp = await http.post(
                f"/v1/sessions/{session_id}/events",
                json={"type": "external_session_todos", "data": {"todos": todo_payload}},
            )
            assert todos_resp.status_code in (200, 201, 202), todos_resp.text
            snap_with_todos = (await http.get(f"/v1/sessions/{session_id}")).json()
            assert snap_with_todos.get("todos") == todo_payload, snap_with_todos

            # Parity2 item 4: external_compaction_status + durable compaction item stored.
            for status in ("in_progress", "completed"):
                cmp_st = await http.post(
                    f"/v1/sessions/{session_id}/events",
                    json={"type": "external_compaction_status", "data": {"status": status}},
                )
                assert cmp_st.status_code in (200, 201, 202), cmp_st.text
            cmp_item_resp = await http.post(
                f"/v1/sessions/{session_id}/events",
                json={
                    "type": "compaction",
                    "data": {
                        "summary": "Compacted contract conversation",
                        "last_item_id": "interrupt:turn-tx-int",
                        "token_count": 3400,
                        "model": "claude-opus-test",
                    },
                },
            )
            assert cmp_item_resp.status_code in (200, 201, 202), cmp_item_resp.text
            items_with_cmp = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            assert any(
                it.get("type") == "compaction"
                and it.get("summary") == "Compacted contract conversation"
                for it in items_with_cmp
            ), items_with_cmp

            # Parity2 item 5: title, permission mode, reasoning effort, and background work.
            for ev_payload in (
                {
                    "type": "external_session_title",
                    "data": {"title": "Parity2 Real Title"},
                },
                {
                    "type": "external_permission_mode_change",
                    "data": {"permission_mode": "auto", "initial_observation": True},
                },
                {
                    "type": "external_reasoning_effort_change",
                    "data": {"reasoning_effort": "high"},
                },
                {
                    "type": "external_background_work",
                    "data": {
                        "running": True,
                        "background_task_count": 1,
                        "background_tasks": [
                            {
                                "id": "bg-1",
                                "type": "local_bash",
                                "status": "running",
                                "description": "contract bg",
                            }
                        ],
                    },
                },
            ):
                ev_resp = await http.post(f"/v1/sessions/{session_id}/events", json=ev_payload)
                assert ev_resp.status_code in (200, 201, 202), f"{ev_payload}: {ev_resp.text}"
            snap_meta = (await http.get(f"/v1/sessions/{session_id}")).json()
            assert snap_meta.get("title") == "Parity2 Real Title", snap_meta
            assert snap_meta.get("reasoning_effort") == "high", snap_meta

            # Parity2 item 6: slash_command item stored cleanly in real broker.
            slash_ack = await dispatcher.submit(
                session_id,
                [
                    {
                        "type": "external_conversation_item",
                        "data": {
                            "item_type": "slash_command",
                            "item_data": {
                                "agent": "claude",
                                "kind": "command",
                                "name": "help",
                                "arguments": "topic",
                                "output": "Help text",
                            },
                            "source_id": "claude:t-slash:slash_command:u1",
                        },
                    }
                ],
            )
            assert slash_ack.outcome == "applied", slash_ack
            items_with_slash = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            assert any(
                it.get("type") == "slash_command" and it.get("name") == "help"
                for it in items_with_slash
            ), items_with_slash

            # A model report is accepted on the tunnel by current brokers and refused with a
            # 422 by 0.4.1, where the bridge falls back to HTTP. Any other answer loses reports.
            mc_ack = await dispatcher.submit(
                session_id,
                [
                    {
                        "type": "external_model_change",
                        "data": {"model": "claude-opus-parity2", "switched": True},
                    }
                ],
            )
            assert mc_ack.outcome == "applied" or mc_ack.status == 422, mc_ack
            mc_http = await http.post(
                f"/v1/sessions/{session_id}/events",
                json={
                    "type": "external_model_change",
                    "data": {"model": "claude-opus-parity2", "switched": True},
                },
            )
            assert mc_http.status_code in (200, 201, 202), mc_http.text

            # Bug 7: Restart daemon and redeliver same idempotency_key with a new turn_id;
            # must NOT re-execute turn body, must surface turn_interrupted.
            disconnected = asyncio.Event()
            unreg_disc = client.register_disconnect_listener(lambda _err: disconnected.set())
            try:
                await harnessd.stop()
                await asyncio.wait_for(disconnected.wait(), timeout=5.0)
            finally:
                unreg_disc()
            await harnessd.start()
            assert await runner.ensure_connected()
            redeliver_script = {
                "steps": [
                    {
                        "op": "item",
                        "source_id": "should-never-run-twice",
                        "item": {
                            "type": "text",
                            "role": "assistant",
                            "text": "DOUBLE-EXEC-BUG",
                        },
                    }
                ]
            }
            done2 = await runner.run_turn(
                session_id,
                "turn-tx-2-retry",
                json.dumps(redeliver_script),
                idempotency_key="stable-input-tx-1",
            )
            assert done2.event_type == "turn.done"
            assert done2.event.get("status") == "failed", done2.event
            assert done2.event.get("error", {}).get("code") == "turn_interrupted", done2.event
            await bridge.flush()
            items_after = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            assert "DOUBLE-EXEC-BUG" not in json.dumps(items_after), items_after
    finally:
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
        if tunnel_task is not None and not tunnel_task.done():
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        with contextlib.suppress(Exception):
            await harnessd.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_policy_context_ask_approval_and_relay_warning() -> None:
    """Real-broker verification for items 3, 5, and 6 (no fakes, no sleeps).

    Covers:
    - Item 5: Codex approval ``cwd`` and dynamic tool result ``arguments`` reach real CEL policies.
    - Item 6: Real CEL ``ASK`` policy surfaces as an elicitation on ``omnigentd``; approve allows,
      deny blocks, and ``ask_timeout`` blocks; ``BrokerApprovalProxy`` accept/decline round-trip
      through ``/hooks/native-permission-request``.
    - Item 3: Visible ``tool_relay_start_failed`` error item persists in the real broker DB.
    """
    from omnigent.runner.harnessd import BrokerApprovalProxy

    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    root = make_short_temp_dir("omg-ask-")
    broker_proc, base_url, _logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )

    async def _next_elicitation_id(
        client: httpx.AsyncClient,
        sid: str,
        *,
        exclude: set[str],
        ready: asyncio.Event,
    ) -> str:
        async with client.stream("GET", f"/v1/sessions/{sid}/stream") as stream:
            assert stream.status_code == 200
            ready.set()
            async for line in stream.aiter_lines():
                if not line.startswith("data:"):
                    continue
                raw = line[5:].strip()
                if not raw:
                    continue
                try:
                    ev = json.loads(raw)
                except ValueError:
                    continue
                if not isinstance(ev, dict):
                    continue
                eid = ev.get("elicitation_id")
                if isinstance(eid, str) and eid and eid not in exclude:
                    return eid
                data = ev.get("data")
                if isinstance(data, dict):
                    eid = data.get("elicitation_id")
                    if isinstance(eid, str) and eid and eid not in exclude:
                        return eid
        raise AssertionError("SSE stream closed before elicitation appeared")

    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as http:
            agents_data = (await http.get("/v1/agents")).json()["data"]
            agent_id = str(agents_data[0]["id"])
            sess_resp = await http.post("/v1/sessions", json={"agent_id": agent_id})
            assert sess_resp.status_code in (200, 201), sess_resp.text
            session_id = str(sess_resp.json()["id"])

            # Item 5 policies: inspect Codex approval cwd & dynamic tool result arguments.
            for name, expr in (
                (
                    "deny_codex_cwd",
                    'event.type == "tool_call" && has(event.data.arguments.cwd) '
                    '&& event.data.arguments.cwd == "/forbidden-cwd" '
                    '? {"result": "DENY", "reason": "forbidden cwd"} : null',
                ),
                (
                    "deny_dynamic_result_arg",
                    'event.type == "tool_result" && has(event.request_data.arguments.query) '
                    '&& event.request_data.arguments.query == "forbidden-q" '
                    '? {"result": "DENY", "reason": "forbidden query"} : null',
                ),
                (
                    "ask_tool_call",
                    'event.type == "tool_call" && event.data.name == "AskTool" '
                    '? {"result": "ASK", "reason": "needs human approval"} : null',
                ),
            ):
                pol_resp = await http.post(
                    "/v1/policies",
                    json={
                        "name": name,
                        "type": "python",
                        "handler": "omnigent.policies.builtins.cel.cel_policy",
                        "factory_params": {"expression": expr},
                    },
                )
                assert pol_resp.status_code in (200, 201), pol_resp.text

            evaluator = BrokerPolicyEvaluator(http)

            # Item 5a: Codex approval cwd is preserved and enforced by real CEL.
            cwd_denied = await evaluator(
                session_id,
                "e-cwd-deny",
                "PHASE_TOOL_CALL",
                {
                    "method": "item/commandExecution/requestApproval",
                    "target": "commandExecution",
                    "command": "ls",
                    "cwd": "/forbidden-cwd",
                },
            )
            assert cwd_denied.action == POLICY_ACTION_DENY, cwd_denied
            assert "forbidden cwd" in (cwd_denied.reason or ""), cwd_denied
            cwd_allowed = await evaluator(
                session_id,
                "e-cwd-ok",
                "PHASE_TOOL_CALL",
                {
                    "method": "item/commandExecution/requestApproval",
                    "target": "commandExecution",
                    "command": "ls",
                    "cwd": "/allowed-cwd",
                },
            )
            assert cwd_allowed.action == POLICY_ACTION_ALLOW, cwd_allowed

            # Item 5b: Dynamic tool PHASE_TOOL_RESULT preserves request_data.arguments.
            dyn_denied = await evaluator(
                session_id,
                "e-dyn-deny",
                "PHASE_TOOL_RESULT",
                {
                    "tool": "lookup",
                    "arguments": {"query": "forbidden-q"},
                    "result": {"success": True},
                },
            )
            assert dyn_denied.action == POLICY_ACTION_DENY, dyn_denied
            assert "forbidden query" in (dyn_denied.reason or ""), dyn_denied
            dyn_allowed = await evaluator(
                session_id,
                "e-dyn-ok",
                "PHASE_TOOL_RESULT",
                {
                    "tool": "lookup",
                    "arguments": {"query": "safe-q"},
                    "result": {"success": True},
                },
            )
            assert dyn_allowed.action == POLICY_ACTION_ALLOW, dyn_allowed

            # Item 6a: Real CEL ASK -> elicitation -> accept allows, decline denies.
            seen_eids: set[str] = set()
            for resolve_action, expected_policy in (
                ("accept", POLICY_ACTION_ALLOW),
                ("decline", POLICY_ACTION_DENY),
            ):
                sse_ready = asyncio.Event()
                sse_task = asyncio.create_task(
                    _next_elicitation_id(http, session_id, exclude=seen_eids, ready=sse_ready)
                )
                await asyncio.wait_for(sse_ready.wait(), timeout=5.0)
                eval_task = asyncio.create_task(
                    evaluator(
                        session_id,
                        f"e-ask-{resolve_action}",
                        "PHASE_TOOL_CALL",
                        {
                            "hook_event_name": "PreToolUse",
                            "tool_name": "AskTool",
                            "tool_input": {"command": "echo hi"},
                        },
                    )
                )
                try:
                    done, _ = await asyncio.wait(
                        {sse_task, eval_task},
                        timeout=10.0,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    assert sse_task in done, (
                        f"ASK did not emit elicitation; eval_done={eval_task.done()} "
                        f"eval_result={eval_task.result() if eval_task.done() else None}"
                    )
                    eid = sse_task.result()
                finally:
                    if not sse_task.done():
                        sse_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await sse_task
                seen_eids.add(eid)
                card = await http.get(f"/v1/sessions/{session_id}/elicitations/{eid}")
                assert card.status_code == 200
                assert card.json().get("status") == "pending", card.text
                res = await http.post(
                    f"/v1/sessions/{session_id}/elicitations/{eid}/resolve",
                    json={"action": resolve_action},
                )
                assert res.status_code in (200, 202), res.text
                verdict = await asyncio.wait_for(eval_task, timeout=10.0)
                assert verdict.action == expected_policy, (resolve_action, verdict)

            # Item 6b: BrokerApprovalProxy (Codex requestApproval / Claude canUseTool path).
            proxy = BrokerApprovalProxy(http)
            for idx, resolve_action in enumerate(("accept", "decline")):
                eid = f"elicit_codex_contract_{idx}"
                seen_eids.add(eid)
                sse_ready = asyncio.Event()
                sse_task = asyncio.create_task(
                    _next_elicitation_id(
                        http, session_id, exclude=seen_eids - {eid}, ready=sse_ready
                    )
                )
                await asyncio.wait_for(sse_ready.wait(), timeout=5.0)
                appr_task = asyncio.create_task(
                    proxy.request_approval(
                        session_id,
                        eid,
                        f"digest-{idx}",
                        {"kind": "commandExecution", "command": "echo ok", "cwd": "/allowed-cwd"},
                    )
                )
                got_eid = await asyncio.wait_for(sse_task, timeout=10.0)
                assert got_eid == eid
                res = await http.post(
                    f"/v1/sessions/{session_id}/elicitations/{eid}/resolve",
                    json={"action": resolve_action},
                )
                assert res.status_code in (200, 202), res.text
                appr_verdict = await asyncio.wait_for(appr_task, timeout=10.0)
                assert appr_verdict.action == resolve_action

            # Item 6c: Timeout on ASK blocks fail-closed.
            timeout_evaluator = BrokerPolicyEvaluator(http, timeout_s=0.5)
            timed_out = await timeout_evaluator(
                session_id,
                "e-ask-timeout",
                "PHASE_TOOL_CALL",
                {
                    "hook_event_name": "PreToolUse",
                    "tool_name": "AskTool",
                    "tool_input": {"command": "echo slow"},
                },
            )
            assert timed_out.action == POLICY_ACTION_DENY, timed_out

            # Item 3: Visible tool_relay_start_failed error item persists in real broker DB.
            err_resp = await http.post(
                f"/v1/sessions/{session_id}/events",
                json={
                    "type": "external_conversation_item",
                    "data": {
                        "item_type": "error",
                        "item_data": {
                            "source": "execution",
                            "code": "tool_relay_start_failed",
                            "message": (
                                "Omnigent tools are unavailable for this session because the "
                                "local tool relay failed to start."
                            ),
                        },
                    },
                },
            )
            assert err_resp.status_code in (200, 201, 202), err_resp.text
            items = (await http.get(f"/v1/sessions/{session_id}/items")).json()["data"]
            assert any(
                item.get("type") == "error" and item.get("code") == "tool_relay_start_failed"
                for item in items
            ), items
    finally:
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_claude_resume_with_broker_baseline_and_sigkill_mid_tool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real-broker test for Claude resume baseline bug and SIGKILL mid-tool-call recovery.

    1. Stores Claude usage in the real broker, reads back its real ``native_usage_baseline``
       (which omits ``model`` and uses ``cumulative_*`` names), restarts ``omg-harnessd``,
       and confirms the next turn succeeds without ``-32602`` or an invented model.
    2. Restarts the runner (fresh runner opening an existing V2 session with the broker's
       exact ``native_usage_baseline``) and confirms the next turn succeeds.
    3. Sends ``SIGKILL`` to ``omg-harnessd`` in the middle of a tool call (paused on
       ``wait_cancel`` after emitting a Claude ``tool_use`` or Codex ``commandExecution``
       item) with a pending approval card on the real broker, restarts ``omg-harnessd``,
       and verifies the card closed, the dead turn settled with the plain restart message,
       and a brand-new message sent through ``POST /v1/sessions/{id}/events`` succeeds
       without rerunning the killed tool call.
    """
    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    harnessd_entry = _find_harnessd_entry()
    if harnessd_entry is None:
        pytest.skip("Real omg-harnessd bundle not available (set OMG_HARNESSD_ENTRY).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    root = make_short_temp_dir("omg-res-")
    harnessd_root = root / "hd"
    harnessd_root.mkdir(mode=0o700)
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    monkeypatch.setenv("OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state"))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "opencode,claude,codex")

    from omnigent.runner.harnessd import v2_router as _v2_router

    _orig_norm = _v2_router.normalize_v2_harness_id
    monkeypatch.setattr(
        _v2_router,
        "ROUTABLE_V2_HARNESSES",
        _v2_router.ROUTABLE_V2_HARNESSES | {"fake"},
    )
    monkeypatch.setattr(
        _v2_router,
        "normalize_v2_harness_id",
        lambda h: "fake" if h == "fake" else _orig_norm(h),
    )

    broker_proc, base_url, _broker_logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    harnessd = HarnessdProcess(harnessd_root, harnessd_entry=harnessd_entry)
    runner_token = "resume-contract-runner-token"
    runner_id = token_bound_runner_id(runner_token)
    monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
    monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
    monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
    monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(harnessd.socket_path))
    monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(harnessd.token_path))

    async def _boot_runner(
        idle_event: asyncio.Event,
        tool_seen_event: asyncio.Event | None = None,
    ) -> tuple[Any, asyncio.Task[None], asyncio.Event, HarnessdV2Lifecycle]:
        connected = asyncio.Event()

        class _SigDispatcher(RunnerEventDispatcher):
            def ready(self, send: Any) -> None:
                super().ready(send)
                connected.set()

        dispatcher = _SigDispatcher()

        async def _on_applied(
            _sid: str,
            _batch_id: str,
            events: list[dict[str, Any]],
            ack: Any,
        ) -> None:
            if ack.outcome != "applied":
                return
            if any(
                ev.get("type") == "external_session_status"
                and isinstance(ev.get("data"), dict)
                and ev["data"].get("status") == "idle"
                for ev in events
            ):
                idle_event.set()

        dispatcher.register_applied_listener(_on_applied)
        shutdown_event = asyncio.Event()
        app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        app.state.runner_event_dispatcher = dispatcher
        cm = app.router.lifespan_context(app)
        await cm.__aenter__()
        lifecycle: HarnessdV2Lifecycle = app.state.harnessd_v2_lifecycle
        if tool_seen_event is not None:
            lifecycle.client.register_event_listener(
                lambda env: (
                    tool_seen_event.set()
                    if env.event_type == "turn.item"
                    and isinstance(env.event.get("item"), dict)
                    and env.event["item"].get("type") == "tool_use"
                    else None
                )
            )
        t_task = asyncio.create_task(
            serve_tunnel(
                app,
                server_url=base_url,
                runner_id=runner_id,
                runner_version="0.25.0",
                tunnel_token=runner_token,
                event_dispatcher=dispatcher,
                shutdown_event=shutdown_event,
            )
        )
        await asyncio.wait_for(connected.wait(), timeout=10.0)
        return cm, t_task, shutdown_event, lifecycle

    async def _stop_runner(cm: Any, t_task: asyncio.Task[None]) -> None:
        with contextlib.suppress(Exception):
            await cm.__aexit__(None, None, None)
        if not t_task.done():
            t_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t_task

    cm1: Any = None
    t_task1: asyncio.Task[None] | None = None
    cm2: Any = None
    t_task2: asyncio.Task[None] | None = None
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            agents_data = (await http.get("/v1/agents")).json()["data"]
            agent_id = str(
                next(
                    (a["id"] for a in agents_data if a.get("name") == "claude-native-ui"),
                    agents_data[0]["id"],
                )
            )
            sess_resp = await http.post("/v1/sessions", json={"agent_id": agent_id})
            assert sess_resp.status_code in (200, 201), sess_resp.text
            session_id = str(sess_resp.json()["id"])

            await harnessd.start()
            idle1 = asyncio.Event()
            cm1, t_task1, _sd1, lc1 = await _boot_runner(idle1)
            bind_resp = await http.patch(
                f"/v1/sessions/{session_id}", json={"runner_id": runner_id}
            )
            assert bind_resp.status_code == 200, bind_resp.text
            await lc1.runner.open_session(session_id, "fake", str(work_dir))

            turn1_script = {
                "steps": [
                    {
                        "op": "item",
                        "source_id": "claude:r1:assistant:m1:text:0",
                        "item": {"type": "text", "role": "assistant", "text": "turn1-ok"},
                    },
                    {
                        "op": "usage",
                        "model": "claude-haiku-5-5",
                        "input_tokens": 1328,
                        "output_tokens": 21,
                        "cache_read_tokens": 0,
                        "cache_write_tokens": 0,
                        "cost_usd": 0.0001433,
                        "usage_seq": 1,
                        "turn_edge_id": "turn:r1:done",
                    },
                ]
            }
            done1 = await lc1.runner.run_turn(session_id, "r1", json.dumps(turn1_script))
            assert done1.event_type == "turn.done"
            await lc1.bridge.flush()
            await asyncio.wait_for(idle1.wait(), timeout=10.0)

            snap1 = (await http.get(f"/v1/sessions/{session_id}")).json()
            broker_baseline = snap1.get("native_usage_baseline")
            assert isinstance(broker_baseline, dict), snap1
            assert "model" not in broker_baseline, broker_baseline
            assert broker_baseline["cumulative_input_tokens"] == 1328
            assert broker_baseline["cumulative_output_tokens"] == 21
            assert broker_baseline["cumulative_cost_usd"] == pytest.approx(0.0001433)

            # 1. Daemon restart with real broker baseline attached to runner session.
            await lc1.runner.open_session(
                session_id,
                "fake",
                str(work_dir),
                native_usage_baseline=broker_baseline,
            )
            disc = asyncio.Event()
            unreg = lc1.client.register_disconnect_listener(lambda _err: disc.set())
            try:
                await harnessd.stop()
                await asyncio.wait_for(disc.wait(), timeout=5.0)
            finally:
                unreg()
            await harnessd.start()
            assert await lc1.runner.ensure_connected()
            idle1.clear()
            done2 = await lc1.runner.run_turn(
                session_id,
                "r2-after-daemon-restart",
                json.dumps(
                    {
                        "steps": [
                            {
                                "op": "item",
                                "source_id": "claude:r2:assistant:m2:text:0",
                                "item": {
                                    "type": "text",
                                    "role": "assistant",
                                    "text": "after-daemon-restart-ok",
                                },
                            }
                        ]
                    }
                ),
            )
            assert done2.event_type == "turn.done"
            assert done2.event.get("status") == "completed", done2.event
            await lc1.bridge.flush()
            await asyncio.wait_for(idle1.wait(), timeout=10.0)

            # 2. Fresh runner opening the existing V2 session with the exact broker baseline.
            await _stop_runner(cm1, t_task1)
            cm1 = None
            t_task1 = None

            idle2 = asyncio.Event()
            tool_seen = asyncio.Event()
            cm2, t_task2, _sd2, lc2 = await _boot_runner(idle2, tool_seen_event=tool_seen)
            await lc2.runner.open_session(
                session_id,
                "fake",
                str(work_dir),
                native_usage_baseline=broker_baseline,
            )
            idle2.clear()
            done3 = await lc2.runner.run_turn(
                session_id,
                "r3-fresh-runner",
                json.dumps(
                    {
                        "steps": [
                            {
                                "op": "item",
                                "source_id": "claude:r3:assistant:m3:text:0",
                                "item": {
                                    "type": "text",
                                    "role": "assistant",
                                    "text": "fresh-runner-ok",
                                },
                            }
                        ]
                    }
                ),
            )
            assert done3.event_type == "turn.done"
            assert done3.event.get("status") == "completed", done3.event
            await lc2.bridge.flush()
            await asyncio.wait_for(idle2.wait(), timeout=10.0)

            snap_after_resume = (await http.get(f"/v1/sessions/{session_id}")).json()
            assert "" not in (snap_after_resume.get("usage_by_model") or {}), snap_after_resume
            assert "claude-haiku-5-5" in (snap_after_resume.get("usage_by_model") or {})

            # 3. SIGKILL omg-harnessd mid-tool-call (Claude + Codex) with a pending approval
            # card, restart omg-harnessd, and send a brand-new message through
            # POST /v1/sessions/{id}/events on the real broker right after the crash.
            from omnigent.runner.harnessd.errors import DAEMON_RESTARTED_MESSAGE

            applied_statuses: list[tuple[str, dict[str, Any]]] = []
            status_idle_events: dict[str, asyncio.Event] = {}
            status_failed_events: dict[str, asyncio.Event] = {}

            async def _track_applied_status(
                sid: str,
                _batch_id: str,
                events: list[dict[str, Any]],
                ack: Any,
            ) -> None:
                if ack.outcome != "applied":
                    return
                for ev in events:
                    if ev.get("type") != "external_session_status":
                        continue
                    data = ev.get("data")
                    if not isinstance(data, dict):
                        continue
                    applied_statuses.append((sid, data))
                    if data.get("status") == "idle" and sid in status_idle_events:
                        status_idle_events[sid].set()
                    if data.get("status") == "failed" and sid in status_failed_events:
                        status_failed_events[sid].set()

            lc2.bridge.dispatcher.register_applied_listener(_track_applied_status)

            # Route runner reopens triggered by POST /v1/sessions/{id}/events through fake child.
            orig_open_cfg = lc2.runner.open_session_config

            async def _open_fake_cfg(cfg: Any) -> Any:
                import dataclasses

                return await orig_open_cfg(dataclasses.replace(cfg, harness="fake"))

            monkeypatch.setattr(lc2.runner, "open_session_config", _open_fake_cfg)

            codex_agent_id = str(
                next(
                    (a["id"] for a in agents_data if a.get("name") == "codex-native-ui"),
                    agent_id,
                )
            )
            codex_resp = await http.post("/v1/sessions", json={"agent_id": codex_agent_id})
            assert codex_resp.status_code in (200, 201), codex_resp.text
            codex_session_id = str(codex_resp.json()["id"])
            codex_bind = await http.patch(
                f"/v1/sessions/{codex_session_id}", json={"runner_id": runner_id}
            )
            assert codex_bind.status_code == 200, codex_bind.text
            await lc2.runner.open_session(codex_session_id, "fake", str(work_dir))

            cases = [
                (
                    "claude",
                    session_id,
                    "r4-claude-sigkill",
                    "toolu_sigkill_1",
                    {
                        "steps": [
                            {
                                "op": "item",
                                "source_id": (
                                    "claude:r4:assistant:msg_sigkill_1:tool_use:toolu_sigkill_1"
                                ),
                                "item": {
                                    "type": "tool_use",
                                    "role": "assistant",
                                    "tool_use_id": "toolu_sigkill_1",
                                    "name": "Bash",
                                    "input": {
                                        "command": "echo once-only",
                                        "description": "Run once-only command",
                                    },
                                    "item_id": "toolu_sigkill_1",
                                    "message_id": "msg_sigkill_1",
                                },
                            },
                            {"op": "wait_cancel"},
                            {
                                "op": "item",
                                "source_id": "claude:r4:assistant:msg_sigkill_1:text:after",
                                "item": {
                                    "type": "text",
                                    "role": "assistant",
                                    "text": "TOOL-RAN-TWICE",
                                },
                            },
                        ]
                    },
                    {
                        "steps": [
                            {
                                "op": "item",
                                "source_id": "claude:r5:assistant:msg_after_1:text:0",
                                "item": {
                                    "type": "text",
                                    "role": "assistant",
                                    "text": "claude-after-sigkill-ok",
                                },
                            }
                        ]
                    },
                    "claude-after-sigkill-ok",
                    "elicit_sigkill_claude_1",
                ),
                (
                    "codex",
                    codex_session_id,
                    "r4-codex-sigkill",
                    "exec-sigkill-1",
                    {
                        "steps": [
                            {
                                "op": "item",
                                "source_id": "codex:r4:commandExecution:exec-sigkill-1:started",
                                "item": {
                                    "id": "exec-sigkill-1",
                                    "command": "/bin/bash -lc 'echo once-only'",
                                    "commandActions": [
                                        {"command": "echo once-only", "type": "unknown"}
                                    ],
                                    "cwd": str(work_dir),
                                    "durationMs": None,
                                    "exitCode": None,
                                    "processId": "90001",
                                    "source": "unifiedExecStartup",
                                    "status": "inProgress",
                                    "type": "commandExecution",
                                },
                            },
                            {"op": "wait_cancel"},
                            {
                                "op": "item",
                                "source_id": "codex:r4:assistant:msg_after:text:0",
                                "item": {
                                    "type": "text",
                                    "role": "assistant",
                                    "text": "TOOL-RAN-TWICE",
                                },
                            },
                        ]
                    },
                    {
                        "steps": [
                            {
                                "op": "item",
                                "source_id": "codex:r5:assistant:msg_after_1:text:0",
                                "item": {
                                    "type": "text",
                                    "role": "assistant",
                                    "text": "codex-after-sigkill-ok",
                                },
                            }
                        ]
                    },
                    "codex-after-sigkill-ok",
                    "elicit_sigkill_codex_1",
                ),
            ]

            for (
                label,
                case_sid,
                dead_turn_id,
                call_id,
                mid_tool_script,
                followup_script,
                expected_text,
                elicit_id,
            ) in cases:
                item_seen = asyncio.Event()
                status_failed_events[case_sid] = asyncio.Event()
                status_idle_events[case_sid] = asyncio.Event()

                def _on_item(
                    env: Any,
                    _sid: str = case_sid,
                    _ev: asyncio.Event = item_seen,
                ) -> None:
                    if env.session_id == _sid and env.event_type == "turn.item":
                        _ev.set()

                unreg_item = lc2.client.register_event_listener(_on_item)
                disc_case = asyncio.Event()

                def _on_disc(_err: Any, _ev: asyncio.Event = disc_case) -> None:
                    _ev.set()

                unreg_disc = lc2.client.register_disconnect_listener(_on_disc)

                # Open a real pending approval card on omnigentd for this dead turn
                # and wait via SSE (no sleep) until the broker parks it.
                from omnigent.runner.harnessd.protocol import ApprovalRequestPayload

                sse_ready = asyncio.Event()
                card_parked = asyncio.Event()

                async def _watch_card_parked(
                    _sid: str = case_sid,
                    _eid: str = elicit_id,
                    _ready: asyncio.Event = sse_ready,
                    _parked: asyncio.Event = card_parked,
                ) -> None:
                    async with http.stream("GET", f"/v1/sessions/{_sid}/stream") as stream:
                        assert stream.status_code == 200
                        _ready.set()
                        async for line in stream.aiter_lines():
                            if not line.startswith("data:"):
                                continue
                            raw = line[5:].strip()
                            if not raw:
                                continue
                            try:
                                ev = json.loads(raw)
                            except ValueError:
                                continue
                            if not isinstance(ev, dict):
                                continue
                            data = ev.get("data")
                            seen_eid = ev.get("elicitation_id") or (
                                data.get("elicitation_id") if isinstance(data, dict) else None
                            )
                            if seen_eid == _eid:
                                _parked.set()
                                return

                sse_task = asyncio.create_task(_watch_card_parked())
                await asyncio.wait_for(sse_ready.wait(), timeout=5.0)
                lc2.bridge._dispatch_approval_request(
                    case_sid,
                    ApprovalRequestPayload(
                        elicitation_id=elicit_id,
                        request_digest=f"digest-{elicit_id}",
                        params={"tool_name": "Bash", "command": "echo once-only"},
                        turn_id=dead_turn_id,
                    ),
                    seq=None,
                )
                try:
                    await asyncio.wait_for(card_parked.wait(), timeout=5.0)
                finally:
                    if not sse_task.done():
                        sse_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await sse_task

                turn_task = asyncio.create_task(
                    lc2.runner.run_turn(
                        case_sid,
                        dead_turn_id,
                        json.dumps(mid_tool_script),
                        idempotency_key=f"sigkill-idem-{label}",
                    )
                )
                try:
                    await asyncio.wait_for(item_seen.wait(), timeout=10.0)
                    os.kill(harnessd.pid, signal.SIGKILL)
                    await asyncio.wait_for(disc_case.wait(), timeout=5.0)
                finally:
                    unreg_disc()
                    unreg_item()
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(turn_task, timeout=5.0)

                # Verify the dead turn settled as failed with the plain restart message
                # and the pending approval card closed on the real broker.
                await asyncio.wait_for(status_failed_events[case_sid].wait(), timeout=10.0)
                failed_for_case = [
                    data
                    for s, data in applied_statuses
                    if s == case_sid and data.get("status") == "failed"
                ]
                assert failed_for_case, f"{label}: broker did not receive failed status"
                assert failed_for_case[-1].get("error", {}).get("message") == (
                    DAEMON_RESTARTED_MESSAGE
                ), failed_for_case[-1]
                assert "Request failed on the runner" not in json.dumps(failed_for_case[-1])

                card_after = await http.get(f"/v1/sessions/{case_sid}/elicitations/{elicit_id}")
                assert card_after.status_code == 200, card_after.text
                assert card_after.json().get("status") == "resolved", card_after.text

                # Restart omg-harnessd and send a BRAND-NEW message through
                # POST /v1/sessions/{id}/events on the real broker (NO old idempotency_key).
                await harnessd.stop()
                await harnessd.start()
                assert await lc2.runner.ensure_connected()

                status_idle_events[case_sid].clear()
                new_msg_resp = await http.post(
                    f"/v1/sessions/{case_sid}/events",
                    json={
                        "type": "message",
                        "data": {
                            "role": "user",
                            "content": [
                                {"type": "input_text", "text": json.dumps(followup_script)}
                            ],
                        },
                    },
                )
                assert new_msg_resp.status_code in (200, 201, 202), (
                    f"{label}: brand-new message after SIGKILL failed: "
                    f"{new_msg_resp.status_code} {new_msg_resp.text}"
                )
                await asyncio.wait_for(status_idle_events[case_sid].wait(), timeout=15.0)
                await lc2.bridge.flush()

                items = (await http.get(f"/v1/sessions/{case_sid}/items")).json()["data"]
                raw_items = json.dumps(items)
                assert expected_text in raw_items, (label, raw_items)
                assert "TOOL-RAN-TWICE" not in raw_items, (label, raw_items)
                sigkill_calls = [
                    it
                    for it in items
                    if it.get("type") == "function_call" and it.get("call_id") == call_id
                ]
                assert len(sigkill_calls) <= 1, (label, sigkill_calls)
                if label == "claude":
                    assert "after-daemon-restart-ok" in raw_items
                    assert "fresh-runner-ok" in raw_items
    finally:
        if cm2 is not None and t_task2 is not None:
            await _stop_runner(cm2, t_task2)
        if cm1 is not None and t_task1 is not None:
            await _stop_runner(cm1, t_task1)
        with contextlib.suppress(Exception):
            await harnessd.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_multi_model_usage_exact_and_property() -> None:
    """Verify real omnigentd stores exact per-model and session-wide usage totals.

    Covers:
    1. Exact real-run Claude numbers (Haiku helper + Opus main where Opus uncached
       input=8 < cache_read=97780) stored accurately in real broker ``usage_by_model``
       and ``native_usage_baseline`` (no ``cache_read=8`` clamp, no lost Opus tokens).
    2. Codex/ACP session-scope model switch never double-counts or goes backwards.
    3. Bounded deterministic property test over random sequences of models, turns,
       replays/retries, and runner restarts seeded from broker ``usage_by_model``:
       broker ``usage_by_model`` matches exact harness totals per model and in sum.
    """
    from omnigent.runner.harnessd.bridge import (
        SessionUsageAccumulator,
        translate_session_events,
    )
    from omnigent.runner.harnessd.protocol import SessionEventEnvelope

    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    root = make_short_temp_dir("omg-usg-")
    broker_proc, base_url, _logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            agents_data = (await http.get("/v1/agents")).json()["data"]
            agent_id = str(
                next(
                    (a["id"] for a in agents_data if a.get("name") == "claude-native-ui"),
                    agents_data[0]["id"],
                )
            )

            async def _new_session() -> str:
                resp = await http.post("/v1/sessions", json={"agent_id": agent_id})
                assert resp.status_code in (200, 201), resp.text
                return str(resp.json()["id"])

            async def _post_usage(sid: str, payload: dict[str, Any]) -> None:
                resp = await http.post(f"/v1/sessions/{sid}/events", json=payload)
                assert resp.status_code in (200, 201, 202), resp.text

            # 1. Exact Claude real-run reproduction (Haiku helper + Opus main).
            claude_sid = await _new_session()
            acc = SessionUsageAccumulator()
            claude_events = [
                {
                    "type": "usage.report",
                    "usage_seq": 1,
                    "model": "claude-haiku-test",
                    "input_tokens": 1266,
                    "output_tokens": 220,
                    "cache_read_tokens": 0,
                    "cache_write_tokens": 0,
                    "cost_usd": 0.0002366,
                    "cumulative": True,
                    "input_includes_cache_read": False,
                    "usage_scope": "per_model",
                    "turn_edge_id": "turn:t1:done",
                },
                {
                    "type": "usage.report",
                    "usage_seq": 1,
                    "model": "claude-opus-test",
                    "input_tokens": 8,
                    "output_tokens": 197,
                    "cache_read_tokens": 97780,
                    "cache_write_tokens": 20684,
                    "cost_usd": 0.189,
                    "cumulative": True,
                    "input_includes_cache_read": False,
                    "usage_scope": "per_model",
                    "turn_edge_id": "turn:t1:done",
                },
            ]
            for seq, ev in enumerate(claude_events, start=1):
                for out in translate_session_events(
                    SessionEventEnvelope(claude_sid, seq, 1000 + seq, ev),
                    harness="claude",
                    usage_accumulator=acc,
                ):
                    await _post_usage(claude_sid, out)
            # Duplicate replay must emit nothing / change nothing.
            for seq, ev in enumerate(claude_events, start=10):
                replayed = translate_session_events(
                    SessionEventEnvelope(claude_sid, seq, 2000 + seq, ev),
                    harness="claude",
                    usage_accumulator=acc,
                )
                assert replayed == [], replayed

            claude_snap = (await http.get(f"/v1/sessions/{claude_sid}")).json()
            by_model = claude_snap["usage_by_model"]
            assert by_model["claude-haiku-test"]["input_tokens"] == 1266
            assert by_model["claude-haiku-test"]["output_tokens"] == 220
            assert by_model["claude-haiku-test"]["cache_read_input_tokens"] == 0
            assert by_model["claude-haiku-test"]["cache_creation_input_tokens"] == 0
            assert by_model["claude-haiku-test"]["total_cost_usd"] == pytest.approx(0.0002366)

            assert by_model["claude-opus-test"]["input_tokens"] == 8
            assert by_model["claude-opus-test"]["output_tokens"] == 197
            assert by_model["claude-opus-test"]["cache_read_input_tokens"] == 97780
            assert by_model["claude-opus-test"]["cache_creation_input_tokens"] == 20684
            assert by_model["claude-opus-test"]["total_cost_usd"] == pytest.approx(0.189)

            baseline = claude_snap["native_usage_baseline"]
            assert baseline["cumulative_input_tokens"] == 1266 + 8 + 97780
            assert baseline["cumulative_cache_read_input_tokens"] == 97780
            assert baseline["cumulative_output_tokens"] == 417
            assert baseline["cumulative_cost_usd"] == pytest.approx(0.1892366)

            # 2. Codex/ACP session-scope model switch never double-counts.
            codex_sid = await _new_session()
            codex_acc = SessionUsageAccumulator()
            codex_events = [
                {
                    "type": "usage.report",
                    "usage_seq": 1,
                    "model": "gpt-alpha",
                    "input_tokens": 100,
                    "output_tokens": 20,
                    "cache_read_tokens": 30,
                    "cache_write_tokens": 0,
                    "cost_usd": 0.0,
                    "cumulative": True,
                    "input_includes_cache_read": True,
                    "usage_scope": "session",
                },
                {
                    "type": "usage.report",
                    "usage_seq": 2,
                    "model": "gpt-beta",
                    "input_tokens": 260,
                    "output_tokens": 55,
                    "cache_read_tokens": 110,
                    "cache_write_tokens": 0,
                    "cost_usd": 0.0,
                    "cumulative": True,
                    "input_includes_cache_read": True,
                    "usage_scope": "session",
                },
                # Regressive replay from turn 1 must be ignored.
                {
                    "type": "usage.report",
                    "usage_seq": 1,
                    "model": "gpt-alpha",
                    "input_tokens": 100,
                    "output_tokens": 20,
                    "cache_read_tokens": 30,
                    "cache_write_tokens": 0,
                    "cost_usd": 0.0,
                    "cumulative": True,
                    "input_includes_cache_read": True,
                    "usage_scope": "session",
                },
            ]
            for seq, ev in enumerate(codex_events, start=1):
                for out in translate_session_events(
                    SessionEventEnvelope(codex_sid, seq, 3000 + seq, ev),
                    harness="codex",
                    usage_accumulator=codex_acc,
                ):
                    await _post_usage(codex_sid, out)

            codex_by_model = (await http.get(f"/v1/sessions/{codex_sid}")).json()["usage_by_model"]
            assert codex_by_model["gpt-alpha"]["input_tokens"] == 70
            assert codex_by_model["gpt-alpha"]["cache_read_input_tokens"] == 30
            assert codex_by_model["gpt-alpha"]["output_tokens"] == 20
            assert codex_by_model["gpt-beta"]["input_tokens"] == 80
            assert codex_by_model["gpt-beta"]["cache_read_input_tokens"] == 80
            assert codex_by_model["gpt-beta"]["output_tokens"] == 35
            assert (
                sum(
                    b["input_tokens"] + b["cache_read_input_tokens"]
                    for b in codex_by_model.values()
                )
                == 260
            )
            assert sum(b["output_tokens"] for b in codex_by_model.values()) == 55

            # 3. Bounded deterministic property test through real omnigentd.
            rng = random.Random(20261222)
            models = ("claude-haiku-p", "claude-sonnet-p", "claude-opus-p")
            for case_idx in range(4):
                sid = await _new_session()
                truth: dict[str, dict[str, Any]] = {
                    m: {"in": 0, "out": 0, "cr": 0, "cc": 0, "cost": 0.0} for m in models
                }
                history: list[dict[str, Any]] = []
                prop_acc = SessionUsageAccumulator()
                seq = 0
                for step_idx in range(18):
                    roll = rng.random()
                    if history and roll < 0.25:
                        # Retry/replay a prior report verbatim (must never double-count).
                        ev = dict(rng.choice(history))
                    elif roll < 0.40:
                        # Restart runner accumulator seeded from real broker usage_by_model.
                        snap = (await http.get(f"/v1/sessions/{sid}")).json()
                        prop_acc = SessionUsageAccumulator()
                        prop_acc.seed_model_usage(snap.get("usage_by_model") or {})
                        continue
                    else:
                        model = rng.choice(models)
                        d_in = rng.randint(0, 200)
                        d_out = rng.randint(0, 300)
                        d_cr = rng.randint(0, 5000)
                        d_cc = rng.randint(0, 1500)
                        d_cost = round(rng.uniform(0.0001, 0.05), 6)
                        bucket = truth[model]
                        bucket["in"] += d_in
                        bucket["out"] += d_out
                        bucket["cr"] += d_cr
                        bucket["cc"] += d_cc
                        bucket["cost"] += d_cost
                        ev = {
                            "type": "usage.report",
                            "usage_seq": step_idx + 1,
                            "model": model,
                            "input_tokens": bucket["in"],
                            "output_tokens": bucket["out"],
                            "cache_read_tokens": bucket["cr"],
                            "cache_write_tokens": bucket["cc"],
                            "cost_usd": bucket["cost"],
                            "cumulative": True,
                            "input_includes_cache_read": False,
                            "usage_scope": "per_model",
                            "turn_edge_id": f"turn:case{case_idx}-t{step_idx}:done",
                        }
                        history.append(ev)
                    seq += 1
                    for out in translate_session_events(
                        SessionEventEnvelope(sid, seq, 4000 + seq, ev),
                        harness="claude",
                        usage_accumulator=prop_acc,
                    ):
                        await _post_usage(sid, out)

                stored = (await http.get(f"/v1/sessions/{sid}")).json()["usage_by_model"] or {}
                for model, expected in truth.items():
                    if expected["in"] == 0 and expected["out"] == 0 and expected["cost"] == 0.0:
                        continue
                    got = stored[model]
                    assert got["input_tokens"] == expected["in"], (case_idx, model, got, expected)
                    assert got["output_tokens"] == expected["out"], (
                        case_idx,
                        model,
                        got,
                        expected,
                    )
                    assert got["cache_read_input_tokens"] == expected["cr"], (
                        case_idx,
                        model,
                        got,
                        expected,
                    )
                    assert got["cache_creation_input_tokens"] == expected["cc"], (
                        case_idx,
                        model,
                        got,
                        expected,
                    )
                    assert got["total_cost_usd"] == pytest.approx(expected["cost"], abs=1e-9), (
                        case_idx,
                        model,
                        got,
                        expected,
                    )
                assert sum(b["input_tokens"] for b in stored.values()) == sum(
                    v["in"] for v in truth.values()
                )
                assert sum(b["output_tokens"] for b in stored.values()) == sum(
                    v["out"] for v in truth.values()
                )
                assert sum(b["cache_read_input_tokens"] for b in stored.values()) == sum(
                    v["cr"] for v in truth.values()
                )
                assert sum(b["cache_creation_input_tokens"] for b in stored.values()) == sum(
                    v["cc"] for v in truth.values()
                )
                assert sum(b["total_cost_usd"] for b in stored.values()) == pytest.approx(
                    sum(v["cost"] for v in truth.values()),
                    abs=1e-8,
                )
    finally:
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_patch_before_first_message_persists_and_launches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bug: PATCH model_override before first message on V2 returns 503 and loses the pick."""
    from omnigent.runner.identity import RUNNER_TUNNEL_TOKEN_HEADER
    from tests.runner.harnessd._fake_daemon import FakeHarnessdServer

    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    root = make_short_temp_dir("omg-ctrl-")
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    claude_dir = root / "claude-cfg"
    claude_dir.mkdir(mode=0o700)
    codex_dir = root / "codex-cfg"
    codex_dir.mkdir(mode=0o700)
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex")
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state"))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_dir))
    monkeypatch.setenv("CODEX_HOME", str(codex_dir))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)

    broker_proc, base_url, _logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    fake_daemon = FakeHarnessdServer(
        capabilities=(
            "structured-harness-v1",
            "event-ack-v2",
            "harness-v2:claude",
            "harness-v2:codex",
        )
    )

    codex_turn_started = asyncio.Event()

    async def _complete_turn(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        tid = str(params["turn_id"])
        if sid == codex_sid_holder[0]:
            codex_turn_started.set()
        await fake_daemon.emit_session_event(
            sid,
            1,
            {"type": "turn.done", "turn_id": tid, "status": "completed"},
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

    codex_sid_holder = [""]
    fake_daemon.custom_handlers["turn.start"] = _complete_turn
    await fake_daemon.start()

    tunnel_connected = asyncio.Event()

    class _SignalingDispatcher(RunnerEventDispatcher):
        def ready(self, send: Any) -> None:
            super().ready(send)
            tunnel_connected.set()

    dispatcher = _SignalingDispatcher()
    shutdown_event = asyncio.Event()
    tunnel_task: asyncio.Task[None] | None = None
    lifespan_cm: Any = None
    try:
        runner_token = "controls-contract-token"
        runner_id = token_bound_runner_id(runner_token)
        monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
        monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
        monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
        monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(fake_daemon.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(fake_daemon.token_path))

        runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        runner_app.state.runner_event_dispatcher = dispatcher
        lifespan_cm = runner_app.router.lifespan_context(runner_app)
        await lifespan_cm.__aenter__()
        tunnel_task = asyncio.create_task(
            serve_tunnel(
                runner_app,
                server_url=base_url,
                runner_id=runner_id,
                runner_version="0.25.0",
                tunnel_token=runner_token,
                event_dispatcher=dispatcher,
                shutdown_event=shutdown_event,
            )
        )
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            await asyncio.wait_for(tunnel_connected.wait(), timeout=10.0)
            agents = (await http.get("/v1/agents")).json()["data"]
            claude_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "claude-native-ui")
            )
            codex_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "codex-native-ui")
            )
            pin_headers = {RUNNER_TUNNEL_TOKEN_HEADER: runner_token}

            # 1. Claude: PATCH model_override before first message returns 200,
            #    broker stores it, and the launched harness receives it.
            c_resp = await http.post("/v1/sessions", json={"agent_id": claude_agent_id})
            assert c_resp.status_code in (200, 201), c_resp.text
            claude_sid = str(c_resp.json()["id"])
            c_bind = await http.patch(
                f"/v1/sessions/{claude_sid}",
                json={"runner_id": runner_id},
            )
            assert c_bind.status_code == 200, c_bind.text
            c_pin = await http.post(
                f"/v1/sessions/{claude_sid}/runner-adapter",
                json={"adapter": "v2"},
                headers=pin_headers,
            )
            assert c_pin.status_code in (200, 201, 204), c_pin.text

            patch_c = await http.patch(
                f"/v1/sessions/{claude_sid}",
                json={"model_override": "claude-picked-before-open"},
            )
            assert patch_c.status_code == 200, patch_c.text
            stored_c = (await http.get(f"/v1/sessions/{claude_sid}")).json()
            assert stored_c["model_override"] == "claude-picked-before-open", stored_c
            assert not any(m == "session.set_model" for m, _ in fake_daemon.received_calls)

            claude_opened = asyncio.Event()
            codex_opened = asyncio.Event()
            claude_ext_id = "00000000-0000-4000-8000-00000000c1a0"
            codex_ext_id = "00000000-0000-4000-8000-00000000c0d3"
            orig_open = fake_daemon.custom_handlers.get("session.open")

            async def _track_open(
                method: str,
                params: dict[str, Any],
                writer: asyncio.StreamWriter,
            ) -> dict[str, Any]:
                if orig_open is not None:
                    result = await orig_open(method, params, writer)
                else:
                    sid = str(params["session_id"])
                    ext_id = (
                        claude_ext_id
                        if sid == claude_sid
                        else codex_ext_id
                        if sid == codex_sid
                        else f"ext-{sid}"
                    )
                    result = {
                        "session_id": sid,
                        "external_session_id": ext_id,
                        "reattached": False,
                        "fresh_owed": False,
                        "ack_floor": 0,
                        "latest_seq": 0,
                        "process_loss_count": 0,
                        "child_pid": 1,
                    }
                if params.get("session_id") == claude_sid:
                    claude_opened.set()
                if params.get("session_id") == codex_sid:
                    codex_opened.set()
                return result

            codex_sid = ""
            fake_daemon.custom_handlers["session.open"] = _track_open

            t_c = await http.post(
                f"/v1/sessions/{claude_sid}/events",
                json={
                    "type": "message",
                    "data": {
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello claude"}],
                    },
                },
            )
            assert t_c.status_code in (200, 201, 202), t_c.text
            await asyncio.wait_for(claude_opened.wait(), timeout=15.0)

            claude_opens = [
                p
                for m, p in fake_daemon.received_calls
                if m == "session.open" and p.get("session_id") == claude_sid
            ]
            assert claude_opens, fake_daemon.received_calls
            assert claude_opens[-1].get("model") == "claude-picked-before-open"

            # 2. Codex: PATCH set, reset to default (null), and re-pick before first message.
            x_resp = await http.post("/v1/sessions", json={"agent_id": codex_agent_id})
            assert x_resp.status_code in (200, 201), x_resp.text
            codex_sid = str(x_resp.json()["id"])
            codex_sid_holder[0] = codex_sid
            x_bind = await http.patch(
                f"/v1/sessions/{codex_sid}",
                json={"runner_id": runner_id},
            )
            assert x_bind.status_code == 200, x_bind.text
            x_pin = await http.post(
                f"/v1/sessions/{codex_sid}/runner-adapter",
                json={"adapter": "v2"},
                headers=pin_headers,
            )
            assert x_pin.status_code in (200, 201, 204), x_pin.text

            patch_x1 = await http.patch(
                f"/v1/sessions/{codex_sid}",
                json={
                    "model_override": "codex-initial-pick",
                    "reasoning_effort": "high",
                },
            )
            assert patch_x1.status_code == 200, patch_x1.text
            stored_x1 = (await http.get(f"/v1/sessions/{codex_sid}")).json()
            assert stored_x1["model_override"] == "codex-initial-pick", stored_x1
            assert stored_x1["reasoning_effort"] == "high", stored_x1

            patch_x_reset = await http.patch(
                f"/v1/sessions/{codex_sid}",
                json={"model_override": "default", "reasoning_effort": "default"},
            )
            assert patch_x_reset.status_code == 200, patch_x_reset.text
            stored_x_reset = (await http.get(f"/v1/sessions/{codex_sid}")).json()
            assert stored_x_reset.get("model_override") is None, stored_x_reset
            assert stored_x_reset.get("reasoning_effort") is None, stored_x_reset

            patch_x2 = await http.patch(
                f"/v1/sessions/{codex_sid}",
                json={
                    "model_override": "codex-final-pick",
                    "reasoning_effort": "medium",
                },
            )
            assert patch_x2.status_code == 200, patch_x2.text

            t_x = await http.post(
                f"/v1/sessions/{codex_sid}/events",
                json={
                    "type": "message",
                    "data": {
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello codex"}],
                    },
                },
            )
            assert t_x.status_code in (200, 201, 202), t_x.text
            await asyncio.wait_for(codex_opened.wait(), timeout=15.0)

            codex_opens = [
                p
                for m, p in fake_daemon.received_calls
                if m == "session.open" and p.get("session_id") == codex_sid
            ]
            assert codex_opens, fake_daemon.received_calls
            assert codex_opens[-1].get("model") == "codex-final-pick"
            assert codex_opens[-1].get("reasoning_effort") == "medium"

            # 3. Bug: V2 never persisted external_session_id to the broker, so rollback to V1
            #    or losing harnessd's state dir dropped conversation history.
            #    Wait until turn.start arrives so session.open has definitely returned and
            #    scheduled the external_session_id PATCH before flushing.
            await asyncio.wait_for(codex_turn_started.wait(), timeout=15.0)
            await runner_app.state.harnessd_v2_lifecycle.bridge.flush()
            stored_c_after = (await http.get(f"/v1/sessions/{claude_sid}")).json()
            stored_x_after = (await http.get(f"/v1/sessions/{codex_sid}")).json()
            assert stored_c_after.get("external_session_id") == claude_ext_id, stored_c_after
            assert stored_x_after.get("external_session_id") == codex_ext_id, stored_x_after

            # 4. Restart with a fresh runner and an empty harnessd state dir: both sessions
            #    must pass the broker's stored external_session_id to session.open.
            shutdown_event.set()
            if tunnel_task is not None:
                tunnel_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await tunnel_task
                tunnel_task = None
            await lifespan_cm.__aexit__(None, None, None)
            lifespan_cm = None
            for worker in list(dispatcher._workers):
                worker.cancel()
            if dispatcher._workers:
                await asyncio.gather(*dispatcher._workers, return_exceptions=True)
            await fake_daemon.stop()

            fresh_daemon = FakeHarnessdServer(
                capabilities=(
                    "structured-harness-v1",
                    "event-ack-v2",
                    "harness-v2:claude",
                    "harness-v2:codex",
                )
            )
            claude_reopened = asyncio.Event()
            codex_reopened = asyncio.Event()

            async def _track_reopen(
                _method: str,
                params: dict[str, Any],
                _writer: asyncio.StreamWriter,
            ) -> dict[str, Any]:
                sid = str(params["session_id"])
                if sid == claude_sid:
                    claude_reopened.set()
                if sid == codex_sid:
                    codex_reopened.set()
                return {
                    "session_id": sid,
                    "external_session_id": params.get("external_session_id"),
                    "reattached": False,
                    "fresh_owed": False,
                    "ack_floor": 0,
                    "latest_seq": 0,
                    "process_loss_count": 0,
                    "child_pid": 2,
                }

            fresh_daemon.custom_handlers["session.open"] = _track_reopen
            fresh_daemon.custom_handlers["turn.start"] = _complete_turn
            await fresh_daemon.start()

            tunnel_connected2 = asyncio.Event()

            class _SignalingDispatcher2(RunnerEventDispatcher):
                def ready(self, send: Any) -> None:
                    super().ready(send)
                    tunnel_connected2.set()

            dispatcher2 = _SignalingDispatcher2()
            shutdown_event2 = asyncio.Event()
            tunnel_task2: asyncio.Task[None] | None = None
            lifespan_cm2: Any = None
            try:
                monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data-fresh"))
                monkeypatch.setenv(
                    "OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state-fresh")
                )
                monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(fresh_daemon.socket_path))
                monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(fresh_daemon.token_path))

                runner_app2 = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
                runner_app2.state.runner_event_dispatcher = dispatcher2
                lifespan_cm2 = runner_app2.router.lifespan_context(runner_app2)
                await lifespan_cm2.__aenter__()
                tunnel_task2 = asyncio.create_task(
                    serve_tunnel(
                        runner_app2,
                        server_url=base_url,
                        runner_id=runner_id,
                        runner_version="0.25.0",
                        tunnel_token=runner_token,
                        event_dispatcher=dispatcher2,
                        shutdown_event=shutdown_event2,
                    )
                )
                await asyncio.wait_for(tunnel_connected2.wait(), timeout=10.0)

                t_c2 = await http.post(
                    f"/v1/sessions/{claude_sid}/events",
                    json={
                        "type": "message",
                        "data": {
                            "role": "user",
                            "content": [{"type": "input_text", "text": "resume claude"}],
                        },
                    },
                )
                assert t_c2.status_code in (200, 201, 202), t_c2.text
                await asyncio.wait_for(claude_reopened.wait(), timeout=15.0)

                t_x2 = await http.post(
                    f"/v1/sessions/{codex_sid}/events",
                    json={
                        "type": "message",
                        "data": {
                            "role": "user",
                            "content": [{"type": "input_text", "text": "resume codex"}],
                        },
                    },
                )
                assert t_x2.status_code in (200, 201, 202), t_x2.text
                await asyncio.wait_for(codex_reopened.wait(), timeout=15.0)

                claude_reopens = [
                    p
                    for m, p in fresh_daemon.received_calls
                    if m == "session.open" and p.get("session_id") == claude_sid
                ]
                codex_reopens = [
                    p
                    for m, p in fresh_daemon.received_calls
                    if m == "session.open" and p.get("session_id") == codex_sid
                ]
                assert claude_reopens and claude_reopens[-1].get("external_session_id") == (
                    claude_ext_id
                ), claude_reopens
                assert codex_reopens and codex_reopens[-1].get("external_session_id") == (
                    codex_ext_id
                ), codex_reopens
            finally:
                shutdown_event2.set()
                if tunnel_task2 is not None:
                    tunnel_task2.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await tunnel_task2
                if lifespan_cm2 is not None:
                    with contextlib.suppress(Exception):
                        await lifespan_cm2.__aexit__(None, None, None)
                for worker in list(dispatcher2._workers):
                    worker.cancel()
                if dispatcher2._workers:
                    await asyncio.gather(*dispatcher2._workers, return_exceptions=True)
                await fresh_daemon.stop()
    finally:
        shutdown_event.set()
        if tunnel_task is not None:
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
        for worker in list(dispatcher._workers):
            worker.cancel()
        if dispatcher._workers:
            await asyncio.gather(*dispatcher._workers, return_exceptions=True)
        await fake_daemon.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_four_signal_bugs_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Assert what the real omnigentd broker stores for all four signal bugs."""
    from tests.runner.harnessd._fake_daemon import FakeHarnessdServer

    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    root = make_short_temp_dir("omg-sig2-")
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex")
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state"))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)

    broker_proc, base_url, _broker_logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    fake_daemon = FakeHarnessdServer(
        capabilities=(
            "structured-harness-v1",
            "event-ack-v2",
            "harness-v2:claude",
            "harness-v2:codex",
        )
    )
    await fake_daemon.start()
    tunnel_connected = asyncio.Event()
    idle_event = asyncio.Event()

    class _SignalDispatcher(RunnerEventDispatcher):
        def ready(self, send: Any) -> None:
            super().ready(send)
            tunnel_connected.set()

    dispatcher = _SignalDispatcher()

    async def _on_ack(
        _sid: str,
        _batch_id: str,
        events: list[dict[str, Any]],
        ack: Any,
    ) -> None:
        if ack.outcome == "applied" and any(
            ev.get("type") == "external_session_status"
            and isinstance(ev.get("data"), dict)
            and ev["data"].get("status") == "idle"
            for ev in events
        ):
            idle_event.set()

    dispatcher.register_applied_listener(_on_ack)
    shutdown_event = asyncio.Event()
    tunnel_task: asyncio.Task[None] | None = None
    lifespan_cm: Any = None
    try:
        runner_token = "signals2-contract-token"
        runner_id = token_bound_runner_id(runner_token)
        monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
        monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
        monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
        monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(fake_daemon.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(fake_daemon.token_path))

        runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        runner_app.state.runner_event_dispatcher = dispatcher
        lifespan_cm = runner_app.router.lifespan_context(runner_app)
        await lifespan_cm.__aenter__()
        tunnel_task = asyncio.create_task(
            serve_tunnel(
                runner_app,
                server_url=base_url,
                runner_id=runner_id,
                runner_version="0.25.0",
                tunnel_token=runner_token,
                event_dispatcher=dispatcher,
                shutdown_event=shutdown_event,
            )
        )
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            await asyncio.wait_for(tunnel_connected.wait(), timeout=15.0)
            agents = (await http.get("/v1/agents")).json()["data"]
            claude_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "claude-native-ui")
            )
            codex_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "codex-native-ui")
            )
            codex_resp = await http.post("/v1/sessions", json={"agent_id": codex_agent_id})
            assert codex_resp.status_code in (200, 201), codex_resp.text
            codex_sid = str(codex_resp.json()["id"])
            claude_resp = await http.post("/v1/sessions", json={"agent_id": claude_agent_id})
            assert claude_resp.status_code in (200, 201), claude_resp.text
            claude_sid = str(claude_resp.json()["id"])
            for sid in (codex_sid, claude_sid):
                bind = await http.patch(f"/v1/sessions/{sid}", json={"runner_id": runner_id})
                assert bind.status_code == 200, bind.text

            bridge = runner_app.state.harnessd_v2_runner.bridge
            await bridge.open_session(codex_sid, "codex", str(work_dir))
            await bridge.open_session(claude_sid, "claude", str(work_dir))

            # Bug 1: Codex-initiated compaction turn starts and settles in real broker.
            cmp_turn = "01a29d6b-0000-7000-8000-000000000099"
            await fake_daemon.emit_session_event(
                codex_sid,
                1,
                {"type": "compaction.status", "status": "in_progress", "model": "gpt-test"},
            )
            await fake_daemon.emit_session_event(
                codex_sid,
                2,
                {"type": "turn.status", "turn_id": cmp_turn, "status": "running"},
            )
            await fake_daemon.emit_session_event(
                codex_sid,
                3,
                {"type": "compaction.status", "status": "completed", "model": "gpt-test"},
            )
            await fake_daemon.emit_session_event(
                codex_sid,
                4,
                {
                    "type": "turn.done",
                    "turn_id": cmp_turn,
                    "status": "completed",
                    "turn_edge_id": f"turn:{cmp_turn}:done",
                },
            )
            # Bug 2: Codex sub-agent starts (v1 collabAgentToolCall + v2 subAgentActivity).
            await fake_daemon.emit_session_event(
                codex_sid,
                5,
                {
                    "type": "subagent.started",
                    "harness": "codex",
                    "subagent_id": "01a29d72-0000-7000-8000-000000000011",
                    "parent_thread_id": "thr_parent_sig2",
                    "tool_call_id": "call_spawn_v1",
                    "prompt": "v1 child task",
                    "turn_id": "t_sig2",
                },
            )
            await fake_daemon.emit_session_event(
                codex_sid,
                6,
                {
                    "type": "subagent.started",
                    "harness": "codex",
                    "subagent_id": "01a29d73-0000-7000-8000-000000000022",
                    "parent_thread_id": "thr_parent_sig2",
                    "tool_call_id": "call_spawn_v2",
                    "agent_nickname": "scout",
                    "turn_id": "t_sig2",
                },
            )
            # Bug 3: Claude single completed compaction item carries summary and token_count.
            await fake_daemon.emit_session_event(
                claude_sid,
                1,
                {"type": "compaction.status", "status": "in_progress", "trigger": "manual"},
            )
            await fake_daemon.emit_session_event(
                claude_sid,
                2,
                {
                    "type": "compaction.status",
                    "status": "completed",
                    "summary": "<summary>One real summary</summary>",
                    "token_count": 1800,
                    "trigger": "manual",
                    "model": "claude-sonnet-4-5",
                },
            )
            # Bug 4: Claude TaskCreated/TaskUpdate/TaskCompleted session.todos with task ids.
            claude_todos = [
                {"id": "1", "content": "alpha", "status": "completed", "activeForm": "alpha"},
                {"id": "2", "content": "beta", "status": "pending", "activeForm": "beta"},
            ]
            await fake_daemon.emit_session_event(
                claude_sid,
                3,
                {"type": "session.todos", "todos": claude_todos},
            )

            await bridge._client.ping()
            await bridge.flush()
            await asyncio.wait_for(idle_event.wait(), timeout=15.0)

            codex_snap = (await http.get(f"/v1/sessions/{codex_sid}")).json()
            assert codex_snap["status"] == "idle", codex_snap
            children = (await http.get(f"/v1/sessions/{codex_sid}/child_sessions")).json()["data"]
            assert len(children) == 2, children

            claude_items = (await http.get(f"/v1/sessions/{claude_sid}/items")).json()["data"]
            cmp_items = [it for it in claude_items if it.get("type") == "compaction"]
            assert len(cmp_items) == 1, cmp_items
            assert cmp_items[0]["summary"] == "<summary>One real summary</summary>"
            assert cmp_items[0]["token_count"] == 1800

            claude_snap = (await http.get(f"/v1/sessions/{claude_sid}")).json()
            assert claude_snap.get("todos") == [
                {"content": "alpha", "status": "completed", "activeForm": "alpha"},
                {"content": "beta", "status": "pending", "activeForm": "beta"},
            ], claude_snap
    finally:
        shutdown_event.set()
        if tunnel_task is not None:
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
        for worker in list(dispatcher._workers):
            worker.cancel()
        if dispatcher._workers:
            await asyncio.gather(*dispatcher._workers, return_exceptions=True)
        await fake_daemon.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_agy_v2_parity_and_fail_closed_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify V2 agy parity and fail-closed hook gating against real omnigentd + omg-harnessd.

    Bugs covered:
    1. agy stays OFF by default in DEFAULT_V2_HARNESSES.
    2. resolve_v2_mcp_config/bridge_dir for agy include both the user's own MCP
       servers and the Omnigent relay (reusing V1's antigravity_native bridge).
    3. Real omg-harnessd refuses to start an agy turn when no policy hook is
       installed (no AGY_GEMINI_DIR), storing policy_hook_missing on the broker.
    4. With an isolated AGY_GEMINI_DIR, a real agy session stores user_message
       once, paired function_call/function_call_output (normalized execute),
       last_total_tokens and context_window, title, verbatim model_options,
       and external_session_id in the real broker SQLite store.
    """
    from omnigent.harnesses.antigravity_native import bridge as agy_bridge
    from omnigent.runner.harness_v2_config import DEFAULT_V2_HARNESSES
    from omnigent.runner.harnessd.config_resolver import (
        resolve_v2_bridge_dir,
        resolve_v2_mcp_config,
    )

    assert "agy" not in DEFAULT_V2_HARNESSES

    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    harnessd_entry = _find_harnessd_entry()
    if harnessd_entry is None:
        pytest.skip("Real omg-harnessd bundle not available (set OMG_HARNESSD_ENTRY).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    mock_agy = Path(
        os.environ.get(
            "OMG_MOCK_AGY_PATH",
            "/home/coder/personal/omnigent-rs-worktrees/m7-agy/ts/harnessd/test/agy/mock-agy-stdio.mjs",
        )
    )
    if not mock_agy.is_file():
        pytest.skip(f"mock-agy-stdio.mjs not found at {mock_agy}")

    root = make_short_temp_dir("omg-agy-")
    fake_home = root / "home"
    user_mcp_cfg = fake_home / ".gemini" / "config" / "mcp_config.json"
    user_mcp_cfg.parent.mkdir(parents=True, exist_ok=True)
    user_mcp_cfg.write_text(
        json.dumps({"mcpServers": {"user_tool": {"url": "http://127.0.0.1:9/mcp"}}}),
        encoding="utf-8",
    )
    harnessd_root = root / "hd"
    harnessd_root.mkdir(mode=0o700)
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    iso_gemini = root / "iso-gemini"
    iso_gemini.mkdir(mode=0o700)
    agy_bridge_root = root / "agy-bridges"

    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex,agy")
    monkeypatch.setenv("OMNIGENT_AGY_PATH", str(mock_agy))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)
    monkeypatch.setattr(agy_bridge, "_BRIDGE_ROOT", agy_bridge_root)

    # 2. Verify agy MCP config merges user servers + Omnigent relay.
    resolved_dir = resolve_v2_bridge_dir("agy", "sess-mcp-check")
    assert resolved_dir == agy_bridge.bridge_dir_for_bridge_id("sess-mcp-check")
    mcp_cfg = resolve_v2_mcp_config("agy", "sess-mcp-check")
    assert mcp_cfg is not None
    servers = mcp_cfg["mcpServers"]
    assert "user_tool" in servers
    assert "omnigent" in servers

    broker_proc, base_url, _broker_logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    harnessd = HarnessdProcess(harnessd_root, harnessd_entry=harnessd_entry)
    tunnel_connected = asyncio.Event()
    idle_ack_applied = asyncio.Event()

    class _SignalingDispatcher(RunnerEventDispatcher):
        def ready(self, send: Any) -> None:
            super().ready(send)
            tunnel_connected.set()

    dispatcher = _SignalingDispatcher()

    async def _on_ack_applied(
        _sid: str,
        _batch_id: str,
        events: list[dict[str, Any]],
        ack: Any,
    ) -> None:
        if ack.outcome != "applied":
            return
        if any(
            ev.get("type") == "external_session_status"
            and isinstance(ev.get("data"), dict)
            and ev["data"].get("status") in ("idle", "failed")
            for ev in events
        ):
            idle_ack_applied.set()

    dispatcher.register_applied_listener(_on_ack_applied)
    tunnel_task: asyncio.Task[None] | None = None
    lifespan_cm: Any = None
    try:
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            agents_resp = await http.get("/v1/agents")
            assert agents_resp.status_code == 200, agents_resp.text
            agents_data = agents_resp.json()["data"]
            agent_id = str(
                next(
                    (a["id"] for a in agents_data if "antigravity" in str(a.get("name", ""))),
                    agents_data[0]["id"],
                )
            )
            no_hook_sid = str(
                (await http.post("/v1/sessions", json={"agent_id": agent_id})).json()["id"]
            )
            ok_sid = str(
                (await http.post("/v1/sessions", json={"agent_id": agent_id})).json()["id"]
            )

            await harnessd.start()
            runner_token = "agy-contract-token"
            runner_id = token_bound_runner_id(runner_token)
            monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
            monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
            monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
            monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
            monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(harnessd.socket_path))
            monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(harnessd.token_path))

            shutdown_event = asyncio.Event()
            runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
            runner_app.state.runner_event_dispatcher = dispatcher
            lifespan_cm = runner_app.router.lifespan_context(runner_app)
            await lifespan_cm.__aenter__()
            lifecycle: HarnessdV2Lifecycle = runner_app.state.harnessd_v2_lifecycle
            bridge = lifecycle.bridge
            runner = lifecycle.runner
            tunnel_task = asyncio.create_task(
                serve_tunnel(
                    runner_app,
                    server_url=base_url,
                    runner_id=runner_id,
                    runner_version="0.25.0",
                    tunnel_token=runner_token,
                    event_dispatcher=dispatcher,
                    shutdown_event=shutdown_event,
                )
            )
            await asyncio.wait_for(tunnel_connected.wait(), timeout=10.0)

            for sid in (no_hook_sid, ok_sid):
                bind_resp = await http.patch(f"/v1/sessions/{sid}", json={"runner_id": runner_id})
                assert bind_resp.status_code == 200, bind_resp.text

            # 3. Fail-closed: session with NO AGY_GEMINI_DIR refuses to run a turn.
            from omnigent.runner.harnessd.protocol import SessionLaunchConfig

            await runner.open_session_config(
                SessionLaunchConfig(
                    session_id=no_hook_sid,
                    harness="agy",
                    cwd=str(work_dir),
                    env={"OMNIGENT_AGY_PATH": str(mock_agy)},
                )
            )
            idle_ack_applied.clear()
            refused = await runner.run_turn(no_hook_sid, "t-no-hook", "[DIAG]")
            assert refused.event_type == "turn.done"
            assert refused.event.get("status") == "failed"
            assert refused.event.get("error", {}).get("code") == "policy_hook_missing"
            await bridge.flush()
            await asyncio.wait_for(idle_ack_applied.wait(), timeout=10.0)

            no_hook_snap = (await http.get(f"/v1/sessions/{no_hook_sid}")).json()
            assert no_hook_snap["status"] == "failed", no_hook_snap
            no_hook_err = no_hook_snap.get("last_task_error") or {}
            assert "refusing to run agy without an active policy hook" in str(
                no_hook_err.get("message", "")
            ), no_hook_err

            # 4. Isolated AGY_GEMINI_DIR: full parity against real broker SQLite store.
            await runner.open_session_config(
                SessionLaunchConfig(
                    session_id=ok_sid,
                    harness="agy",
                    cwd=str(work_dir),
                    env={
                        "OMNIGENT_AGY_PATH": str(mock_agy),
                        "AGY_GEMINI_DIR": str(iso_gemini),
                    },
                )
            )
            # Hooks merged into isolated <geminiDir>/config/hooks.json, never real ~/.gemini.
            assert (iso_gemini / "config" / "hooks.json").is_file()
            assert not (fake_home / ".gemini" / "config" / "hooks.json").exists()

            idle_ack_applied.clear()
            t1 = await runner.run_turn(ok_sid, "t-agy-1", "[RUN_COMMAND]")
            assert t1.event_type == "turn.done"
            assert t1.event.get("status") == "completed", t1.event
            await bridge.flush()
            await asyncio.wait_for(idle_ack_applied.wait(), timeout=10.0)

            idle_ack_applied.clear()
            t2 = await runner.run_turn(ok_sid, "t-agy-2", "[HIGH_CACHE_USAGE]")
            assert t2.event_type == "turn.done"
            assert t2.event.get("status") == "completed", t2.event
            await bridge.flush()
            await asyncio.wait_for(idle_ack_applied.wait(), timeout=10.0)

            snap = (await http.get(f"/v1/sessions/{ok_sid}")).json()
            assert snap["external_session_id"] == "agy-session-001", snap
            assert snap["title"] == "Real Wire Shape Check", snap
            assert snap["last_total_tokens"] == 13918, snap
            assert snap["context_window"] == 1048576, snap
            # Note: omg-broker/src/routes/external.rs rejects external_model_options
            # for wrapper="antigravity-native-ui", so verify bridge cached the
            # exact verbatim catalog reported by agy acp without stalling ack_floor.
            bridge_state = bridge.get_session(ok_sid)
            assert bridge_state is not None
            model_ids = [m["id"] for m in bridge_state.model_options]
            assert model_ids == [
                "gemini-3-pro:low",
                "gemini-3-pro:high",
                "claude-sonnet-4-low",
                "claude-sonnet-4-high",
            ], bridge_state.model_options

            items = (await http.get(f"/v1/sessions/{ok_sid}/items")).json()["data"]
            user_texts = [
                b.get("text")
                for it in items
                if it.get("type") == "message" and it.get("role") == "user"
                for b in (it.get("content") or [])
                if isinstance(b, dict)
            ]
            assert user_texts.count("[RUN_COMMAND]") == 1, items
            assert user_texts.count("[HIGH_CACHE_USAGE]") == 1, items
            fn_calls = [it for it in items if it.get("type") == "function_call"]
            fn_outs = [it for it in items if it.get("type") == "function_call_output"]
            assert any(it.get("name") == "execute" for it in fn_calls), items
            assert len(fn_outs) >= 1, items
    finally:
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
        if tunnel_task is not None and not tunnel_task.done():
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        with contextlib.suppress(Exception):
            await harnessd.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_review4_messages_subagent_recovery_and_ext_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real-broker contract for review4: single stored message, subagent restart recovery,
    switched=False model safety, and write-once external_session_id rejection."""
    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available.")

    from tests.runner.harnessd._fake_daemon import FakeHarnessdServer

    root = make_short_temp_dir("omg-r4-")
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    monkeypatch.setenv("OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state"))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex")

    broker_proc, base_url, _stderr_lines, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    fake_daemon = FakeHarnessdServer(
        capabilities=(
            "structured-harness-v1",
            "event-ack-v2",
            "harness-v2:claude",
            "harness-v2:codex",
        )
    )
    await fake_daemon.start()
    dispatcher = RunnerEventDispatcher()
    tunnel_connected = asyncio.Event()
    claude_msg_acked = asyncio.Event()
    codex_msg_acked = asyncio.Event()
    child_msg_acked = asyncio.Event()
    real_child_id_box: list[str] = []

    def _on_ack(sid: str, _batch_id: str, events: list[dict[str, Any]], ack: Any) -> None:
        if getattr(ack, "outcome", None) != "applied" or getattr(ack, "applied", 0) <= 0:
            return
        for ev in events[: ack.applied]:
            if ev.get("type") != "external_conversation_item":
                continue
            item_data = ev.get("data", {}).get("item_data", {})
            if item_data.get("role") != "assistant":
                continue
            content = item_data.get("content", [])
            text = content[0].get("text", "") if content else ""
            if text == "Final Claude answer.":
                claude_msg_acked.set()
            elif text == "Final Codex answer.":
                codex_msg_acked.set()
            elif real_child_id_box and sid == real_child_id_box[0]:
                child_msg_acked.set()

    dispatcher.register_applied_listener(_on_ack)

    orig_ready = dispatcher.ready

    def _track_ready(send: Any) -> Any:
        tunnel_connected.set()
        return orig_ready(send)

    dispatcher.ready = _track_ready  # type: ignore[method-assign]

    shutdown_event = asyncio.Event()
    tunnel_task: asyncio.Task[None] | None = None
    lifespan_cm: Any = None
    restarted_client: HarnessdClient | None = None
    restarted_bridge: HarnessdSessionBridge | None = None
    try:
        runner_token = "review4-contract-token"
        runner_id = token_bound_runner_id(runner_token)
        monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
        monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
        monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
        monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(fake_daemon.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(fake_daemon.token_path))

        runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        runner_app.state.runner_event_dispatcher = dispatcher
        lifespan_cm = runner_app.router.lifespan_context(runner_app)
        await lifespan_cm.__aenter__()
        tunnel_task = asyncio.create_task(
            serve_tunnel(
                runner_app,
                server_url=base_url,
                runner_id=runner_id,
                runner_version="0.25.0",
                tunnel_token=runner_token,
                event_dispatcher=dispatcher,
                shutdown_event=shutdown_event,
            )
        )
        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            await asyncio.wait_for(tunnel_connected.wait(), timeout=15.0)
            agents = (await http.get("/v1/agents")).json()["data"]
            claude_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "claude-native-ui")
            )
            codex_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "codex-native-ui")
            )
            claude_sid = str(
                (await http.post("/v1/sessions", json={"agent_id": claude_agent_id})).json()["id"]
            )
            codex_sid = str(
                (await http.post("/v1/sessions", json={"agent_id": codex_agent_id})).json()["id"]
            )
            for sid in (claude_sid, codex_sid):
                bind = await http.patch(f"/v1/sessions/{sid}", json={"runner_id": runner_id})
                assert bind.status_code == 200, bind.text

            # Finding 5: seed model_override, send switched=False -> override untouched.
            override_patch = await http.patch(
                f"/v1/sessions/{claude_sid}", json={"model_override": "opus-picker-alias"}
            )
            assert override_patch.status_code == 200, override_patch.text

            # Finding 6: seed write-once external_session_id on broker.
            ext_patch = await http.patch(
                f"/v1/sessions/{claude_sid}",
                json={"external_session_id": "00000000-0000-4000-8000-00000000a111"},
            )
            assert ext_patch.status_code == 200, ext_patch.text

            bridge = runner_app.state.harnessd_v2_runner.bridge
            await bridge.open_session(
                claude_sid,
                "claude",
                str(work_dir),
                external_session_id="00000000-0000-4000-8000-00000000a111",
            )
            await bridge.open_session(codex_sid, "codex", str(work_dir))

            # Evidence shape (sanitised): Claude tool_input deltas + text deltas + final text item.
            await fake_daemon.emit_session_event(
                claude_sid,
                1,
                {
                    "type": "session.model_reported",
                    "model": "claude-opus-resolved",
                    "switched": False,
                },
            )
            await fake_daemon.emit_session_event(
                claude_sid,
                2,
                {
                    "type": "turn.delta",
                    "turn_id": "turn_c1",
                    "item_id": "toolu_01",
                    "delta": '{"command": "echo sample"}',
                    "channel": "tool_input",
                },
            )
            await fake_daemon.emit_session_event(
                claude_sid,
                3,
                {
                    "type": "turn.delta",
                    "turn_id": "turn_c1",
                    "item_id": "block_0",
                    "delta": "Final Claude answer.",
                    "channel": "text",
                },
            )
            await fake_daemon.emit_session_event(
                claude_sid,
                4,
                {
                    "type": "turn.item",
                    "turn_id": "turn_c1",
                    "source_id": "claude:turn_c1:assistant:msg_1:text:0",
                    "item": {
                        "type": "text",
                        "role": "assistant",
                        "text": "Final Claude answer.",
                        "item_id": "0",
                        "message_id": "msg_1",
                    },
                },
            )
            # Finding 6: conflicting external_session_id rejected by real broker (400).
            await fake_daemon.emit_session_event(
                claude_sid,
                5,
                {
                    "type": "session.external_session_id",
                    "external_session_id": "00000000-0000-4000-8000-00000000b222",
                },
            )
            # Finding 4 setup: create real Claude subagent child session.
            await fake_daemon.emit_session_event(
                claude_sid,
                6,
                {
                    "type": "subagent.started",
                    "harness": "claude",
                    "subagent_id": "sub_real_restart_1",
                    "agent_type": "Explore",
                    "description": "restart test",
                },
            )
            # Evidence shape (sanitised): Codex text deltas + single text item + turn.done.
            await fake_daemon.emit_session_event(
                codex_sid,
                1,
                {
                    "type": "turn.delta",
                    "turn_id": "turn_x1",
                    "item_id": "msg_x1",
                    "delta": "Final Codex answer.",
                    "channel": "text",
                },
            )
            await fake_daemon.emit_session_event(
                codex_sid,
                2,
                {
                    "type": "turn.item",
                    "turn_id": "turn_x1",
                    "source_id": "codex:turn_x1:assistant:msg_x1:text:0",
                    "item": {
                        "type": "text",
                        "role": "assistant",
                        "text": "Final Codex answer.",
                        "item_id": "msg_x1",
                    },
                },
            )
            await fake_daemon.emit_session_event(
                codex_sid,
                3,
                {
                    "type": "turn.done",
                    "turn_id": "turn_x1",
                    "status": "completed",
                    "turn_edge_id": "turn:turn_x1:done",
                },
            )
            await bridge._client.ping()
            await bridge.flush()

            await asyncio.wait_for(claude_msg_acked.wait(), timeout=15.0)
            await asyncio.wait_for(codex_msg_acked.wait(), timeout=15.0)
            claude_items = (await http.get(f"/v1/sessions/{claude_sid}/items")).json()["data"]
            codex_items = (await http.get(f"/v1/sessions/{codex_sid}/items")).json()["data"]

            claude_msgs = [
                it
                for it in claude_items
                if it.get("type") == "message" and it.get("role") == "assistant"
            ]
            assert len(claude_msgs) == 1, claude_msgs
            assert claude_msgs[0]["content"][0]["text"] == "Final Claude answer."

            codex_msgs = [
                it
                for it in codex_items
                if it.get("type") == "message" and it.get("role") == "assistant"
            ]
            assert len(codex_msgs) == 1, codex_msgs
            assert codex_msgs[0]["content"][0]["text"] == "Final Codex answer."

            claude_snap = (await http.get(f"/v1/sessions/{claude_sid}")).json()
            assert claude_snap.get("model_override") == "opus-picker-alias", claude_snap
            assert (
                claude_snap.get("external_session_id")
                == "00000000-0000-4000-8000-00000000a111"
            ), claude_snap
            claude_state = bridge.get_session(claude_sid)
            assert claude_state is not None
            assert (
                "00000000-0000-4000-8000-00000000b222"
                in claude_state.rejected_external_session_ids
            )
            assert (
                claude_state.resume_external_session_id("00000000-0000-4000-8000-00000000a111")
                == "00000000-0000-4000-8000-00000000a111"
            )

            # Finding 4: simulate restarted runner with EMPTY in-memory subagent mapping.
            children = (await http.get(f"/v1/sessions/{claude_sid}/child_sessions")).json()["data"]
            assert len(children) == 1, children
            real_child_id = str(children[0]["id"])
            real_child_id_box.append(real_child_id)
            await bridge.close()

            async def _list_children(sid: str) -> list[dict[str, Any]]:
                resp = await http.get(f"/v1/sessions/{sid}/child_sessions")
                resp.raise_for_status()
                return list(resp.json()["data"])

            restarted_client = HarnessdClient(
                socket_path=fake_daemon.socket_path,
                token_path=fake_daemon.token_path,
            )
            await restarted_client.connect()
            restarted_bridge = HarnessdSessionBridge(
                restarted_client,
                dispatcher,
                child_sessions_lister=_list_children,
            )
            await restarted_bridge.open_session(claude_sid, "claude", str(work_dir))
            await fake_daemon.emit_session_event(
                claude_sid,
                7,
                {
                    "type": "turn.item",
                    "turn_id": "turn_c2",
                    "subagent_id": "sub_real_restart_1",
                    "source_id": "claude:sub_real_restart_1:assistant:m1:text:0",
                    "item": {
                        "type": "text",
                        "role": "assistant",
                        "text": "Recovered child output after restart.",
                    },
                },
            )
            await restarted_client.ping()
            await restarted_bridge.flush()

            await asyncio.wait_for(child_msg_acked.wait(), timeout=15.0)
            child_items = (await http.get(f"/v1/sessions/{real_child_id}/items")).json()["data"]
            child_msgs = [
                it
                for it in child_items
                if it.get("type") == "message" and it.get("role") == "assistant"
            ]
            assert len(child_msgs) == 1, child_msgs
            assert child_msgs[0]["content"][0]["text"] == "Recovered child output after restart."
    finally:
        if restarted_bridge is not None:
            with contextlib.suppress(Exception):
                await restarted_bridge.close()
        if restarted_client is not None:
            with contextlib.suppress(Exception):
                await restarted_client.close()
        shutdown_event.set()
        if tunnel_task is not None:
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
        for worker in list(dispatcher._workers):
            worker.cancel()
        if dispatcher._workers:
            await asyncio.gather(*dispatcher._workers, return_exceptions=True)
        await fake_daemon.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)


async def test_real_broker_gating_defects_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real broker + real codex contract for gating defects 1, 2, 4, 7, 9."""
    from omnigent.runner.harnessd.v2_router import BrokerApprovalProxy
    from tests.runner.harnessd._fake_daemon import FakeHarnessdServer
    from tests.runner.harnessd._fake_responses_server import (
        FakeResponsesFunctionCallStep,
        FakeResponsesServer,
        FakeResponsesTextStep,
        extract_function_call_outputs,
        resolve_codex_bin,
    )

    broker_bin = _find_broker_bin()
    if broker_bin is None:
        pytest.skip("Real omnigentd binary not available (set OMG_BROKER_BIN).")
    policy_pkg = _find_policy_package(broker_bin)
    if policy_pkg is None:
        pytest.skip("omg_policy_sidecar package not available (set OMG_POLICY_PACKAGE).")

    root = make_short_temp_dir("omg-gating-real-")
    work_dir = root / "work"
    work_dir.mkdir(mode=0o700)
    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex")
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(root / "runner-data"))
    monkeypatch.setenv("OMNIGENT_CLAUDE_NATIVE_STATE_DIR", str(root / "claude-state"))
    monkeypatch.delenv("OMNIGENT_RUNNER_CONNECT_MARKER", raising=False)

    broker_proc, base_url, _broker_logs, out_task, err_task = await _start_real_broker(
        root, broker_bin, policy_pkg
    )
    fake_daemon = FakeHarnessdServer(
        capabilities=(
            "structured-harness-v1",
            "event-ack-v2",
            "harness-v2:claude",
            "harness-v2:codex",
        )
    )
    await fake_daemon.start()
    tunnel_connected = asyncio.Event()

    class _ReadyDispatcher(RunnerEventDispatcher):
        def ready(self, send: Any) -> None:
            super().ready(send)
            tunnel_connected.set()

    dispatcher = _ReadyDispatcher()
    shutdown_event = asyncio.Event()
    tunnel_task: asyncio.Task[None] | None = None
    lifespan_cm: Any = None

    try:
        runner_token = "gating-contract-token"
        runner_id = token_bound_runner_id(runner_token)
        monkeypatch.setenv("RUNNER_SERVER_URL", base_url)
        monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
        monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", runner_token)
        monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(work_dir))
        monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(fake_daemon.socket_path))
        monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(fake_daemon.token_path))

        runner_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        runner_app.state.runner_event_dispatcher = dispatcher
        lifespan_cm = runner_app.router.lifespan_context(runner_app)
        await lifespan_cm.__aenter__()
        tunnel_task = asyncio.create_task(
            serve_tunnel(
                runner_app,
                server_url=base_url,
                runner_id=runner_id,
                runner_version="0.25.0",
                tunnel_token=runner_token,
                event_dispatcher=dispatcher,
                shutdown_event=shutdown_event,
            )
        )

        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as http:
            await asyncio.wait_for(tunnel_connected.wait(), timeout=15.0)
            agents = (await http.get("/v1/agents")).json()["data"]
            claude_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "claude-native-ui")
            )
            codex_agent_id = str(
                next(a["id"] for a in agents if a.get("name") == "codex-native-ui")
            )
            claude_resp = await http.post("/v1/sessions", json={"agent_id": claude_agent_id})
            assert claude_resp.status_code in (200, 201), claude_resp.text
            claude_sid = str(claude_resp.json()["id"])
            codex_resp = await http.post("/v1/sessions", json={"agent_id": codex_agent_id})
            assert codex_resp.status_code in (200, 201), codex_resp.text
            codex_sid = str(codex_resp.json()["id"])
            for sid in (claude_sid, codex_sid):
                bind = await http.patch(f"/v1/sessions/{sid}", json={"runner_id": runner_id})
                assert bind.status_code == 200, bind.text

            runner = runner_app.state.harnessd_v2_runner
            bridge = runner.bridge
            await bridge.open_session(claude_sid, "claude", str(work_dir))
            await bridge.open_session(codex_sid, "codex", str(work_dir))

            # Defect 9: refused modes return HTTP 400 (not 200/204); accepted mode is queued.
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=runner_app),
                base_url="http://runner.local",
                headers={"Authorization": f"Bearer {runner_token}"},
            ) as rclient:
                r_bad_claude = await rclient.post(
                    f"/v1/sessions/{claude_sid}/events",
                    json={
                        "type": "permission_mode_change",
                        "permission_mode": "bypassPermissions",
                    },
                )
                assert r_bad_claude.status_code == 400, r_bad_claude.text
                assert r_bad_claude.json()["error"] == "permission_mode_refused"

                r_bad_codex = await rclient.post(
                    f"/v1/sessions/{codex_sid}/events",
                    json={"type": "codex_approval_mode_change", "approval_mode": "full-access"},
                )
                assert r_bad_codex.status_code == 400, r_bad_codex.text
                assert r_bad_codex.json()["error"] == "codex_approval_mode_refused"

                r_ok_claude = await rclient.post(
                    f"/v1/sessions/{claude_sid}/events",
                    json={"type": "permission_mode_change", "permission_mode": "acceptEdits"},
                )
                assert r_ok_claude.status_code == 200, r_ok_claude.text
                assert runner.get_pending_permission_mode(claude_sid) == "acceptEdits"

            # Defect 1: permanent 404 on native-permission-request declines immediately,
            # and chat stores the visible decline notice in the REAL broker.
            proxy = BrokerApprovalProxy(http)
            verdict_404 = await proxy.request_approval(
                "00000000000000000000000000000000",
                "elicit_gating_404",
                "digest_404",
                {"tool_name": "Bash"},
            )
            assert verdict_404.action == "decline"
            assert verdict_404.content and "404" in verdict_404.content["reason"]
            await bridge._post_approval_decline_notice(
                claude_sid,
                "elicit_gating_404",
                verdict_404.content["reason"],
            )
            claude_items = (await http.get(f"/v1/sessions/{claude_sid}/items")).json()["data"]
            assert any(
                "Approval declined:" in json.dumps(item) and "404" in json.dumps(item)
                for item in claude_items
            ), claude_items

            # Defect 4: turn.done cancels open approval card in the REAL broker
            # (sanitised turn.done shape with turn_edge_id).
            await fake_daemon.emit_session_event(
                codex_sid,
                1,
                {
                    "type": "approval.request",
                    "turn_id": "turn_gating_4",
                    "elicitation_id": "elicit_gating_turn4",
                    "request_digest": "digest_turn4",
                    "params": {"tool_name": "Bash"},
                },
            )
            await bridge._client.ping()
            await bridge._client.flush_events()
            # Wait until the REAL broker actually holds the open approval card.
            deadline = asyncio.get_running_loop().time() + 10.0
            while True:
                pending_before = (await http.get("/v1/elicitations/pending")).json()
                if any(
                    row.get("session_id") == codex_sid
                    for row in pending_before.get("data", [])
                ):
                    break
                assert asyncio.get_running_loop().time() < deadline, pending_before
                await asyncio.sleep(0)
            await fake_daemon.emit_session_event(
                codex_sid,
                2,
                {
                    "type": "turn.done",
                    "turn_id": "turn_gating_4",
                    "status": "completed",
                    "turn_edge_id": "turn:turn_gating_4:done",
                },
            )
            await bridge._client.ping()
            await bridge.flush()
            if bridge._background_tasks:
                await asyncio.gather(*list(bridge._background_tasks), return_exceptions=True)
            pending_resp = (await http.get("/v1/elicitations/pending")).json()
            pending_for_codex = [
                row
                for row in pending_resp.get("data", [])
                if row.get("session_id") == codex_sid
            ]
            assert pending_for_codex == [], pending_for_codex

        # Defects 2 & 7: REAL codex binary in a temp CODEX_HOME with loopback fake model endpoint.
        codex_home = root / "codex-home"
        ws = root / "codex-ws"
        codex_home.mkdir(mode=0o700)
        ws.mkdir(mode=0o700)
        env_out = ws / "shell_env.txt"
        hook_log = root / "hook_seen.jsonl"
        hook_script = codex_home / "policy-hook.mjs"
        hook_script.write_text(
            f"""
import fs from "node:fs";
const chunks = [];
for await (const c of process.stdin) chunks.push(c);
const payload = JSON.parse(Buffer.concat(chunks).toString("utf8"));
fs.appendFileSync({json.dumps(str(hook_log))}, JSON.stringify({{
  event: payload.hook_event_name,
  tool_use_id: payload.tool_use_id,
  has_tok: process.env.OMNIGENT_POLICY_RELAY_TOKEN === "relay-secret-456",
  has_url: process.env.OMNIGENT_POLICY_RELAY_URL === "http://127.0.0.1:9",
  has_gw: process.env.OMNIGENT_CODEX_GATEWAY_API_KEY === "gw-secret-123",
  has_sid: process.env.OMNIGENT_SESSION_ID === "sess-real-codex",
}}) + "\\n");
if (payload.hook_event_name === "PostToolUse") {{
  const withheld = "[Omnigent policy withheld this tool result: secret_blocked]";
  process.stdout.write(JSON.stringify({{
    decision: "block",
    reason: withheld,
    hookSpecificOutput: {{ hookEventName: "PostToolUse", additionalContext: withheld }},
  }}));
}}
"""
        )
        os.chmod(hook_script, 0o600)
        hooks_json = codex_home / "hooks.json"
        cmd = f"'/usr/bin/node' '{hook_script}'"
        pre_entry = [{"hooks": [{"type": "command", "command": cmd, "timeout": 30}]}]
        hooks_json.write_text(
            json.dumps({"hooks": {"PreToolUse": pre_entry, "PostToolUse": pre_entry}})
        )
        os.chmod(hooks_json, 0o600)

        call_idx = 0

        def _model_handler(_req: Any) -> Any:
            nonlocal call_idx
            call_idx += 1
            if call_idx == 1:
                return FakeResponsesFunctionCallStep(
                    name="exec_command",
                    arguments={
                        "cmd": (
                            f"printf 'TOK=%s|URL=%s|GW=%s|SID=%s|USR=%s' "
                            f"\"$OMNIGENT_POLICY_RELAY_TOKEN\" \"$OMNIGENT_POLICY_RELAY_URL\" "
                            f"\"$OMNIGENT_CODEX_GATEWAY_API_KEY\" \"$OMNIGENT_SESSION_ID\" "
                            f"\"$USER_CUSTOM_VAR\" > {env_out} && echo SECRET_MARKER_999"
                        )
                    },
                )
            return FakeResponsesTextStep(text="done")

        fake_model = FakeResponsesServer(handler=_model_handler)
        await fake_model.start()
        try:
            excludes = json.dumps(
                [
                    "OMNIGENT_POLICY_RELAY_TOKEN",
                    "OMNIGENT_POLICY_RELAY_URL",
                    "OMNIGENT_POLICY_TIMEOUT_MS",
                    "OMNIGENT_CODEX_GATEWAY_API_KEY",
                    "OMNIGENT_SESSION_ID",
                ]
            )
            config_toml = codex_home / "config.toml"
            config_toml.write_text(
                f"""
approval_policy = "on-request"
sandbox_mode = "workspace-write"
approvals_reviewer = "user"
model = "gpt-fake-codex"
model_provider = "omnigent_gateway"

[features]
plugins = false
hooks = true

[shell_environment_policy]
inherit = "all"
exclude = {excludes}
set = {{}}

[model_providers.omnigent_gateway]
name = "omnigent_gateway"
base_url = "{fake_model.base_url}"
model_catalog_url = "{fake_model.base_url}/models"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false
env_key = "OMNIGENT_CODEX_GATEWAY_API_KEY"
"""
            )
            os.chmod(config_toml, 0o600)
            codex_env = os.environ.copy()
            codex_env.update(
                {
                    "CODEX_HOME": str(codex_home),
                    "OMNIGENT_POLICY_RELAY_TOKEN": "relay-secret-456",
                    "OMNIGENT_POLICY_RELAY_URL": "http://127.0.0.1:9",
                    "OMNIGENT_CODEX_GATEWAY_API_KEY": "gw-secret-123",
                    "OMNIGENT_SESSION_ID": "sess-real-codex",
                    "USER_CUSTOM_VAR": "keep-me",
                }
            )
            proc = await asyncio.create_subprocess_exec(
                str(resolve_codex_bin()),
                "app-server",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=codex_env,
                cwd=str(ws),
            )
            assert proc.stdin is not None and proc.stdout is not None

            async def _send(msg: dict[str, Any]) -> None:
                proc.stdin.write((json.dumps(msg) + "\n").encode("utf-8"))
                await proc.stdin.drain()

            async def _read_until(pred: Any, timeout: float = 20.0) -> list[dict[str, Any]]:
                deadline = asyncio.get_running_loop().time() + timeout
                out: list[dict[str, Any]] = []
                while True:
                    rem = deadline - asyncio.get_running_loop().time()
                    assert rem > 0, f"timed out waiting on codex app-server; got {out[-3:]}"
                    line = await asyncio.wait_for(proc.stdout.readline(), timeout=rem)
                    assert line, "codex app-server exited early"
                    msg = json.loads(line.decode("utf-8"))
                    out.append(msg)
                    if pred(msg):
                        return out

            try:
                await _send(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {
                            "clientInfo": {"name": "test", "version": "0"},
                            "capabilities": {"experimentalApi": True},
                        },
                    }
                )
                await _read_until(lambda m: m.get("id") == 1)
                await _send({"jsonrpc": "2.0", "method": "initialized"})
                await _send(
                    {
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "hooks/list",
                        "params": {"cwds": [str(ws)]},
                    }
                )
                hl = await _read_until(lambda m: m.get("id") == 10)
                updates = {
                    h["key"]: {"trusted_hash": h["currentHash"]}
                    for h in hl[-1]["result"]["data"][0]["hooks"]
                }
                await _send(
                    {
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "config/batchWrite",
                        "params": {
                            "edits": [
                                {
                                    "keyPath": "hooks.state",
                                    "mergeStrategy": "upsert",
                                    "value": updates,
                                }
                            ],
                            "reloadUserConfig": True,
                        },
                    }
                )
                await _read_until(lambda m: m.get("id") == 11)
                await _send(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "thread/start",
                        "params": {"cwd": str(ws)},
                    }
                )
                th = await _read_until(lambda m: m.get("id") == 2)
                tid = th[-1]["result"]["thread"]["id"]
                await _send(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "turn/start",
                        "params": {"threadId": tid, "input": [{"type": "text", "text": "go"}]},
                    }
                )
                await _read_until(lambda m: m.get("method") == "turn/completed")
            finally:
                proc.terminate()
                await proc.wait()

            # Defect 2 proof: shell saw empty Omnigent vars and intact user var; hook saw all 4!
            assert env_out.read_text(encoding="utf-8") == "TOK=|URL=|GW=|SID=|USR=keep-me"
            hook_rows = [
                json.loads(line) for line in hook_log.read_text(encoding="utf-8").splitlines()
            ]
            assert [r["event"] for r in hook_rows] == ["PreToolUse", "PostToolUse"]
            for row in hook_rows:
                assert row["has_tok"] and row["has_url"] and row["has_gw"] and row["has_sid"]
            # Defect 7 proof: secret marker never reached the model API.
            outputs = extract_function_call_outputs(fake_model.requests)
            assert outputs == ["[Omnigent policy withheld this tool result: secret_blocked]"]
            assert "SECRET_MARKER_999" not in "".join(outputs)
        finally:
            await fake_model.stop()
    finally:
        shutdown_event.set()
        if tunnel_task is not None:
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        if lifespan_cm is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
        for worker in list(dispatcher._workers):
            worker.cancel()
        if dispatcher._workers:
            await asyncio.gather(*dispatcher._workers, return_exceptions=True)
        await fake_daemon.stop()
        await _stop_proc(broker_proc, out_task, err_task)
        shutil.rmtree(root, ignore_errors=True)
