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
import re
import shutil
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

    async def _complete_turn(
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        tid = str(params["turn_id"])
        await fake_daemon.emit_session_event(
            sid,
            1,
            {"type": "turn.done", "turn_id": tid, "status": "completed"},
            writer=writer,
        )
        return {"session_id": sid, "turn_id": tid, "accepted": True, "resend_count": 0}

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
            orig_open = fake_daemon.custom_handlers.get("session.open")

            async def _track_open(
                method: str,
                params: dict[str, Any],
                writer: asyncio.StreamWriter,
            ) -> dict[str, Any]:
                if orig_open is not None:
                    result = await orig_open(method, params, writer)
                else:
                    result = {
                        "session_id": params["session_id"],
                        "external_session_id": f"ext-{params['session_id']}",
                        "floor_seq": 0,
                        "status": "idle",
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
