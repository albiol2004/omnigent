"""M5 real-process E2E suite for Antigravity (``agy``) and Cursor (``cursor``).

Marked ``@pytest.mark.realproc``. Uses the module-scoped isolated ``omnigentd``
broker and a private temp ``OMG_HARNESSD_STATE_DIR`` / workspace — never touches
live broker ``127.0.0.1:6767``, ``~/.omnigent/chat.db``, ``~/.gemini``, or
``~/.cursor``. Existing host logins are inherited read-only by ``omg-harnessd``
so real ``agy acp`` and ``cursor-agent acp`` can authenticate without mutating
user configs.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import shutil
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from omnigent.runner._entry import create_app as create_runner_entry_app
from omnigent.runner.harness_v2_config import (
    DSH_ACP_FLAG_ENV_VAR,
    HARNESS_V2_ENV_VAR,
)
from omnigent.runner.harnessd import (
    POLICY_ACTION_ALLOW,
    SOCKET_PATH_ENV_VAR,
    TOKEN_FILE_ENV_VAR,
    HarnessdClient,
    HarnessdSessionBridge,
    HarnessdV2Lifecycle,
    HarnessdV2SessionRunner,
    PolicyVerdict,
    should_route_harness_v2,
)
from omnigent.runner.identity import token_bound_runner_id
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import (
    EventAckFrame,
    EventBatchFrame,
    decode_frame,
)
from omnigent.runner.transports.ws_tunnel.serve import serve_tunnel
from tests.runner.harnessd import _broker_harness
from tests.runner.harnessd._broker_harness import (
    BrokerProcess,
    HarnessdProcess,
    make_short_temp_dir,
    resolve_harnessd_entry,
    shared_broker,  # noqa: F401
)

pytestmark = [
    pytest.mark.realproc,
    pytest.mark.asyncio(loop_scope="module"),
]

_TURN_TIMEOUT_S = 90.0
_PHASE_REQUEST_TIMEOUT_S = 45.0
_AGY_E2E_MARKER = "M5_AGY_E2E_OK"
_CURSOR_E2E_MARKER = "M5_CURSOR_E2E_OK"


def _resolve_agy_bin() -> Path:
    found = shutil.which("agy")
    if found:
        return Path(found)
    fallback = Path.home() / ".local" / "bin" / "agy"
    if fallback.is_file():
        return fallback
    raise FileNotFoundError(f"Real agy binary not found on PATH or at {fallback}")


def _resolve_cursor_bin() -> Path:
    found = shutil.which("cursor-agent")
    if found:
        return Path(found)
    fallback = Path("/usr/local/bin/cursor-agent")
    if fallback.is_file():
        return fallback
    raise FileNotFoundError(f"Real cursor-agent binary not found on PATH or at {fallback}")


def _resolve_mock_acp_bin(harness: str) -> Path:
    """Resolve deterministic mock ACP stdio script relative to the ``harnessd`` bundle."""
    harnessd_root = resolve_harnessd_entry().parent.parent
    candidate = harnessd_root / "test" / harness / f"mock-{harness}-stdio.mjs"
    if not candidate.is_file():
        raise FileNotFoundError(f"Mock {harness} ACP script not found at {candidate}")
    return candidate


def _snapshot_file_hash(path: Path) -> tuple[bool, int | None, str | None]:
    if not path.exists():
        return (False, None, None)
    try:
        data = path.read_bytes()
    except OSError:
        return (False, None, None)
    return (True, len(data), hashlib.sha256(data).hexdigest())


def _snapshot_gemini_config() -> dict[str, Any]:
    # Hash non-secret config files only; never read auth or token files.
    gemini_dir = Path.home() / ".gemini"
    return {
        "hooks": _snapshot_file_hash(gemini_dir / "config" / "hooks.json"),
        "gemini_md": _snapshot_file_hash(gemini_dir / "GEMINI.md"),
    }


def _snapshot_cursor_config() -> dict[str, Any]:
    # Hash non-secret config files only (cursor-agent touches cli-config.json mtime on startup).
    cursor_dir = Path.home() / ".cursor"
    return {
        "hooks": _snapshot_file_hash(cursor_dir / "hooks.json"),
        "cli_config": _snapshot_file_hash(cursor_dir / "cli-config.json"),
        "mcp": _snapshot_file_hash(cursor_dir / "mcp.json"),
    }


def _is_turn_terminal_status_event(ev: dict[str, Any]) -> bool:
    if ev.get("type") != "external_session_status":
        return False
    data = ev.get("data")
    if not isinstance(data, dict):
        return False
    return data.get("turn_completed") is True or data.get("turn_outcome") in (
        "completed",
        "failed",
        "cancelled",
    )


def _extract_assistant_texts(sqlite_items: list[dict[str, Any]]) -> list[str]:
    texts: list[str] = []
    for row in sqlite_items:
        data = row.get("data", {})
        if data.get("role") != "assistant":
            continue
        for block in data.get("content", []):
            if isinstance(block, dict) and isinstance(block.get("text"), str):
                texts.append(block["text"])
    return texts


_HARNESSD_BASE_ENV_ALLOWLIST: tuple[str, ...] = (
    "PATH",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TZ",
    "USER",
    "LOGNAME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NODE_EXTRA_CA_CERTS",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "OMG_HARNESSD_ENTRY",
    "OMG_BROKER_BIN",
)


def _build_harnessd_env(
    root: Path,
    daemon: HarnessdProcess,
    *,
    preserve_host_home: bool,
    extra_env: dict[str, str] | None = None,
) -> dict[str, str]:
    env: dict[str, str] = {}
    for key in _HARNESSD_BASE_ENV_ALLOWLIST:
        value = os.environ.get(key)
        if value is not None:
            env[key] = value
    if preserve_host_home:
        home = os.environ.get("HOME")
        if home is not None:
            env["HOME"] = home

    xdg_config = root / "xdg_config"
    xdg_data = root / "xdg_data"
    xdg_state = root / "xdg_state"
    xdg_cache = root / "xdg_cache"
    xdg_runtime = root / "xdg_runtime"
    tmp_dir = root / "tmp"
    data_dir = root / "data"
    dirs_to_create = [
        xdg_config,
        xdg_data,
        xdg_state,
        xdg_cache,
        xdg_runtime,
        tmp_dir,
        data_dir,
        daemon.state_dir,
    ]
    if not preserve_host_home:
        home_dir = root / "home"
        dirs_to_create.append(home_dir)
        env["HOME"] = str(home_dir)
    for directory in dirs_to_create:
        directory.mkdir(parents=True, exist_ok=True)
        os.chmod(directory, 0o700)

    env["XDG_CONFIG_HOME"] = str(xdg_config)
    env["XDG_DATA_HOME"] = str(xdg_data)
    env["XDG_STATE_HOME"] = str(xdg_state)
    env["XDG_CACHE_HOME"] = str(xdg_cache)
    env["XDG_RUNTIME_DIR"] = str(xdg_runtime)
    env["TMPDIR"] = str(tmp_dir)
    env["OMG_HARNESSD_STATE_DIR"] = str(daemon.state_dir)
    env["OMNIGENT_DATA_DIR"] = str(data_dir)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    if extra_env:
        env.update(extra_env)
    return env


def _build_isolated_harnessd_env(
    root: Path,
    daemon: HarnessdProcess,
    *,
    extra_env: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build a minimal allowlist env for *daemon* with ``HOME``/XDG/tmp/state under *root*."""
    return _build_harnessd_env(root, daemon, preserve_host_home=False, extra_env=extra_env)


def _build_host_auth_harnessd_env(
    root: Path,
    daemon: HarnessdProcess,
    *,
    extra_env: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build a minimal allowlist env preserving host ``HOME`` with XDG/tmp/state under *root*."""
    return _build_harnessd_env(root, daemon, preserve_host_home=True, extra_env=extra_env)


@contextlib.asynccontextmanager
async def _start_harnessd_with_env_fn(
    daemon: HarnessdProcess,
    build_env: Any,
) -> AsyncIterator[HarnessdProcess]:
    orig_isolated_env = _broker_harness._isolated_env
    _broker_harness._isolated_env = build_env
    try:
        await daemon.start()
    finally:
        _broker_harness._isolated_env = orig_isolated_env
    try:
        yield daemon
    finally:
        with contextlib.suppress(Exception):
            await daemon.stop()


@contextlib.asynccontextmanager
async def _start_harnessd_isolated(
    daemon: HarnessdProcess,
    *,
    extra_env: dict[str, str] | None = None,
) -> AsyncIterator[HarnessdProcess]:
    """Start *daemon* with an explicit minimal allowlist env (temp ``HOME``/XDG/tmp/state)."""
    async with _start_harnessd_with_env_fn(
        daemon,
        lambda root: _build_isolated_harnessd_env(root, daemon, extra_env=extra_env),
    ):
        yield daemon


@contextlib.asynccontextmanager
async def _start_harnessd_with_host_env(
    daemon: HarnessdProcess,
    *,
    extra_env: dict[str, str] | None = None,
) -> AsyncIterator[HarnessdProcess]:
    """Start *daemon* with isolated XDG/state/tmp dirs and host ``HOME``/``PATH`` only.

    Real-login turns for ``agy`` and ``cursor-agent`` require the user's host
    ``HOME`` and ``PATH`` to authenticate through their official logins without
    copying or reading tokens.
    """
    async with _start_harnessd_with_env_fn(
        daemon,
        lambda root: _build_host_auth_harnessd_env(root, daemon, extra_env=extra_env),
    ):
        yield daemon


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def _verify_real_phase_request_fail_closed(
    v2_runner: HarnessdV2SessionRunner,
    bridge: HarnessdSessionBridge,
    *,
    session_id: str,
    harness: str,
    cwd: Path,
    session_env: dict[str, str],
) -> None:
    await v2_runner.open_session(session_id, harness, str(cwd), env=session_env)
    orig_evaluator = bridge._policy_evaluator
    orig_timeout_s = bridge._policy_timeout_s
    hang_gate = asyncio.Event()
    try:
        for failure_mode in ("error", "stalled"):
            phases_seen: list[str] = []

            async def _fail_request(
                _sid: str,
                _eval_id: str,
                phase: str,
                _data: dict[str, Any],
                *,
                _phases: list[str] = phases_seen,
                _mode: str = failure_mode,
            ) -> PolicyVerdict:
                _phases.append(phase)
                if phase == "PHASE_REQUEST":
                    if _mode == "error":
                        raise RuntimeError(f"simulated PHASE_REQUEST failure for {harness}")
                    await hang_gate.wait()
                return PolicyVerdict(action=POLICY_ACTION_ALLOW)

            bridge._policy_evaluator = _fail_request
            bridge._policy_timeout_s = 0.05 if failure_mode == "stalled" else None

            done = await asyncio.wait_for(
                v2_runner.run_turn(
                    session_id,
                    f"t-{harness}-req-fail-{failure_mode}",
                    "This prompt must be blocked before any model call.",
                ),
                timeout=_PHASE_REQUEST_TIMEOUT_S,
            )
            await bridge.flush()
            assert done.event_type == "turn.done"
            assert done.event["status"] == "failed"
            assert "PHASE_REQUEST" in phases_seen
    finally:
        hang_gate.set()
        bridge._policy_evaluator = orig_evaluator
        bridge._policy_timeout_s = orig_timeout_s


async def _run_broker_e2e_turn(
    monkeypatch: pytest.MonkeyPatch,
    broker: BrokerProcess,
    *,
    harness: str,
    agent_name: str,
    harness_override: str,
    marker: str,
    prompt: str,
    token: str,
    daemon_env: dict[str, str],
    session_env: dict[str, str],
    tmp_prefix: str,
) -> None:
    root = make_short_temp_dir(tmp_prefix)
    cwd = root / "work"
    runner_data = root / "runner-data"
    cwd.mkdir(parents=True, exist_ok=True)
    runner_data.mkdir(parents=True, exist_ok=True)

    runner_id = token_bound_runner_id(token)
    daemon = HarnessdProcess(root / "harnessd")
    broker_acks: list[EventAckFrame] = []
    ack_received = asyncio.Event()
    turn_done_ack_applied = asyncio.Event()
    tunnel_ready = asyncio.Event()
    shutdown_event = asyncio.Event()
    tunnel_task: asyncio.Task[None] | None = None
    sse_observer: Any = None
    lifespan_cm: Any = None
    app: Any = None

    try:
        async with _start_harnessd_with_host_env(daemon, extra_env=daemon_env):
            monkeypatch.setenv(HARNESS_V2_ENV_VAR, harness)
            monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)
            assert should_route_harness_v2(harness) is True
            assert should_route_harness_v2(harness_override) is True

            monkeypatch.setenv("RUNNER_SERVER_URL", broker.base_url)
            monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
            monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", token)
            monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(cwd))
            monkeypatch.setenv("OMNIGENT_DATA_DIR", str(runner_data))
            monkeypatch.setenv(SOCKET_PATH_ENV_VAR, str(daemon.socket_path))
            monkeypatch.setenv(TOKEN_FILE_ENV_VAR, str(daemon.token_path))
            for key, value in daemon_env.items():
                monkeypatch.setenv(key, value)

            class _ReadySignalingDispatcher(RunnerEventDispatcher):
                def ready(self, send_text: Any) -> None:
                    super().ready(send_text)
                    tunnel_ready.set()

            event_dispatcher = _ReadySignalingDispatcher()

            async def _on_ack_applied(
                _session_id: str,
                _batch_id: str,
                events: list[dict[str, Any]],
                ack: EventAckFrame,
            ) -> None:
                broker_acks.append(ack)
                if ack.outcome == "applied":
                    ack_received.set()
                    if any(_is_turn_terminal_status_event(ev) for ev in events):
                        turn_done_ack_applied.set()

            event_dispatcher.register_applied_listener(_on_ack_applied)

            app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
            app.state.runner_event_dispatcher = event_dispatcher
            lifespan_cm = app.router.lifespan_context(app)
            await lifespan_cm.__aenter__()

            lifecycle: HarnessdV2Lifecycle | None = getattr(
                app.state, "harnessd_v2_lifecycle", None
            )
            v2_runner: HarnessdV2SessionRunner | None = getattr(
                app.state, "harnessd_v2_runner", None
            )
            assert lifecycle is not None
            assert v2_runner is not None
            assert lifecycle.client.hello_result is not None
            assert f"harness-v2:{harness}" in lifecycle.client.hello_result.capabilities

            tunnel_task = asyncio.create_task(
                serve_tunnel(
                    app,
                    server_url=broker.base_url,
                    runner_id=runner_id,
                    runner_version="0.25.0",
                    tunnel_token=token,
                    event_dispatcher=event_dispatcher,
                    shutdown_event=shutdown_event,
                ),
                name=f"m5-e2e-{harness}-tunnel",
            )
            await asyncio.wait_for(tunnel_ready.wait(), timeout=15.0)

            assert broker._http is not None
            agent_id = await broker.get_agent_id(agent_name)
            create_resp = await broker._http.post(
                "/v1/sessions",
                json={"agent_id": agent_id, "harness_override": harness_override},
            )
            assert create_resp.status_code in (200, 201), create_resp.text
            sid = str(create_resp.json()["id"])
            await broker.bind_runner(sid, runner_id)

            # Pre-open with explicit harness env (app.py only forwards OMNIGENT_OPENCODE_*).
            opened = await v2_runner.open_session(sid, harness, str(cwd), env=session_env)
            assert opened.external_session_id is not None and len(opened.external_session_id) > 0

            sse_observer = await broker.open_sse_observer(sid)

            # Clear any pre-turn status events emitted during session open.
            turn_done_ack_applied.clear()
            ack_received.clear()

            post_resp = await broker._http.post(
                f"/v1/sessions/{sid}/events",
                json={
                    "type": "message",
                    "data": {
                        "role": "user",
                        "content": [{"type": "text", "text": prompt}],
                    },
                },
            )
            assert post_resp.status_code in (200, 202), post_resp.text
            assert post_resp.json().get("queued") is True

            await asyncio.wait_for(turn_done_ack_applied.wait(), timeout=_TURN_TIMEOUT_S)
            await sse_observer.wait_for(
                lambda ev: ev.get("type") == "session.status" and ev.get("status") == "idle",
                timeout=_TURN_TIMEOUT_S,
            )
            await lifecycle.bridge.flush()
            await asyncio.wait_for(ack_received.wait(), timeout=15.0)

            assert any(ack.outcome == "applied" for ack in broker_acks)
            assert daemon.read_ack_floor(sid) > 0
            assert broker.sqlite_live_status(sid) == "idle"
            sqlite_items = broker.sqlite_items(sid)
            joined = "".join(_extract_assistant_texts(sqlite_items)).strip()
            assert marker.lower() in joined.lower(), (
                f"Expected {marker!r} in {joined!r}; "
                f"sqlite_items={sqlite_items!r}; "
                f"daemon_stderr_tail={daemon._stderr_lines[-30:]!r}"
            )
    finally:
        shutdown_event.set()
        if sse_observer is not None:
            with contextlib.suppress(Exception):
                await sse_observer.close()
        if tunnel_task is not None and not tunnel_task.done():
            tunnel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tunnel_task
        if lifespan_cm is not None and app is not None:
            with contextlib.suppress(Exception):
                await lifespan_cm.__aexit__(None, None, None)
            assert getattr(app.state, "harnessd_v2_runner", None) is None
        shutil.rmtree(root, ignore_errors=True)


async def test_m5_default_off_and_real_phase_request_fail_closed_both_binaries(
    monkeypatch: pytest.MonkeyPatch,
    shared_broker: BrokerProcess,  # noqa: F811
) -> None:
    """Default-OFF isolation, daemon capabilities, and PHASE_REQUEST deny with mock ACP CLIs."""
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    monkeypatch.delenv(DSH_ACP_FLAG_ENV_VAR, raising=False)
    for harness_id in (
        "agy",
        "antigravity",
        "antigravity-native",
        "cursor",
        "cursor-agent",
        "cursor-native",
    ):
        assert should_route_harness_v2(harness_id) is False

    root = make_short_temp_dir("omg-m5p-")
    cwd = root / "work"
    runner_data = root / "runner-data"
    cwd.mkdir(parents=True, exist_ok=True)
    runner_data.mkdir(parents=True, exist_ok=True)

    agy_mock = _resolve_mock_acp_bin("agy")
    cursor_mock = _resolve_mock_acp_bin("cursor")
    daemon = HarnessdProcess(root / "harnessd")
    token = "m5-phase-request-token"
    runner_id = token_bound_runner_id(token)
    dispatcher = RunnerEventDispatcher()

    async def _ack_sender(text: str) -> None:
        frame = decode_frame(text)
        assert isinstance(frame, EventBatchFrame)
        dispatcher.acknowledge(
            EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
        )

    dispatcher.ready(_ack_sender)

    try:
        monkeypatch.setenv("RUNNER_SERVER_URL", shared_broker.base_url)
        monkeypatch.setenv("OMNIGENT_RUNNER_ID", runner_id)
        monkeypatch.setenv("OMNIGENT_RUNNER_TUNNEL_BINDING_TOKEN", token)
        monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(cwd))
        monkeypatch.setenv("OMNIGENT_DATA_DIR", str(runner_data))
        monkeypatch.setenv(HARNESS_V2_ENV_VAR, "off")
        off_app = create_runner_entry_app(auth_token_factory=None, auth_resolved=True)
        async with off_app.router.lifespan_context(off_app):
            assert getattr(off_app.state, "harnessd_v2_runner", None) is None

        extra_env = {
            "OMNIGENT_AGY_PATH": str(agy_mock),
            "OMNIGENT_CURSOR_PATH": str(cursor_mock),
            "OMNIGENT_CURSOR_TRUST_WORKSPACE": "1",
        }
        async with _start_harnessd_isolated(daemon, extra_env=extra_env):
            monkeypatch.setenv(HARNESS_V2_ENV_VAR, "agy,cursor")
            assert should_route_harness_v2("agy") is True
            assert should_route_harness_v2("cursor") is True

            async with HarnessdClient(
                socket_path=daemon.socket_path,
                token_path=daemon.token_path,
            ) as client:
                hello = client.hello_result
                assert hello is not None
                assert "harness-v2:agy" in hello.capabilities
                assert "harness-v2:cursor" in hello.capabilities

                bridge = HarnessdSessionBridge(client, dispatcher)
                v2_runner = HarnessdV2SessionRunner(bridge, client=client)
                try:
                    await _verify_real_phase_request_fail_closed(
                        v2_runner,
                        bridge,
                        session_id="m5-phase-req-agy",
                        harness="agy",
                        cwd=cwd,
                        session_env={"OMNIGENT_AGY_PATH": str(agy_mock)},
                    )
                    await _verify_real_phase_request_fail_closed(
                        v2_runner,
                        bridge,
                        session_id="m5-phase-req-cursor",
                        harness="cursor",
                        cwd=cwd,
                        session_env={
                            "OMNIGENT_CURSOR_PATH": str(cursor_mock),
                            "OMNIGENT_CURSOR_TRUST_WORKSPACE": "1",
                        },
                    )
                finally:
                    v2_runner.close()
                    await bridge.close()
    finally:
        await _shutdown_dispatcher(dispatcher)
        shutil.rmtree(root, ignore_errors=True)


async def test_m5_real_broker_runner_harnessd_agy_turn_e2e(
    monkeypatch: pytest.MonkeyPatch,
    shared_broker: BrokerProcess,  # noqa: F811
) -> None:
    """Full-stack broker -> Python runner -> omg-harnessd -> real ``agy acp`` single turn."""
    gemini_before = _snapshot_gemini_config()
    try:
        agy_bin = _resolve_agy_bin()
        env = {"OMNIGENT_AGY_PATH": str(agy_bin)}
        await _run_broker_e2e_turn(
            monkeypatch,
            shared_broker,
            harness="agy",
            agent_name="antigravity-native-ui",
            harness_override="antigravity",
            marker=_AGY_E2E_MARKER,
            prompt=(
                f"Reply with exactly {_AGY_E2E_MARKER} and nothing else. Do not call any tools."
            ),
            token="m5-e2e-real-agy-token",
            daemon_env=env,
            session_env=env,
            tmp_prefix="omg-m5a-",
        )
    finally:
        assert _snapshot_gemini_config() == gemini_before


async def test_m5_real_broker_runner_harnessd_cursor_turn_e2e(
    monkeypatch: pytest.MonkeyPatch,
    shared_broker: BrokerProcess,  # noqa: F811
) -> None:
    """Full-stack broker -> Python runner -> omg-harnessd -> real ``cursor-agent acp`` turn."""
    cursor_before = _snapshot_cursor_config()
    try:
        cursor_bin = _resolve_cursor_bin()
        env = {
            "OMNIGENT_CURSOR_PATH": str(cursor_bin),
            "OMNIGENT_CURSOR_TRUST_WORKSPACE": "1",
        }
        await _run_broker_e2e_turn(
            monkeypatch,
            shared_broker,
            harness="cursor",
            agent_name="cursor-native-ui",
            harness_override="cursor",
            marker=_CURSOR_E2E_MARKER,
            prompt=(
                f"Reply with exactly {_CURSOR_E2E_MARKER} and nothing else. Do not call any tools."
            ),
            token="m5-e2e-real-cursor-token",
            daemon_env=env,
            session_env=env,
            tmp_prefix="omg-m5c-",
        )
    finally:
        assert _snapshot_cursor_config() == cursor_before
