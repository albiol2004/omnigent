"""Tests for the native-pane idle reaper (issue #1349)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from omnigent.entities.session_resources import terminal_resource_id
from omnigent.harness_aliases import NATIVE_HARNESSES, native_terminal_name
from omnigent.harnesses.claude_native import bridge as claude_native_bridge
from omnigent.inner.databricks_executor import DatabricksAuthError
from omnigent.inner.terminal import TerminalInstance
from omnigent.native import native_cost_popup
from omnigent.runner.app import create_runner_app
from omnigent.runner.native import orchestration as native_runtime
from omnigent.runner.resource_registry import SessionResourceRegistry
from omnigent.terminals import pane_reaper
from omnigent.terminals.pane_reaper import (
    _DEFAULT_IDLE_TIMEOUT_S,
    _IDLE_TIMEOUT_ENV,
    NATIVE_PANE_TERMINAL_NAMES,
    PANE_OUTPUT_BUSY_WINDOW_S,
    NativePaneReaper,
    PaneRef,
    _pane_is_busy_after_harness,
    resolve_native_pane_idle_timeout_s,
    resolve_sub_agent_pane_idle_timeout_s,
)
from omnigent.terminals.registry import TerminalRegistry
from tests.runner.helpers import NullServerClient, make_test_terminal_instance


def _pane(conv: str, name: str = "claude") -> PaneRef:
    return PaneRef(conv, f"terminal:{name}:main", name, Path(f"/tmp/omni-test/{conv}.sock"))


class _Fakes:
    """Mutable test doubles so a test can flip busy/panes between scans."""

    def __init__(self) -> None:
        self.panes: list[PaneRef] = []
        self.busy: set[str] = set()
        self.reaped: list[str] = []
        # Optional per-call override: (pane, call_index) -> bool. Lets a test make
        # is_busy answer differently on the classify pass vs the re-check pass.
        self.busy_override: Callable[[PaneRef, int], bool] | None = None
        self.busy_calls = 0

    async def is_busy(self, pane: PaneRef) -> bool:
        self.busy_calls += 1
        if self.busy_override is not None:
            return self.busy_override(pane, self.busy_calls)
        return pane.conversation_id in self.busy

    async def reap(self, pane: PaneRef) -> None:
        self.reaped.append(pane.conversation_id)
        self.panes = [p for p in self.panes if p.conversation_id != pane.conversation_id]


def _make(fakes: _Fakes, *, timeout: float = 100.0, interval: float = 0.01) -> NativePaneReaper:
    return NativePaneReaper(
        list_native_panes=lambda: list(fakes.panes),
        is_busy=fakes.is_busy,
        reap=fakes.reap,
        idle_timeout_s=timeout,
        reaper_interval_s=interval,
    )


# ── Pure idle-clock decision (_classify) ────────────────────────────────────


def test_classify_reaps_only_after_full_window() -> None:
    f = _Fakes()
    p = _pane("conv_a")
    f.panes = [p]
    r = _make(f, timeout=100.0)
    assert r._classify(1000.0, [p], busy_convs=set()) == []  # first obs: grace
    assert r._classify(1099.0, [p], busy_convs=set()) == []  # 99s < 100s
    assert r._classify(1100.0, [p], busy_convs=set()) == [p]  # window elapsed


def test_classify_busy_rearms_clock() -> None:
    f = _Fakes()
    p = _pane("conv_a")
    r = _make(f, timeout=10.0)
    r._classify(0.0, [p], busy_convs={"conv_a"})
    assert r._classify(1000.0, [p], busy_convs={"conv_a"}) == []  # busy re-arms
    r._classify(1000.0, [p], busy_convs=set())  # now idle, grace
    assert r._classify(1010.0, [p], busy_convs=set()) == [p]


def test_classify_first_observation_grace() -> None:
    f = _Fakes()
    p = _pane("conv_a")
    r = _make(f, timeout=0.001)
    assert r._classify(5.0, [p], busy_convs=set()) == []  # clock seeded this pass


def test_classify_forgets_gone_panes() -> None:
    f = _Fakes()
    p = _pane("conv_a")
    r = _make(f, timeout=10.0)
    r._classify(0.0, [p], busy_convs=set())
    assert "conv_a" in r._last_busy_at
    r._classify(1.0, [], busy_convs=set())  # pane gone
    assert "conv_a" not in r._last_busy_at


# ── Scan behaviour (_scan_once): reap, skip-busy, TOCTOU re-check ────────────


async def test_scan_reaps_idle_unbusy_pane() -> None:
    f = _Fakes()
    p = _pane("conv_a")
    f.panes = [p]
    r = _make(f, timeout=10.0)
    r._last_busy_at["conv_a"] = time.monotonic() - 1000  # already idle past window
    await r._scan_once()
    assert f.reaped == ["conv_a"]


async def test_scan_skips_busy_pane() -> None:
    f = _Fakes()
    p = _pane("conv_a")
    f.panes = [p]
    f.busy = {"conv_a"}
    r = _make(f, timeout=10.0)
    r._last_busy_at["conv_a"] = time.monotonic() - 1000
    await r._scan_once()
    assert f.reaped == []  # busy → not reaped, clock re-armed


async def test_scan_recheck_spares_pane_that_became_busy() -> None:
    """TOCTOU guard: a pane idle at selection but busy at the pre-reap re-check
    must NOT be reaped (a turn/client/autonomous run started in between)."""
    f = _Fakes()
    p = _pane("conv_a")
    f.panes = [p]
    # is_busy: False on the classify-phase call (call 1), True on the re-check
    # call (call 2) — simulating a turn starting between selection and teardown.
    f.busy_override = lambda pane, n: n >= 2
    r = _make(f, timeout=10.0)
    r._last_busy_at["conv_a"] = time.monotonic() - 1000
    await r._scan_once()
    assert f.reaped == []  # spared by the re-check
    assert f.busy_calls == 2  # classify + re-check


# ── Env resolver ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("default_timeout_s", [_DEFAULT_IDLE_TIMEOUT_S, 86400, 0])
def test_resolve_default_when_unset(
    monkeypatch: pytest.MonkeyPatch, default_timeout_s: float
) -> None:
    monkeypatch.delenv(_IDLE_TIMEOUT_ENV, raising=False)
    assert resolve_native_pane_idle_timeout_s(default_timeout_s) == default_timeout_s


@pytest.mark.parametrize("default_timeout_s", [_DEFAULT_IDLE_TIMEOUT_S, 86400, 0])
def test_resolve_reads_env(monkeypatch: pytest.MonkeyPatch, default_timeout_s: float) -> None:
    monkeypatch.setenv(_IDLE_TIMEOUT_ENV, "120")
    assert resolve_native_pane_idle_timeout_s(default_timeout_s) == 120.0


@pytest.mark.parametrize("default_timeout_s", [_DEFAULT_IDLE_TIMEOUT_S, 86400, 0])
def test_resolve_zero_disables(monkeypatch: pytest.MonkeyPatch, default_timeout_s: float) -> None:
    monkeypatch.setenv(_IDLE_TIMEOUT_ENV, "0")
    assert resolve_native_pane_idle_timeout_s(default_timeout_s) == 0.0


@pytest.mark.parametrize("bad", ["abc", "-5", ""])
@pytest.mark.parametrize("default_timeout_s", [_DEFAULT_IDLE_TIMEOUT_S, 86400, 0])
def test_resolve_invalid_falls_back(
    monkeypatch: pytest.MonkeyPatch, bad: str, default_timeout_s: float
) -> None:
    monkeypatch.setenv(_IDLE_TIMEOUT_ENV, bad)
    assert resolve_native_pane_idle_timeout_s(default_timeout_s) == default_timeout_s


@pytest.mark.parametrize(
    ("env", "session_timeout_s", "expected"),
    [
        (None, 86400.0, _DEFAULT_IDLE_TIMEOUT_S),
        (None, 600.0, 600.0),
        (None, 0.0, 0.0),
        ("120", 86400.0, 120.0),
        ("7200", 7200.0, 7200.0),
        ("0", 0.0, 0.0),
    ],
)
def test_resolve_sub_agent_window_caps_session_window_at_native_default(
    monkeypatch: pytest.MonkeyPatch, env: str | None, session_timeout_s: float, expected: float
) -> None:
    if env is None:
        monkeypatch.delenv(_IDLE_TIMEOUT_ENV, raising=False)
    else:
        monkeypatch.setenv(_IDLE_TIMEOUT_ENV, env)
    assert resolve_sub_agent_pane_idle_timeout_s(session_timeout_s) == expected


# ── Loop smoke (start/shutdown + disable) ───────────────────────────────────


async def test_loop_reaps_idle_pane() -> None:
    f = _Fakes()
    f.panes = [_pane("conv_a")]
    r = _make(f, timeout=0.0001, interval=0.01)
    await r.start()
    try:
        for _ in range(100):
            if f.reaped:
                break
            await asyncio.sleep(0.01)
    finally:
        await r.shutdown()
    assert f.reaped == ["conv_a"]


async def test_loop_disabled_when_timeout_non_positive() -> None:
    f = _Fakes()
    f.panes = [_pane("conv_a"), _pane("conv_child")._replace(sub_agent=True)]
    r = _make(f, timeout=0.0, interval=0.01)  # 0 disables
    await r.start()
    try:
        await asyncio.sleep(0.1)
    finally:
        await r.shutdown()
    assert f.reaped == []
    assert f.busy_calls == 0


def test_every_native_harness_but_kimi_is_offered_to_the_reaper() -> None:
    # kimi records no resumable chat id, so a reaped pane cannot be re-created
    # with its context. Any other harness missing from the name filter keeps
    # every finished pane resident for the runner's lifetime.
    pane_names = {native_terminal_name(harness) for harness in NATIVE_HARNESSES}
    assert pane_names - NATIVE_PANE_TERMINAL_NAMES == {"kimi"}
    assert pane_names >= NATIVE_PANE_TERMINAL_NAMES


@pytest.mark.parametrize("live_work", ["approval_wait", "background_agent", "background_shell"])
async def test_runner_busy_check_spares_a_pane_with_live_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    live_work: str,
) -> None:
    """
    The runner's busy check treats an approval wait or background work as busy.

    A pane parked on a permission prompt, or whose settled turn left a background
    agent or shell working, has no active turn, no ``running`` status, no attached
    client and no output, so every other signal reads idle and the reaper would
    kill it.
    """
    # Bound by name when the app is built, so stub before building: no tmux here.
    monkeypatch.setattr(native_cost_popup, "_tmux_last_client_input_at", lambda *_args: None)
    monkeypatch.setattr(native_cost_popup, "_tmux_window_activity_at", lambda *_args: None)
    monkeypatch.setattr(claude_native_bridge, "_APPROVAL_WAIT_ROOT", tmp_path / "approval-waits")
    registry = TerminalRegistry()
    resources = SessionResourceRegistry(terminal_registry=registry)
    agent_sessions: set[str] = set()
    monkeypatch.setattr(resources, "session_has_background_agents", agent_sessions.__contains__)
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=resources,
        server_client=NullServerClient(),  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    pane = PaneRef(
        "conv_parked", terminal_resource_id("claude", "main"), "claude", tmp_path / "tmux.sock"
    )

    assert not await reaper._is_busy(pane)

    background_shell = resources._session_background_publisher
    assert background_shell is not None
    if live_work == "approval_wait":
        marker = claude_native_bridge.approval_wait_marker_path("conv_parked")
        marker.parent.mkdir(parents=True)
        claude_native_bridge.touch_approval_wait_marker(marker)
    elif live_work == "background_agent":
        agent_sessions.add("conv_parked")
    else:
        # Claude reports ``shell`` (idle) while a background command outlives the turn.
        background_shell("conv_parked", True)
    assert await reaper._is_busy(pane)
    # Another session's live work does not spare this pane.
    other = PaneRef("conv_other", pane.terminal_id, "claude", pane.socket_path)
    assert not await reaper._is_busy(other)

    if live_work == "background_shell":
        # A shell alone holds the pane for a bounded time, so a forgotten server
        # cannot pin it forever; other work and each new shell re-arm that hold.
        hold_since = app.state.background_shell_pane_hold_since
        hold_since["conv_parked"] -= pane_reaper.BACKGROUND_SHELL_PANE_HOLD_S
        assert not await reaper._is_busy(pane)
        agent_sessions.add("conv_parked")
        assert await reaper._is_busy(pane)
        agent_sessions.discard("conv_parked")
        assert await reaper._is_busy(pane)
        hold_since["conv_parked"] -= pane_reaper.BACKGROUND_SHELL_PANE_HOLD_S
        background_shell("conv_parked", False)
        assert not await reaper._is_busy(pane)
        background_shell("conv_parked", True)
        assert await reaper._is_busy(pane)


async def test_runner_busy_check_counts_a_viewer_only_on_recent_input(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    An attached viewer spares the pane only while a human recently drove it.

    A CLI tab's keypress (tmux ``client_activity``) or a web-bridge event (the
    terminal's interaction stamp) inside the busy window reads busy; an idle
    attached viewer, or stale input, does not — a tab left open overnight must
    not keep the native stack resident.
    """
    tmux_input_at: dict[str, float | None] = {"value": None}
    monkeypatch.setattr(
        native_cost_popup, "_tmux_last_client_input_at", lambda *_args: tmux_input_at["value"]
    )
    monkeypatch.setattr(native_cost_popup, "_tmux_window_activity_at", lambda *_args: None)
    monkeypatch.setattr(claude_native_bridge, "_APPROVAL_WAIT_ROOT", tmp_path / "approval-waits")
    registry = TerminalRegistry()
    instance = TerminalInstance(
        name="claude",
        session_key="main",
        socket_path=tmp_path / "tmux.sock",
        private_dir=tmp_path,
        running=True,
    )
    registry._by_conversation["conv_viewed"] = {("claude", "main"): instance}
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=SessionResourceRegistry(terminal_registry=registry),
        server_client=NullServerClient(),  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    pane = PaneRef(
        "conv_viewed", terminal_resource_id("claude", "main"), "claude", tmp_path / "tmux.sock"
    )

    # Attached but idle on both signals: not busy.
    assert not await reaper._is_busy(pane)
    # A CLI keypress inside the window spares the pane; a stale one does not.
    tmux_input_at["value"] = time.time() - 1.0
    assert await reaper._is_busy(pane)
    tmux_input_at["value"] = time.time() - PANE_OUTPUT_BUSY_WINDOW_S - 1.0
    assert not await reaper._is_busy(pane)
    # A web-bridge event on the pane's terminal spares it; a stale one does not.
    instance.note_client_interaction()
    assert await reaper._is_busy(pane)
    instance._last_client_interaction_at = time.monotonic() - PANE_OUTPUT_BUSY_WINDOW_S - 1.0
    assert not await reaper._is_busy(pane)


async def test_runner_busy_check_reads_output_from_the_screen_not_tmux_activity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Fresh tmux activity spares a pane only while the watcher sees its screen change.

    An idle TUI that animates its title or repaints the same screen keeps tmux's
    ``window_activity`` fresh forever. Without a fresh watcher view, tmux decides.
    """
    monkeypatch.setattr(native_cost_popup, "_tmux_last_client_input_at", lambda *_args: None)
    monkeypatch.setattr(native_cost_popup, "_tmux_window_activity_at", lambda *_args: time.time())
    monkeypatch.setattr(claude_native_bridge, "_APPROVAL_WAIT_ROOT", tmp_path / "approval-waits")
    registry = TerminalRegistry()
    instance = make_test_terminal_instance("codex", "main", tmp_path)
    registry._by_conversation["conv_spinner"] = {("codex", "main"): instance}
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=SessionResourceRegistry(terminal_registry=registry),
        server_client=NullServerClient(),  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    pane = PaneRef("conv_spinner", terminal_resource_id("codex", "main"), "codex", tmp_path)

    assert await reaper._is_busy(pane)
    now = time.monotonic()
    instance._screen_watch_started_at = now - 2 * PANE_OUTPUT_BUSY_WINDOW_S
    instance._screen_watched_at = now
    assert not await reaper._is_busy(pane)
    instance._screen_changed_at = now - 1.0
    assert await reaper._is_busy(pane)


class _SessionStatusServerClient(NullServerClient):
    """Answers the runner's session GET with ``reply``, or raises it when it is an exception.

    ``reply`` is ``(HTTP status, JSON body)``; an exception body stands for one
    that does not parse.
    """

    def __init__(self) -> None:
        self.reply: tuple[int, object] | Exception = httpx.ConnectError("server unreachable")
        # Runs while the request is in flight, e.g. to start a turn.
        self.while_in_flight: Callable[[], None] = lambda: None

    async def get(self, url: str, **kwargs: object) -> object:  # type: ignore[override]
        del url, kwargs
        self.while_in_flight()
        if isinstance(self.reply, Exception):
            raise self.reply
        status_code, body = self.reply

        def parse() -> object:
            if isinstance(body, Exception):
                raise body
            return body

        return SimpleNamespace(status_code=status_code, json=parse)


async def test_runner_busy_check_settles_a_running_record_the_server_has_settled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    A ``running`` record with no other evidence spares the pane only while the server agrees.

    The end of most native turns reaches the runner as a server relay; a lost
    relay leaves the record ``running`` until the session is deleted.
    """
    monkeypatch.setattr(native_cost_popup, "_tmux_last_client_input_at", lambda *_args: None)
    monkeypatch.setattr(native_cost_popup, "_tmux_window_activity_at", lambda *_args: None)
    monkeypatch.setattr(claude_native_bridge, "_APPROVAL_WAIT_ROOT", tmp_path / "approval-waits")
    server = _SessionStatusServerClient()
    registry = TerminalRegistry()
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=SessionResourceRegistry(terminal_registry=registry),
        server_client=server,  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    pane = PaneRef("conv_lost_idle", terminal_resource_id("codex", "main"), "codex", tmp_path)
    app.state.native_pane_status["conv_lost_idle"] = "running"

    for reply in (
        httpx.ConnectError("server unreachable"),
        DatabricksAuthError("host credentials cannot sign the request"),
        RuntimeError("client closed"),
        (503, {"status": "idle"}),
        (200, ValueError("not JSON")),
        (200, ["idle"]),
        (200, {}),
        (200, {"status": "running"}),
    ):
        server.reply = reply
        assert await reaper._is_busy(pane), f"reply {reply!r} must keep the pane"
    server.reply = (200, {"status": "idle"})
    # The server read its status before a new turn started, so the reply is stale.
    server.while_in_flight = lambda: app.state.turn_bind_epoch.__setitem__("conv_lost_idle", 1)
    assert await reaper._is_busy(pane), "an idle read before a new turn must not settle it"
    assert app.state.native_pane_status["conv_lost_idle"] == "running"
    server.while_in_flight = lambda: None
    assert not await reaper._is_busy(pane)
    assert app.state.native_pane_status["conv_lost_idle"] == "idle"


class _FakeHelperServer:
    """Stands in for a session's ``codex app-server`` or ``opencode serve``."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


_HELPER_SERVERS: dict[str, dict[str, object]] = {
    "codex": native_runtime._AUTO_CODEX_APP_SERVERS,  # type: ignore[dict-item]
    "opencode": native_runtime._AUTO_OPENCODE_SERVERS,  # type: ignore[dict-item]
}


def _start_sidecars(
    conv: str, terminal_name: str
) -> tuple[asyncio.Task[bool], _FakeHelperServer | None]:
    forwarder = asyncio.create_task(asyncio.Event().wait())
    native_runtime._register_auto_forwarder_task(conv, forwarder)  # type: ignore[arg-type]
    server = None
    if (servers := _HELPER_SERVERS.get(terminal_name)) is not None:
        server = _FakeHelperServer()
        servers[conv] = server
    return forwarder, server


@pytest.mark.parametrize("terminal_name", ["claude", "codex", "opencode"])
async def test_runner_reap_releases_sidecars_before_a_recreate_takes_over(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    terminal_name: str,
) -> None:
    """
    Reaping a pane releases its forwarder and helper server, which otherwise
    outlive it for the runner's lifetime. A message that re-creates the session
    during the reap waits on the terminal-ensure lock and keeps its own.
    """
    conv = f"conv_reap_{terminal_name}"
    registry = TerminalRegistry()
    instance = make_test_terminal_instance(terminal_name, "main", tmp_path)
    registry._by_conversation[conv] = {(terminal_name, "main"): instance}
    resource_registry = SessionResourceRegistry(terminal_registry=registry)
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=resource_registry,
        server_client=NullServerClient(),  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    reaped_forwarder, reaped_server = _start_sidecars(conv, terminal_name)
    recreated: list[tuple[asyncio.Task[bool], _FakeHelperServer | None]] = []
    closing, finish_close = asyncio.Event(), asyncio.Event()
    close_terminal = resource_registry.close_terminal

    async def slow_close(session_id: str, terminal_id: str) -> bool:
        closed = await close_terminal(session_id, terminal_id)
        closing.set()
        await finish_close.wait()
        return closed

    monkeypatch.setattr(resource_registry, "close_terminal", slow_close)
    lock = app.state.native_terminal_ensure_locks[terminal_name].setdefault(conv, asyncio.Lock())

    async def recreate() -> None:
        async with lock:
            recreated.append(_start_sidecars(conv, terminal_name))

    pane = PaneRef(
        conv, terminal_resource_id(terminal_name, "main"), terminal_name, instance.socket_path
    )
    try:
        reap = asyncio.create_task(reaper._reap(pane))
        await closing.wait()
        recreate_task = asyncio.create_task(recreate())
        await asyncio.sleep(0)
        assert not recreated, "the re-create ran while the reap was closing the pane"
        finish_close.set()
        await asyncio.gather(reap, recreate_task)

        assert reaped_forwarder.done(), "forwarder still running after its pane was reaped"
        assert reaped_server is None or reaped_server.closed
        [(new_forwarder, new_server)] = recreated
        assert native_runtime._AUTO_FORWARDER_TASKS.get(conv) is new_forwarder
        assert not new_forwarder.done(), "the re-created session's forwarder was cancelled"
        if new_server is not None:
            assert _HELPER_SERVERS[terminal_name].get(conv) is new_server
            assert not new_server.closed
    finally:
        tasks = [reaped_forwarder, *(forwarder for forwarder, _server in recreated)]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        native_runtime._AUTO_FORWARDER_TASKS.pop(conv, None)
        for servers in _HELPER_SERVERS.values():
            servers.pop(conv, None)


async def test_runner_reap_releases_sidecars_when_the_pane_close_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed pane close still releases the forwarder and helper server, and raises."""
    conv = "conv_reap_close_fails"
    registry = TerminalRegistry()
    instance = make_test_terminal_instance("opencode", "main", tmp_path)
    registry._by_conversation[conv] = {("opencode", "main"): instance}
    resource_registry = SessionResourceRegistry(terminal_registry=registry)
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=resource_registry,
        server_client=NullServerClient(),  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    forwarder, server = _start_sidecars(conv, "opencode")

    async def failing_close(*_args: object) -> bool:
        raise RuntimeError("pane close failed")

    monkeypatch.setattr(resource_registry, "close_terminal", failing_close)
    pane = PaneRef(
        conv, terminal_resource_id("opencode", "main"), "opencode", instance.socket_path
    )
    try:
        with pytest.raises(RuntimeError, match="pane close failed"):
            await reaper._reap(pane)

        assert forwarder.done(), "forwarder still running after a failed pane close"
        assert server is not None and server.closed
    finally:
        forwarder.cancel()
        await asyncio.gather(forwarder, return_exceptions=True)
        native_runtime._AUTO_FORWARDER_TASKS.pop(conv, None)
        native_runtime._AUTO_OPENCODE_SERVERS.pop(conv, None)


async def test_runner_reap_leaves_a_pane_replaced_after_the_scan_listed_it(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    A relaunch that replaces the pane while the scan's last busy check is still
    awaiting is not reaped: the reap closes only the terminal the scan listed.
    """
    conv = "conv_reap_replaced"
    registry = TerminalRegistry()
    listed = make_test_terminal_instance("codex", "main", tmp_path)
    registry._by_conversation[conv] = {("codex", "main"): listed}
    resource_registry = SessionResourceRegistry(terminal_registry=registry)
    monkeypatch.setattr(resource_registry, "terminal_resource_role", lambda *_args: "codex-native")
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=resource_registry,
        server_client=NullServerClient(),  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    [pane] = reaper._list_native_panes()
    assert pane.instance is listed
    replacement = make_test_terminal_instance("codex", "main", tmp_path / "replacement")
    registry._by_conversation[conv] = {("codex", "main"): replacement}
    forwarder, server = _start_sidecars(conv, "codex")
    try:
        await reaper._reap(pane)

        assert registry.get(conv, "codex", "main") is replacement
        assert not forwarder.done(), "the replacement's forwarder was cancelled"
        assert server is not None and not server.closed
    finally:
        forwarder.cancel()
        await asyncio.gather(forwarder, return_exceptions=True)
        native_runtime._AUTO_FORWARDER_TASKS.pop(conv, None)
        native_runtime._AUTO_CODEX_APP_SERVERS.pop(conv, None)


async def test_runner_reap_leaves_a_pane_a_turn_reused_while_it_waited(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    A message that reuses the live pane while the reap waits for the ensure lock
    keeps it: the reap re-checks busy once it holds the lock.
    """
    monkeypatch.setattr(native_cost_popup, "_tmux_last_client_input_at", lambda *_args: None)
    monkeypatch.setattr(native_cost_popup, "_tmux_window_activity_at", lambda *_args: None)
    conv = "conv_reap_reused"
    registry = TerminalRegistry()
    instance = make_test_terminal_instance("claude", "main", tmp_path)
    registry._by_conversation[conv] = {("claude", "main"): instance}
    app = create_runner_app(
        terminal_registry=registry,
        resource_registry=SessionResourceRegistry(terminal_registry=registry),
        server_client=NullServerClient(),  # type: ignore[arg-type]
    )
    reaper = app.state.native_pane_reaper
    assert reaper is not None
    forwarder, _server = _start_sidecars(conv, "claude")
    lock = app.state.native_terminal_ensure_locks["claude"].setdefault(conv, asyncio.Lock())
    pane = PaneRef(conv, terminal_resource_id("claude", "main"), "claude", tmp_path, instance)
    try:
        async with lock:
            reap = asyncio.create_task(reaper._reap(pane))
            await asyncio.sleep(0)
            # The ensure path holding the lock found the pane alive; its turn starts.
            app.state.active_turns[conv] = None
        await reap

        assert registry.get(conv, "claude", "main") is instance
        assert not forwarder.done(), "the reused pane's forwarder was cancelled"
    finally:
        app.state.active_turns.pop(conv, None)
        forwarder.cancel()
        await asyncio.gather(forwarder, return_exceptions=True)
        native_runtime._AUTO_FORWARDER_TASKS.pop(conv, None)


# ── Busy predicate (_pane_is_busy_after_harness) ───────────────────────────
#
# The busy logic was extracted from the 10k-line runner app so it can be tested
# in isolation with a fake process manager + fake tmux probes. The core fix:
# once the harness subprocess is gone (release() only pops the PM entry, it
# does NOT close the native tmux pane), a stale "running" status and the TUI's
# redraw-driven window_activity must NOT pin the leaked pane — only a human who
# recently drove the pane (CLI keypress / web-bridge event) should spare it.


class _FakePM:
    """Minimal HarnessProcessManager double: just has_session + has_active_turn."""

    def __init__(self, *, has_session: bool = True, has_active_turn: bool = False) -> None:
        self._has_session = has_session
        self._has_active_turn = has_active_turn

    def has_session(self, conversation_id: str) -> bool:
        return self._has_session

    def has_active_turn(self, conversation_id: str) -> bool:
        return self._has_active_turn


def _tmux_fakes(
    *, input_at: float | None = None, activity_at: float | None = None
) -> tuple[Callable[[str, str], float | None], Callable[[str, str], float | None]]:
    """Return (last_client_input_at, window_activity_at) sync fakes with canned answers."""

    def last_client_input(socket: str, pane: str) -> float | None:
        return input_at

    def window_activity(socket: str, pane: str) -> float | None:
        return activity_at

    return last_client_input, window_activity


async def _busy(
    *,
    process_manager: _FakePM | None,
    now: float,
    active_turns: set[str] | None = None,
    native_pane_status: dict[str, str] | None = None,
    input_at: float | None = None,
    activity_at: float | None = None,
    web_interaction: bool = False,
) -> bool:
    last_client_input, window_activity = _tmux_fakes(input_at=input_at, activity_at=activity_at)
    return await _pane_is_busy_after_harness(
        conv_id="conv_a",
        socket_path=Path("/tmp/x.sock"),
        active_turns=active_turns if active_turns is not None else set(),
        process_manager=process_manager,
        native_pane_status=native_pane_status if native_pane_status is not None else {},
        tmux_last_client_input_at=last_client_input,
        client_interaction_within=lambda _window: web_interaction,
        tmux_window_activity_at=window_activity,
        now=now,
    )


async def test_busy_orphaned_stale_running_fresh_activity_no_input_is_reapable() -> None:
    """Orphaned pane (harness gone) with stale "running" + fresh activity but
    no recent human input must NOT be busy — the TUI redraw must not pin it."""
    busy = await _busy(
        process_manager=_FakePM(has_session=False, has_active_turn=False),
        native_pane_status={"conv_a": "running"},  # stale
        activity_at=1000.0,  # fresh relative to now=1001 (< 120s)
        now=1001.0,
    )
    assert busy is False


async def test_busy_live_harness_running_is_busy() -> None:
    """Live harness subprocess reporting "running" stays busy (autonomous turn)."""
    busy = await _busy(
        process_manager=_FakePM(has_session=True, has_active_turn=False),
        native_pane_status={"conv_a": "running"},
        now=1000.0,
    )
    assert busy is True


async def test_busy_orphaned_with_recent_cli_input_is_busy() -> None:
    """Orphaned pane a human just typed into (CLI keypress) is spared."""
    busy = await _busy(
        process_manager=_FakePM(has_session=False, has_active_turn=False),
        native_pane_status={"conv_a": "running"},  # stale but irrelevant
        input_at=1000.0,
        now=1001.0,
    )
    assert busy is True


async def test_busy_orphaned_with_recent_web_interaction_is_busy() -> None:
    """Orphaned pane with a recent web-bridge interaction is spared."""
    busy = await _busy(
        process_manager=_FakePM(has_session=False, has_active_turn=False),
        web_interaction=True,
        now=1001.0,
    )
    assert busy is True


async def test_busy_orphaned_with_only_stale_input_is_reapable() -> None:
    """An attached viewer whose last input is outside the window does not spare."""
    busy = await _busy(
        process_manager=_FakePM(has_session=False, has_active_turn=False),
        input_at=800.0,  # 200s ago > 120s window
        now=1000.0,
    )
    assert busy is False


async def test_busy_in_flight_turn_busy_without_session_entry() -> None:
    """An in-flight turn is busy even when the PM has no session entry."""
    busy = await _busy(
        process_manager=_FakePM(has_session=False, has_active_turn=True),  # PM turn in flight
        now=1000.0,
    )
    assert busy is True


async def test_busy_local_active_turn_busy_without_pm() -> None:
    """A locally-tracked in-flight turn (no PM at all) is busy."""
    busy = await _busy(process_manager=None, active_turns={"conv_a"}, now=1000.0)
    assert busy is True


async def test_busy_no_pm_keeps_running_signal() -> None:
    """Without a PM (tests/runners), the original "running" signal still applies."""
    busy = await _busy(process_manager=None, native_pane_status={"conv_a": "running"}, now=1000.0)
    assert busy is True


async def test_busy_no_pm_window_activity_keeps_pane() -> None:
    """Without a PM, fresh window_activity still spares a producing terminal."""
    busy = await _busy(process_manager=None, activity_at=999.0, now=1000.0)  # 1s ago < 120s
    assert busy is True


async def test_busy_no_pm_stale_window_activity_is_reapable() -> None:
    """Without a PM, window_activity older than the busy window is reapable."""
    busy = await _busy(process_manager=None, activity_at=800.0, now=1000.0)  # 200s > 120s
    assert busy is False


async def test_busy_live_harness_no_signals_is_reapable() -> None:
    """Live harness, no running status, no input, no recent activity → reapable."""
    busy = await _busy(
        process_manager=_FakePM(has_session=True, has_active_turn=False), now=1000.0
    )
    assert busy is False


async def test_reaped_v1_antigravity_pane_recreated_before_next_message_with_v2_flag_on(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """After reaping an idle v1 agy pane with the v2 flag on, the next message recreates it."""
    from omnigent.entities.session_resources import SessionResourceView
    from omnigent.spec.types import AgentSpec, ExecutorSpec
    from tests.runner.conftest import (
        _FakeProcessManager,
        _runner_client,
        _ScriptedHarnessClient,
    )

    monkeypatch.setenv("OMNIGENT_HARNESS_V2", "claude,codex,antigravity,cursor")
    conv = "abcdef0123456789abcdef0123456789"
    order: list[str] = []

    class _StubV2Runner:
        def __init__(self) -> None:
            self.bridge = self
            self.client = self
            self.connected = True

        def register_event_listener(self, _listener: object) -> Callable[[], None]:
            return lambda: None

        def needs_session_open(self, _session_id: str) -> bool:
            return False

        def get_session(self, _session_id: str) -> None:
            return None

        def v2_availability_reason(self, _harness_id: str) -> str | None:
            return None

    class _OrderClient(_ScriptedHarnessClient):
        def __init__(self) -> None:
            super().__init__([])
            self.forwarded = asyncio.Event()
            self.forward_count = 0

        def stream(
            self, method: str, url: str, *, json: dict[str, object], timeout: object
        ) -> object:
            self.forward_count += 1
            order.append("forward")
            self.forwarded.set()
            return super().stream(method, url, json=json, timeout=timeout)

    async def _stub_auto_create(
        session_id: str,
        _resource_registry: object,
        _publish_event: object,
        **_kwargs: object,
    ) -> SessionResourceView:
        order.append("recreate")
        return SessionResourceView(
            id="terminal_antigravity_main",
            type="terminal",
            session_id=session_id,
            name="antigravity",
        )

    async def _noop_relay(*_args: object, **_kwargs: object) -> None:
        return None

    async def _resolver(_agent_id: str, _session_id: str | None = None) -> AgentSpec:
        return AgentSpec(
            spec_version=1,
            name="agy-test",
            executor=ExecutorSpec(type="omnigent", config={"harness": "antigravity-native"}),
        )

    def _handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{conv}":
            return httpx.Response(
                200,
                json={
                    "id": conv,
                    "agent_id": "agent-test",
                    "harness": "antigravity-native",
                    "labels": {"omnigent.runner.adapter": "v1"},
                },
            )
        return httpx.Response(200, json={})

    monkeypatch.setattr(
        "omnigent.runner.native.orchestration._auto_create_antigravity_terminal",
        _stub_auto_create,
    )
    monkeypatch.setattr(
        "omnigent.runner.native._auto_create_antigravity_terminal",
        _stub_auto_create,
    )
    monkeypatch.setattr(
        "omnigent.runner.app._ensure_comment_relay_started", _noop_relay, raising=False
    )
    monkeypatch.setattr(
        "omnigent.harnesses.antigravity_native.bridge._BRIDGE_ROOT", tmp_path / "bridges"
    )

    registry = TerminalRegistry()
    instance = make_test_terminal_instance("antigravity", "main", tmp_path / "agy-pane")
    registry._by_conversation[conv] = {("antigravity", "main"): instance}
    pane = PaneRef(
        conv, "terminal_antigravity_main", "antigravity", instance.socket_path, instance
    )
    harness_client = _OrderClient()

    async with httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(_handle),
    ) as server_client:
        app = create_runner_app(
            process_manager=_FakeProcessManager(harness_client),  # type: ignore[arg-type]
            spec_resolver=_resolver,
            server_client=server_client,
            terminal_registry=registry,
            harnessd_v2_runner=_StubV2Runner(),  # type: ignore[arg-type]
        )
        await app.state.native_pane_reaper._reap(pane)
        assert registry.get(conv, "antigravity", "main") is None

        async with _runner_client(app) as client:
            resp = await client.post(
                f"/v1/sessions/{conv}/events",
                json={
                    "type": "message",
                    "role": "user",
                    "model": "agy-test",
                    "content": [{"type": "input_text", "text": "after reap"}],
                    "harness": "antigravity-native",
                },
            )
            assert resp.status_code == 202, resp.text
            await asyncio.wait_for(harness_client.forwarded.wait(), timeout=5.0)
            active = app.state.active_turns.get(conv)
            if active is not None:
                await asyncio.wait_for(active, timeout=5.0)

    assert order == ["recreate", "forward"]
    assert harness_client.forward_count == 1
