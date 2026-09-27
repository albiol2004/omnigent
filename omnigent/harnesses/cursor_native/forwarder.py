"""TUI→web forwarder for the cursor-native harness.

The ``omnigent cursor`` wrapper launches the real ``cursor-agent`` TUI in a
runner-owned tmux pane, and :mod:`omnigent.harnesses.cursor_native.bridge` injects web-UI
messages into it. That covers the web→TUI direction, but the *embedded terminal*
is then the only surface that reflects the agent's work — the Omnigent
conversation view (chat bubbles, title, working spinner) stays empty because
nothing mirrors the TUI's transcript back into the session.

This module is that missing mirror — the cursor analog of
:mod:`omnigent.harnesses.claude_native.forwarder` (which tails Claude Code's JSONL
transcript) and :mod:`omnigent.harnesses.codex_native.forwarder` (which subscribes to the
Codex app-server). cursor-agent has neither a JSONL transcript nor an event
socket; its conversation lives in a **content-addressed SQLite store** at
``~/.cursor/chats/<md5(cwd)>/<chat-id>/store.db``. Each message is a plain-JSON
``blobs`` row (``role`` + ``content``); SQLite ``rowid`` order is conversation
order (the binary Merkle manifest that also lives there is *not* needed). We poll
that store, extract new user/assistant messages, and POST them as
``external_conversation_item`` events — which also seeds the session title from
the first user message (the same hook claude/codex rely on).

Binding a session to ITS chat: several sessions can share one cwd, and each
gets its own chat in the same ``md5(cwd)`` dir, so launch recency is not
ownership (two sessions launched 83 ms apart once mirrored each other's chats).
Fresh launches are therefore pinned — the runner mints the chat id with
``cursor-agent create-chat`` and launches ``--resume <id>``
(:func:`preseed_new_chat_state`); cold resumes are pre-seeded likewise
(:func:`preseed_resume_state`). Only when no pin exists does
:func:`_discover_store` run, and it binds a chat only when this session's own
pane holds it open (``/proc/<pane_pid>/fd``) or, when that is unobservable,
when exactly one candidate exists — never "the newest".

The web-facing ``running``/``idle`` *spinner* edges are intentionally NOT posted
here: the runner's PTY-activity watcher owns those ``session.status`` edges for
cursor-native (see ``_publish_turn_status`` in :mod:`omnigent.runner.app`),
exactly as for claude-native and pi-native. That watcher drives only the web
"Working…" spinner, though — it never wakes a parent orchestrator. So this
forwarder additionally POSTs an ``external_session_status`` event carrying the
turn's outcome (the cursor ``stop`` hook's turn-end markers, tailed via
:mod:`omnigent.harnesses.cursor_native.status`) — the SAME server contract
claude-/codex-/opencode-native use to mark a sub-agent turn terminal and wake its
parent's inbox.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import functools
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

import httpx

from omnigent import native_tmux_kill
from omnigent.harnesses.cursor_native import status as cursor_native_status
from omnigent.harnesses.cursor_native.bridge import (
    FORK_HISTORY_CLOSE_TAG,
    FORK_HISTORY_OPEN_TAG,
    read_tmux_info,
)
from omnigent.inner.native_attachments import ATTACHMENT_MARKER_STRIP_PATTERN
from omnigent.native._native_post_delivery import post_may_have_been_delivered

_logger = logging.getLogger(__name__)

#: Seconds between store polls. Cursor turns run for many seconds/minutes in the
#: TUI, so a sub-second cadence would add load without improving perceived
#: latency; ~0.7s keeps the chat view feeling live.
_DEFAULT_POLL_INTERVAL_S = 0.7
_POST_TIMEOUT_S = 30.0

#: Max length of a mirrored item's ``response_id``. The server stores it in
#: ``conversation_items.response_id``, a ``VARCHAR(64)`` (see
#: ``omnigent.db.db_models.SqlConversationItem``). cursor's content-address blob
#: id is itself a 64-char hash, so an un-capped ``cursor:<blob_id>`` is 71 chars
#: and overflows the column — every mirror POST then 500s and, because the poll
#: loop only advances its high-water rowid after a successful POST, the forwarder
#: wedges on that one message and re-posts it forever. Cap at the column width.
#: ``response_id`` is a non-unique, non-dedup grouping label, so truncation can in
#: theory alias two blobs onto one id — that only groups two messages under one UI
#: response, never data loss.
_RESPONSE_ID_MAX_LEN = 64

#: Consecutive server rejections (a 4xx, or a 5xx such as a failed DB insert) of
#: a single mirror item the poll loop tolerates before it logs and skips past
#: that item. Without this bound a rejected POST never advances ``last_rowid``,
#: so the loop re-POSTs the same item every ``_DEFAULT_POLL_INTERVAL_S`` forever
#: — mirroring nothing after it and flooding the app. A connection-level failure
#: (server unreachable) is deliberately NOT counted here: that is not the item's
#: fault, so it retries indefinitely rather than drop the conversation. At the
#: ~0.7s poll cadence this is a few seconds of retrying — enough to ride out a
#: brief transient rejection while staying firmly bounded.
_MAX_ITEM_POST_ATTEMPTS = 5

# Supervisor backoff (mirrors claude_native_forwarder.supervise_forwarder).
_SUPERVISOR_INITIAL_BACKOFF_S = 1.0
_SUPERVISOR_MAX_BACKOFF_S = 30.0
_SUPERVISOR_HEALTHY_UPTIME_S = 60.0

#: Discovery tolerance: a chat dir whose ``createdAtMs`` is within this many ms
#: *before* the recorded launch time still counts as this session's chat. Covers
#: the small skew between the runner stamping ``launch_epoch_ms`` and cursor
#: writing the chat's ``meta.json`` once the first message lands.
_DISCOVERY_SKEW_MS = 10_000

#: How long after launch the forwarder waits for a *pinned* chat store (a fresh
#: launch whose chat id was minted up front with ``cursor-agent create-chat`` and
#: passed to the TUI as ``--resume <id>``; see :func:`preseed_new_chat_state`)
#: before it gives up on the pin and falls back to discovery. The TUI opens the
#: pinned store within ~1 s of starting, so this only fires when cursor ignored
#: the id (a CLI drift) — then discovery's ownership checks take over.
_PINNED_STORE_GRACE_MS = 60_000

_STATE_FILE = "cursor_forwarder.json"

# fd-table exhaustion (EMFILE/ENFILE) is an environmental, process-wide
# condition, not a per-poll defect: while it lasts every poll fails the same
# way, so the loop warns once when it starts and re-warns at most this often.
_FD_EXHAUSTION_REWARN_S = 60.0

# Let an in-progress hook append finish before treating its record as damaged.
_TURN_OUTCOME_PARSE_ATTEMPTS = 3

# A sibling session's persisted claim (naming the same ``store_path``) counts as
# a LIVE owner only if its heartbeat was refreshed within this window; an older
# claim is treated as a dead session and may be taken over. Generous relative to
# the ~0.7s poll so a brief supervisor backoff/restart never drops a live claim.
_CLAIM_FRESH_MS = 30_000

# cursor wraps the real prompt the user typed in ``<user_query>…</user_query>``
# and prepends a large ``<user_info>…`` context dump as a separate user blob.
# We forward only the former (unwrapped) and skip the latter.
_USER_QUERY_RE = re.compile(r"<user_query>(.*?)</user_query>", re.DOTALL)
# The executor injects ``[Attached: <path>]`` (or the could-not-load marker
# from native_attachments) for web-UI attachments before pasting into the TUI;
# cursor stores them inside the user_query, so strip them from the mirrored bubble.
_ATTACHMENT_MARKER_RE = re.compile(ATTACHMENT_MARKER_STRIP_PATTERN)
# On a fork into cursor, the executor prepends the prior conversation to the
# first user message, fenced in <omnigent_fork_history>…</omnigent_fork_history>
# (cursor_native_bridge.wrap_fork_preamble). cursor stores it inside the
# user_query; strip the whole block so the mirrored bubble shows only the user's
# real text — the copied history already lives in the Omnigent timeline, so
# echoing it here would duplicate it.
#
# The match is non-greedy so it stops at the FIRST close tag: that is always the
# real one, because wrap_fork_preamble defangs any literal sentinels inside the
# replayed transcript (so the block holds exactly one real open/close pair), and
# stopping at the first close preserves a tag in the user's own message that
# sits after it. The trailing alternative strips an UNTERMINATED open block (a
# truncated paste with no close tag) to end-of-text, so it degrades gracefully
# instead of mirroring the whole raw block.
_FORK_HISTORY_RE = re.compile(
    rf"{re.escape(FORK_HISTORY_OPEN_TAG)}.*?{re.escape(FORK_HISTORY_CLOSE_TAG)}"
    rf"|{re.escape(FORK_HISTORY_OPEN_TAG)}.*",
    re.DOTALL,
)

# When an in-pane ``/summarize`` finishes, cursor-agent collapses the prior
# history into a single user blob whose plain-string ``content`` starts with
# this marker (verified against ``~/.cursor/chats/.../store.db``). Real user
# turns are a ``[{type:text}]`` list, never a bare string, so this prefix
# unambiguously identifies the post-compaction rollup. It is the only durable
# signal that the compaction the web UI requested has actually completed —
# cursor-agent has no compaction hook the way Claude Code does — so the
# forwarder maps it to an ``external_compaction_status`` "completed" edge.
_COMPACTION_SUMMARY_PREFIX = "[Previous conversation summary]:"


@dataclass
class _ForwardState:
    """Durable forwarder cursor, persisted to ``bridge_dir/cursor_forwarder.json``.

    :param store_path: Absolute path of the cursor chat store being tailed, or
        ``None`` before one is discovered.
    :param last_rowid: Highest ``blobs.rowid`` already processed for
        ``store_path`` (forwarded or deliberately skipped). The store is
        append-only and content-addressed, so rowids only grow — tracking the
        high-water mark is sufficient dedup with O(1) state.
    :param launch_epoch_ms: This session's launch time, used to break ties when
        two sessions discover the same chat: the earlier-launched (established)
        session keeps it. ``0`` for a cold default.
    :param heartbeat_ms: Wall-clock ms of the last persist. A sibling reads this
        to tell a live owner from a dead session's leftover claim (see
        :func:`_chat_claimed_by_other`). Stamped by :func:`_write_state`.
    :param pinned: ``True`` when ``store_path`` was fixed at launch from a chat id
        minted up front (:func:`preseed_new_chat_state`) and may not exist on
        disk yet. The forwarder then waits for that exact store instead of
        discovering one by recency.
    """

    store_path: str | None = None
    last_rowid: int = 0
    launch_epoch_ms: int = 0
    heartbeat_ms: int = 0
    pinned: bool = False


@dataclass
class _ModelMirrorState:
    """In-memory dedupe for terminal→web model-change mirroring.

    Not persisted: a supervisor restart re-posts the current ``lastUsedModel``
    on the first poll (the server no-ops if it already matches), so the web pill
    re-syncs after a restart without manual action.

    :param observed: Most recent ``lastUsedModel`` seen in the meta row.
    :param posted: Last model id already posted; the dedupe baseline (``None``
        until the first observation is posted).
    """

    observed: str | None = None
    posted: str | None = None


def _read_state(bridge_dir: Path) -> _ForwardState:
    """Load the persisted forward cursor, or a cold default."""
    try:
        raw = (bridge_dir / _STATE_FILE).read_text(encoding="utf-8")
        data = json.loads(raw)
    except (OSError, ValueError):
        return _ForwardState()
    store_path = data.get("store_path")
    last_rowid = data.get("last_rowid")
    launch_epoch_ms = data.get("launch_epoch_ms")
    heartbeat_ms = data.get("heartbeat_ms")
    return _ForwardState(
        store_path=store_path if isinstance(store_path, str) else None,
        last_rowid=last_rowid if isinstance(last_rowid, int) else 0,
        launch_epoch_ms=launch_epoch_ms if isinstance(launch_epoch_ms, int) else 0,
        heartbeat_ms=heartbeat_ms if isinstance(heartbeat_ms, int) else 0,
        pinned=data.get("pinned") is True,
    )


def _write_state(bridge_dir: Path, state: _ForwardState) -> bool:
    """Atomically persist the forward cursor (tmp write + rename).

    :returns: ``True`` on success. A failure is logged (not silently swallowed)
        and returns ``False`` — the in-memory cursor still guards against
        within-process re-posting; only a crash before a successful persist
        could re-post, so a persistent write failure is worth surfacing.
    """
    try:
        bridge_dir.mkdir(parents=True, exist_ok=True)
        tmp = bridge_dir / (_STATE_FILE + ".tmp")
        tmp.write_text(
            json.dumps(
                {
                    "store_path": state.store_path,
                    "last_rowid": state.last_rowid,
                    "launch_epoch_ms": state.launch_epoch_ms,
                    # Stamp the heartbeat at persist time so every poll refreshes
                    # the chat claim; a peer treats a claim older than
                    # ``_CLAIM_FRESH_MS`` as a dead session it may take over.
                    "heartbeat_ms": int(time.time() * 1000),
                    "pinned": state.pinned,
                }
            ),
            encoding="utf-8",
        )
        os.replace(tmp, bridge_dir / _STATE_FILE)
        return True
    except OSError:
        _logger.warning(
            "cursor forwarder could not persist state to %s", bridge_dir, exc_info=True
        )
        return False


def clear_cursor_bridge_state(bridge_dir: Path) -> None:
    """Remove the persisted forward cursor so a re-created terminal starts clean.

    Mirrors codex's ``clear_bridge_state``: the runner calls this when it
    re-creates a cursor terminal, so a stale ``store_path``/``last_rowid`` from a
    prior terminal can't make the new forwarder resume the wrong chat or carry a
    stale high-water rowid.
    """
    with contextlib.suppress(OSError):
        (bridge_dir / _STATE_FILE).unlink()


def _chat_claimed_by_other(bridge_dir: Path, store_path: Path, my_launch_ms: int) -> bool:
    """Whether another LIVE session is already mirroring *store_path*.

    Sessions in one cwd share one ``md5(cwd)`` chats dir (each with its own
    chat), and a resumed or discovered store can still be named by two bridge
    dirs — without this guard both would mirror it into two separate
    conversations (the duplicate-session bug). It only protects a chat whose
    real owner binds FIRST; it does not stop a session from binding a sibling's
    chat that nobody has claimed yet — deterministic pinning
    (:func:`preseed_new_chat_state`) and pane ownership in
    :func:`_discover_store` cover that.
    A sibling bridge dir under the same root claims the chat when its persisted
    state names the same store with a heartbeat fresher than ``_CLAIM_FRESH_MS``.
    Ties resolve toward the EARLIER-launched session (then the lexicographically
    smaller bridge-dir name, for a deterministic, symmetric verdict), so the
    established session keeps the chat and a duplicate later launch yields.

    :param bridge_dir: This session's bridge dir (its parent is the shared root).
    :param store_path: The cursor chat store this session would mirror.
    :param my_launch_ms: This session's ``launch_epoch_ms``.
    :returns: ``True`` if a different live session owns the chat (so this session
        should not mirror it); ``False`` otherwise.
    """
    root = bridge_dir.parent
    if not root.is_dir():
        return False
    target = str(store_path)
    now_ms = int(time.time() * 1000)
    me = bridge_dir.name
    for sibling in root.iterdir():
        if sibling.name == me or not sibling.is_dir():
            continue
        other = _read_state(sibling)
        if other.store_path != target:
            continue
        if now_ms - other.heartbeat_ms > _CLAIM_FRESH_MS:
            continue  # stale claim — the owning session is gone; ignore it
        if other.launch_epoch_ms < my_launch_ms:
            return True
        if other.launch_epoch_ms == my_launch_ms and sibling.name < me:
            return True
    return False


def _fd_exhaustion_errno(exc: BaseException) -> int | None:
    """Return EMFILE/ENFILE if *exc* (or its cause chain) is fd exhaustion.

    Walks explicit causes only (``raise … from exc``, e.g. httpx wrapping the
    socket error), not implicit context, so an unrelated error raised while
    handling an fd failure is not misclassified.
    """
    current: BaseException | None = exc
    for _ in range(10):  # bound the walk against pathological cause cycles
        if current is None:
            return None
        if isinstance(current, OSError) and current.errno in (errno.EMFILE, errno.ENFILE):
            return current.errno
        current = current.__cause__
    return None


def _get_current_rowid(store_path: Path) -> int:
    """Return the highest rowid currently in *store_path*, or 0 on any error."""
    sql = "SELECT MAX(rowid) FROM blobs"
    for uri, use_uri in ((f"file:{store_path}?mode=ro", True), (str(store_path), False)):
        try:
            con = sqlite3.connect(uri, timeout=5.0, uri=use_uri)
        except sqlite3.Error:
            continue
        try:
            row = con.execute(sql).fetchone()
            return int(row[0]) if row and row[0] is not None else 0
        except sqlite3.Error:
            continue
        finally:
            con.close()
    return 0


def preseed_resume_state(
    bridge_dir: Path,
    workspace: str,
    chat_id: str,
    launch_epoch_ms: int,
) -> bool:
    """Pre-seed the bridge state for a cold resume of a cursor-native session.

    On cold resume ``cursor-agent --resume <chatId>`` loads an existing chat
    store whose ``meta.json`` creation timestamp predates this launch.
    ``_discover_store``'s recency filter would therefore miss it, leaving the
    forwarder stuck in an empty-discovery loop and new messages unmirrored.

    Writing the known store path + current rowid here lets the forwarder skip
    discovery entirely and start tailing only messages posted after the resume.

    External contract (verified empirically against the current cursor build):
    ``cursor-agent --resume`` reuses the SAME chat store and *appends* new turns
    at higher rowids — it does not re-write prior turns as new blobs. Seeding
    ``last_rowid`` to the current max therefore mirrors only post-resume turns,
    with no duplicate-history re-post. If a future cursor build re-appended the
    prior conversation at rowids past the seed, those would be re-mirrored as
    duplicates — the e2e gate (cursor-sdk-e2e-dev) is the guard for that drift.

    :param bridge_dir: Per-session bridge directory (``bridge_dir_for_session_id``).
    :param workspace: Realpath-normalised workspace (must match the cursor TUI cwd
        so the store hash aligns).
    :param chat_id: The cursor chat id (``external_session_id``).
    :param launch_epoch_ms: Wall-clock ms of this terminal launch (used for the
        claim-ownership heartbeat).
    :returns: ``True`` when the store was found and state was written; ``False``
        when the store doesn't exist yet (unlikely on resume, but safe to handle).
    """
    store_path = _cursor_chats_root() / _workspace_hash(workspace) / chat_id / "store.db"
    if not store_path.exists():
        return False
    last_rowid = _get_current_rowid(store_path)
    _write_state(
        bridge_dir,
        _ForwardState(
            store_path=str(store_path),
            last_rowid=last_rowid,
            launch_epoch_ms=launch_epoch_ms,
        ),
    )
    return True


def chat_store_path(workspace: str, chat_id: str) -> Path:
    """Return where cursor keeps *chat_id*'s store for a TUI run in *workspace*."""
    return _cursor_chats_root() / _workspace_hash(workspace) / chat_id / "store.db"


def preseed_new_chat_state(
    bridge_dir: Path,
    workspace: str,
    chat_id: str,
    launch_epoch_ms: int,
) -> Path:
    """Pin a FRESH launch to the chat id minted for it before the TUI starts.

    The runner mints a chat id with ``cursor-agent create-chat`` and launches the
    TUI with ``--resume <id>``. ``create-chat`` only returns the id — it writes
    nothing under ``~/.cursor/chats`` — and the TUI creates
    ``<md5(cwd)>/<id>/store.db`` when it starts (verified live against
    2026.09.26-dd393fe). So unlike :func:`preseed_resume_state` the store may
    not exist yet: the state is written ``pinned`` with ``last_rowid=0`` and the
    forwarder waits for that exact store instead of discovering one by recency.

    This is what makes same-workspace launches deterministic: two sessions
    started milliseconds apart in one cwd share one ``md5(cwd)`` chats dir, and
    recency discovery could hand each the other's chat. With a pinned id there
    is nothing to guess.

    :param bridge_dir: Per-session bridge directory.
    :param workspace: Realpath-normalised workspace (the TUI's cwd).
    :param chat_id: The minted, validated cursor chat id.
    :param launch_epoch_ms: Wall-clock ms of this terminal launch.
    :returns: The pinned store path.
    """
    store_path = chat_store_path(workspace, chat_id)
    _write_state(
        bridge_dir,
        _ForwardState(
            store_path=str(store_path),
            last_rowid=0,
            launch_epoch_ms=launch_epoch_ms,
            pinned=True,
        ),
    )
    return store_path


def bound_store_path(bridge_dir: Path) -> Path | None:
    """Return the store this session's forwarder is bound (or pinned) to, if any.

    Sibling tailers of the same chat (the tool-approval detector) follow this
    instead of running their own discovery, so they can never pick a different
    chat than the one the forwarder mirrors. The path may not exist yet for a
    freshly pinned launch.
    """
    store_path = _read_state(bridge_dir).store_path
    return Path(store_path) if store_path else None


def _cursor_chats_root() -> Path:
    """Return ``~/.cursor/chats`` for the process's HOME (shared with the TUI)."""
    return Path.home() / ".cursor" / "chats"


def _workspace_hash(workspace: str) -> str:
    """Return cursor's chat-dir key for *workspace* (``md5`` of the path)."""
    # The algorithm is cursor's own chat-dir naming scheme, so it must stay
    # md5 for store discovery to find cursor's dirs; usedforsecurity=False
    # keeps it working on FIPS-enabled OpenSSL builds.
    return hashlib.md5(workspace.encode("utf-8"), usedforsecurity=False).hexdigest()


def _chat_meta(chat_dir: Path) -> dict[str, object]:
    """Return *chat_dir*'s parsed ``meta.json`` (``{}`` if missing/unreadable)."""
    try:
        meta = json.loads((chat_dir / "meta.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return meta if isinstance(meta, dict) else {}


def _meta_cwd_real(meta: dict[str, object]) -> str | None:
    """Return the realpath of ``meta.json``'s ``cwd``, or ``None`` if absent/invalid."""
    cwd = meta.get("cwd")
    if not isinstance(cwd, str) or not cwd:
        return None
    return os.path.realpath(cwd)


#: Reads the chat stores this session's own TUI holds open: ``bridge_dir`` →
#: realpaths of ``.../<chat>/store.db`` open in the pane process tree, or
#: ``None`` when ownership cannot be observed (no pane pid yet, no ``/proc``).
PaneStoreReader = Callable[[Path], frozenset[str] | None]

# (socket_path, tmux_target) → pane pid, so discovery polls don't spawn a
# ``tmux list-panes`` every 0.7 s. A re-created terminal gets a new socket.
_PANE_PID_CACHE: dict[tuple[str, str], int] = {}


def _pane_pid(bridge_dir: Path) -> int | None:
    """Return the pid of this session's cursor TUI pane, or ``None``."""
    pid = native_tmux_kill.recorded_tmux_pid(bridge_dir)
    if pid is not None:
        return pid
    info = read_tmux_info(bridge_dir)
    if info is None:
        return None
    key = (info["socket_path"], info["tmux_target"])
    cached = _PANE_PID_CACHE.get(key)
    if cached is not None and Path(f"/proc/{cached}").exists():
        return cached
    pid = native_tmux_kill.tmux_pane_pid(*key)
    if pid is not None:
        _PANE_PID_CACHE[key] = pid
    return pid


def _process_tree(root_pid: int, proc: Path) -> set[int]:
    """Return *root_pid* plus all its descendants, from ``/proc/*/stat``."""
    children: dict[int, list[int]] = {}
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text(encoding="utf-8", errors="replace")
            # ``pid (comm) state ppid ...`` — comm may contain spaces/parens.
            ppid = int(stat[stat.rindex(")") + 1 :].split()[1])
        except (OSError, ValueError, IndexError):
            continue
        children.setdefault(ppid, []).append(int(entry.name))
    tree = {root_pid}
    stack = [root_pid]
    while stack:
        for child in children.get(stack.pop(), ()):
            if child not in tree:
                tree.add(child)
                stack.append(child)
    return tree


def _pane_held_stores(bridge_dir: Path, *, proc: Path = Path("/proc")) -> frozenset[str] | None:
    """Return the cursor chat stores held open by this session's pane processes.

    The cursor TUI opens its chat's ``store.db`` (plus ``-wal``/``-shm``) at
    startup and keeps it open (verified live: ``/proc/<pane_pid>/fd`` →
    ``~/.cursor/chats/<md5(cwd)>/<id>/store.db``), so the fd table is ground
    truth for which chat THIS session's terminal is on — no timing involved.

    :param bridge_dir: This session's bridge dir (``tmux.json`` → pane pid).
    :param proc: ``/proc`` root (tests point this at a fake tree).
    :returns: Realpaths of held ``store.db`` files (possibly empty while the TUI
        is still starting), or ``None`` when ownership cannot be observed.
    """
    if not proc.is_dir():
        return None
    pid = _pane_pid(bridge_dir)
    if pid is None or not (proc / str(pid)).is_dir():
        return None
    held: set[str] = set()
    for member in _process_tree(pid, proc):
        fd_dir = proc / str(member) / "fd"
        try:
            fds = list(fd_dir.iterdir())
        except OSError:
            continue
        for fd in fds:
            try:
                target = os.readlink(fd)
            except OSError:
                continue
            if target.endswith("/store.db"):
                held.add(os.path.realpath(target))
    return frozenset(held)


def _discover_store(
    workspace: str,
    launch_epoch_ms: int,
    *,
    held_stores: frozenset[str] | None = None,
) -> Path | None:
    """Locate this session's cursor chat store under ``~/.cursor/chats`` (fallback).

    Fresh launches are normally pinned to a pre-minted chat id and never get
    here (see :func:`preseed_new_chat_state`); this is the safety net when that
    pin was unavailable.

    cursor names each workspace's chat dir ``md5(<cwd>)`` and each chat
    ``<chat-id>`` with a ``meta.json`` carrying ``createdAtMs`` and ``cwd``.
    Several sessions can run in ONE cwd — each with its own chat in the same
    ``md5(cwd)`` dir — so "the newest chat since launch" is NOT ownership: a
    sibling launched milliseconds earlier creates a chat inside our window
    before ours exists (the 2026-09-27 cross-wire). Candidates are chats created
    at/after launch minus a small skew under the exact ``md5(workspace)`` dir;
    if that dir has none, chats elsewhere whose ``meta.json`` ``cwd``
    realpath-equals this workspace (a genuine path-hash mismatch, e.g. a
    symlinked workspace path). A chat whose ``cwd`` is a different directory —
    or, outside the exact dir, is missing/unreadable — is never a candidate.

    Binding rule:

    - With ``held_stores`` (this session's pane processes' open stores, see
      :func:`_pane_held_stores`): bind the one candidate our own TUI holds
      open; if none (ours not open yet) return ``None`` — never a sibling's.
    - Without it (ownership unobservable): bind only a UNIQUE candidate; two or
      more are ambiguous and return ``None``. The newest is never taken.

    ``None`` means "not yet"; the caller keeps polling.

    :param workspace: The session's working directory, exactly as passed to the
        cursor TUI.
    :param launch_epoch_ms: Wall-clock ms when this terminal launched; only
        chats created at/after this (minus a small skew) are candidates.
    :param held_stores: Realpaths of stores this session's pane holds open, or
        ``None`` when unknown.
    :returns: The matching ``store.db`` path, or ``None`` if none (yet).
    """
    candidates = _discovery_candidates(workspace, launch_epoch_ms)
    if held_stores is not None:
        owned = [c for c in candidates if os.path.realpath(c) in held_stores]
        if len(owned) == 1:
            return owned[0]
        if candidates:
            _logger.debug(
                "cursor-native discovery: %d candidate chat(s) for %r, %d held open by "
                "this session's pane; not binding yet",
                len(candidates),
                workspace,
                len(owned),
            )
        return None
    if len(candidates) == 1:
        return candidates[0]
    if candidates:
        _logger.debug(
            "cursor-native discovery: %d candidate chats for %r and no pane ownership "
            "evidence; ambiguous, not binding",
            len(candidates),
            workspace,
        )
    return None


def _discovery_candidates(workspace: str, launch_epoch_ms: int) -> list[Path]:
    """Return qualifying chat stores for *workspace*, newest first (see ``_discover_store``)."""
    root = _cursor_chats_root()
    floor_ms = launch_epoch_ms - _DISCOVERY_SKEW_MS
    workspace_real = os.path.realpath(workspace)
    exact_dir = root / _workspace_hash(workspace)
    # Primary case: the workspace is realpath-normalized on both the launch and
    # forwarder sides, so cursor's own ``md5(cwd)`` dir == ``exact_dir``.
    exact = _scan_hash_dir(exact_dir, floor_ms, workspace_real)
    if exact:
        return exact
    # Fallback ONLY for a path-hash mismatch, and ONLY for chats that prove they
    # belong to this workspace via ``meta.json`` ``cwd``.
    if not root.is_dir():
        return []
    matches: list[tuple[int, Path]] = []
    for hash_dir in sorted(root.iterdir()):
        if hash_dir == exact_dir or not hash_dir.is_dir():
            continue
        for chat_dir in hash_dir.iterdir():
            store = chat_dir / "store.db"
            if not store.is_file():
                continue
            meta = _chat_meta(chat_dir)
            if _meta_cwd_real(meta) != workspace_real:
                continue
            created = meta.get("createdAtMs")
            if isinstance(created, int) and created >= floor_ms:
                matches.append((created, store))
    matches.sort(key=lambda m: m[0], reverse=True)
    return [store for _created, store in matches]


def _scan_hash_dir(hash_dir: Path, floor_ms: int, workspace_real: str) -> list[Path]:
    """Return qualifying chat stores in *hash_dir*, newest ``createdAtMs`` first.

    Chats under the exact ``md5(workspace)`` dir are trusted by their location,
    so a ``meta.json`` without ``cwd`` still qualifies (older cursor builds). A
    chat whose ``cwd`` names a *different* realpath contradicts that location
    (should be impossible — cursor keys the dir by ``md5(cwd)``); it is skipped
    rather than trusted, and logged at debug level. Several qualifying chats are
    normal when sessions share a cwd; :func:`_discover_store` decides which (if
    any) is ours.
    """
    found: list[tuple[int, Path]] = []
    if not hash_dir.is_dir():
        return []
    for chat_dir in hash_dir.iterdir():
        store = chat_dir / "store.db"
        if not store.is_file():
            continue
        meta = _chat_meta(chat_dir)
        cwd_real = _meta_cwd_real(meta)
        if cwd_real is not None and cwd_real != workspace_real:
            _logger.debug(
                "cursor-native discovery: skipping chat %s — meta cwd %r does not "
                "match workspace %r",
                chat_dir,
                cwd_real,
                workspace_real,
            )
            continue
        created = meta.get("createdAtMs")
        created = created if isinstance(created, int) else 0
        if created >= floor_ms:
            found.append((created, store))
    found.sort(key=lambda f: f[0], reverse=True)
    return [store for _created, store in found]


def _content_text(content: object) -> str:
    """Join the ``text`` of a cursor message's content (str or part list)."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = [
            p.get("text", "")
            for p in content
            if isinstance(p, dict) and p.get("type") == "text" and isinstance(p.get("text"), str)
        ]
        return "".join(parts)
    return ""


def _strip_control_chars(text: str) -> str:
    """Drop C0 control bytes cursor embeds in stored prompts (keep \\n and \\t)."""
    return "".join(ch for ch in text if ch >= " " or ch in "\n\t")


def _unwrap_user_query(text: str) -> str | None:
    """Return the human prompt from a stored user blob, or ``None`` to skip it.

    A real user turn is wrapped in ``<user_query>…</user_query>``; the large
    ``<user_info>…`` context dump cursor prepends has no such wrapper and is not
    a conversation message, so it is skipped.
    """
    match = _USER_QUERY_RE.search(text)
    if match is None:
        return None
    inner = _FORK_HISTORY_RE.sub("", _strip_control_chars(match.group(1)))
    inner = _ATTACHMENT_MARKER_RE.sub("", inner)
    return inner.strip() or None


@dataclass
class _MirrorItem:
    """One conversation item ready to POST, plus the rowid that produced it."""

    rowid: int
    item_type: str
    item_data: dict[str, object]
    response_id: str


def _read_blob_rows(store_path: Path, last_rowid: int) -> list[tuple[int, str, object]]:
    """Return ``(rowid, id, data)`` for blobs with ``rowid > last_rowid``.

    A *live* cursor chat keeps almost all of its data in the ``-wal`` sidecar
    (the main ``store.db`` is nearly empty until cursor checkpoints), so the
    store must be opened in a way that reads the WAL. ``?mode=ro&immutable=1``
    is wrong — it tells SQLite the file never changes and to ignore the WAL,
    yielding an empty database (``no such table: blobs``). ``mode=ro`` reads the
    WAL via the live ``-shm``; a plain connection is the fallback for the rare
    window where ``-shm`` is momentarily absent. Both are read-only in practice
    (only SELECTs are issued).
    """
    sql = "SELECT rowid, id, data FROM blobs WHERE rowid > ? ORDER BY rowid"
    for uri, use_uri in ((f"file:{store_path}?mode=ro", True), (str(store_path), False)):
        try:
            con = sqlite3.connect(uri, timeout=5.0, uri=use_uri)
        except sqlite3.Error:
            continue
        try:
            return cast(
                list[tuple[int, str, object]],
                con.execute(sql, (last_rowid,)).fetchall(),
            )
        except sqlite3.Error:
            continue
        finally:
            con.close()
    return []


def _read_last_used_model(store_path: Path) -> str | None:
    """Return the chat's currently-selected model id, or ``None`` if unavailable.

    cursor records the active model in the ``meta`` table under key ``"0"`` as a
    hex-encoded JSON blob carrying ``lastUsedModel`` — the *base* model id (e.g.
    ``"gpt-5.2"``, ``"claude-opus-4-6"``), the same namespace the live CLI
    catalog parser and the ``/model`` picker use, so a mirrored value matches a
    picker option. It
    updates in place whenever the user switches model in the TUI, so polling it
    is how the web picker learns of a terminal-side switch (the reverse of
    :func:`omnigent.harnesses.cursor_native.bridge.inject_model_command`).

    Opened ``mode=ro`` (with a plain-connection fallback) for the same
    WAL-reading reason as :func:`_read_blob_rows`; only a SELECT is issued.

    :param store_path: The cursor chat store to read.
    :returns: The ``lastUsedModel`` id, or ``None`` when the meta row is absent,
        not yet written, or malformed.
    """
    sql = "SELECT value FROM meta"
    for uri, use_uri in ((f"file:{store_path}?mode=ro", True), (str(store_path), False)):
        try:
            con = sqlite3.connect(uri, timeout=5.0, uri=use_uri)
        except sqlite3.Error:
            continue
        try:
            rows = con.execute(sql).fetchall()
        except sqlite3.Error:
            continue
        finally:
            con.close()
        for (value,) in rows:
            model = _last_used_model_from_meta_value(value)
            if model is not None:
                return model
        return None
    return None


def _last_used_model_from_meta_value(value: object) -> str | None:
    """Decode one ``meta.value`` cell and return its ``lastUsedModel``, if any.

    The cell is hex-encoded JSON text (cursor stores it that way); decode the
    hex, parse the JSON, and pull a non-empty ``lastUsedModel`` string.
    """
    if isinstance(value, str):
        try:
            raw: bytes = bytes.fromhex(value)
        except ValueError:
            return None
    elif isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
    else:
        return None
    try:
        obj = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(obj, dict):
        return None
    model = obj.get("lastUsedModel")
    if isinstance(model, str) and model.strip():
        return model.strip()
    return None


async def _post_model_change_if_new(
    client: httpx.AsyncClient,
    *,
    session_id: str,
    state: _ModelMirrorState,
    model: str | None,
) -> None:
    """Mirror the terminal-observed model to ``model_override``, deduped.

    Posts ``external_model_change`` whenever the observed base model id differs
    from what we last posted — *including the very first observation*. Unlike
    claude-native (which seeds the first value without posting, because its pill
    already falls back to a Claude-ish ``llmModel``), cursor must post the first
    observation: a cursor-native session has no per-session llm model, so an
    un-pinned session falls back to omnigent's default (e.g. "fable") in the Web
    UI pill — meaningless for cursor. Surfacing the real model immediately fixes
    that and makes the picker highlight correct from the first poll. Safe to
    post the first value because cursor has no bind-time sticky-model handoff to
    clobber (see ``nativeModelFamilyForSession`` in the web store — cursor is
    not a native model family), and the server no-ops when the value already
    matches ``model_override``.

    Best-effort: a failed POST leaves ``posted`` behind ``observed`` so the next
    poll retries.

    :param client: Omnigent HTTP client.
    :param session_id: Omnigent session/conversation id.
    :param state: Per-session dedupe state, mutated in place.
    :param model: Model id observed this poll, or ``None`` when the meta row
        carried no usable id (does not clear a previously-observed value).
    """
    if model is not None:
        state.observed = model
    if state.observed is None or state.observed == state.posted:
        return
    try:
        resp = await client.post(
            f"/v1/sessions/{session_id}/events",
            json={"type": "external_model_change", "data": {"model": state.observed}},
        )
        resp.raise_for_status()
        state.posted = state.observed
    except httpx.HTTPError:
        # Leave posted behind observed so the next poll retries.
        _logger.warning(
            "Failed to mirror cursor model change to session=%s; web picker may lag",
            session_id,
        )


def _read_new_items(store_path: Path, last_rowid: int, agent_name: str) -> list[_MirrorItem]:
    """Read role-bearing blobs with ``rowid > last_rowid`` as conversation items.

    Reads the latest WAL-committed state each call so new messages surface while
    the TUI keeps writing.

    :param store_path: The cursor chat store to read.
    :param last_rowid: High-water rowid already processed.
    :param agent_name: Agent label stamped on assistant items.
    :returns: New items in conversation (rowid) order; the caller advances its
        cursor to the max rowid returned even for skipped (system/context) rows.
    """
    items: list[_MirrorItem] = []
    rows = _read_blob_rows(store_path, last_rowid)
    for rowid, blob_id, data in rows:
        item = _blob_to_item(rowid, blob_id, data, agent_name)
        if item is not None:
            items.append(item)
        else:
            # A skipped row (system prompt, context dump, non-JSON Merkle node)
            # still advances the cursor so it is never reconsidered: emit a
            # sentinel carrying just the rowid.
            items.append(_MirrorItem(rowid=rowid, item_type="", item_data={}, response_id=""))
    return items


def _blob_to_item(rowid: int, blob_id: str, data: object, agent_name: str) -> _MirrorItem | None:
    """Convert one ``blobs`` row to a mirror item, or ``None`` to skip it."""
    if isinstance(data, (bytes, bytearray)):
        try:
            data = data.decode("utf-8")
        except UnicodeDecodeError:
            return None  # binary Merkle-tree node, not a message
    if not isinstance(data, str):
        return None
    try:
        obj = json.loads(data)
    except ValueError:
        return None
    if not isinstance(obj, dict):
        return None
    role = obj.get("role")
    response_id = f"cursor:{blob_id}"[:_RESPONSE_ID_MAX_LEN]
    if role == "user":
        content = obj.get("content")
        if isinstance(content, str):
            # Cursor stores lifecycle notifications and compaction rollups as
            # strings; real user turns use a ``[{type:text}]`` content list.
            if content.startswith(_COMPACTION_SUMMARY_PREFIX):
                return _MirrorItem(
                    rowid=rowid,
                    item_type="compaction_completed",
                    item_data={},
                    response_id=response_id,
                )
            return None
        prompt = _unwrap_user_query(_content_text(content))
        if not prompt:
            return None
        return _MirrorItem(
            rowid=rowid,
            item_type="message",
            item_data={"role": "user", "content": [{"type": "input_text", "text": prompt}]},
            response_id=response_id,
        )
    if role == "assistant":
        text = _content_text(obj.get("content")).strip()
        if not text:
            return None  # reasoning-only / tool-only turn with no prose
        return _MirrorItem(
            rowid=rowid,
            item_type="message",
            item_data={
                "role": "assistant",
                "agent": agent_name,
                "content": [{"type": "output_text", "text": text}],
            },
            response_id=response_id,
        )
    return None  # system or other scaffolding


async def _patch_external_session_id(
    client: httpx.AsyncClient, *, session_id: str, chat_id: str
) -> None:
    """PATCH the Omnigent session with the cursor chat id for cold-resume.

    Best-effort: logs on failure but does not raise so the forwarder loop
    continues mirroring even if the PATCH can't be delivered.
    """
    try:
        resp = await client.patch(
            f"/v1/sessions/{session_id}",
            json={"external_session_id": chat_id},
        )
        if resp.status_code >= 400:
            _logger.warning(
                "AP rejected external_session_id PATCH (%s); session=%s chat_id=%s",
                resp.status_code,
                session_id,
                chat_id,
            )
    except httpx.HTTPError:
        _logger.warning(
            "Transient error PATCHing external_session_id; session=%s — will not retry",
            session_id,
        )


async def _post_external_session_status(
    client: httpx.AsyncClient,
    *,
    session_id: str,
    status: str,
    turn_outcome: str | None = None,
    turn_end: dict[str, object] | None = None,
) -> None:
    """POST one ``external_session_status`` event to the Sessions API.

    For a sub-agent conversation the server maps the outcome to a terminal
    event that wakes the parent orchestrator's inbox — the SAME contract
    claude-/codex-/opencode-native use (see their ``_post_external_session_status``
    / ``_post_status``). cursor-agent exposes turn completion only through its
    ``stop`` hook, which records a marker
    (:func:`omnigent.harnesses.cursor_native.status.record_turn_end`); this turns that
    marker into the authoritative wake signal. The PTY-activity watcher's
    ``session.status: idle`` edge only drives the web spinner and never wakes a
    parent, which is why this explicit post is required.

    :raises httpx.HTTPError: If the Omnigent request fails or is rejected.
    """
    data: dict[str, object] = {"status": status}
    if turn_outcome is not None:
        data["turn_outcome"] = turn_outcome
    if turn_end is not None:
        data["turn_end"] = turn_end
    resp = await client.post(
        f"/v1/sessions/{session_id}/events",
        json={"type": "external_session_status", "data": data},
    )
    resp.raise_for_status()


async def _post_conversation_item(
    client: httpx.AsyncClient, *, session_id: str, item: _MirrorItem
) -> None:
    """POST one mirrored item as an ``external_conversation_item`` event."""
    resp = await client.post(
        f"/v1/sessions/{session_id}/events",
        json={
            "type": "external_conversation_item",
            "data": {
                "item_type": item.item_type,
                "item_data": item.item_data,
                "response_id": item.response_id,
            },
        },
    )
    resp.raise_for_status()


async def _post_external_compaction_status(
    client: httpx.AsyncClient, *, session_id: str, status: str
) -> None:
    """POST one ``external_compaction_status`` event to the Sessions API.

    The server republishes this as the ``response.compaction.completed`` SSE the
    web UI already renders, upgrading the "Compacting conversation…" spinner
    (raised by the runner when it submitted ``/summarize``) to the permanent
    "Conversation compacted" marker. Posting it only when the summary blob
    actually appears is what makes the marker track cursor-agent's real
    progress instead of firing the instant the command was submitted. Mirrors
    :func:`omnigent.harnesses.claude_native.forwarder._post_external_compaction_status`.

    :param client: Omnigent HTTP client.
    :param session_id: Omnigent session/conversation id.
    :param status: Compaction status value, e.g. ``"completed"``.
    :raises httpx.HTTPError: If the Omnigent request fails or is rejected.
    """
    resp = await client.post(
        f"/v1/sessions/{session_id}/events",
        json={
            "type": "external_compaction_status",
            "data": {"status": status},
        },
    )
    resp.raise_for_status()


async def _persist_native_compaction_item(
    client: httpx.AsyncClient,
    *,
    session_id: str,
    store_path: Path,
) -> None:
    """Persist a compaction boundary item to the conversation store."""
    resp = await client.get(
        f"/v1/sessions/{session_id}/items",
        params={"limit": 1, "order": "desc"},
    )
    resp.raise_for_status()
    items = resp.json().get("data", [])
    last_item_id = items[0]["id"] if items else f"compact_boundary_{session_id}"

    compacted_messages = None
    try:
        rows = _read_blob_rows(store_path, 0)
        msgs = []
        for _rowid, _blob_id, raw_data in rows:
            if isinstance(raw_data, (bytes, bytearray)):
                try:
                    raw_data = raw_data.decode("utf-8")
                except UnicodeDecodeError:
                    continue
            if not isinstance(raw_data, str):
                continue
            try:
                obj = json.loads(raw_data)
            except (json.JSONDecodeError, TypeError):
                continue
            if not isinstance(obj, dict):
                continue
            role = obj.get("role")
            content = obj.get("content")
            if role in ("user", "assistant") and content:
                text = content if isinstance(content, str) else _content_text(content).strip()
                if text:
                    block_type = "input_text" if role == "user" else "output_text"
                    msgs.append(
                        {
                            "type": "message",
                            "role": role,
                            "content": [{"type": block_type, "text": text}],
                        }
                    )
        if msgs:
            compacted_messages = msgs
    except Exception:
        _logger.debug("Failed to read cursor store for compaction persist", exc_info=True)

    compaction_data = {
        "summary": "[Cursor compaction — context was compacted via /summarize]",
        "last_item_id": last_item_id,
        "model": "unknown",
        "token_count": 0,
    }
    if compacted_messages:
        compaction_data["compacted_messages"] = compacted_messages

    resp = await client.post(
        f"/v1/sessions/{session_id}/events",
        json={"type": "compaction", "data": compaction_data},
    )
    resp.raise_for_status()


#: Durable transcript-ACK + posted-receipt state for opted-in sessions.
RECEIPT_STATE_FILE = "cursor_receipt_forwarder.json"

#: Maximum skipped (unacknowledged) rowids carried in a receipt.
_MAX_UNACKED_ROWIDS = 32


@dataclass
class _ReceiptState:
    """Transcript ACK watermark and last posted receipt for one chat store.

    :param store_path: Store the watermark belongs to.
    :param acked_through_rowid: Every row up to here was either mirrored with a
        2xx or is not a mirrored row; skipped rows are listed in ``unacked``.
    :param unacked_rowids: Rows the mirror skipped without a server ACK.
    :param posted_key: ``[epoch, turn_seq]`` of the last posted receipt.
    :param posted_rev: ``rev`` of the last posted receipt.
    :param posted_digest: Content digest of the last posted receipt (sans rev).
    :param posted_outcome: Turn outcome the turn's first terminal post carried
        (``None`` when it carried none); a receipt re-post repeats it.
    :param base_rowid: Forward cursor when this epoch bound the store; rows at
        or below it belong to a prior terminal and are outside the epoch.
    """

    store_path: str | None = None
    base_rowid: int = 0
    acked_through_rowid: int = 0
    unacked_rowids: list[int] | None = None
    posted_key: list[int] | None = None
    posted_rev: int = 0
    posted_digest: str | None = None
    posted_outcome: str | None = None


def _read_receipt_state(bridge_dir: Path) -> _ReceiptState | None:
    try:
        data = json.loads((bridge_dir / RECEIPT_STATE_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    unacked = data.get("unacked_rowids")
    posted_key = data.get("posted_key")
    return _ReceiptState(
        store_path=data.get("store_path") if isinstance(data.get("store_path"), str) else None,
        base_rowid=int(data.get("base_rowid") or 0),
        acked_through_rowid=int(data.get("acked_through_rowid") or 0),
        unacked_rowids=[int(r) for r in unacked] if isinstance(unacked, list) else [],
        posted_key=list(posted_key) if isinstance(posted_key, list) else None,
        posted_rev=int(data.get("posted_rev") or 0),
        posted_digest=data.get("posted_digest")
        if isinstance(data.get("posted_digest"), str)
        else None,
        posted_outcome=data.get("posted_outcome")
        if isinstance(data.get("posted_outcome"), str)
        else None,
    )


def _write_receipt_state(bridge_dir: Path, state: _ReceiptState) -> None:
    tmp = bridge_dir / (RECEIPT_STATE_FILE + ".tmp")
    tmp.write_text(
        json.dumps(
            {
                "store_path": state.store_path,
                "base_rowid": state.base_rowid,
                "acked_through_rowid": state.acked_through_rowid,
                "unacked_rowids": state.unacked_rowids or [],
                "posted_key": state.posted_key,
                "posted_rev": state.posted_rev,
                "posted_digest": state.posted_digest,
                "posted_outcome": state.posted_outcome,
            }
        ),
        encoding="utf-8",
    )
    os.replace(tmp, bridge_dir / RECEIPT_STATE_FILE)


def _note_unacked_row(bridge_dir: Path, state: _ReceiptState | None, rowid: int) -> None:
    """Record a row the mirror skipped without a server ACK, durably.

    Persisted BEFORE the caller advances the forward cursor past *rowid*: the
    cursor is written per item, so a skip held only in memory until the end of
    the pass is forgotten by a forwarder that restarts mid-pass, and the next
    pass's watermark would then report the row as ACKed.
    """
    if state is None:
        return
    state.unacked_rowids = [*(state.unacked_rowids or []), rowid]
    _write_receipt_state(bridge_dir, state)


def read_bound_chat_id(bridge_dir: Path) -> str | None:
    """Return the cursor chat id of the store this session's forwarder tails."""
    store_path = _read_state(bridge_dir).store_path
    return Path(store_path).parent.name if store_path else None


def clear_receipt_forwarder_state(bridge_dir: Path) -> None:
    """Drop the transcript-ACK state so a new terminal epoch starts clean."""
    with contextlib.suppress(OSError):
        (bridge_dir / RECEIPT_STATE_FILE).unlink()


def _bind_receipt_state(
    bridge_dir: Path, current: _ReceiptState | None, store_path: Path, last_rowid: int
) -> _ReceiptState:
    """Return the ACK state for *store_path*, starting a new store at *last_rowid*.

    Rows at or below the forward cursor of a freshly bound store belong to a
    prior terminal (pre-seeded resume) and are outside this epoch's transcript.
    """
    if current is not None and current.store_path == str(store_path):
        return current
    persisted = _read_receipt_state(bridge_dir)
    if persisted is not None and persisted.store_path == str(store_path):
        return persisted
    state = _ReceiptState(
        store_path=str(store_path), base_rowid=last_rowid, acked_through_rowid=last_rowid
    )
    if persisted is not None:
        state.posted_key = persisted.posted_key
        state.posted_rev = persisted.posted_rev
        state.posted_digest = persisted.posted_digest
        state.posted_outcome = persisted.posted_outcome
    return state


def _complete_receipt(
    base: dict[str, object],
    *,
    store_path: Path | None,
    receipt_state: _ReceiptState | None,
    store_max_rowid: int,
) -> dict[str, object]:
    """Add the forwarder-owned ``chat_id`` and ``transcript`` fields to a receipt."""
    acked = receipt_state.acked_through_rowid if receipt_state is not None else 0
    unacked = list((receipt_state.unacked_rowids or []) if receipt_state is not None else [])
    receipt = dict(base)
    receipt["chat_id"] = store_path.parent.name if store_path is not None else None
    receipt["transcript"] = {
        "store_max_rowid": store_max_rowid,
        "acked_through_rowid": acked,
        "unacked_rowids": unacked[-_MAX_UNACKED_ROWIDS:],
        # Every row committed as of this read was ACKed. Cursor may still append
        # after its stop hook, so this never proves the transcript is complete.
        "observed_max_acked": store_path is not None and acked >= store_max_rowid and not unacked,
    }
    return receipt


def _scan_user_rows(store_path: Path, after_rowid: int) -> tuple[list[tuple[int, str]], int]:
    """Return ``[(rowid, binding sha)]`` for ``<user_query>`` rows after *after_rowid*.

    Every user blob with a ``<user_query>`` wrapper is a submitted prompt,
    whatever the mirror later strips from it; its hash covers the raw wrapped
    text under :func:`cursor_native_status.normalize_prompt_text`.

    :returns: The rows and the highest rowid read (``after_rowid`` if none).
    """
    rows: list[tuple[int, str]] = []
    scanned = after_rowid
    for rowid, _blob_id, data in _read_blob_rows(store_path, after_rowid):
        scanned = max(scanned, rowid)
        if isinstance(data, (bytes, bytearray)):
            try:
                data = data.decode("utf-8")
            except UnicodeDecodeError:
                continue
        if not isinstance(data, str):
            continue
        try:
            obj = json.loads(data)
        except ValueError:
            continue
        if not isinstance(obj, dict) or obj.get("role") != "user":
            continue
        content = obj.get("content")
        if not isinstance(content, list):
            continue  # lifecycle notices and compaction rollups are strings
        match = _USER_QUERY_RE.search(_content_text(content))
        if match is not None:
            rows.append((rowid, cursor_native_status.prompt_binding_sha(match.group(1))))
    return rows, scanned


@dataclass
class _UserRowScan:
    """Incremental cache of one epoch's user rows (the store is append-only)."""

    key: tuple[str, int] | None = None
    scanned_through: int = 0
    rows: list[tuple[int, str]] = field(default_factory=list)

    def rows_for(self, store_path: Path, base_rowid: int) -> list[tuple[int, str]]:
        key = (str(store_path), base_rowid)
        if self.key != key:
            self.key, self.scanned_through, self.rows = key, base_rowid, []
        new_rows, self.scanned_through = _scan_user_rows(store_path, self.scanned_through)
        self.rows.extend(new_rows)
        return list(self.rows)


def compute_turn_binding(
    *,
    turn_ends: list[dict[str, object]],
    injects: list[dict[str, object]],
    user_rows: list[tuple[int, str]],
    store_chat: str | None,
) -> dict[str, object]:
    """Bind this epoch's turn ends to the prompts that started them.

    Counts alone cannot tell which turn a ``stop`` closed: a follow-up or typed
    turn, or a duplicate ``stop``, can balance them while an injected copy is
    still queued. So each turn end is bound to the number ``k`` of epoch user
    rows at or below the store position the stop hook recorded. It is bound
    only if:

    * the ordered user-row hashes equal the ordered message-injection hashes
      (no foreign, missing or reordered prompt);
    * every turn end's stop ``conversation_id`` is this chat (a shared hooks
      file delivers other sessions' stops too);
    * every row ``1..n`` is closed by exactly one turn end, and no turn end is
      unpositioned, precedes all rows, or duplicates another.

    Every failure is ``bound: False`` (hold); nothing here can turn a bad
    count into a pass.
    """
    message_shas = [r.get("norm_sha256") for r in injects if r.get("kind") == "message"]
    row_shas = [sha for _rowid, sha in user_rows]
    closed: list[int] = []
    unpositioned = foreign = unattributed = 0
    for record in turn_ends:
        conversation_id = record.get("hook_conversation_id")
        if not isinstance(conversation_id, str) or not conversation_id:
            unattributed += 1
            continue
        if store_chat is None or conversation_id != store_chat:
            foreign += 1
            continue
        position = record.get("store_rowid_at_end")
        if (
            isinstance(position, bool)
            or not isinstance(position, int)
            or store_chat is None
            or record.get("store_chat_at_end") != store_chat
        ):
            unpositioned += 1
            continue
        k = sum(1 for rowid, _sha in user_rows if rowid <= position)
        if k == 0:
            unpositioned += 1
            continue
        closed.append(k)
    reason: str | None = None
    if any(not isinstance(sha, str) for sha in message_shas):
        reason = "inject_unhashed"
    elif row_shas != message_shas:
        reason = "user_rows_mismatch"
    elif foreign:
        reason = "turn_end_foreign"
    elif unattributed:
        reason = "turn_end_unattributed"
    elif unpositioned:
        reason = "turn_end_unbound"
    elif len(set(closed)) != len(closed):
        reason = "duplicate_turn_end"
    elif sorted(closed) != list(range(1, len(row_shas) + 1)):
        reason = "turn_open"
    return {
        "v": 1,
        "bound": reason is None,
        "reason": reason,
        "user_rows": len(row_shas),
        "closed_turns": len(set(closed)),
    }


def turn_binding(
    bridge_dir: Path,
    turn_ends: list[dict[str, object]],
    injects: list[dict[str, object]],
    scan: _UserRowScan | None = None,
) -> dict[str, object]:
    """:func:`compute_turn_binding` against the store this epoch's receipts track.

    Called under ``receipt.lock`` (a ``TurnBinder``), after the logs are read,
    so the rows are at least as new as the turn ends they are matched with.
    """
    state = _read_receipt_state(bridge_dir)
    if state is None or not state.store_path or not Path(state.store_path).is_file():
        return {
            "v": 1,
            "bound": False,
            "reason": "store_unbound",
            "user_rows": 0,
            "closed_turns": 0,
        }
    store_path = Path(state.store_path)
    rows = (
        scan.rows_for(store_path, state.base_rowid)
        if scan is not None
        else _scan_user_rows(store_path, state.base_rowid)[0]
    )
    return compute_turn_binding(
        turn_ends=turn_ends, injects=injects, user_rows=rows, store_chat=store_path.parent.name
    )


def _receipt_digest(receipt: dict[str, object]) -> str:
    return hashlib.sha256(json.dumps(receipt, sort_keys=True).encode("utf-8")).hexdigest()


async def forward_cursor_store_to_session(
    *,
    base_url: str,
    headers: dict[str, str],
    session_id: str,
    bridge_dir: Path,
    agent_name: str,
    workspace: str,
    launch_epoch_ms: int,
    poll_interval_s: float = _DEFAULT_POLL_INTERVAL_S,
    auth: httpx.Auth | None = None,
    pane_store_reader: PaneStoreReader | None = None,
) -> None:
    """Tail the cursor chat store and mirror new messages into the AP session.

    Binds this session's store — the pinned/pre-seeded one from the bridge state
    when the runner fixed it at launch (fresh ``create-chat`` pin or cold
    resume), otherwise by discovery (see :func:`_discover_store`) — then polls
    it, posting each new user/assistant message as an
    ``external_conversation_item``. The high-water rowid is
    persisted to ``bridge_dir`` so a supervisor restart resumes without
    re-posting; if discovery resolves a *different* store than the persisted one
    (a cold resume relaunched a fresh chat), the cursor resets to that store.

    A failed item POST never silently re-posts forever: a server *rejection* (a
    4xx, or a 5xx such as a failed DB insert) is retried for up to
    ``_MAX_ITEM_POST_ATTEMPTS`` polls and then skipped so one poison item can't
    wedge the mirror — or flood the app — indefinitely; an *ambiguous* failure
    (request sent, response lost) is skipped at once since external items aren't
    deduped and a retry could duplicate the bubble; a *connection* failure
    (server unreachable) is retried indefinitely so an outage never drops the
    conversation.

    :param base_url: Omnigent server base URL.
    :param headers: Static HTTP headers (auth normally via ``auth``).
    :param session_id: Omnigent session/conversation id.
    :param bridge_dir: The cursor-native bridge dir (holds the persisted cursor).
    :param agent_name: Agent label stamped on mirrored assistant items.
    :param workspace: The session's working directory (cursor's chat-dir key).
    :param launch_epoch_ms: Wall-clock ms when this terminal launched.
    :param poll_interval_s: Seconds between store polls.
    :param auth: Optional refresh-capable httpx Auth for remote deployments.
    :param pane_store_reader: Reads the stores this session's pane holds open
        (ownership evidence for the discovery fallback); defaults to
        :func:`_pane_held_stores`. Injectable for tests.
    :returns: Never normally returns; cancel the task to stop it.
    """
    read_pane_stores = pane_store_reader or _pane_held_stores
    persisted = _read_state(bridge_dir)
    store_path: Path | None = None
    last_rowid = 0
    # Bounded-retry-then-skip guard (see the post loop below): the rowid whose
    # POST is currently being rejected and how many consecutive rejections it
    # has seen. Reset whenever the cursor advances past an item.
    failed_rowid = 0
    failed_attempts = 0
    # Track whether the cursor chat id has been persisted as external_session_id
    # so the cold-resume path can pass ``--resume <chatId>`` to cursor-agent.
    chat_id_patched = False
    model_state = _ModelMirrorState()
    # fd-exhaustion window tracking: when the poll fails with EMFILE/ENFILE the
    # loop pauses mirroring (structured, rate-limited WARNING) instead of
    # logging an unstructured ERROR per poll, then notes recovery.
    fd_exhausted_since: float | None = None
    fd_exhaustion_last_warn = 0.0
    pending_turn_end: int | None = None
    outcome_parse_failures = 0
    receipt_state: _ReceiptState | None = None
    user_row_scan = _UserRowScan()

    def _binder(
        turn_ends: list[dict[str, object]], injects: list[dict[str, object]]
    ) -> dict[str, object]:
        return turn_binding(bridge_dir, turn_ends, injects, user_row_scan)

    timeout = httpx.Timeout(_POST_TIMEOUT_S)
    async with httpx.AsyncClient(
        base_url=base_url, headers=headers, auth=auth, timeout=timeout
    ) as client:
        while True:
            try:
                # Snapshot completion before reading its transcript. A turn
                # finishing during this poll must wait for the next read.
                if pending_turn_end is None:
                    total_turn_ends = await asyncio.to_thread(
                        cursor_native_status.count_turn_ends, bridge_dir
                    )
                    posted_turn_ends = await asyncio.to_thread(
                        cursor_native_status.read_posted_count, bridge_dir
                    )
                    if total_turn_ends > posted_turn_ends:
                        pending_turn_end = posted_turn_ends + 1
                receipt_base = await asyncio.to_thread(
                    cursor_native_status.build_turn_end_receipt, bridge_dir, _binder
                )
                receipts_on = receipt_base is not None or (
                    await asyncio.to_thread(cursor_native_status.read_receipt_epoch, bridge_dir)
                    is not None
                )
                retrying_items = False
                if store_path is None or not store_path.exists():
                    # On cold resume the runner pre-seeds the bridge state with
                    # the known store path (see ``preseed_resume_state``), so we
                    # use it directly rather than running ``_discover_store`` whose
                    # launch-recency filter would miss a store created before this
                    # launch. For a normal fresh start the persisted path is absent
                    # (bridge state was cleared) and we fall through to discovery.
                    pinned_waiting = (
                        persisted.pinned
                        and persisted.store_path is not None
                        and not Path(persisted.store_path).exists()
                    )
                    if pinned_waiting and (
                        int(time.time() * 1000) - launch_epoch_ms > _PINNED_STORE_GRACE_MS
                    ):
                        _logger.warning(
                            "cursor-native: pinned chat store %s never appeared within "
                            "%d ms of launch; falling back to discovery (session=%s)",
                            persisted.store_path,
                            _PINNED_STORE_GRACE_MS,
                            session_id,
                        )
                        persisted = _ForwardState()
                        pinned_waiting = False
                    if pinned_waiting:
                        # A fresh launch pinned to a pre-minted chat id: wait for
                        # the TUI to open exactly that store. Never discover —
                        # recency discovery is what cross-wired same-cwd sessions.
                        pass
                    elif persisted.store_path and Path(persisted.store_path).exists():
                        store_path = Path(persisted.store_path)
                        last_rowid = persisted.last_rowid
                        _write_state(
                            bridge_dir,
                            _ForwardState(
                                store_path=str(store_path),
                                last_rowid=last_rowid,
                                launch_epoch_ms=launch_epoch_ms,
                            ),
                        )
                        persisted = _ForwardState()  # consumed
                        if not chat_id_patched:
                            chat_id_val = store_path.parent.name
                            await _patch_external_session_id(
                                client, session_id=session_id, chat_id=chat_id_val
                            )
                            chat_id_patched = True
                    else:
                        held = await asyncio.to_thread(read_pane_stores, bridge_dir)
                        if held is None:
                            resolved = await asyncio.to_thread(
                                _discover_store, workspace, launch_epoch_ms
                            )
                        else:
                            resolved = await asyncio.to_thread(
                                functools.partial(
                                    _discover_store,
                                    workspace,
                                    launch_epoch_ms,
                                    held_stores=held,
                                )
                            )
                        if resolved is not None and not await asyncio.to_thread(
                            _chat_claimed_by_other, bridge_dir, resolved, launch_epoch_ms
                        ):
                            store_path = resolved
                            if persisted.store_path == str(resolved):
                                last_rowid = persisted.last_rowid
                            else:
                                last_rowid = 0
                                # A fresh store (cold resume) is a new chat:
                                # reset the model dedupe so the new chat's
                                # current model is re-posted (server no-ops if
                                # unchanged).
                                model_state = _ModelMirrorState()
                            _write_state(
                                bridge_dir,
                                _ForwardState(
                                    store_path=str(resolved),
                                    last_rowid=last_rowid,
                                    launch_epoch_ms=launch_epoch_ms,
                                ),
                            )
                            persisted = _ForwardState()  # consumed
                            # Persist the cursor chat id as external_session_id so
                            # a later cold resume can pass ``--resume <chatId>``
                            # to the cursor-agent TUI.
                            if not chat_id_patched:
                                chat_id_val = store_path.parent.name
                                await _patch_external_session_id(
                                    client, session_id=session_id, chat_id=chat_id_val
                                )
                                chat_id_patched = True
                if store_path is not None and store_path.exists():
                    # Several sessions can share one cwd (one ``md5(cwd)`` chats
                    # dir, one chat per session). If another live, earlier-
                    # launched session already mirrors this exact store, yield
                    # rather than mirror it into a second conversation (the
                    # duplicate-session bug); re-evaluated next poll.
                    if await asyncio.to_thread(
                        _chat_claimed_by_other, bridge_dir, store_path, launch_epoch_ms
                    ):
                        _logger.warning(
                            "cursor chat %s already mirrored by another session; "
                            "pausing mirror for session=%s",
                            store_path,
                            session_id,
                        )
                        store_path = None
                    else:
                        scan_max_rowid = 0
                        if receipts_on:
                            receipt_state = _bind_receipt_state(
                                bridge_dir, receipt_state, store_path, last_rowid
                            )
                            scan_max_rowid = await asyncio.to_thread(
                                _get_current_rowid, store_path
                            )
                        items = await asyncio.to_thread(
                            _read_new_items, store_path, last_rowid, agent_name
                        )
                        for item in items:
                            if item.item_type == "compaction_completed":
                                # cursor finished /summarize: tell the web UI so
                                # its "Compacting…" spinner upgrades to the
                                # permanent marker. Best-effort — a failed post
                                # only leaves the spinner lingering; unlike a
                                # chat item it carries no content to lose, so we
                                # never retry-wedge the mirror on it. Advance the
                                # cursor either way. NOTE: this also swallows
                                # connection-level errors (a server blip at
                                # exactly the rollup blob loses the completion
                                # for good, since the cursor persists past it) —
                                # strictly less resilient than the chat path,
                                # which retries connection loss forever. Matches
                                # the claude forwarder's best-effort posture and
                                # never desyncs the mirror, so it is acceptable.
                                try:
                                    await _post_external_compaction_status(
                                        client, session_id=session_id, status="completed"
                                    )
                                except httpx.HTTPError:
                                    await asyncio.to_thread(
                                        _note_unacked_row, bridge_dir, receipt_state, item.rowid
                                    )
                                    _logger.warning(
                                        "cursor forwarder could not post "
                                        "compaction-completed; the web UI spinner "
                                        "may linger; session=%s rowid=%s",
                                        session_id,
                                        item.rowid,
                                        exc_info=True,
                                    )
                                try:
                                    await _persist_native_compaction_item(
                                        client,
                                        session_id=session_id,
                                        store_path=store_path,
                                    )
                                except Exception:
                                    _logger.warning(
                                        "cursor forwarder could not persist "
                                        "compaction item; session=%s",
                                        session_id,
                                        exc_info=True,
                                    )
                                failed_rowid = failed_attempts = 0
                                last_rowid = item.rowid
                                _write_state(
                                    bridge_dir,
                                    _ForwardState(
                                        store_path=str(store_path),
                                        last_rowid=last_rowid,
                                        launch_epoch_ms=launch_epoch_ms,
                                    ),
                                )
                                continue
                            if item.item_type:
                                try:
                                    await _post_conversation_item(
                                        client, session_id=session_id, item=item
                                    )
                                except httpx.HTTPError as exc:
                                    if post_may_have_been_delivered(exc):
                                        await asyncio.to_thread(
                                            _note_unacked_row,
                                            bridge_dir,
                                            receipt_state,
                                            item.rowid,
                                        )
                                        # Ambiguous: the request was sent but its
                                        # response was lost, so the server may have
                                        # already committed this item. External
                                        # items aren't deduped, so re-posting would
                                        # duplicate the web bubble — skip past it.
                                        _logger.warning(
                                            "cursor forwarder skipping item after an "
                                            "ambiguous POST failure (may already be "
                                            "committed); session=%s rowid=%s",
                                            session_id,
                                            item.rowid,
                                            exc_info=True,
                                        )
                                    elif isinstance(exc, httpx.HTTPStatusError):
                                        # The server received and rejected the item
                                        # (a 4xx, or a 5xx like the response_id
                                        # truncation that wedged the mirror). Retry
                                        # a bounded number of polls, then skip so one
                                        # poison item can't wedge the mirror — and
                                        # flood the app — forever.
                                        if item.rowid != failed_rowid:
                                            failed_rowid, failed_attempts = item.rowid, 0
                                        failed_attempts += 1
                                        if failed_attempts < _MAX_ITEM_POST_ATTEMPTS:
                                            _logger.warning(
                                                "cursor forwarder POST rejected (HTTP "
                                                "%s); retrying; session=%s rowid=%s "
                                                "attempt=%s",
                                                exc.response.status_code,
                                                session_id,
                                                item.rowid,
                                                failed_attempts,
                                            )
                                            retrying_items = True
                                            break  # retry this item before any after it
                                        await asyncio.to_thread(
                                            _note_unacked_row,
                                            bridge_dir,
                                            receipt_state,
                                            item.rowid,
                                        )
                                        _logger.error(
                                            "cursor forwarder dropping item after %s "
                                            "rejected POSTs (HTTP %s); mirror would "
                                            "otherwise wedge; session=%s rowid=%s",
                                            failed_attempts,
                                            exc.response.status_code,
                                            session_id,
                                            item.rowid,
                                        )
                                    else:
                                        # Connection-level failure: the server is
                                        # unreachable, which is not this item's
                                        # fault. Retry indefinitely so an outage
                                        # never drops the conversation; the poll
                                        # cadence and supervisor ride it out.
                                        _logger.warning(
                                            "cursor forwarder POST could not reach the "
                                            "server; retrying; session=%s rowid=%s",
                                            session_id,
                                            item.rowid,
                                            exc_info=True,
                                        )
                                        retrying_items = True
                                        break
                            # Reached on a successful post, an ambiguous-delivery
                            # skip, a quarantine, or a non-posted sentinel row:
                            # advance past this item and reset the failure counter.
                            failed_rowid = failed_attempts = 0
                            last_rowid = item.rowid
                            _write_state(
                                bridge_dir,
                                _ForwardState(
                                    store_path=str(store_path),
                                    last_rowid=last_rowid,
                                    launch_epoch_ms=launch_epoch_ms,
                                ),
                            )
                        if receipt_state is not None and receipts_on:
                            # Rows up to the forward cursor were ACKed or listed as
                            # unacked; a clean pass also covers non-item rows up to
                            # the pre-read snapshot.
                            watermark = (
                                last_rowid if retrying_items else max(last_rowid, scan_max_rowid)
                            )
                            receipt_state.acked_through_rowid = max(
                                receipt_state.acked_through_rowid, watermark
                            )
                            await asyncio.to_thread(
                                _write_receipt_state, bridge_dir, receipt_state
                            )
                        # Refresh the claim heartbeat every poll (even with no new
                        # items) so an idle owner keeps its claim and a peer can
                        # detect a dead session.
                        _write_state(
                            bridge_dir,
                            _ForwardState(
                                store_path=str(store_path),
                                last_rowid=last_rowid,
                                launch_epoch_ms=launch_epoch_ms,
                            ),
                        )
                        # Mirror a terminal-side model switch (TUI ``/model``)
                        # back to the web picker. Polled alongside messages so
                        # the pill tracks the same cadence as the chat view.
                        observed_model = await asyncio.to_thread(_read_last_used_model, store_path)
                        await _post_model_change_if_new(
                            client,
                            session_id=session_id,
                            state=model_state,
                            model=observed_model,
                        )
                # Deliver the hook outcome after its transcript, even without a
                # bound store. Failed posts retain this snapshot for the next poll.
                # A finished turn's completion receipt (opt-in) rides on the same
                # post; a receipt-only refresh (delayed transcript flush) re-posts
                # ``idle`` with no outcome once every injection has ended.
                receipt: dict[str, object] | None = None
                if receipt_base is not None:
                    store_max_rowid = (
                        await asyncio.to_thread(_get_current_rowid, store_path)
                        if store_path is not None
                        else 0
                    )
                    receipt = _complete_receipt(
                        receipt_base,
                        store_path=store_path,
                        receipt_state=receipt_state,
                        store_max_rowid=store_max_rowid,
                    )
                idle_due = not retrying_items and pending_turn_end is not None
                receipt_update_due = False
                if receipt is not None and not retrying_items and not idle_due:
                    key = cast(list[int], [receipt["epoch"], receipt["turn_seq"]])
                    posted = receipt_state or _read_receipt_state(bridge_dir) or _ReceiptState()
                    # Re-post a finished turn's receipt only while every injection
                    # has ended (the pane is idle) and something about it changed,
                    # e.g. a delayed transcript flush.
                    receipt_update_due = (
                        posted.posted_key == key
                        and posted.posted_digest != _receipt_digest(receipt)
                        and cast(int, receipt["turn_end_count"])
                        >= cast(int, receipt["inject_count"])
                    )
                if idle_due or receipt_update_due:
                    outcome: str | None = None
                    if idle_due and pending_turn_end is not None:
                        try:
                            outcome = await asyncio.to_thread(
                                cursor_native_status.read_turn_outcome,
                                bridge_dir,
                                pending_turn_end,
                            )
                        except (ValueError, IndexError):
                            outcome_parse_failures += 1
                            if outcome_parse_failures < _TURN_OUTCOME_PARSE_ATTEMPTS:
                                await asyncio.sleep(poll_interval_s)
                                continue
                            if outcome_parse_failures == _TURN_OUTCOME_PARSE_ATTEMPTS:
                                _logger.error(
                                    "cursor stop marker %s is damaged; reporting failure; "
                                    "session=%s bridge_dir=%s",
                                    pending_turn_end,
                                    session_id,
                                    bridge_dir,
                                )
                            outcome = "failed"
                        else:
                            outcome_parse_failures = 0
                    posted = receipt_state or _read_receipt_state(bridge_dir) or _ReceiptState()
                    posted_update: tuple[list[int], int, str] | None = None
                    if receipt is not None:
                        key = cast(list[int], [receipt["epoch"], receipt["turn_seq"]])
                        if receipt_update_due:
                            # A re-post refreshes the receipt only; it must repeat the
                            # outcome the turn's first terminal post carried, or the
                            # server reads a bare idle as ``completed`` and a failed
                            # turn flips to idle. A completed first post keeps its
                            # bare-idle re-post, which the server reads the same way.
                            if posted.posted_outcome != "completed":
                                outcome = posted.posted_outcome
                        digest = _receipt_digest(receipt)
                        rev = posted.posted_rev + 1 if posted.posted_key == key else 1
                        receipt = {**receipt, "rev": rev}
                        posted_update = (key, rev, digest)
                    post_status = "failed" if outcome == "failed" else "idle"
                    if receipt is None:
                        await _post_external_session_status(
                            client,
                            session_id=session_id,
                            status=post_status,
                            turn_outcome=outcome,
                        )
                    else:
                        await _post_external_session_status(
                            client,
                            session_id=session_id,
                            status=post_status,
                            turn_outcome=outcome,
                            turn_end=receipt,
                        )
                    if idle_due and pending_turn_end is not None:
                        await asyncio.to_thread(
                            cursor_native_status.write_posted_count,
                            bridge_dir,
                            pending_turn_end,
                        )
                        pending_turn_end = None
                        outcome_parse_failures = 0
                    if posted_update is not None:
                        posted.posted_key, posted.posted_rev, posted.posted_digest = posted_update
                        posted.posted_outcome = outcome
                        receipt_state = posted
                        await asyncio.to_thread(_write_receipt_state, bridge_dir, posted)
                if fd_exhausted_since is not None:
                    _logger.info(
                        "cursor forwarder polling recovered after fd exhaustion (%.1fs); "
                        "session=%s store=%s",
                        time.monotonic() - fd_exhausted_since,
                        session_id,
                        store_path,
                    )
                    fd_exhausted_since = None
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                fd_errno = _fd_exhaustion_errno(exc)
                if fd_errno is not None:
                    now = time.monotonic()
                    if (
                        fd_exhausted_since is None
                        or now - fd_exhaustion_last_warn >= _FD_EXHAUSTION_REWARN_S
                    ):
                        _logger.warning(
                            "cursor forwarder poll hit fd exhaustion (%s: %s); transcript "
                            "mirroring paused until file descriptors free up; "
                            "session=%s store=%s",
                            errno.errorcode.get(fd_errno, fd_errno),
                            exc,
                            session_id,
                            store_path,
                        )
                        fd_exhaustion_last_warn = now
                    if fd_exhausted_since is None:
                        fd_exhausted_since = now
                else:
                    _logger.exception(
                        "cursor forwarder poll failed; session=%s store=%s",
                        session_id,
                        store_path,
                    )
            await asyncio.sleep(poll_interval_s)


def _supervisor_monotonic() -> float:
    """Indirection so tests can stub the supervisor's clock."""
    return time.monotonic()


async def _supervisor_sleep(seconds: float) -> None:
    """Indirection so tests can stub the supervisor's backoff sleep."""
    await asyncio.sleep(seconds)


async def supervise_cursor_forwarder(
    *,
    base_url: str,
    headers: dict[str, str],
    session_id: str,
    bridge_dir: Path,
    agent_name: str,
    workspace: str,
    launch_epoch_ms: int,
    poll_interval_s: float = _DEFAULT_POLL_INTERVAL_S,
    auth: httpx.Auth | None = None,
) -> None:
    """Run :func:`forward_cursor_store_to_session` under a restart supervisor.

    Mirrors :func:`omnigent.harnesses.claude_native.forwarder.supervise_forwarder`: the
    forwarder's own loop already swallows per-poll errors, but a crash in client
    setup or an unexpected return would otherwise desync the chat view forever.
    This restarts with bounded exponential backoff; :class:`asyncio.CancelledError`
    propagates so teardown is clean. The persisted rowid cursor means restarts
    resume exactly where they left off.

    :param base_url: Omnigent server base URL.
    :param headers: Static HTTP headers for Omnigent requests.
    :param session_id: Omnigent session/conversation id.
    :param bridge_dir: The cursor-native bridge dir.
    :param agent_name: Agent label stamped on mirrored assistant items.
    :param workspace: The session's working directory.
    :param launch_epoch_ms: Wall-clock ms when this terminal launched.
    :param poll_interval_s: Seconds between store polls.
    :param auth: Optional refresh-capable httpx Auth.
    :returns: Never normally returns; cancel the task to stop it.
    """
    backoff_s = _SUPERVISOR_INITIAL_BACKOFF_S
    while True:
        run_started_at = _supervisor_monotonic()
        crash_exc: Exception | None = None
        try:
            await forward_cursor_store_to_session(
                base_url=base_url,
                headers=headers,
                session_id=session_id,
                bridge_dir=bridge_dir,
                agent_name=agent_name,
                workspace=workspace,
                launch_epoch_ms=launch_epoch_ms,
                poll_interval_s=poll_interval_s,
                auth=auth,
            )
            _logger.warning(
                "cursor forwarder returned unexpectedly; restarting; session=%s bridge_dir=%s",
                session_id,
                bridge_dir,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — supervisor restarts on any Exception
            crash_exc = exc
        if _supervisor_monotonic() - run_started_at >= _SUPERVISOR_HEALTHY_UPTIME_S:
            backoff_s = _SUPERVISOR_INITIAL_BACKOFF_S
        if crash_exc is not None:
            _logger.error(
                "cursor forwarder crashed; restarting in %.1fs; session=%s bridge_dir=%s",
                backoff_s,
                session_id,
                bridge_dir,
                exc_info=crash_exc,
            )
        await _supervisor_sleep(backoff_s)
        backoff_s = min(backoff_s * 2.0, _SUPERVISOR_MAX_BACKOFF_S)
