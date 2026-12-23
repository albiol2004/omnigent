"""Seed native Claude/Codex transcripts for forked ``omg-harnessd`` v2 sessions.

The transcript is always built from the fork's own items. The source chat's native file is
never copied: it can hold turns the fork must not see (rewound past, or added after the fork).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import urllib.parse
import uuid
from collections.abc import Mapping
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import httpx

from omnigent.harnesses.cursor_native.bridge import (
    clear_fork_preamble,
    read_fork_preamble,
    write_fork_preamble,
)
from omnigent.harnesses.fork_history import resolve_fork_context_window
from omnigent.runner.harness_v2_config import normalize_v2_harness_id
from omnigent.runner.harnessd.config_resolver import (
    CLAUDE_USER_CONFIG_DIR_ENV_VAR,
    resolve_v2_bridge_dir,
)
from omnigent.runner.harnessd.paths import HarnessdPaths, resolve_harnessd_paths
from omnigent.runner.harnessd.protocol import SessionLaunchConfig
from omnigent.runtime.prompt import SIDE_REFERENCE_ONLY_INSTRUCTIONS
from omnigent.stores.conversation_store import (
    FORK_CARRY_HISTORY_LABEL_KEY,
    SIDE_CHAT_LABEL_KEY,
)

_logger = logging.getLogger(__name__)

DEFAULT_CODEX_MODEL_PROVIDER = "omnigent_gateway"
FORK_SEED_ERROR_MESSAGE = "Could not load this fork's earlier history. Please try again."
_CLAUDE_META_FILENAME = "claude-meta.json"
_FORK_PREAMBLE_DELIVERED_FILE = "fork_preamble.delivered"
_LEADING_SLASH_COMMAND_RE = re.compile(r"^/[A-Za-z][A-Za-z0-9_:-]*(?:\s|$)")
_SUPPORTED_SEED_HARNESSES: frozenset[str] = frozenset({"claude", "codex"})
FORK_PREAMBLE_HARNESSES: frozenset[str] = frozenset({"agy", "cursor"})


class ForkSeedError(RuntimeError):
    """Raised when a fork's history cannot be loaded or written before session open."""


def _non_empty_str(value: object) -> str | None:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped:
            return stripped
    return None


def _abs_path(raw: str) -> Path:
    return Path(os.path.abspath(os.path.expanduser(raw)))


def extract_session_labels(snapshot: Mapping[str, object] | None) -> dict[str, str]:
    """Return stringified session labels from a launch snapshot."""
    if not isinstance(snapshot, Mapping):
        return {}
    raw_labels = snapshot.get("labels")
    if not isinstance(raw_labels, Mapping):
        return {}
    return {str(key): str(value) for key, value in raw_labels.items()}


def should_seed_v2_fork(
    harness: str | None,
    labels: Mapping[str, str] | None,
    launch_external_session_id: str | None,
    existing_external_session_id: str | None,
) -> bool:
    """Return True when a v2 session open must seed forked history before resuming."""
    canonical = normalize_v2_harness_id(harness or "")
    if canonical not in _SUPPORTED_SEED_HARNESSES:
        return False
    if not isinstance(labels, Mapping) or labels.get(FORK_CARRY_HISTORY_LABEL_KEY) != "1":
        return False
    if _non_empty_str(launch_external_session_id) is not None:
        return False
    return _non_empty_str(existing_external_session_id) is None


def resolve_codex_model_provider(env: Mapping[str, str] | None) -> str:
    """Match ``omg-harnessd`` Codex gateway resolution; ``"openai"`` when no gateway."""
    if not env:
        return "openai"
    if _non_empty_str(env.get("OMNIGENT_CODEX_GATEWAY_URL")) is None:
        return "openai"
    return _non_empty_str(env.get("OMNIGENT_CODEX_MODEL_PROVIDER")) or DEFAULT_CODEX_MODEL_PROVIDER


def _read_claude_meta(paths: HarnessdPaths, session_id: str) -> dict[str, Any] | None:
    meta_path = paths.session_state_dir(session_id) / _CLAUDE_META_FILENAME
    try:
        raw = meta_path.read_text(encoding="utf-8")
        parsed = json.loads(raw)
    except (OSError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    if _non_empty_str(parsed.get("claudeConfigDir")) is None:
        return None
    return parsed


def _paths_for(state_dir: Path) -> HarnessdPaths:
    return HarnessdPaths(
        runtime_dir=state_dir,
        socket_path=state_dir / "harnessd.sock",
        token_path=state_dir / "harnessd.token",
        state_dir=state_dir,
    )


def resolve_claude_fork_config_dir(
    state_dir: Path,
    session_id: str,
    env: Mapping[str, str] | None,
) -> tuple[Path, bool]:
    """Return ``(claude_config_dir, user_login)`` in the order ``launch.ts`` resolves them."""
    env = env or {}
    account_home = _non_empty_str(env.get("OMNIGENT_CLAUDE_ACCOUNT_HOME"))
    if account_home is not None:
        return _abs_path(account_home), False
    paths = _paths_for(state_dir)
    meta = _read_claude_meta(paths, session_id)
    if meta is not None:
        return _abs_path(str(meta["claudeConfigDir"])), meta.get("userLogin") is True
    config_dir = _non_empty_str(env.get("CLAUDE_CONFIG_DIR"))
    if config_dir is not None:
        return _abs_path(config_dir), False
    user_config_dir = _non_empty_str(env.get(CLAUDE_USER_CONFIG_DIR_ENV_VAR))
    if user_config_dir is not None:
        return _abs_path(user_config_dir), True
    return paths.session_state_dir(session_id) / "claude-config", False


def resolve_codex_fork_home(
    state_dir: Path,
    session_id: str,
    env: Mapping[str, str] | None,
) -> Path:
    """Return the Codex ``CODEX_HOME`` path ``omg-harnessd`` uses for *session_id*."""
    account_home = _non_empty_str(env.get("OMNIGENT_CODEX_ACCOUNT_HOME")) if env else None
    if account_home is not None:
        return _abs_path(account_home)
    paths = _paths_for(state_dir)
    return paths.session_state_dir(session_id) / "codex-home"


def _ensure_private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path, 0o700)


def _unlink_quietly(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink()


def is_slash_command_prompt(prompt: str) -> bool:
    """Return True when *prompt* starts with a slash command such as ``/compact``."""
    return bool(_LEADING_SLASH_COMMAND_RE.match(prompt.lstrip()))


def uses_fork_preamble(harness: str | None) -> bool:
    """Return True when a v2 harness receives forked history as a text preamble."""
    return normalize_v2_harness_id(harness or "") in FORK_PREAMBLE_HARNESSES


def is_fork_preamble_delivered(bridge_dir: Path) -> bool:
    """Return True once the fork preamble has completed delivery or was empty."""
    return (bridge_dir / _FORK_PREAMBLE_DELIVERED_FILE).is_file()


def mark_fork_preamble_delivered(bridge_dir: Path) -> None:
    """Persist that the fork preamble is done and clear any pending preamble file."""
    _ensure_private_dir(bridge_dir)
    marker_path = bridge_dir / _FORK_PREAMBLE_DELIVERED_FILE
    tmp: Path | None = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=bridge_dir,
            prefix=f".{_FORK_PREAMBLE_DELIVERED_FILE}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp = Path(handle.name)
            handle.write("1\n")
        os.replace(tmp, marker_path)
    finally:
        if tmp is not None:
            _unlink_quietly(tmp)
    clear_fork_preamble(bridge_dir)


is_agy_fork_preamble_delivered = is_fork_preamble_delivered


def _exclude_current_turn_item(
    items: list[dict[str, Any]],
    *,
    prompt: str,
    idempotency_key: str | None = None,
) -> list[dict[str, Any]]:
    """Drop the message being sent now if the broker already stored it in *items*."""
    if not items:
        return items
    from omnigent.runner.native.orchestration import _cursor_message_item_text

    filtered = list(items)
    if idempotency_key:
        filtered = [
            item
            for item in filtered
            if item.get("id") != idempotency_key and item.get("source_id") != idempotency_key
        ]
    trimmed_prompt = prompt.strip()
    if trimmed_prompt and filtered:
        last = filtered[-1]
        if (
            last.get("type") == "message"
            and last.get("role") == "user"
            and _cursor_message_item_text(last.get("content")) == trimmed_prompt
        ):
            filtered.pop()
    return filtered


async def prepare_fork_preamble(
    *,
    session_id: str,
    harness: str,
    launch_config: SessionLaunchConfig,
    snapshot: Mapping[str, object] | None,
    labels: Mapping[str, str] | None,
    prompt: str,
    idempotency_key: str | None = None,
    existing_external_session_id: str | None = None,
    server_client: httpx.AsyncClient | None = None,
    bridge_dir: Path | None = None,
) -> tuple[str | None, Path | None]:
    """Build or reuse the persisted fork preamble for a v2 preamble-fork session.

    Returns ``(preamble, bridge_dir)`` when the caller must wrap the outgoing turn
    prompt, or ``(None, None)`` when no preamble applies. Raises
    :class:`ForkSeedError` when history cannot be fetched or written.
    """
    canonical = normalize_v2_harness_id(harness)
    if canonical is None or canonical not in FORK_PREAMBLE_HARNESSES:
        return None, None
    label_map = labels if isinstance(labels, Mapping) else extract_session_labels(snapshot)
    if label_map.get(FORK_CARRY_HISTORY_LABEL_KEY) != "1":
        return None, None
    # A command such as /compact must reach the agent verbatim. The history is still saved now,
    # because the command can create the external session id and a later turn no longer looks new.
    is_command = is_slash_command_prompt(prompt)
    resolved_bridge_dir = (
        bridge_dir
        if bridge_dir is not None
        else resolve_v2_bridge_dir(
            canonical, session_id, spawn_env=launch_config.env, labels=label_map
        )
    )
    if resolved_bridge_dir is None:
        return None, None
    if await asyncio.to_thread(is_fork_preamble_delivered, resolved_bridge_dir):
        return None, None
    existing_preamble = await asyncio.to_thread(read_fork_preamble, resolved_bridge_dir)
    if existing_preamble:
        return (None, None) if is_command else (existing_preamble, resolved_bridge_dir)
    if (
        _non_empty_str(launch_config.external_session_id) is not None
        or _non_empty_str(existing_external_session_id) is not None
    ):
        return None, None
    if server_client is None:
        return None, None

    from omnigent.harnesses.claude_native.main import _fetch_all_session_items_for_claude_resume
    from omnigent.runner.native.orchestration import _cursor_fork_history_preamble

    # Only the model decides: the snapshot's own window can still describe the source's model.
    context_window = resolve_fork_context_window(model=launch_config.model)
    try:
        fork_items = await _fetch_all_session_items_for_claude_resume(
            server_client,
            session_id,
            fork_history=True,
            context_window=context_window,
            history_loading=bool(
                isinstance(snapshot, Mapping) and snapshot.get("history_loading")
            ),
            history_incomplete=bool(
                isinstance(snapshot, Mapping) and snapshot.get("history_incomplete")
            ),
        )
    except Exception as exc:
        _logger.warning(
            "Could not load %s fork history for v2 session %s",
            canonical,
            session_id,
            exc_info=True,
            extra={"session_id": session_id},
        )
        raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc

    filtered_items = _exclude_current_turn_item(
        fork_items,
        prompt=prompt,
        idempotency_key=idempotency_key,
    )
    preamble = _cursor_fork_history_preamble(filtered_items)
    if not preamble:
        try:
            await asyncio.to_thread(mark_fork_preamble_delivered, resolved_bridge_dir)
        except OSError as exc:
            raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc
        return None, None
    if label_map.get(SIDE_CHAT_LABEL_KEY) == "1":
        preamble = f"{preamble}\n\n{SIDE_REFERENCE_ONLY_INSTRUCTIONS}"
    try:
        await asyncio.to_thread(write_fork_preamble, resolved_bridge_dir, preamble)
    except OSError as exc:
        raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc
    return (None, None) if is_command else (preamble, resolved_bridge_dir)


def _codex_rollout_has_history(rollout_path: Path) -> bool:
    from omnigent.harnesses.codex_native.main import _is_codex_token_count_record

    with rollout_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            record = json.loads(line)
            if not isinstance(record, dict):
                continue
            if record.get("type") == "session_meta":
                continue
            if _is_codex_token_count_record(record):
                continue
            return True
    return False


def _append_codex_side_chat_boundary(rollout_path: Path, text: str) -> bool:
    """Insert the developer reference-only boundary after inherited Codex history.

    Matches ``omnigent.harnesses.codex_native.side_chat._rebuild_side_chat_rollout``:
    idempotent on payload, placed before trailing ``token_count`` records, and
    skipped when the rollout carries no history beyond ``session_meta``.
    """
    from omnigent.harnesses.codex_native.main import _is_codex_token_count_record

    records: list[dict[str, Any]] = []
    with rollout_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            parsed = json.loads(line)
            if isinstance(parsed, dict):
                records.append(parsed)
    if not records:
        return False
    boundary_payload: dict[str, Any] = {
        "type": "message",
        "role": "developer",
        "content": [{"type": "input_text", "text": text}],
    }
    if any(record.get("payload") == boundary_payload for record in records):
        return True
    split_index = len(records)
    while split_index > 1 and _is_codex_token_count_record(records[split_index - 1]):
        split_index -= 1
    body = records[:split_index]
    trailing = records[split_index:]
    if not any(record.get("type") != "session_meta" for record in body):
        return False
    boundary: dict[str, Any] = {
        "timestamp": body[0].get("timestamp", ""),
        "type": "response_item",
        "payload": boundary_payload,
    }
    updated = [*body, boundary, *trailing]
    tmp: Path | None = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=rollout_path.parent,
            prefix=f".{rollout_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp = Path(handle.name)
            for record in updated:
                handle.write(json.dumps(record, separators=(",", ":")) + "\n")
        os.replace(tmp, rollout_path)
    finally:
        if tmp is not None:
            _unlink_quietly(tmp)
    return True


async def _patch_external_session_id(
    server_client: httpx.AsyncClient | None,
    session_id: str,
    external_session_id: str,
) -> None:
    if server_client is None:
        return
    try:
        await server_client.patch(
            f"/v1/sessions/{urllib.parse.quote(session_id, safe='')}",
            json={"external_session_id": external_session_id},
            params={"include_usage": "false"},
            timeout=10.0,
        )
    except httpx.HTTPError:
        _logger.warning(
            "Could not pre-set external_session_id for forked v2 session %s",
            session_id,
            exc_info=True,
            extra={"session_id": session_id},
        )


async def _seed_claude_fork(
    *,
    session_id: str,
    workspace: Path,
    launch_config: SessionLaunchConfig,
    labels: Mapping[str, str],
    server_client: httpx.AsyncClient | None,
    state_dir: Path,
    context_window: int,
    reference_boundary: str | None,
) -> str | None:
    from omnigent.harnesses.claude_native.bridge import bridge_dir_for_conversation_id
    from omnigent.harnesses.claude_native.main import _ensure_local_claude_resume_transcript

    claude_config_dir, user_login = resolve_claude_fork_config_dir(
        state_dir, session_id, launch_config.env
    )
    if not user_login:
        try:
            await asyncio.to_thread(_ensure_private_dir, claude_config_dir)
        except OSError as exc:
            raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc

    bridge_dir = resolve_v2_bridge_dir(
        "claude", session_id, spawn_env=launch_config.env, labels=labels
    ) or bridge_dir_for_conversation_id(session_id)
    if server_client is None:
        return None
    target_id = str(uuid.uuid4())
    try:
        built = await _ensure_local_claude_resume_transcript(
            server_client,
            session_id=session_id,
            external_session_id=target_id,
            workspace=workspace,
            bridge_dir=bridge_dir,
            reference_boundary=reference_boundary,
            claude_config_dir=claude_config_dir,
            fork_history=True,
            context_window=context_window,
        )
    except Exception as exc:
        _logger.warning(
            "Could not rebuild Claude transcript for forked v2 session %s",
            session_id,
            exc_info=True,
            extra={"session_id": session_id},
        )
        raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc
    return target_id if built is not None else None


async def _seed_codex_fork(
    *,
    session_id: str,
    workspace: Path,
    launch_config: SessionLaunchConfig,
    snapshot: Mapping[str, object] | None,
    server_client: httpx.AsyncClient | None,
    state_dir: Path,
    context_window: int,
    reference_boundary: str | None,
) -> str | None:
    from omnigent.harnesses.codex_native.main import (
        _ensure_local_codex_resume_rollout,
        _mint_codex_thread_id,
    )

    codex_home = resolve_codex_fork_home(state_dir, session_id, launch_config.env)
    try:
        await asyncio.to_thread(_ensure_private_dir, codex_home)
    except OSError as exc:
        raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc

    if server_client is None:
        return None
    target_thread_id = _mint_codex_thread_id()
    model_provider = resolve_codex_model_provider(launch_config.env)
    raw_args = snapshot.get("terminal_launch_args") if isinstance(snapshot, Mapping) else None
    terminal_launch_args = (
        tuple(arg for arg in raw_args if isinstance(arg, str))
        if isinstance(raw_args, (list, tuple))
        else None
    )
    try:
        built = await _ensure_local_codex_resume_rollout(
            server_client,
            session_id=session_id,
            external_session_id=target_thread_id,
            codex_home=codex_home,
            workspace=workspace,
            model_provider=model_provider,
            codex_path=None,
            terminal_launch_args=terminal_launch_args,
            fork_history=True,
            context_window=context_window,
        )
        has_history = await asyncio.to_thread(_codex_rollout_has_history, built)
        if not has_history:
            await asyncio.to_thread(_unlink_quietly, built)
            return None
        if reference_boundary:
            fenced = await asyncio.to_thread(
                _append_codex_side_chat_boundary, built, reference_boundary
            )
            if not fenced:
                await asyncio.to_thread(_unlink_quietly, built)
                return None
    except Exception as exc:
        _logger.warning(
            "Could not rebuild Codex rollout for forked v2 session %s",
            session_id,
            exc_info=True,
            extra={"session_id": session_id},
        )
        raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc
    return target_thread_id


async def seed_v2_fork_history(
    *,
    session_id: str,
    harness: str,
    cwd: str,
    launch_config: SessionLaunchConfig,
    snapshot: Mapping[str, object] | None,
    labels: Mapping[str, str] | None,
    existing_external_session_id: str | None = None,
    server_client: httpx.AsyncClient | None = None,
    state_dir: Path | None = None,
) -> str | None:
    """Seed a native transcript/rollout for a forked v2 session and return the id to resume.

    Returns ``None`` when seeding does not apply or the fork has no history to carry.
    Raises :class:`ForkSeedError` when history cannot be fetched or written.
    """
    label_map = labels if isinstance(labels, Mapping) else extract_session_labels(snapshot)
    if not should_seed_v2_fork(
        harness,
        label_map,
        launch_config.external_session_id,
        existing_external_session_id,
    ):
        return None
    canonical = normalize_v2_harness_id(harness)
    resolved_state_dir = (
        state_dir if state_dir is not None else resolve_harnessd_paths(env=os.environ).state_dir
    )
    workspace = Path(cwd).resolve()
    # Only the model decides: the snapshot's own window can still describe the source's model.
    context_window = resolve_fork_context_window(model=launch_config.model)
    reference_boundary = (
        SIDE_REFERENCE_ONLY_INSTRUCTIONS if label_map.get(SIDE_CHAT_LABEL_KEY) == "1" else None
    )

    if canonical == "claude":
        seeded_id = await _seed_claude_fork(
            session_id=session_id,
            workspace=workspace,
            launch_config=launch_config,
            labels=label_map,
            server_client=server_client,
            state_dir=resolved_state_dir,
            context_window=context_window,
            reference_boundary=reference_boundary,
        )
    else:
        seeded_id = await _seed_codex_fork(
            session_id=session_id,
            workspace=workspace,
            launch_config=launch_config,
            snapshot=snapshot,
            server_client=server_client,
            state_dir=resolved_state_dir,
            context_window=context_window,
            reference_boundary=reference_boundary,
        )

    if seeded_id is not None:
        await _patch_external_session_id(server_client, session_id, seeded_id)
    return seeded_id


__all__ = [
    "DEFAULT_CODEX_MODEL_PROVIDER",
    "FORK_PREAMBLE_HARNESSES",
    "FORK_SEED_ERROR_MESSAGE",
    "ForkSeedError",
    "extract_session_labels",
    "is_agy_fork_preamble_delivered",
    "is_fork_preamble_delivered",
    "is_slash_command_prompt",
    "mark_fork_preamble_delivered",
    "prepare_fork_preamble",
    "resolve_claude_fork_config_dir",
    "resolve_codex_fork_home",
    "resolve_codex_model_provider",
    "seed_v2_fork_history",
    "should_seed_v2_fork",
    "uses_fork_preamble",
]
