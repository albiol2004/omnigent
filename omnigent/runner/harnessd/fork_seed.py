"""Seed native Claude/Codex transcripts for forked ``omg-harnessd`` v2 sessions."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import urllib.parse
import uuid
from collections.abc import Mapping
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import httpx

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
    FORK_SOURCE_EXTERNAL_SESSION_LABEL_KEY,
    FORK_SOURCE_LABEL_KEY,
    SIDE_CHAT_LABEL_KEY,
)

_logger = logging.getLogger(__name__)

DEFAULT_CODEX_MODEL_PROVIDER = "omnigent_gateway"
FORK_SEED_ERROR_MESSAGE = "Could not load this fork's earlier history. Please try again."
_CLAUDE_META_FILENAME = "claude-meta.json"
_SUPPORTED_SEED_HARNESSES: frozenset[str] = frozenset({"claude", "codex"})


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


def _same_dir(left: Path, right: Path) -> bool:
    return os.path.realpath(left) == os.path.realpath(right)


def resolve_claude_fork_config_dir(
    state_dir: Path,
    session_id: str,
    env: Mapping[str, str] | None,
) -> tuple[Path, bool, bool]:
    """Return ``(claude_config_dir, user_login, allow_clone)`` matching ``launch.ts`` order."""
    paths = HarnessdPaths(
        runtime_dir=state_dir,
        socket_path=state_dir / "harnessd.sock",
        token_path=state_dir / "harnessd.token",
        state_dir=state_dir,
    )
    account_home = _non_empty_str(env.get("OMNIGENT_CLAUDE_ACCOUNT_HOME")) if env else None
    if account_home is not None:
        # Explicit account override: rebuild signature-free instead of cloning signed thinking.
        return _abs_path(account_home), False, False

    existing_meta = _read_claude_meta(paths, session_id)
    if existing_meta is not None:
        meta_dir = _abs_path(str(existing_meta["claudeConfigDir"]))
        user_login = existing_meta.get("userLogin") is True
        return meta_dir, user_login, user_login

    env_config_dir = _non_empty_str(env.get("CLAUDE_CONFIG_DIR")) if env else None
    if env_config_dir is not None:
        target = _abs_path(env_config_dir)
        host_config_dir = _non_empty_str(os.environ.get("CLAUDE_CONFIG_DIR"))
        user_config_dir = _non_empty_str(env.get(CLAUDE_USER_CONFIG_DIR_ENV_VAR)) if env else None
        same_as_host = host_config_dir is not None and _same_dir(
            target, _abs_path(host_config_dir)
        )
        same_as_user = user_config_dir is None or _same_dir(target, _abs_path(user_config_dir))
        return target, False, (same_as_host and same_as_user)

    user_config_dir = _non_empty_str(env.get(CLAUDE_USER_CONFIG_DIR_ENV_VAR)) if env else None
    if user_config_dir is not None:
        return _abs_path(user_config_dir), True, True

    return paths.session_state_dir(session_id) / "claude-config", False, False


def resolve_codex_fork_home(
    state_dir: Path,
    session_id: str,
    env: Mapping[str, str] | None,
) -> Path:
    """Return the Codex ``CODEX_HOME`` path ``omg-harnessd`` uses for *session_id*."""
    account_home = _non_empty_str(env.get("OMNIGENT_CODEX_ACCOUNT_HOME")) if env else None
    if account_home is not None:
        return _abs_path(account_home)
    paths = HarnessdPaths(
        runtime_dir=state_dir,
        socket_path=state_dir / "harnessd.sock",
        token_path=state_dir / "harnessd.token",
        state_dir=state_dir,
    )
    return paths.session_state_dir(session_id) / "codex-home"


def _ensure_private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path, 0o700)


def _unlink_quietly(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink()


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
    from omnigent.harnesses.claude_native.main import (
        _clone_claude_transcript,
        _ensure_local_claude_resume_transcript,
        _SideChatCloneBoundary,
    )

    claude_config_dir, user_login, allow_clone = resolve_claude_fork_config_dir(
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
    source_external_id = _non_empty_str(labels.get(FORK_SOURCE_EXTERNAL_SESSION_LABEL_KEY))
    if allow_clone and source_external_id is not None:
        target_id = str(uuid.uuid4())
        boundary = (
            _SideChatCloneBoundary(
                omnigent_session_id=session_id,
                text=reference_boundary,
                bridge_dir=bridge_dir,
            )
            if reference_boundary
            else None
        )
        try:
            cloned = await asyncio.to_thread(
                _clone_claude_transcript,
                source_external_session_id=source_external_id,
                target_external_session_id=target_id,
                clone_workspace=workspace,
                side_chat_boundary=boundary,
                claude_config_dir=claude_config_dir,
            )
        except Exception:
            cloned = None
            _logger.warning(
                "Could not clone Claude transcript for forked v2 session %s; "
                "trying item-history rebuild",
                session_id,
                exc_info=True,
                extra={"session_id": session_id},
            )
        if cloned is not None:
            return target_id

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
    labels: Mapping[str, str],
    server_client: httpx.AsyncClient | None,
    state_dir: Path,
    context_window: int,
    reference_boundary: str | None,
) -> str | None:
    from omnigent.harnesses.codex_native.bridge import (
        bridge_dir_for_bridge_id,
        codex_home_for_bridge_dir,
    )
    from omnigent.harnesses.codex_native.main import (
        _clone_codex_rollout,
        _CodexForkModelMismatchError,
        _ensure_local_codex_resume_rollout,
        _mint_codex_thread_id,
    )

    codex_home = resolve_codex_fork_home(state_dir, session_id, launch_config.env)
    try:
        await asyncio.to_thread(_ensure_private_dir, codex_home)
    except OSError as exc:
        raise ForkSeedError(FORK_SEED_ERROR_MESSAGE) from exc

    paths = HarnessdPaths(
        runtime_dir=state_dir,
        socket_path=state_dir / "harnessd.sock",
        token_path=state_dir / "harnessd.token",
        state_dir=state_dir,
    )
    source_session_id = _non_empty_str(labels.get(FORK_SOURCE_LABEL_KEY))
    source_external_id = _non_empty_str(labels.get(FORK_SOURCE_EXTERNAL_SESSION_LABEL_KEY))
    if source_session_id is not None and source_external_id is not None:
        target_thread_id = _mint_codex_thread_id()
        source_homes = (
            paths.session_state_dir(source_session_id) / "codex-home",
            codex_home_for_bridge_dir(bridge_dir_for_bridge_id(source_session_id)),
        )
        try:
            cloned = await asyncio.to_thread(
                _clone_codex_rollout,
                source_session_id=source_session_id,
                source_thread_id=source_external_id,
                target_thread_id=target_thread_id,
                clone_codex_home=codex_home,
                clone_workspace=workspace,
                clone_model=launch_config.model,
                source_codex_homes=source_homes,
            )
        except _CodexForkModelMismatchError as exc:
            cloned = None
            _logger.info(
                "Not cloning Codex rollout for forked v2 session %s (%s); rebuilding from items",
                session_id,
                exc,
                extra={"session_id": session_id},
            )
        except Exception:
            cloned = None
            _logger.warning(
                "Could not clone Codex rollout for forked v2 session %s; "
                "trying item-history rebuild",
                session_id,
                exc_info=True,
                extra={"session_id": session_id},
            )
        if cloned is not None:
            if reference_boundary:
                try:
                    fenced = await asyncio.to_thread(
                        _append_codex_side_chat_boundary, cloned, reference_boundary
                    )
                except Exception:
                    await asyncio.to_thread(_unlink_quietly, cloned)
                    fenced = False
                    _logger.warning(
                        "Could not fence cloned Codex rollout for side chat %s; "
                        "trying item-history rebuild",
                        session_id,
                        exc_info=True,
                        extra={"session_id": session_id},
                    )
                if not fenced:
                    await asyncio.to_thread(_unlink_quietly, cloned)
                else:
                    return target_thread_id
            else:
                return target_thread_id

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
            labels=label_map,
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
    "FORK_SEED_ERROR_MESSAGE",
    "ForkSeedError",
    "extract_session_labels",
    "resolve_claude_fork_config_dir",
    "resolve_codex_fork_home",
    "resolve_codex_model_provider",
    "seed_v2_fork_history",
    "should_seed_v2_fork",
]
