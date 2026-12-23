"""Typed ``omg-harnessd`` v2 launch/turn config resolver reusing v1 resolvers.

Translates Omnigent's existing session snapshots, resolved ``AgentSpec`` /
``ResolvedSpec`` bundles, bridge MCP builders, permission-mode tables, and turn
request bodies into :class:`SessionLaunchConfig` and :class:`TurnRequestConfig`.
"""

from __future__ import annotations

import json
import logging
import os
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx

from omnigent.codex_approval_modes import (
    CODEX_NATIVE_PERMISSION_VALUES,
    codex_permission_preset_from_thread_settings,
)
from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.role_launch import role_requires_approval
from omnigent.harnesses.antigravity_native.bridge import (
    ANTIGRAVITY_NATIVE_BRIDGE_DIR_ENV_VAR,
    ANTIGRAVITY_NATIVE_BRIDGE_ID_LABEL_KEY,
)
from omnigent.harnesses.antigravity_native.bridge import (
    _load_user_mcp_servers as _load_user_agy_mcp_servers,
)
from omnigent.harnesses.antigravity_native.bridge import (
    bridge_dir_for_bridge_id as agy_bridge_dir_for_bridge_id,
)
from omnigent.harnesses.antigravity_native.bridge import (
    build_mcp_config as build_agy_mcp_config,
)
from omnigent.harnesses.claude_native.bridge import (
    bridge_dir_for_bridge_id as claude_bridge_dir_for_bridge_id,
)
from omnigent.harnesses.claude_native.bridge import (
    bridge_dir_for_conversation_id as claude_bridge_dir_for_conversation_id,
)
from omnigent.harnesses.claude_native.bridge import (
    build_mcp_config as build_claude_mcp_config,
)
from omnigent.harnesses.claude_native.bridge import (
    claude_launch_permission_mode,
)
from omnigent.harnesses.codex_native.app_server import (
    _codex_config_assignments,
    _codex_config_string,
)
from omnigent.harnesses.codex_native.bridge import (
    CODEX_NATIVE_BRIDGE_DIR_ENV_VAR,
    CODEX_NATIVE_BRIDGE_ID_LABEL_KEY,
    codex_mcp_config_overrides,
)
from omnigent.harnesses.codex_native.bridge import (
    bridge_dir_for_bridge_id as codex_bridge_dir_for_bridge_id,
)
from omnigent.harnesses.codex_native.main import (
    _codex_turn_context_policy_fields_from_launch_args,
)
from omnigent.harnesses.cursor_native.bridge import (
    BRIDGE_DIR_ENV_VAR as CURSOR_NATIVE_BRIDGE_DIR_ENV_VAR,
)
from omnigent.harnesses.cursor_native.bridge import (
    bridge_dir_for_session_id as cursor_bridge_dir_for_session_id,
)
from omnigent.harnesses.cursor_native.bridge import (
    build_mcp_config as build_cursor_mcp_config,
)
from omnigent.harnesses.cursor_native.permissions import cursor_launch_args_enable_yolo
from omnigent.harnesses.opencode_native.bridge import (
    OPENCODE_NATIVE_BRIDGE_DIR_ENV_VAR,
)
from omnigent.harnesses.opencode_native.bridge import (
    bridge_dir_for_bridge_id as opencode_bridge_dir_for_bridge_id,
)
from omnigent.harnesses.opencode_native.provider import (
    _databricks_bearer_token,
    build_opencode_mcp_block,
    build_opencode_omnigent_mcp_server,
)
from omnigent.inner.claude_sdk_executor import _parse_data_uri, _resolve_skills_option
from omnigent.native.input_diagnostics import input_attributes
from omnigent.native.permission_modes import (
    APPROVAL_SKIPPING_PERMISSION_MODES,
    PERMISSION_LAUNCH_ARGS,
)
from omnigent.runner.harness_v2_config import normalize_v2_harness_id
from omnigent.runner.harnessd.protocol import (
    PluginSpec,
    SessionLaunchConfig,
    SettingSource,
    SkillSpec,
    TurnRequestConfig,
    UsageSnapshot,
)
from omnigent.runner.native.orchestration import (
    _claude_native_model_from_spec,
    _cursor_native_model_from_spec,
    _factory_launch_args,
    _fetch_native_launch_snapshot,
    _native_startup_instructions,
    _opencode_native_mcp_servers_from_spec,
    _opencode_native_model_from_spec,
    _opencode_session_instructions_from_spec,
    _resolved_spec_workdir,
    _unwrap_resolved_spec,
)
from omnigent.runner.session_init_protocol import RunnerSessionInitEnvelope
from omnigent.runner.session_instructions import latest_session_instructions
from omnigent.stores.conversation_store import CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY
from omnigent.util.reasoning_effort import CODEX_NATIVE_EFFORTS, validate_effort

_logger = logging.getLogger(__name__)

_VALID_SETTING_SOURCES: frozenset[str] = frozenset({"user", "project", "local"})
_V2_ENV_PASSTHROUGH_PREFIXES: tuple[str, ...] = (
    "OMNIGENT_OPENCODE_",
    "OMNIGENT_CODEX_",
    "OMNIGENT_CLAUDE_",
    "OMNIGENT_AGY_",
    "OMNIGENT_CURSOR_",
)
CLAUDE_USER_CONFIG_DIR_ENV_VAR = "OMNIGENT_CLAUDE_USER_CONFIG_DIR"
CLAUDE_USER_CONFIG_DIR_UNSET_ENV_VAR = "OMNIGENT_CLAUDE_USER_CONFIG_DIR_UNSET"
CODEX_USER_HOME_ENV_VAR = "OMNIGENT_CODEX_USER_HOME"
_PI_BASELINE_FIELDS: tuple[str, ...] = (
    "cumulative_input_tokens",
    "cumulative_output_tokens",
    "cumulative_cache_read_input_tokens",
)
_CLAUDE_BRIDGE_ID_LABEL_KEY = "omnigent.claude_native.bridge_id"
_OPENCODE_BRIDGE_ID_LABEL_KEY = "omnigent.opencode_native.bridge_id"
_V1_NATIVE_HARNESS_NAMES: dict[str, str] = {
    "claude": "claude-native",
    "codex": "codex-native",
    "opencode": "opencode-native",
    "cursor": "cursor-native",
    "agy": "antigravity-native",
}


def _non_empty_str(value: object) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _normalize_image_item(item: Mapping[str, object]) -> dict[str, Any] | None:
    """Normalize supported Omnigent/Responses/Anthropic image blocks to canonical shape."""
    item_type = item.get("type")
    if item_type == "input_image":
        image_url = item.get("image_url")
        if not isinstance(image_url, str) or not image_url:
            return None
        if image_url.startswith("data:"):
            try:
                mime_type, data = _parse_data_uri(image_url)
            except ValueError:
                return None
            out: dict[str, Any] = {"type": "image", "data": data}
            if mime_type:
                out["mime_type"] = mime_type
            return out
        out = {"type": "image", "url": image_url}
        mime = item.get("mime_type") or item.get("mimeType")
        if isinstance(mime, str) and mime:
            out["mime_type"] = mime
        return out

    if item_type == "localImage":
        path = item.get("path")
        if isinstance(path, str) and path:
            out = {"type": "image", "path": path}
            mime = item.get("mime_type") or item.get("mimeType")
            if isinstance(mime, str) and mime:
                out["mime_type"] = mime
            return out
        return None

    if item_type == "image":
        source = item.get("source")
        if isinstance(source, Mapping):
            source_type = source.get("type")
            if source_type == "base64" and isinstance(source.get("data"), str):
                out = {"type": "image", "data": source["data"]}
                media_type = source.get("media_type") or source.get("mime_type")
                if isinstance(media_type, str) and media_type:
                    out["mime_type"] = media_type
                return out
            if source_type == "url" and isinstance(source.get("url"), str):
                return {"type": "image", "url": source["url"]}
        out = {"type": "image"}
        mime = item.get("mime_type") or item.get("mimeType")
        if isinstance(mime, str) and mime:
            out["mime_type"] = mime
        data = item.get("data")
        url = item.get("url")
        path = item.get("path")
        if isinstance(data, str) and data:
            out["data"] = data
            return out
        if isinstance(url, str) and url:
            if url.startswith("data:"):
                try:
                    parsed_mime, parsed_data = _parse_data_uri(url)
                except ValueError:
                    return None
                out["data"] = parsed_data
                if parsed_mime and "mime_type" not in out:
                    out["mime_type"] = parsed_mime
                return out
            out["url"] = url
            return out
        if isinstance(path, str) and path:
            out["path"] = path
            return out
    return None


def _extract_content_blocks(items: Sequence[object]) -> tuple[str, list[dict[str, Any]], bool]:
    text_parts: list[str] = []
    canonical_items: list[dict[str, Any]] = []
    has_non_text = False
    for item in items:
        if isinstance(item, str):
            text_parts.append(item)
            canonical_items.append({"type": "text", "text": item})
        elif isinstance(item, Mapping):
            item_type = item.get("type")
            if item_type in ("text", "input_text", "output_text") and isinstance(
                item.get("text"), str
            ):
                text = item["text"]
                text_parts.append(text)
                canonical_items.append({"type": "text", "text": text})
            else:
                image_item = _normalize_image_item(item)
                if image_item is not None:
                    canonical_items.append(image_item)
                    has_non_text = True
    return "\n".join(text_parts), canonical_items, has_non_text


def _select_user_content(body: Mapping[str, object]) -> object:
    content = body.get("content")
    if content is None:
        content = body.get("input")
    if isinstance(content, list):
        for item in reversed(content):
            if (
                isinstance(item, Mapping)
                and item.get("type") == "message"
                and item.get("role", "user") == "user"
            ):
                return item.get("content")
    return content


def extract_v2_prompt_and_input_items(
    body: Mapping[str, object],
) -> tuple[str, tuple[dict[str, Any], ...] | None]:
    """Extract prompt text and canonical ``input_items`` from a turn request body.

    Preserves text and image blocks as canonical ``{"type": "text", ...}`` and
    ``{"type": "image", "mime_type": ..., "data" | "url" | "path": ...}`` items.
    Returns ``input_items=None`` for plain text-only payloads.
    """
    raw_prompt = body.get("prompt")
    prompt_str = raw_prompt if isinstance(raw_prompt, str) else None

    explicit_items = body.get("input_items")
    if isinstance(explicit_items, list) and explicit_items:
        extracted_text, normalized, has_non_text = _extract_content_blocks(explicit_items)
        final_prompt = prompt_str if prompt_str is not None else extracted_text
        if has_non_text or normalized:
            return final_prompt, tuple(normalized)

    selected = _select_user_content(body)
    if isinstance(selected, str):
        return (prompt_str if prompt_str is not None else selected), None
    if isinstance(selected, list):
        extracted_text, canonical_items, has_non_text = _extract_content_blocks(selected)
        final_prompt = prompt_str if prompt_str is not None else extracted_text
        return final_prompt, tuple(canonical_items) if has_non_text else None
    return prompt_str or "", None


def _spec_mcp_servers_to_standard_dict(servers: Sequence[Any]) -> dict[str, dict[str, Any]]:
    """Serialize Omnigent ``MCPServerConfig`` entries to Claude/Codex dict shape."""
    entries: dict[str, dict[str, Any]] = {}
    for server in servers:
        name = getattr(server, "name", None)
        if not name:
            continue
        transport = getattr(server, "transport", "http")
        if transport == "stdio":
            command = getattr(server, "command", None)
            if not command:
                continue
            entry: dict[str, Any] = {
                "command": command,
                "args": list(getattr(server, "args", ()) or ()),
            }
            env = dict(getattr(server, "env", {}) or {})
            if env:
                entry["env"] = env
        else:
            url = getattr(server, "url", None)
            if not url:
                continue
            headers = dict(getattr(server, "headers", {}) or {})
            profile = getattr(server, "databricks_profile", None)
            if profile and "Authorization" not in headers:
                token = _databricks_bearer_token(profile)
                if token:
                    headers["Authorization"] = f"Bearer {token}"
            entry = {"url": url}
            if headers:
                entry["headers"] = headers
        entries[str(name)] = entry
    return entries


def _parse_codex_mcp_overrides(overrides: Sequence[str]) -> dict[str, Any]:
    """Parse ``codex_mcp_config_overrides`` TOML assignments into a nested dict."""
    if not overrides:
        return {}
    try:
        parsed = tomllib.loads("\n".join(overrides))
    except tomllib.TOMLDecodeError:
        _logger.warning("Failed to parse codex_mcp_config_overrides TOML", exc_info=True)
        return {}
    servers = parsed.get("mcp_servers")
    return dict(servers) if isinstance(servers, Mapping) else {}


def _resolve_bridge_dir_for_harness(
    canonical_harness: str,
    session_id: str,
    *,
    spawn_env: Mapping[str, str] | None,
    labels: Mapping[str, str] | None,
) -> Path | None:
    label_map = labels or {}
    env_map = spawn_env or {}
    if canonical_harness == "opencode":
        env_dir = env_map.get(OPENCODE_NATIVE_BRIDGE_DIR_ENV_VAR)
        if env_dir:
            return Path(env_dir)
        bridge_id = label_map.get(_OPENCODE_BRIDGE_ID_LABEL_KEY) or session_id
        return opencode_bridge_dir_for_bridge_id(bridge_id)
    if canonical_harness == "codex":
        env_dir = env_map.get(CODEX_NATIVE_BRIDGE_DIR_ENV_VAR)
        if env_dir:
            return Path(env_dir)
        bridge_id = label_map.get(CODEX_NATIVE_BRIDGE_ID_LABEL_KEY) or session_id
        return codex_bridge_dir_for_bridge_id(bridge_id)
    if canonical_harness == "claude":
        bridge_id = label_map.get(_CLAUDE_BRIDGE_ID_LABEL_KEY)
        if bridge_id:
            return claude_bridge_dir_for_bridge_id(bridge_id)
        return claude_bridge_dir_for_conversation_id(session_id)
    if canonical_harness == "agy":
        env_dir = env_map.get(ANTIGRAVITY_NATIVE_BRIDGE_DIR_ENV_VAR)
        if env_dir:
            return Path(env_dir)
        bridge_id = label_map.get(ANTIGRAVITY_NATIVE_BRIDGE_ID_LABEL_KEY) or session_id
        return agy_bridge_dir_for_bridge_id(bridge_id)
    if canonical_harness == "cursor":
        env_dir = env_map.get(CURSOR_NATIVE_BRIDGE_DIR_ENV_VAR)
        if env_dir:
            return Path(env_dir)
        return cursor_bridge_dir_for_session_id(session_id)
    return None


def resolve_v2_bridge_dir(
    harness_name: str,
    session_id: str,
    *,
    spawn_env: Mapping[str, str] | None = None,
    labels: Mapping[str, str] | None = None,
) -> Path | None:
    """Resolve the native bridge directory path for *harness_name* if it uses one."""
    canonical = normalize_v2_harness_id(harness_name) or harness_name
    return _resolve_bridge_dir_for_harness(
        canonical, session_id, spawn_env=spawn_env, labels=labels
    )


def resolve_v2_mcp_config(
    harness_name: str,
    session_id: str,
    *,
    spec_entry: object | None = None,
    spawn_env: Mapping[str, str] | None = None,
    labels: Mapping[str, str] | None = None,
    include_omnigent_mcp: bool = True,
) -> dict[str, Any] | None:
    """Resolve ``SessionLaunchConfig.mcp_config`` reusing v1 MCP builders."""
    canonical = normalize_v2_harness_id(harness_name) or harness_name
    spec_servers = _opencode_native_mcp_servers_from_spec(spec_entry)  # type: ignore[arg-type]
    bridge_dir = _resolve_bridge_dir_for_harness(
        canonical, session_id, spawn_env=spawn_env, labels=labels
    )

    if canonical == "opencode":
        mcp_servers: dict[str, Any] = dict(build_opencode_mcp_block(spec_servers))
        if include_omnigent_mcp and bridge_dir is not None:
            mcp_servers.update(build_opencode_omnigent_mcp_server(bridge_dir))
        return mcp_servers or None

    if canonical == "claude":
        claude_servers: dict[str, Any] = {}
        for name, entry in _spec_mcp_servers_to_standard_dict(spec_servers).items():
            if "url" in entry:
                claude_servers[name] = {"type": "http", **entry}
            else:
                claude_servers[name] = entry
        if include_omnigent_mcp and bridge_dir is not None:
            omnigent_cfg = build_claude_mcp_config(bridge_dir)
            raw_servers = omnigent_cfg.get("mcpServers")
            if isinstance(raw_servers, Mapping):
                for name, entry in raw_servers.items():
                    if isinstance(entry, Mapping):
                        claude_servers[str(name)] = dict(entry)
        return {"mcpServers": claude_servers} if claude_servers else None

    if canonical == "codex":
        codex_servers = _spec_mcp_servers_to_standard_dict(spec_servers)
        if include_omnigent_mcp and bridge_dir is not None:
            overrides = codex_mcp_config_overrides(bridge_dir)
            codex_servers.update(_parse_codex_mcp_overrides(overrides))
        return {"mcp_servers": codex_servers} if codex_servers else None

    if canonical == "agy":
        agy_servers: dict[str, Any] = dict(_load_user_agy_mcp_servers(Path.home()))
        agy_servers.update(_spec_mcp_servers_to_standard_dict(spec_servers))
        if include_omnigent_mcp and bridge_dir is not None:
            omnigent_cfg = build_agy_mcp_config(bridge_dir)
            raw_servers = omnigent_cfg.get("mcpServers")
            if isinstance(raw_servers, Mapping):
                for name, entry in raw_servers.items():
                    if isinstance(entry, Mapping):
                        agy_servers[str(name)] = dict(entry)
        return {"mcpServers": agy_servers} if agy_servers else None

    if canonical == "cursor":
        # User global/project servers keep coming from Cursor itself; send only spec + relay.
        cursor_servers = _spec_mcp_servers_to_standard_dict(spec_servers)
        if include_omnigent_mcp and bridge_dir is not None:
            omnigent_cfg = build_cursor_mcp_config(bridge_dir)
            raw_servers = omnigent_cfg.get("mcpServers")
            if isinstance(raw_servers, Mapping):
                for name, entry in raw_servers.items():
                    if isinstance(entry, Mapping):
                        cursor_servers[str(name)] = dict(entry)
        return {"mcpServers": cursor_servers} if cursor_servers else None

    fallback_servers = _spec_mcp_servers_to_standard_dict(spec_servers)
    return {"mcpServers": fallback_servers} if fallback_servers else None


def _cursor_launch_model_arg(args: object) -> str | None:
    """Return the effective ``--model`` / ``-m`` value from Cursor launch args."""
    if not isinstance(args, Sequence) or isinstance(args, (str, bytes)):
        return None
    str_args = [arg for arg in args if isinstance(arg, str)]
    model: str | None = None
    index = 0
    while index < len(str_args):
        arg = str_args[index]
        if arg == "--":
            break
        if arg in ("--model", "-m") and index + 1 < len(str_args):
            value = _non_empty_str(str_args[index + 1])
            if value is not None:
                model = value
            index += 2
            continue
        for prefix in ("--model=", "-m="):
            if arg.startswith(prefix):
                value = _non_empty_str(arg[len(prefix) :])
                if value is not None:
                    model = value
                break
        index += 1
    return model


def _cursor_launch_permission_mode(args: Sequence[str] | None) -> str | None:
    """Extract the Cursor permission mode from persisted CLI launch args."""
    if not args:
        return None
    if cursor_launch_args_enable_yolo(list(args)):
        return "yolo"
    cursor_modes = PERMISSION_LAUNCH_ARGS.get("cursor-native", {})
    mode: str | None = None
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "--":
            break
        if arg == "--auto-review":
            mode = "auto-review"
            index += 1
            continue
        if arg == "--plan":
            mode = "plan"
            index += 1
            continue
        if arg == "--mode" and index + 1 < len(args):
            candidate = args[index + 1]
            if candidate in cursor_modes:
                mode = candidate
            index += 2
            continue
        if arg.startswith("--mode="):
            candidate = arg[len("--mode=") :]
            if candidate in cursor_modes:
                mode = candidate
        index += 1
    return mode


def resolve_v2_model(
    canonical_harness: str,
    body: Mapping[str, object],
    snapshot: Mapping[str, object],
    spec_entry: object | None,
) -> str | None:
    """Resolve initial or per-turn model following v1 precedence."""
    for source in (body, snapshot):
        override = _non_empty_str(source.get("model_override"))
        if override is not None:
            return override
    if canonical_harness == "claude":
        return _claude_native_model_from_spec(spec_entry)  # type: ignore[arg-type]
    if canonical_harness == "opencode":
        return _opencode_native_model_from_spec(spec_entry)  # type: ignore[arg-type]
    if canonical_harness == "cursor":
        launch_model = _cursor_launch_model_arg(snapshot.get("terminal_launch_args"))
        if launch_model is not None:
            return launch_model
        return _cursor_native_model_from_spec(spec_entry)  # type: ignore[arg-type]
    spec = _unwrap_resolved_spec(spec_entry)  # type: ignore[arg-type]
    if spec is not None:
        executor = getattr(spec, "executor", None)
        model = getattr(executor, "model", None)
        if isinstance(model, str) and model:
            return model
    return None


def resolve_v2_reasoning_effort(
    canonical_harness: str,
    body: Mapping[str, object],
    snapshot: Mapping[str, object],
    *,
    remembered_effort: str | None = None,
) -> str | None:
    """Resolve reasoning effort from turn body, session state, or snapshot."""
    candidate: str | None = None
    raw_reasoning = body.get("reasoning")
    if isinstance(raw_reasoning, Mapping):
        candidate = _non_empty_str(raw_reasoning.get("effort"))
    if candidate is None:
        candidate = _non_empty_str(body.get("reasoning_effort")) or _non_empty_str(
            body.get("effort")
        )
    if candidate is None:
        candidate = _non_empty_str(remembered_effort)
    if candidate is None:
        candidate = _non_empty_str(snapshot.get("reasoning_effort"))
    if candidate is not None and canonical_harness == "codex":
        try:
            return validate_effort(candidate, "codex", CODEX_NATIVE_EFFORTS)
        except ValueError:
            _logger.warning("Ignoring unsupported Codex reasoning_effort %r", candidate)
            return None
    return candidate


_CURSOR_DISALLOWED_PERMISSION_MODES: frozenset[str] = frozenset(
    {"yolo", "bypassPermissions", "bypass", "full-access"}
)
_CURSOR_PERMISSION_STRICTNESS: dict[str, int] = {
    "plan": 0,
    "ask": 0,
    "default": 1,
    "dontAsk": 1,
    "auto-review": 2,
    "yolo": 3,
}


def _normalize_cursor_permission_mode(raw: str) -> str | None:
    """Normalize a Cursor permission mode alias to its canonical name."""
    if raw == "auto":
        return "auto-review"
    if raw in _CURSOR_PERMISSION_STRICTNESS:
        return raw
    return None


def _stricter_cursor_permission_mode(first: str, second: str | None) -> str:
    """Return the stricter of two canonical Cursor permission modes."""
    if second is None:
        return first
    return (
        first
        if _CURSOR_PERMISSION_STRICTNESS[first] <= _CURSOR_PERMISSION_STRICTNESS[second]
        else second
    )


_CODEX_DISALLOWED_PERMISSION_MODES: frozenset[str] = frozenset(
    {"full-access", "bypass", "bypassPermissions", "yolo", "never", "danger-full-access"}
)
# Keep in exact sync with ts/harnessd/src/adapters/codex/launch.ts
# ALLOWED_CODEX_APPROVAL_POLICIES and ALLOWED_CODEX_SANDBOX_MODES.
ALLOWED_CODEX_APPROVAL_POLICIES: frozenset[str] = frozenset({"on-request"})
ALLOWED_CODEX_SANDBOX_MODES: frozenset[str] = frozenset({"read-only", "workspace-write"})


def _map_codex_default_permissions_to_sandbox_mode(raw: str) -> str | None:
    cleaned = raw.strip()
    if cleaned in {":workspace", "workspace", "workspace-write"}:
        return "workspace-write"
    if cleaned in {":read-only", "read-only"}:
        return "read-only"
    if cleaned in {":danger-full-access", "danger-full-access"}:
        return "danger-full-access"
    return None


def _read_claude_user_default_permission_mode(
    claude_config_dir: str,
    cwd: str,
    setting_sources: Sequence[SettingSource] | None = None,
) -> str | None:
    """Read effective ``permissions.defaultMode`` from loaded Claude settings sources.

    When *setting_sources* is explicitly provided (including an empty sequence),
    only those sources are inspected.
    """
    source_set = set(setting_sources) if setting_sources is not None else None
    candidates = (
        ("user", Path(claude_config_dir) / "settings.json"),
        ("project", Path(cwd) / ".claude" / "settings.json"),
        ("local", Path(cwd) / ".claude" / "settings.local.json"),
    )
    effective: str | None = None
    for source, path in candidates:
        if source_set is not None and source not in source_set:
            continue
        try:
            if not path.is_file():
                continue
            parsed = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(parsed, Mapping):
            continue
        perms = parsed.get("permissions")
        if not isinstance(perms, Mapping):
            continue
        default_mode = _non_empty_str(perms.get("defaultMode"))
        if default_mode is not None:
            effective = default_mode
    return effective


def _read_codex_user_permission_defaults(
    codex_home: str,
) -> tuple[str | None, str | None]:
    """Read ``(approval_policy, sandbox_mode)`` from user ``config.toml``."""
    config_path = Path(codex_home) / "config.toml"
    try:
        if not config_path.is_file():
            return None, None
        parsed = tomllib.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError):
        return None, None
    if not isinstance(parsed, Mapping):
        return None, None
    profile_name = _non_empty_str(parsed.get("profile"))
    profiles = parsed.get("profiles")
    profile_table = (
        profiles.get(profile_name)
        if profile_name
        and isinstance(profiles, Mapping)
        and isinstance(profiles.get(profile_name), Mapping)
        else None
    )

    def _pick(key: str) -> str | None:
        if profile_table is not None:
            val = _non_empty_str(profile_table.get(key))
            if val is not None:
                return val
        return _non_empty_str(parsed.get(key))

    approval_policy = _pick("approval_policy")
    sandbox_mode = _pick("sandbox_mode")
    if sandbox_mode is None:
        default_perms = _pick("default_permissions")
        if default_perms is not None:
            sandbox_mode = _map_codex_default_permissions_to_sandbox_mode(default_perms) or (
                default_perms
            )
    return approval_policy, sandbox_mode


def v2_permission_refusal_reason(
    canonical_harness: str,
    *,
    permission_mode: str | None = None,
    sandbox_mode: str | None = None,
    approval_policy: str | None = None,
    cwd: str | None = None,
    spawn_env: Mapping[str, str] | None = None,
    setting_sources: Sequence[SettingSource] | None = None,
) -> str | None:
    """Return a reason string when harnessd would refuse the session's permission config.

    Checks both explicit session picks (Claude ``bypassPermissions``, Codex
    disallowed permission modes, any ``approval_policy`` not in
    ``ALLOWED_CODEX_APPROVAL_POLICIES`` — including ``"never"``, ``"untrusted"``,
    and ``"on-failure"`` — and any ``sandbox_mode`` not in
    ``ALLOWED_CODEX_SANDBOX_MODES``) and user-login defaults from loaded
    ``settings.json`` / ``config.toml`` sources when nothing was explicitly picked.
    """
    env_map = spawn_env or {}
    if canonical_harness == "claude":
        if permission_mode == "bypassPermissions":
            return 'Claude permission_mode "bypassPermissions" is refused by omg-harnessd'
        if permission_mode is None:
            user_dir = _non_empty_str(env_map.get(CLAUDE_USER_CONFIG_DIR_ENV_VAR))
            has_isolated = bool(
                _non_empty_str(env_map.get("OMNIGENT_CLAUDE_ACCOUNT_HOME"))
                or _non_empty_str(env_map.get("CLAUDE_CONFIG_DIR"))
            )
            if user_dir and not has_isolated:
                default_mode = _read_claude_user_default_permission_mode(
                    user_dir,
                    cwd or ".",
                    setting_sources=setting_sources,
                )
                if default_mode == "bypassPermissions":
                    return (
                        'Claude settings permissions.defaultMode "bypassPermissions" '
                        "is refused by omg-harnessd"
                    )
        return None

    if canonical_harness == "codex":
        if permission_mode in _CODEX_DISALLOWED_PERMISSION_MODES:
            return f'Codex permission_mode "{permission_mode}" is refused by omg-harnessd'
        if (
            approval_policy is not None
            and approval_policy.strip() not in ALLOWED_CODEX_APPROVAL_POLICIES
        ):
            return f'Codex approval_policy "{approval_policy}" is refused by omg-harnessd'
        if (
            sandbox_mode is not None
            and sandbox_mode.strip() not in ALLOWED_CODEX_SANDBOX_MODES
        ):
            return f'Codex sandbox_mode "{sandbox_mode}" is refused by omg-harnessd'
        user_home = _non_empty_str(env_map.get(CODEX_USER_HOME_ENV_VAR))
        has_isolated = bool(_non_empty_str(env_map.get("OMNIGENT_CODEX_ACCOUNT_HOME")))
        if user_home and not has_isolated:
            cfg_approval, cfg_sandbox = _read_codex_user_permission_defaults(user_home)
            if (
                approval_policy is None
                and cfg_approval is not None
                and cfg_approval.strip() not in ALLOWED_CODEX_APPROVAL_POLICIES
            ):
                return (
                    f'Codex user config approval_policy "{cfg_approval}" '
                    "is refused by omg-harnessd"
                )
            if (
                sandbox_mode is None
                and cfg_sandbox is not None
                and cfg_sandbox.strip() not in ALLOWED_CODEX_SANDBOX_MODES
            ):
                return (
                    f'Codex user config sandbox/default_permissions "{cfg_sandbox}" '
                    "is refused by omg-harnessd"
                )
        return None

    if canonical_harness == "agy":
        if permission_mode == "bypassPermissions":
            return (
                'Antigravity permission_mode "bypassPermissions" '
                "is refused by omg-harnessd"
            )
        return None

    if canonical_harness == "cursor":
        if permission_mode in _CURSOR_DISALLOWED_PERMISSION_MODES:
            return f'Cursor permission_mode "{permission_mode}" is refused by omg-harnessd'
        return None

    return None


def resolve_v2_permission_settings(
    canonical_harness: str,
    body: Mapping[str, object],
    snapshot: Mapping[str, object],
    spec_entry: object | None,
    *,
    labels: Mapping[str, str] | None = None,
    user_login: bool = False,
) -> tuple[str | None, str | None, str | None]:
    """Return ``(permission_mode, sandbox_mode, approval_policy)`` reusing v1 helpers.

    Never selects a mode looser than the persisted v1 session launch args or
    default policy.
    """
    raw_snapshot_labels = snapshot.get("labels")
    label_map: dict[str, Any] = (
        dict(raw_snapshot_labels) if isinstance(raw_snapshot_labels, Mapping) else {}
    )
    if labels:
        label_map.update(labels)
    role_snapshot = dict(snapshot)
    if label_map:
        role_snapshot["labels"] = label_map
    v1_harness = _V1_NATIVE_HARNESS_NAMES.get(canonical_harness, canonical_harness)
    # Reuse v1 role-policy validation fail-closed before reading any bypass label
    # or persisted launch arguments.
    validated_launch_args = _factory_launch_args(role_snapshot, v1_harness)
    launch_args: list[str] | None = (
        [arg for arg in validated_launch_args if isinstance(arg, str)]
        if isinstance(validated_launch_args, list)
        else None
    )
    role_enforced = role_requires_approval(label_map)
    spec = _unwrap_resolved_spec(spec_entry)  # type: ignore[arg-type]
    executor_config = (
        getattr(getattr(spec, "executor", None), "config", None) if spec is not None else None
    )
    spec_mode = (
        _non_empty_str(executor_config.get("permission_mode"))
        if isinstance(executor_config, Mapping)
        else None
    )
    if (
        canonical_harness == "cursor"
        and spec_mode is None
        and isinstance(executor_config, Mapping)
    ):
        spec_mode = _non_empty_str(executor_config.get("exec_mode"))
    explicit_mode = (
        _non_empty_str(body.get("permission_mode"))
        or _non_empty_str(snapshot.get("permission_mode"))
        or spec_mode
    )

    if canonical_harness == "cursor":
        launch_mode = _cursor_launch_permission_mode(launch_args)
        # Explicit user choice (this turn, then persisted session) beats launch args.
        later_choice = _non_empty_str(body.get("permission_mode")) or _non_empty_str(
            snapshot.get("permission_mode")
        )
        if later_choice is not None:
            normalized = _normalize_cursor_permission_mode(later_choice)
            mode: str | None = (
                normalized
                if normalized is not None
                else _stricter_cursor_permission_mode("default", launch_mode)
            )
        elif launch_mode is not None:
            mode = launch_mode
        elif spec_mode is not None:
            mode = _normalize_cursor_permission_mode(spec_mode)
        else:
            mode = None
        if role_enforced and mode in APPROVAL_SKIPPING_PERMISSION_MODES:
            raise OmnigentError(
                "A Factory role's session can't use a mode that skips approval",
                code=ErrorCode.INVALID_INPUT,
            )
        return mode, None, None

    if canonical_harness == "claude":
        mode = claude_launch_permission_mode(launch_args)
        if mode is None and explicit_mode in PERMISSION_LAUNCH_ARGS.get("claude-native", {}):
            mode = explicit_mode
        if role_enforced and mode in APPROVAL_SKIPPING_PERMISSION_MODES:
            raise OmnigentError(
                "A Factory role's session can't use a mode that skips approval",
                code=ErrorCode.INVALID_INPUT,
            )
        return mode, None, None

    if canonical_harness == "codex":
        if label_map.get(CODEX_NATIVE_BYPASS_SANDBOX_LABEL_KEY) == "1":
            return "bypass", "danger-full-access", "never"

        has_persisted_args = bool(launch_args)
        has_explicit_reviewer = _non_empty_str(snapshot.get("approvals_reviewer")) is not None
        # With user login opt-in and nothing picked by the session, leave permission fields
        # unset so harnessd applies approval_policy / approvals_reviewer / sandbox_mode /
        # default_permissions from the user's config.toml.
        if (
            user_login
            and not role_enforced
            and not has_persisted_args
            and explicit_mode is None
            and not has_explicit_reviewer
        ):
            return None, None, None

        effective_args = launch_args
        if (
            not effective_args
            and explicit_mode is not None
            and explicit_mode in CODEX_NATIVE_PERMISSION_VALUES
        ):
            effective_args = PERMISSION_LAUNCH_ARGS["codex-native"].get(explicit_mode)

        policy_fields = _codex_turn_context_policy_fields_from_launch_args(effective_args)
        approval_policy_raw = policy_fields.get("approval_policy")
        approval_policy = (
            approval_policy_raw if isinstance(approval_policy_raw, str) else "on-request"
        )
        sandbox_policy = policy_fields.get("sandbox_policy")
        sandbox_mode: str | None = (
            sandbox_policy.get("type")
            if isinstance(sandbox_policy, Mapping) and isinstance(sandbox_policy.get("type"), str)
            else None
        )
        default_perm_profile: str | None = None
        approvals_reviewer: str | None = None
        for key, raw_value in _codex_config_assignments(effective_args):
            if key == "default_permissions":
                default_perm_profile = _codex_config_string(raw_value) or None
            elif key == "approvals_reviewer":
                approvals_reviewer = _codex_config_string(raw_value) or None
        if sandbox_mode is None and default_perm_profile in {":read-only", "read-only"}:
            sandbox_mode = "read-only"
            sandbox_policy = {"type": "read-only"}
        if approvals_reviewer is None:
            approvals_reviewer = _non_empty_str(snapshot.get("approvals_reviewer"))
        if approvals_reviewer is None and explicit_mode == "approve-for-me":
            approvals_reviewer = "auto_review"
        preset = codex_permission_preset_from_thread_settings(
            {
                "approvalPolicy": approval_policy,
                "sandboxPolicy": sandbox_policy,
                "approvalsReviewer": approvals_reviewer,
            }
        )
        permission_mode = preset or (
            explicit_mode if explicit_mode in CODEX_NATIVE_PERMISSION_VALUES else None
        )
        if role_enforced and permission_mode in APPROVAL_SKIPPING_PERMISSION_MODES:
            raise OmnigentError(
                "A Factory role's session can't use a mode that skips approval",
                code=ErrorCode.INVALID_INPUT,
            )
        return permission_mode, sandbox_mode, approval_policy

    if explicit_mode is not None:
        if role_enforced and explicit_mode in APPROVAL_SKIPPING_PERMISSION_MODES:
            raise OmnigentError(
                "A Factory role's session can't use a mode that skips approval",
                code=ErrorCode.INVALID_INPUT,
            )
        return explicit_mode, None, None
    return None, None, None


def resolve_v2_usage_baseline(
    snapshot: Mapping[str, object],
    *,
    model: str | None = None,
) -> UsageSnapshot | None:
    """Parse ``native_usage_baseline`` (or ``own_cost_usd``) into a :class:`UsageSnapshot`."""
    raw = snapshot.get("native_usage_baseline")
    if isinstance(raw, Mapping):
        if any(k in raw for k in ("input_tokens", "output_tokens", "usage_seq")):
            return UsageSnapshot.from_dict({**raw, "model": str(raw.get("model") or model or "")})
        if all(type(raw.get(key)) is int and int(raw[key]) >= 0 for key in _PI_BASELINE_FIELDS):
            raw_cost = raw.get("cumulative_cost_usd")
            cost = (
                float(raw_cost)
                if isinstance(raw_cost, (int, float))
                and not isinstance(raw_cost, bool)
                and raw_cost >= 0
                else 0.0
            )
            return UsageSnapshot(
                model="",
                input_tokens=int(raw["cumulative_input_tokens"]),
                output_tokens=int(raw["cumulative_output_tokens"]),
                cache_read_tokens=int(raw["cumulative_cache_read_input_tokens"]),
                cost_usd=cost,
            )
    own_cost = snapshot.get("own_cost_usd")
    if isinstance(own_cost, (int, float)) and not isinstance(own_cost, bool) and own_cost > 0:
        return UsageSnapshot(model=model or "", cost_usd=float(own_cost))
    return None


def _convert_skills(raw_skills: Sequence[Any] | None) -> tuple[SkillSpec, ...] | None:
    if not raw_skills:
        return None
    converted: list[SkillSpec] = []
    for skill in raw_skills:
        name = getattr(skill, "name", None)
        if not isinstance(name, str) or not name:
            continue
        description = getattr(skill, "description", None)
        skill_dir = getattr(skill, "skill_dir", None)
        content = getattr(skill, "content", None)
        converted.append(
            SkillSpec(
                name=name,
                description=description if isinstance(description, str) else None,
                path=str(skill_dir) if skill_dir is not None else None,
                content=content if isinstance(content, str) else None,
            )
        )
    return tuple(converted) if converted else None


def _resolve_plugins_and_setting_sources(
    canonical_harness: str,
    spec_entry: object | None,
) -> tuple[tuple[PluginSpec, ...] | None, tuple[SettingSource, ...] | None]:
    spec = _unwrap_resolved_spec(spec_entry)  # type: ignore[arg-type]
    bundle_dir = _resolved_spec_workdir(spec_entry)  # type: ignore[arg-type]
    plugins: tuple[PluginSpec, ...] | None = None
    if bundle_dir is not None and (bundle_dir / "skills").is_dir():
        plugins = (PluginSpec(path=str(bundle_dir), type="local"),)

    setting_sources: tuple[SettingSource, ...] | None = None
    if canonical_harness == "claude" and spec is not None:
        skills_filter = getattr(spec, "skills_filter", "all")
        resolved = _resolve_skills_option(skills_filter)
        if resolved is not None and resolved.setting_sources is not None:
            valid: list[SettingSource] = [
                src  # type: ignore[misc]
                for src in resolved.setting_sources
                if src in _VALID_SETTING_SOURCES
            ]
            setting_sources = tuple(valid)
    return plugins, setting_sources


def _merge_v2_spawn_env(
    spawn_env: Mapping[str, str] | None,
    *,
    canonical_harness: str | None = None,
) -> dict[str, str] | None:
    passthrough = {
        key: value
        for key, value in os.environ.items()
        if key.startswith(_V2_ENV_PASSTHROUGH_PREFIXES) and value
    }
    merged = dict(passthrough)
    if spawn_env:
        merged.update(spawn_env)

    if canonical_harness == "claude":
        has_explicit_isolated = bool(
            _non_empty_str(merged.get("OMNIGENT_CLAUDE_ACCOUNT_HOME"))
            or _non_empty_str(merged.get("CLAUDE_CONFIG_DIR"))
        )
        has_explicit_user_dir = bool(
            spawn_env and _non_empty_str(spawn_env.get(CLAUDE_USER_CONFIG_DIR_ENV_VAR))
        )
        if not has_explicit_isolated and not has_explicit_user_dir:
            raw_claude_dir = _non_empty_str(os.environ.get("CLAUDE_CONFIG_DIR"))
            if raw_claude_dir is not None:
                merged[CLAUDE_USER_CONFIG_DIR_ENV_VAR] = os.path.abspath(
                    os.path.expanduser(raw_claude_dir)
                )
                merged.pop(CLAUDE_USER_CONFIG_DIR_UNSET_ENV_VAR, None)
            else:
                merged[CLAUDE_USER_CONFIG_DIR_ENV_VAR] = os.path.abspath(
                    Path.home() / ".claude"
                )
                merged[CLAUDE_USER_CONFIG_DIR_UNSET_ENV_VAR] = "1"
    elif canonical_harness == "codex":
        has_explicit_isolated = bool(
            _non_empty_str(merged.get("OMNIGENT_CODEX_ACCOUNT_HOME"))
        )
        has_explicit_user_home = bool(
            spawn_env and _non_empty_str(spawn_env.get(CODEX_USER_HOME_ENV_VAR))
        )
        if not has_explicit_isolated and not has_explicit_user_home:
            raw_codex_home = _non_empty_str(os.environ.get("CODEX_HOME"))
            if raw_codex_home is not None:
                merged[CODEX_USER_HOME_ENV_VAR] = os.path.abspath(
                    os.path.expanduser(raw_codex_home)
                )
            else:
                merged[CODEX_USER_HOME_ENV_VAR] = os.path.abspath(
                    Path.home() / ".codex"
                )

    return merged or None


async def _load_session_snapshot(
    session_id: str,
    *,
    canonical_harness: str,
    server_client: httpx.AsyncClient | None,
    startup_envelope: RunnerSessionInitEnvelope | None,
) -> dict[str, Any]:
    if startup_envelope is not None:
        return startup_envelope.snapshot.model_dump(mode="json")
    if server_client is None:
        return {}
    try:
        return await _fetch_native_launch_snapshot(
            server_client=server_client,
            session_id=session_id,
            runtime_label=canonical_harness.capitalize(),
        )
    except RuntimeError as exc:
        if "GET /v1/sessions returned 404." in str(exc):
            _logger.debug(
                "No persisted v2 launch snapshot for session %s (404); using empty snapshot",
                session_id,
                extra={"session_id": session_id},
            )
            return {}
        _logger.warning(
            "Failed to fetch v2 launch snapshot for session %s; failing closed",
            session_id,
            exc_info=True,
            extra={"session_id": session_id},
        )
        raise
    except (OmnigentError, httpx.HTTPError):
        _logger.warning(
            "Failed to fetch v2 launch snapshot for session %s; failing closed",
            session_id,
            exc_info=True,
            extra={"session_id": session_id},
        )
        raise


async def _resolve_instructions(
    canonical_harness: str,
    session_id: str,
    *,
    spec_entry: object | None,
    server_client: httpx.AsyncClient | None,
    body: Mapping[str, object],
    cwd: str,
) -> tuple[str | None, str | None, tuple[str, ...] | None]:
    explicit_system = _non_empty_str(body.get("system_prompt"))
    per_request_instr = _non_empty_str(body.get("instructions"))

    if canonical_harness == "opencode":
        parts: list[str] = []
        base = _opencode_session_instructions_from_spec(spec_entry)  # type: ignore[arg-type]
        if base:
            parts.append(base)
        session_instr = latest_session_instructions(session_id)
        if session_instr:
            parts.append(session_instr)
        if per_request_instr:
            parts.append(per_request_instr)
        composed = "\n\n".join(parts) if parts else None
        return explicit_system, composed, tuple(parts) if parts else None

    startup_notes = [per_request_instr] if per_request_instr else []
    composed = await _native_startup_instructions(
        spec_entry,  # type: ignore[arg-type]
        server_client,
        session_id,
        *startup_notes,
        workspace=cwd,
    )
    append_prompt = composed or None
    instructions = (composed,) if composed else None
    return explicit_system, append_prompt, instructions


async def resolve_v2_configs_with_snapshot(
    *,
    session_id: str,
    turn_id: str,
    harness_name: str,
    cwd: str,
    body: Mapping[str, object],
    spec_entry: object | None = None,
    spawn_env: Mapping[str, str] | None = None,
    server_client: httpx.AsyncClient | None = None,
    startup_envelope: RunnerSessionInitEnvelope | None = None,
    remembered_effort: str | None = None,
    session_skills: Sequence[Any] | None = None,
    include_omnigent_mcp: bool = True,
) -> tuple[SessionLaunchConfig, TurnRequestConfig, dict[str, Any]]:
    """Build typed v2 launch/turn configs and return the loaded session snapshot."""
    canonical = normalize_v2_harness_id(harness_name) or harness_name
    snapshot = await _load_session_snapshot(
        session_id,
        canonical_harness=canonical,
        server_client=server_client,
        startup_envelope=startup_envelope,
    )
    raw_labels = snapshot.get("labels")
    labels = (
        {str(key): str(value) for key, value in raw_labels.items()}
        if isinstance(raw_labels, Mapping)
        else {}
    )
    prompt, input_items = extract_v2_prompt_and_input_items(body)
    merged_env = _merge_v2_spawn_env(spawn_env, canonical_harness=canonical)
    model_override = _non_empty_str(body.get("model_override")) or _non_empty_str(
        snapshot.get("model_override")
    )
    model = resolve_v2_model(canonical, body, snapshot, spec_entry)
    reasoning_effort = resolve_v2_reasoning_effort(
        canonical,
        body,
        snapshot,
        remembered_effort=remembered_effort,
    )
    has_codex_user_login = bool(
        canonical == "codex"
        and merged_env
        and _non_empty_str(merged_env.get(CODEX_USER_HOME_ENV_VAR))
        and not _non_empty_str(merged_env.get("OMNIGENT_CODEX_ACCOUNT_HOME"))
    )
    permission_mode, sandbox_mode, approval_policy = resolve_v2_permission_settings(
        canonical,
        body,
        snapshot,
        spec_entry,
        labels=labels,
        user_login=has_codex_user_login,
    )
    mcp_config = resolve_v2_mcp_config(
        canonical,
        session_id,
        spec_entry=spec_entry,
        spawn_env=merged_env,
        labels=labels,
        include_omnigent_mcp=include_omnigent_mcp,
    )
    system_prompt, append_system_prompt, instructions = await _resolve_instructions(
        canonical,
        session_id,
        spec_entry=spec_entry,
        server_client=server_client,
        body=body,
        cwd=cwd,
    )
    spec = _unwrap_resolved_spec(spec_entry)  # type: ignore[arg-type]
    raw_skills = session_skills
    if raw_skills is None and spec is not None:
        raw_skills = getattr(spec, "skills", None)
    skills = _convert_skills(raw_skills)
    plugins, setting_sources = _resolve_plugins_and_setting_sources(canonical, spec_entry)
    external_session_id = _non_empty_str(body.get("external_session_id")) or _non_empty_str(
        snapshot.get("external_session_id")
    )
    cost_control_mode = _non_empty_str(snapshot.get("cost_control_mode_override"))
    usage_baseline = resolve_v2_usage_baseline(snapshot)

    launch_config = SessionLaunchConfig(
        session_id=session_id,
        harness=canonical,
        cwd=cwd,
        env=merged_env,
        model=model,
        reasoning_effort=reasoning_effort,
        mcp_config=mcp_config,
        native_usage_baseline=usage_baseline,
        cost_control_mode=cost_control_mode,
        external_session_id=external_session_id,
        system_prompt=system_prompt,
        append_system_prompt=append_system_prompt,
        instructions=instructions,
        skills=skills,
        plugins=plugins,
        setting_sources=setting_sources,
        permission_mode=permission_mode,
        sandbox_mode=sandbox_mode,
        approval_policy=approval_policy,
    )
    idempotency_key = next(
        (
            candidate
            for key in (
                "idempotency_key",
                "input_stable_id",
                "stable_id",
                "delivery_id",
                "server_input_id",
                "client_input_id",
            )
            if (candidate := _non_empty_str(body.get(key))) is not None
        ),
        None,
    )
    raw_input_stable_id = _non_empty_str(body.get("input_stable_id")) or _non_empty_str(
        body.get("stable_id")
    )
    validated_input_stable_id = input_attributes({"input_stable_id": raw_input_stable_id}).get(
        "input_stable_id"
    )
    input_stable_id = (
        validated_input_stable_id if isinstance(validated_input_stable_id, str) else None
    )
    turn_config = TurnRequestConfig(
        session_id=session_id,
        turn_id=turn_id,
        prompt=prompt,
        input_items=input_items,
        model=model_override,
        reasoning_effort=reasoning_effort,
        permission_mode=permission_mode,
        idempotency_key=idempotency_key,
        input_stable_id=input_stable_id,
    )
    return launch_config, turn_config, snapshot


async def resolve_v2_configs(
    *,
    session_id: str,
    turn_id: str,
    harness_name: str,
    cwd: str,
    body: Mapping[str, object],
    spec_entry: object | None = None,
    spawn_env: Mapping[str, str] | None = None,
    server_client: httpx.AsyncClient | None = None,
    startup_envelope: RunnerSessionInitEnvelope | None = None,
    remembered_effort: str | None = None,
    session_skills: Sequence[Any] | None = None,
    include_omnigent_mcp: bool = True,
) -> tuple[SessionLaunchConfig, TurnRequestConfig]:
    """Build typed ``SessionLaunchConfig`` and ``TurnRequestConfig`` using v1 resolvers."""
    launch_config, turn_config, _snapshot = await resolve_v2_configs_with_snapshot(
        session_id=session_id,
        turn_id=turn_id,
        harness_name=harness_name,
        cwd=cwd,
        body=body,
        spec_entry=spec_entry,
        spawn_env=spawn_env,
        server_client=server_client,
        startup_envelope=startup_envelope,
        remembered_effort=remembered_effort,
        session_skills=session_skills,
        include_omnigent_mcp=include_omnigent_mcp,
    )
    return launch_config, turn_config


__all__ = [
    "ALLOWED_CODEX_APPROVAL_POLICIES",
    "ALLOWED_CODEX_SANDBOX_MODES",
    "_merge_v2_spawn_env",
    "extract_v2_prompt_and_input_items",
    "resolve_v2_bridge_dir",
    "resolve_v2_configs",
    "resolve_v2_configs_with_snapshot",
    "resolve_v2_mcp_config",
    "resolve_v2_model",
    "resolve_v2_permission_settings",
    "resolve_v2_reasoning_effort",
    "resolve_v2_usage_baseline",
    "v2_permission_refusal_reason",
]
