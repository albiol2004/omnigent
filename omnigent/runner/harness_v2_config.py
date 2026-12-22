"""Feature flag and capability helpers for v2 structured harness routing.

Reads ``OMNIGENT_HARNESS_V2`` live at every call site so operators can opt out
individual harnesses or roll back completely to v1 without restarting processes
or affecting live sessions. When unset, :data:`DEFAULT_V2_HARNESSES` is enabled.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping

from omnigent.runner.transports.ws_tunnel.frames import (
    HARNESS_V2_CAPABILITY_PREFIX,
    STRUCTURED_HARNESS_V1_CAPABILITY,
)

_logger = logging.getLogger(__name__)

HARNESS_V2_ENV_VAR = "OMNIGENT_HARNESS_V2"
DSH_ACP_FLAG_ENV_VAR = "OMNIGENT_DSH_ACP_ENABLED"
CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR = "OMNIGENT_CLAUDE_ACCOUNT_SWITCH_V2"

DEFAULT_V2_HARNESSES: tuple[str, ...] = ("claude", "codex", "opencode")

SUPPORTED_V2_HARNESSES: tuple[str, ...] = (
    "agy",
    "claude",
    "codex",
    "cursor",
    "deepseek",
    "fake",
    "opencode",
)

_SUPPORTED_SET: frozenset[str] = frozenset(SUPPORTED_V2_HARNESSES)

_DISABLED_VALUES: frozenset[str] = frozenset({"", "none", "0", "false", "off", "no"})
_ENABLED_BOOL_VALUES: frozenset[str] = frozenset({"1", "true", "yes", "on"})
_ENABLED_ALL_VALUES: frozenset[str] = _ENABLED_BOOL_VALUES | {"all", "*"}

_HARNESS_V2_ALIASES: dict[str, str] = {
    "agy": "agy",
    "agy-native": "agy",
    "native-agy": "agy",
    "antigravity": "agy",
    "antigravity-native": "agy",
    "native-antigravity": "agy",
    "claude": "claude",
    "claude-native": "claude",
    "native-claude": "claude",
    "claude-sdk": "claude",
    "codex": "codex",
    "codex-native": "codex",
    "native-codex": "codex",
    "cursor": "cursor",
    "cursor-native": "cursor",
    "native-cursor": "cursor",
    "cursor-agent": "cursor",
    "deepseek": "deepseek",
    "deepseek-native": "deepseek",
    "native-deepseek": "deepseek",
    "dsh": "deepseek",
    "fake": "fake",
    "fake-native": "fake",
    "opencode": "opencode",
    "opencode-native": "opencode",
    "native-opencode": "opencode",
}


def normalize_v2_harness_id(harness_id: str) -> str | None:
    """Normalize a harness name or alias to its canonical v2 harness id.

    :param harness_id: Raw harness name or alias, e.g. ``"antigravity"`` or
        ``"claude-native"``.
    :returns: Canonical v2 harness id (e.g. ``"agy"`` or ``"claude"``), or
        ``None`` when *harness_id* is not a supported v2 harness.
    """
    cleaned = harness_id.strip().lower().replace("_", "-")
    if not cleaned:
        return None
    canonical = _HARNESS_V2_ALIASES.get(cleaned, cleaned)
    return canonical if canonical in _SUPPORTED_SET else None


def enabled_v2_harnesses(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """Return the sorted, deduplicated v2 harness ids enabled by ``OMNIGENT_HARNESS_V2``.

    - Unset -> :data:`DEFAULT_V2_HARNESSES` (``("claude", "codex", "opencode")``).
    - Empty, whitespace, ``"none"``, ``"0"``, ``"false"``, ``"off"``, ``"no"`` -> ``()``.
    - ``"1"``, ``"true"``, ``"yes"``, ``"on"``, ``"all"``, ``"*"`` ->
      :data:`SUPPORTED_V2_HARNESSES`.
    - Comma-separated tokens support ``"default"``, ``"all"``/``"*"``, and
      ``"-<harness>"`` opt-outs (opt-out always wins). A list containing only
      opt-out tokens starts from :data:`DEFAULT_V2_HARNESSES`.

    :param env: Optional environment mapping; defaults to :data:`os.environ`.
    :returns: Sorted tuple of canonical v2 harness ids.
    """
    source = os.environ if env is None else env
    raw = source.get(HARNESS_V2_ENV_VAR)
    if raw is None:
        return DEFAULT_V2_HARNESSES
    trimmed = raw.strip().lower()
    if trimmed in _DISABLED_VALUES:
        return ()
    if trimmed in _ENABLED_ALL_VALUES:
        return SUPPORTED_V2_HARNESSES

    included: set[str] = set()
    excluded: set[str] = set()
    has_positive = False
    has_opt_out = False
    for token in raw.split(","):
        cleaned = token.strip().lower()
        if not cleaned or cleaned in _DISABLED_VALUES:
            continue
        if cleaned.startswith("-"):
            has_opt_out = True
            target = cleaned[1:].strip()
            canonical = normalize_v2_harness_id(target)
            if canonical is not None:
                excluded.add(canonical)
            else:
                _logger.warning(
                    "Ignoring unknown harness id %r in %s", token.strip(), HARNESS_V2_ENV_VAR
                )
            continue
        has_positive = True
        if cleaned in _ENABLED_ALL_VALUES:
            included.update(SUPPORTED_V2_HARNESSES)
            continue
        if cleaned == "default":
            included.update(DEFAULT_V2_HARNESSES)
            continue
        canonical = normalize_v2_harness_id(cleaned)
        if canonical is not None:
            included.add(canonical)
        else:
            _logger.warning(
                "Ignoring unknown harness id %r in %s", token.strip(), HARNESS_V2_ENV_VAR
            )
    base = set(DEFAULT_V2_HARNESSES) if (not has_positive and has_opt_out) else included
    return tuple(sorted(base - excluded))


def is_harness_v2_enabled(harness_id: str, env: Mapping[str, str] | None = None) -> bool:
    """Return whether *harness_id* (or any of its aliases) is enabled for v2 routing.

    :param harness_id: Harness name or alias, e.g. ``"opencode"`` or ``"antigravity"``.
    :param env: Optional environment mapping; defaults to :data:`os.environ`.
    :returns: ``True`` when the normalized harness id is enabled, else ``False``.
    """
    canonical = normalize_v2_harness_id(harness_id)
    if canonical is None:
        return False
    return canonical in enabled_v2_harnesses(env=env)


def is_dsh_acp_flag_enabled(env: Mapping[str, str] | None = None) -> bool:
    """Return whether DeepSeek ``dsh`` ACP routing is explicitly opted in.

    Reads ``OMNIGENT_DSH_ACP_ENABLED`` live at call time (default OFF). Only
    ``"1"``, ``"true"``, ``"yes"``, and ``"on"`` (case-insensitive) enable it.
    """
    source = os.environ if env is None else env
    raw = source.get(DSH_ACP_FLAG_ENV_VAR)
    if raw is None:
        return False
    return raw.strip().lower() in _ENABLED_BOOL_VALUES


def is_claude_account_switch_v2_enabled(env: Mapping[str, str] | None = None) -> bool:
    """Return whether user-initiated Claude account switching over v2 is opted in.

    Reads ``OMNIGENT_CLAUDE_ACCOUNT_SWITCH_V2`` live at call time (default OFF).
    Only ``"1"``, ``"true"``, ``"yes"``, and ``"on"`` (case-insensitive) enable it.
    """
    source = os.environ if env is None else env
    raw = source.get(CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR)
    if raw is None:
        return False
    return raw.strip().lower() in _ENABLED_BOOL_VALUES


def harness_v2_capabilities(env: Mapping[str, str] | None = None) -> list[str]:
    """Return ``hello.capabilities`` entries for enabled v2 harnesses.

    Returns ``[]`` when ``OMNIGENT_HARNESS_V2`` is explicitly disabled so v1
    runners advertise no v2 capabilities. Filters out ``"deepseek"`` unless
    ``OMNIGENT_DSH_ACP_ENABLED`` is enabled. When at least one harness is
    enabled, returns ``["structured-harness-v1", "harness-v2:<id>", ...]``
    sorted and deduplicated.

    :param env: Optional environment mapping; defaults to :data:`os.environ`.
    :returns: Capability strings to append to ``HelloFrame.capabilities``.
    """
    dsh_enabled = is_dsh_acp_flag_enabled(env=env)
    enabled = [
        harness
        for harness in enabled_v2_harnesses(env=env)
        if harness != "deepseek" or dsh_enabled
    ]
    if not enabled:
        return []
    return [
        STRUCTURED_HARNESS_V1_CAPABILITY,
        *(f"{HARNESS_V2_CAPABILITY_PREFIX}{harness}" for harness in enabled),
    ]
