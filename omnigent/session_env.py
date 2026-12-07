"""Per-session environment variables for a session's runner process.

Shared by the server (create-time validation, launch frames) and the host
(defense-in-depth filtering when it spawns the runner). Values are secrets:
nothing here logs or echoes them.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

MAX_ENV_VARS = 100
MAX_ENV_VALUE_BYTES = 8 * 1024
# Of the JSON-encoded map: stays under the 65,535-byte MySQL BLOB even if incompressible.
MAX_ENV_TOTAL_BYTES = 48 * 1024

UNSUPPORTED_HOST_MESSAGE = (
    "This session has environment variables and its host is too old to apply them. "
    "Update omnigent on the host and reconnect it."
)

ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Names the runner wiring or the process loader depends on; a session cannot override them.
RESERVED_ENV_NAMES: frozenset[str] = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "TMPDIR",
        "PYTHONPATH",
        "PYTHONHOME",
        "LD_PRELOAD",
        "LD_LIBRARY_PATH",
        "DYLD_INSERT_LIBRARIES",
        "DYLD_LIBRARY_PATH",
        "RUNNER_SERVER_URL",
        # The host stamps the origin workspace for the runner.
        "DATABRICKS_WORKSPACE_ID",
    }
)
# Everything Omnigent itself sets for the runner lives under these prefixes
# (OMNIGENT_RUNNER_*, OMNIGENT_HARNESS_TMP_PARENT, OMNIGENT_USER_ID, ...).
RESERVED_ENV_PREFIXES: tuple[str, ...] = ("OMNIGENT_", "RUNNER_")


def is_reserved_env_name(name: str) -> bool:
    """Whether ``name`` is one the runner wiring owns, e.g. ``"PATH"``."""
    return name in RESERVED_ENV_NAMES or name.startswith(RESERVED_ENV_PREFIXES)


def session_env_errors(env: Mapping[str, str]) -> list[tuple[str | None, str]]:
    """Check a session env map without echoing any value.

    :param env: Requested variables, e.g. ``{"API_BASE": "http://localhost"}``.
    :returns: ``(variable name or None, message)`` per problem; empty when valid.
    """
    errors: list[tuple[str | None, str]] = []
    if len(env) > MAX_ENV_VARS:
        errors.append((None, f"env may hold at most {MAX_ENV_VARS} variables"))
    for name, value in env.items():
        if not ENV_NAME_RE.match(name):
            errors.append((name, "invalid environment variable name"))
        elif is_reserved_env_name(name):
            errors.append((name, "this variable is set by Omnigent and cannot be overridden"))
        if len(value.encode()) > MAX_ENV_VALUE_BYTES:
            errors.append((name, f"value exceeds {MAX_ENV_VALUE_BYTES} bytes"))
        if "\x00" in value:
            errors.append((name, "value may not contain NUL"))
    if len(json.dumps(dict(env))) > MAX_ENV_TOTAL_BYTES:
        errors.append((None, f"env exceeds {MAX_ENV_TOTAL_BYTES} bytes when JSON-encoded"))
    return errors


def redact_env_in_errors(errors: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Mask env values and hook commands that validation errors echo back in ``input``.

    :param errors: ``ValidationError.errors()`` of a session-create body.
    :returns: The errors, with the same keys.
    """
    redacted: list[dict[str, Any]] = []
    for error in errors:
        entry = dict(error)
        if "input" in entry:
            entry["input"] = (
                "***"
                if _SECRET_KEYS.intersection(entry.get("loc", ()))
                else _mask_env_keys(entry["input"])
            )
        redacted.append(entry)
    return redacted


# Create-body fields whose values are secrets: env values and hook commands.
_SECRET_KEYS = frozenset({"env", "hooks"})


def _mask_env_keys(value: Any) -> Any:
    """Copy ``value`` with everything under an ``env`` or ``hooks`` key replaced."""
    if isinstance(value, dict):
        return {k: "***" if k in _SECRET_KEYS else _mask_env_keys(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_mask_env_keys(item) for item in value]
    return value


def usable_session_env(env: Mapping[str, str] | None) -> dict[str, str]:
    """Drop names a host must not apply, whatever a (newer) server sent.

    :param env: Variables from a launch frame, or ``None``.
    :returns: The applicable subset.
    """
    if not env:
        return {}
    return {
        name: value
        for name, value in env.items()
        if ENV_NAME_RE.match(name) and not is_reserved_env_name(name) and "\x00" not in value
    }
