"""Structural validation of the worktree-config operations an agent proposes.

The server only checks shape and limits; Suite applies the ops to the file and
re-validates before the owner can confirm. Messages never echo a value.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from omnigent.session_hooks import session_hook_errors

MAX_OPS_BYTES = 64 * 1024
MAX_PENDING_PER_SESSION = 10
SCOPES = ("shared", "personal")
OP_NAMES = ("add_hook", "set_env", "add_secret", "add_policy", "remove", "set_script")
SECRET_REF_SCHEMES = ("keychain:", "env:", "device:")

_ENV_NAME_RE = re.compile(r"[A-Z_][A-Z0-9_]*")
_SECRET_NAME_RE = re.compile(r"(^|_)(TOKEN|KEY|SECRET|PASSWORD|PASS|PAT|CREDENTIALS?)(_|$)")
# Well-known credential shapes only: an entropy guess would refuse ordinary commands.
_SECRET_VALUE_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:"
    r"(?:ghp|gho|ghs)_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{16,}"
    r"|sk-[A-Za-z0-9_-]{16,}|sk_live_[A-Za-z0-9]{8,}|xox[abprs]-[A-Za-z0-9-]{8,}"
    r"|(?:AKIA|ASIA)[0-9A-Z]{16}|AIza[A-Za-z0-9_-]{30,})"
    # URL credentials; a password that is only ``$NAME`` is a reference.
    r"""|(?<=[A-Za-z0-9+.-])://[^/\s:@'"]*:(?!\$\{?\w+\}?@)[^/\s@'"]+@"""
    r"|-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----"
    r"|(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]+"
)
# ``$NAME`` / ``${NAME}`` points at a value instead of holding one.
_VARIABLE_RE = re.compile(r"\$\{?[A-Za-z_][A-Za-z0-9_]*\}?")

_OP_KEYS: Mapping[str, frozenset[str]] = {
    "add_hook": frozenset({"hook"}),
    "set_env": frozenset({"name", "value"}),
    "add_secret": frozenset({"name", "ref"}),
    "add_policy": frozenset({"policy"}),
    "remove": frozenset({"path"}),
    "set_script": frozenset({"setup", "archive", "copy"}),
}
_HOOK_KEYS = frozenset({"harness", "event", "matcher", "command", "timeout"})


def _is_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip()) and "\x00" not in value


def _holds_secret(value: object) -> bool:
    """Whether any string in ``value``, keys included, looks like a credential."""
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            if _SECRET_VALUE_RE.search(item):
                return True
        elif isinstance(item, Mapping):
            pending.extend(item.keys())
            pending.extend(item.values())
        elif isinstance(item, (list, tuple)):
            pending.extend(item)
    return False


def _env_name_error(name: object) -> str | None:
    if isinstance(name, str) and _ENV_NAME_RE.fullmatch(name):
        return None
    return "name must match ^[A-Z_][A-Z0-9_]*$"


def _hook_error(hook: object) -> str | None:
    if not isinstance(hook, dict) or not set(hook) <= _HOOK_KEYS:
        return f"hook must be a table with only {', '.join(sorted(_HOOK_KEYS))}"
    timeout = hook.get("timeout")
    if timeout is not None and type(timeout) is not int:
        return "timeout must be a whole number of seconds"
    if hook.get("matcher") is not None and not isinstance(hook["matcher"], str):
        return "matcher must be a string"
    return None


def _session_hook(hook: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "harness": hook.get("harness"),
        "event": hook.get("event"),
        "matcher": hook.get("matcher"),
        "command": hook.get("command"),
        "timeout_s": hook.get("timeout"),
    }


def _op_error(op: Mapping[str, Any]) -> str | None:
    kind = op.get("op")
    if not isinstance(kind, str) or kind not in _OP_KEYS:
        return f"op must be one of {', '.join(OP_NAMES)}"
    if not set(op) - {"op"} <= _OP_KEYS[kind]:
        return f"{kind} takes only {', '.join(sorted(_OP_KEYS[kind]))}"
    if kind == "add_hook":
        return _hook_error(op.get("hook"))
    if kind == "set_env":
        value = op.get("value")
        if error := _env_name_error(op.get("name")):
            return error
        if not isinstance(value, str) or "\x00" in value:
            return "value must be a string"
        if _SECRET_NAME_RE.search(op["name"]) and value and not _VARIABLE_RE.fullmatch(value):
            return f"{op['name']} looks like a secret: use [secrets] (add_secret) instead"
    if kind == "add_secret":
        ref = op.get("ref")
        if error := _env_name_error(op.get("name")):
            return error
        if not isinstance(ref, str) or not any(
            ref.startswith(scheme) and _is_text(ref[len(scheme) :])
            for scheme in SECRET_REF_SCHEMES
        ):
            return f"use a reference ({', '.join(SECRET_REF_SCHEMES)}), never a value"
    if kind == "add_policy":
        policy = op.get("policy")
        if not isinstance(policy, dict) or not _is_text(policy.get("type")):
            return "policy must be a table with a type"
    if kind == "remove" and not _is_text(op.get("path")):
        return "path must be a non-empty string"
    if kind == "set_script":
        scripts = {key: value for key, value in op.items() if key != "op"}
        if not scripts:
            return "set_script needs setup, archive or copy"
        if any(not isinstance(scripts[key], str) for key in scripts.keys() - {"copy"}):
            return "setup and archive must be strings"
        copy = scripts.get("copy", [])
        if not isinstance(copy, list) or not all(_is_text(item) for item in copy):
            return "copy must be a list of patterns"
    return None


def worktree_op_errors(ops: Sequence[Mapping[str, Any]]) -> list[str]:
    """Check proposed ops.

    :param ops: e.g. ``[{"op": "set_env", "name": "RUST_LOG", "value": "debug"}]``.
    :returns: One message per problem; empty when valid.
    """
    if not ops:
        return ["ops must not be empty"]
    try:
        size = len(json.dumps(list(ops), ensure_ascii=False, allow_nan=False).encode())
    except (ValueError, RecursionError):
        return ["ops must be plain JSON"]
    if size > MAX_OPS_BYTES:
        return [f"ops exceed {MAX_OPS_BYTES} bytes"]
    # Before the other checks, whose messages may quote a string from the op.
    if secrets := [
        f"ops[{index}]: looks like a secret value; use add_secret with a reference"
        for index, op in enumerate(ops)
        if _holds_secret(op)
    ]:
        return secrets
    errors = [f"ops[{index}]: {error}" for index, op in enumerate(ops) if (error := _op_error(op))]
    if errors:
        return errors
    hooked = [(index, op["hook"]) for index, op in enumerate(ops) if op["op"] == "add_hook"]
    for position, message in session_hook_errors([_session_hook(hook) for _, hook in hooked]):
        prefix = f"ops[{hooked[position][0]}]: " if position is not None else ""
        errors.append(prefix + message)
    return errors


def summarize_worktree_ops(ops: Sequence[Mapping[str, Any]]) -> list[str]:
    """One short line per op, without commands or values."""
    lines: list[str] = []
    for op in ops:
        kind = op["op"]
        if kind == "add_hook":
            detail = f"{op['hook']['harness']} {op['hook']['event']}"
        elif kind in ("set_env", "add_secret"):
            detail = op["name"]
        elif kind == "add_policy":
            detail = op["policy"]["type"]
        elif kind == "remove":
            detail = op["path"]
        else:
            detail = ", ".join(sorted(key for key in op if key != "op"))
        lines.append(f"{kind} {detail}")
    return lines
