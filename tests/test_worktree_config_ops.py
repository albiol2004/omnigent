"""Structure checks on proposed worktree-config operations."""

from __future__ import annotations

from typing import Any

import pytest

from omnigent.worktree_config_ops import worktree_op_errors


def _hook(**changes: Any) -> dict[str, Any]:
    hook = {"harness": "claude", "event": "Stop", "command": "make", **changes}
    return {"op": "add_hook", "hook": hook}


def test_every_op_kind_is_accepted() -> None:
    """Catches a valid change being refused."""
    ops: list[dict[str, Any]] = [
        _hook(matcher="Edit|Write", timeout=60),
        {"op": "set_env", "name": "RUST_LOG", "value": "debug"},
        {"op": "set_env", "name": "NPM_TOKEN", "value": "${CI_NPM_TOKEN}"},
        {"op": "add_secret", "name": "GITHUB_TOKEN", "ref": "keychain:suite/github"},
        {"op": "add_policy", "policy": {"type": "block_push"}},
        {"op": "remove", "path": "env.RUST_LOG"},
        {"op": "set_script", "setup": "cargo fetch", "copy": [".env*"]},
    ]
    assert worktree_op_errors(ops) == []


@pytest.mark.parametrize(
    ("op", "message"),
    [
        (_hook(event="Stopped"), "unknown claude hook event 'Stopped'; expected one of"),
        (_hook(timeout="60"), "whole number"),
        (_hook(timeout=601), "timeout_s must be 1-600"),
        ({"op": "set_env", "name": "lower", "value": "x"}, "name must match"),
        ({"op": "set_env", "name": "DB_PASSWORD", "value": "hunter2"}, "use [secrets]"),
        ({"op": "add_secret", "name": "A", "ref": "file:~/.token"}, "use a reference"),
        ({"op": "add_secret", "name": "A", "ref": "env:"}, "use a reference"),
        ({"op": "set_env", "name": "A", "value": "x" * 65536}, "exceed 65536 bytes"),
        ({"op": "set_script"}, "needs setup, archive or copy"),
        ({"op": "write_file", "path": "x"}, "op must be one of"),
        ({"op": "remove", "path": "env.A", "scope": "shared"}, "takes only"),
    ],
)
def test_invalid_ops_are_named(op: dict[str, Any], message: str) -> None:
    """Catches an unsafe or malformed op reaching the owner's confirm card."""
    errors = worktree_op_errors([op])
    assert errors and message in errors[0]
