"""``sys_worktree_config``: read a repo's worktree config and propose changes to it."""

from __future__ import annotations

from typing import Any

from omnigent.tools.base import Tool


class SysWorktreeConfigTool(Tool):
    """Schema only; the runner proxies the session's worktree-config routes."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"sys_worktree_config"``."""
        return "sys_worktree_config"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return (
            "Repo hooks, policies, env, secret references and setup/archive scripts of "
            "this session's repository. action=get reads the shared .suite/worktree.toml, "
            "the repo's committed hooks and this session's proposals. action=propose "
            "submits changes that only the user can confirm; nothing changes until then, "
            "so tell the user it is waiting. action=status checks one proposal; do not "
            "poll it in a loop. Never put a secret value in a proposal."
        )

    def get_schema(self) -> dict[str, Any]:
        """:returns: A tool schema dict."""
        return {
            "type": "function",
            "function": {
                "name": self.name(),
                "description": self.description(),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["get", "propose", "status"]},
                        "scope": {
                            "type": "string",
                            "enum": ["shared", "personal"],
                            "description": "propose: the repo file, or only the user's layer.",
                        },
                        "branch": {
                            "type": "string",
                            "description": 'propose: branch glob, e.g. "release/*". '
                            "Omit for every branch.",
                        },
                        "ops": {
                            "type": "array",
                            "items": {"type": "object"},
                            "description": (
                                "propose: operations, each one of "
                                '{"op":"add_hook","hook":{"harness":"claude|codex|cursor",'
                                '"event":...,"matcher":...,"command":...,"timeout":60}}; '
                                '{"op":"set_env","name":...,"value":...}; '
                                '{"op":"add_secret","name":...,'
                                '"ref":"keychain:...|env:...|device:..."}; '
                                '{"op":"add_policy","policy":{"type":...}}; '
                                '{"op":"remove","path":...}; '
                                '{"op":"set_script","setup":...,"archive":...,"copy":[...]}.'
                            ),
                        },
                        "id": {"type": "string", "description": "status: the proposal id."},
                    },
                    "required": ["action"],
                    "additionalProperties": False,
                },
            },
        }
