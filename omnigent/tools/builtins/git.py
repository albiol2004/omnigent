"""Schema for the runner-owned, session-scoped Git tool."""

from typing import Any

from omnigent.tools.base import Tool


class SysGitTool(Tool):
    """Git actions execute only in the session's validated worktree."""

    @classmethod
    def name(cls) -> str:
        return "sys_git"

    @classmethod
    def description(cls) -> str:
        return (
            "Commit, create or switch branches, or continue/abort an operation in this "
            "session's linked worktree. Before committing, run `pre-commit run --files "
            "<changed files>` in your sandbox. Git hooks do not run on the host. "
            "Repositories with configured filter drivers (such as Git LFS) are refused."
        )

    def get_schema(self) -> dict[str, Any]:
        return {
            "type": "function",
            "function": {
                "name": self.name(),
                "description": self.description(),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {
                            "type": "string",
                            "enum": ["commit", "branch_create", "switch", "continue", "abort"],
                        },
                        "message": {"type": "string"},
                        "name": {"type": "string"},
                        "paths": {"type": "array", "items": {"type": "string"}},
                        "all": {"type": "boolean"},
                    },
                    "required": ["action"],
                    "additionalProperties": False,
                },
            },
        }
