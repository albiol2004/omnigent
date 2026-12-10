"""Metadata for native coding-agent terminal integrations."""

from __future__ import annotations

from typing import TYPE_CHECKING

from omnigent._platform import installed_interactive_shells
from omnigent.harness_aliases import canonicalize_harness
from omnigent.harness_plugins import (
    ANTIGRAVITY_NATIVE_CODING_AGENT,
    CLAUDE_NATIVE_CODING_AGENT,
    CODEX_NATIVE_CODING_AGENT,
    CURSOR_NATIVE_CODING_AGENT,
    GOOSE_NATIVE_CODING_AGENT,
    HERMES_NATIVE_CODING_AGENT,
    KIMI_NATIVE_CODING_AGENT,
    KIRO_NATIVE_CODING_AGENT,
    OPENCODE_NATIVE_CODING_AGENT,
    PI_NATIVE_CODING_AGENT,
    QWEN_NATIVE_CODING_AGENT,
    NativeCodingAgent,
)
from omnigent.harness_plugins import (
    native_agents as _registry_native_agents,
)

if TYPE_CHECKING:
    from omnigent.inner.datamodel import TerminalEnvSpec
    from omnigent.spec.types import AgentSpec

NATIVE_CODING_AGENTS = _registry_native_agents()

_BY_AGENT_NAME = {agent.agent_name: agent for agent in NATIVE_CODING_AGENTS}
_BY_HARNESS = {agent.harness: agent for agent in NATIVE_CODING_AGENTS}
_BY_WRAPPER_LABEL = {agent.wrapper_label: agent for agent in NATIVE_CODING_AGENTS}
_BY_TERMINAL_NAME = {agent.terminal_name: agent for agent in NATIVE_CODING_AGENTS}

# Canonical built-in ``*-native-ui`` agent names, one per tier-1 native harness.
# Each is the registry row's ``agent_name`` — a named single-source-of-truth
# handle so seeding and tests reference the built-in by symbol, not a magic
# string literal. (The startup seeder loops NATIVE_CODING_AGENTS; these give
# callers that need one specific built-in a stable name.)
CLAUDE_NATIVE_AGENT_NAME = CLAUDE_NATIVE_CODING_AGENT.agent_name
CODEX_NATIVE_AGENT_NAME = CODEX_NATIVE_CODING_AGENT.agent_name
PI_NATIVE_AGENT_NAME = PI_NATIVE_CODING_AGENT.agent_name
OPENCODE_NATIVE_AGENT_NAME = OPENCODE_NATIVE_CODING_AGENT.agent_name
CURSOR_NATIVE_AGENT_NAME = CURSOR_NATIVE_CODING_AGENT.agent_name
KIRO_NATIVE_AGENT_NAME = KIRO_NATIVE_CODING_AGENT.agent_name
GOOSE_NATIVE_AGENT_NAME = GOOSE_NATIVE_CODING_AGENT.agent_name
HERMES_NATIVE_AGENT_NAME = HERMES_NATIVE_CODING_AGENT.agent_name
ANTIGRAVITY_NATIVE_AGENT_NAME = ANTIGRAVITY_NATIVE_CODING_AGENT.agent_name
QWEN_NATIVE_AGENT_NAME = QWEN_NATIVE_CODING_AGENT.agent_name
KIMI_NATIVE_AGENT_NAME = KIMI_NATIVE_CODING_AGENT.agent_name


def native_coding_agent_for_agent_name(name: str | None) -> NativeCodingAgent | None:
    """Return the native coding-agent metadata for *name*, if any."""
    return _BY_AGENT_NAME.get(name or "")


def public_agent_name(name: str | None) -> str | None:
    """Return a user-facing agent name, hiding internal native-UI wrapper names.

    Native coding-agent wrappers carry an internal ``<tool>-native-ui`` agent
    name (e.g. ``pi-native-ui``) that is an Omnigent implementation detail. When
    such a name is projected into tool output the model reads — and may repeat
    back to the user (``sys_session_get_info`` answering "what agent are you?")
    — expose the clean public display name (e.g. ``Pi``) instead, so the
    ``-native-ui`` wrapper name never leaks. Any non-wrapper name, including
    ``None``, passes through unchanged.

    :param name: The raw bound agent name from a session snapshot, or ``None``.
    :returns: The wrapper's display name when *name* is a native-UI wrapper,
        else *name* unchanged.
    """
    agent = native_coding_agent_for_agent_name(name)
    return agent.display_name if agent is not None else name


def native_coding_agent_for_harness(harness: str | None) -> NativeCodingAgent | None:
    """Return the native coding-agent metadata for *harness*, if any.

    Canonicalizes first, so a reversed alias (e.g. ``native-pi``) resolves to
    the same agent as its canonical spelling (``pi-native``) and keeps
    terminal-first presentation labels.
    """
    return _BY_HARNESS.get(canonicalize_harness(harness) or "")


def native_coding_agent_for_wrapper_label(wrapper: str | None) -> NativeCodingAgent | None:
    """Return the native coding-agent metadata for *wrapper*, if any."""
    return _BY_WRAPPER_LABEL.get(wrapper or "")


def native_coding_agent_for_terminal_name(name: str | None) -> NativeCodingAgent | None:
    """Return the native coding-agent metadata for *name*, if any."""
    return _BY_TERMINAL_NAME.get(name or "")


def native_shell_terminal_spec() -> dict[str, dict[str, object]]:
    """The user-shell terminals every native wrapper declares.

    Native sessions expose the web UI's "+ New shell" affordance, which lets a
    user open an interactive shell. We declare one terminal per installed shell
    (:func:`omnigent._platform.installed_interactive_shells`), keyed and
    commanded by the shell basename (``zsh``/``bash``/``fish``), with the user's
    ``$SHELL`` first so the UI can treat it as the click default and offer the
    rest behind a picker. Host-bound runners replace these declarations with the
    selected host's inventory. ``caller_process`` / no sandbox matches the
    native CLI's own unsandboxed stance on the user's workspace. The block is
    always non-empty, which is also what gates the MCP relay's
    ``sys_terminal_*`` advertisement.

    :returns: A ``terminals:`` mapping, e.g. ``{"zsh": {...}, "bash": {...}}``,
        with the user's login shell first.
    """
    return {
        shell: {
            "command": shell,
            "allow_cwd_override": True,
            "os_env": {
                "type": "caller_process",
                "cwd": ".",
                "sandbox": {"type": "none"},
            },
        }
        for shell in installed_interactive_shells()
    }


def native_shell_terminal_specs(
    shells: list[str] | tuple[str, ...],
) -> dict[str, TerminalEnvSpec]:
    """Build parsed terminal specs for a host's ordered shell inventory.

    Resolution runs in the host-launched runner and honors a matching absolute
    ``$SHELL`` path, including login shells outside the standard directories.
    """
    from omnigent._platform import _resolve_interactive_shell
    from omnigent.inner.datamodel import OSEnvSandboxSpec, OSEnvSpec, TerminalEnvSpec

    return {
        shell: TerminalEnvSpec(
            command=_resolve_interactive_shell(shell) or shell,
            allow_cwd_override=True,
            os_env=OSEnvSpec(
                type="caller_process",
                cwd=".",
                sandbox=OSEnvSandboxSpec(type="none"),
            ),
        )
        for shell in shells
    }


def _is_unsandboxed_without_terminals(spec: AgentSpec | None) -> bool:
    """Whether *spec* declares no terminals and explicitly runs with ``sandbox: none``."""
    if spec is None or getattr(spec, "terminals", None):
        return False
    if native_coding_agent_for_agent_name(getattr(spec, "name", None)) is not None:
        return False
    os_env = getattr(spec, "os_env", None)
    sandbox = getattr(os_env, "sandbox", None)
    if sandbox is None or getattr(os_env, "type", None) != "caller_process":
        return False
    return sandbox.type == "none"


def unsandboxed_user_shell_spec(
    root_spec: AgentSpec | None,
    sub_agent_name: str | None = None,
) -> AgentSpec | None:
    """Return the session's own spec if it gets user shells for being unsandboxed.

    These shells are owner-only and never join ``spec.terminals``, so the agent
    gains no ``sys_terminal_*`` tools. Native wrappers and agents declaring
    terminals keep their own rules and return ``None``.

    :param root_spec: The bound agent's root spec.
    :param sub_agent_name: Set for a sub-agent session, whose own sandbox
        decides; an unresolvable name gets nothing.
    """
    if root_spec is None or getattr(root_spec, "terminals", None):
        return None
    if native_coding_agent_for_agent_name(getattr(root_spec, "name", None)) is not None:
        return None
    spec = root_spec
    if sub_agent_name:
        from omnigent.runtime.workflow import _find_spec_by_name

        spec = _find_spec_by_name(root_spec, sub_agent_name)
    return spec if _is_unsandboxed_without_terminals(spec) else None


def effective_user_shells(
    spec: AgentSpec | None,
    *,
    host_shells: list[str] | None = None,
) -> dict[str, TerminalEnvSpec]:
    """Return the terminals a *user* may open for an agent.

    Declared terminals, with a native wrapper's replaced by its host's shell
    inventory; an unsandboxed agent declaring none gets that inventory too.

    :param spec: The session's agent spec.
    :param host_shells: Selected host's ordered shell inventory, if known.
    """
    if spec is None:
        return {}
    if host_shells and native_coding_agent_for_agent_name(getattr(spec, "name", None)):
        return native_shell_terminal_specs(host_shells)
    if _is_unsandboxed_without_terminals(spec):
        return native_shell_terminal_specs(host_shells or installed_interactive_shells())
    return dict(getattr(spec, "terminals", None) or {})


def session_user_shells(
    root_spec: AgentSpec | None,
    *,
    sub_agent_name: str | None = None,
    host_shells: list[str] | None = None,
) -> tuple[list[str], bool]:
    """Return a session's user-openable terminal names and whether they are owner-only.

    The server-side view of :func:`effective_user_shells`, shared by the agent
    GET and the create gate so the UI offers exactly what the server accepts.
    """
    if root_spec is None:
        return [], False
    shell_spec = unsandboxed_user_shell_spec(root_spec, sub_agent_name)
    if shell_spec is not None:
        return list(effective_user_shells(shell_spec, host_shells=host_shells)), True
    if native_coding_agent_for_agent_name(root_spec.name) is not None:
        return list(effective_user_shells(root_spec, host_shells=host_shells)), False
    # Not effective_user_shells: a sandboxed sub-agent must not inherit the root's grant.
    return list(root_spec.terminals or {}), False
