"""Schema-only ``browser_*`` builtin tool classes.

These classes are the **tool surface only** — ``name()``,
``description()`` and ``get_schema()``. They exist so the five
embedded-browser tools are *advertised* to the LLM; they deliberately
do NOT implement ``invoke()``.

Execution lives in the runner dispatch layer
(``omnigent/runner/tool_dispatch.py`` — the ``_BROWSER_TOOLS`` branch),
because the browser protocol needs the runner's ``server_client`` to
POST a blocking action request to the server, and ``ToolContext`` carries
no ``server_client``. Any call that reaches ``Tool.invoke`` here means
the tool was misrouted to the server-side path — the base class raises
``NotImplementedError`` loudly in that case.

Descriptions for the five browser tools that drive the Omnigent
desktop app's embedded browser. Request-driven harnesses omit them when
the turn starts without a stream subscriber; native harnesses have a
session-scoped relay surface, but unclaimed calls still fail promptly.
"""

from __future__ import annotations

from typing import Any

from omnigent.tools.base import Tool

# The five browser tools. Kept as a module constant so the registration
# factory in ``builtins/__init__.py`` and any test can reference the
# canonical name set without re-listing it.
BROWSER_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "browser_navigate",
        "browser_snapshot",
        "browser_click",
        "browser_type",
        "browser_screenshot",
    }
)


class BrowserNavigateTool(Tool):
    """Open or navigate the embedded browser pane to a URL (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_navigate"``."""
        return "browser_navigate"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return (
            "Open a URL in the session's browser (the desktop app's pane, or the host's "
            "Chrome), which the user can watch. When the result shows the page, call "
            "browser_snapshot afterwards only if it was cut, never alongside this."
        )

    def get_schema(self) -> dict[str, Any]:
        """
        Return the OpenAI-format tool schema.

        :returns: Dict with ``"type": "function"`` and a
            ``"function"`` sub-dict.
        """
        return {
            "type": "function",
            "function": {
                "name": BrowserNavigateTool.name(),
                "description": BrowserNavigateTool.description(),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "url": {"type": "string"},
                    },
                    "required": ["url"],
                    "additionalProperties": False,
                },
            },
        }


class BrowserSnapshotTool(Tool):
    """Capture an accessibility-tree snapshot of the page (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_snapshot"``."""
        return "browser_snapshot"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return (
            "Read the page: its text, with [ref=N] on what you can act on, and a snapshot_id. "
            "A ref keeps naming its element while the page lives. [above]/[below] marks "
            "off-screen lines; a cut result says how to read on. Older apps return the "
            "plain tree without text or arguments."
        )

    def get_schema(self) -> dict[str, Any]:
        """
        Return the OpenAI-format tool schema.

        :returns: Dict with ``"type": "function"`` and a
            ``"function"`` sub-dict.
        """
        return {
            "type": "function",
            "function": {
                "name": BrowserSnapshotTool.name(),
                "description": BrowserSnapshotTool.description(),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "ref": {"type": "integer", "description": "Only this part of the page."},
                        "mode": {"type": "string", "enum": ["all", "interactive"]},
                        "from": {"type": "integer", "description": "Read on from this line."},
                        "urls": {"type": "boolean", "description": "Include link targets."},
                    },
                    "additionalProperties": False,
                },
            },
        }


class BrowserClickTool(Tool):
    """Click an element by ref or CSS selector (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_click"``."""
        return "browser_click"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "Click an element, by `ref` (with `snapshot_id`) or CSS `selector`."

    def get_schema(self) -> dict[str, Any]:
        """
        Return the OpenAI-format tool schema.

        :returns: Dict with ``"type": "function"`` and a
            ``"function"`` sub-dict.
        """
        return {
            "type": "function",
            "function": {
                "name": BrowserClickTool.name(),
                "description": BrowserClickTool.description(),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "ref": {"type": "integer"},
                        "snapshot_id": {"type": "string"},
                        "selector": {"type": "string"},
                    },
                    "additionalProperties": False,
                },
            },
        }


class BrowserTypeTool(Tool):
    """Type text into an input by ref or CSS selector (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_type"``."""
        return "browser_type"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "Type into a field, by `ref` or CSS `selector`, firing `input` and `change`."

    def get_schema(self) -> dict[str, Any]:
        """
        Return the OpenAI-format tool schema.

        :returns: Dict with ``"type": "function"`` and a
            ``"function"`` sub-dict.
        """
        return {
            "type": "function",
            "function": {
                "name": BrowserTypeTool.name(),
                "description": BrowserTypeTool.description(),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "ref": {"type": "integer"},
                        "snapshot_id": {"type": "string"},
                        "selector": {"type": "string"},
                        "text": {"type": "string"},
                    },
                    "required": ["text"],
                    "additionalProperties": False,
                },
            },
        }


class BrowserScreenshotTool(Tool):
    """Capture a PNG screenshot of the browser pane (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_screenshot"``."""
        return "browser_screenshot"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "A PNG of the page, for how it looks. To read or act, use browser_snapshot."

    def get_schema(self) -> dict[str, Any]:
        """
        Return the OpenAI-format tool schema.

        :returns: Dict with ``"type": "function"`` and a
            ``"function"`` sub-dict.
        """
        return {
            "type": "function",
            "function": {
                "name": BrowserScreenshotTool.name(),
                "description": BrowserScreenshotTool.description(),
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": False,
                },
            },
        }


# Ordered tuple of the schema-only browser tool classes, in the same
# order as ``BROWSER_TOOL_NAMES`` reads. The registration factory in
# ``builtins/__init__.py`` iterates this to construct instances.
BROWSER_TOOL_CLASSES: tuple[type[Tool], ...] = (
    BrowserNavigateTool,
    BrowserSnapshotTool,
    BrowserClickTool,
    BrowserTypeTool,
    BrowserScreenshotTool,
)
