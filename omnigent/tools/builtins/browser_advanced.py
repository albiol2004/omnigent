"""Schema-only classes for the advanced embedded-browser tools.

Like the standard ``browser_*`` classes in
``omnigent/tools/builtins/browser.py`` they only advertise the tools
(``name()``, ``description()``, ``get_schema()``); the runner's
``_BROWSER_TOOLS`` dispatch branch forwards calls to the renderer.

``register_browser_agent_tools`` turns the standard five classes into the
full surface: ``browser_click`` and ``browser_type`` swap in subclasses
describing the desktop app's real (trusted) input, and the advanced
tools follow. The session switch (``omnigent/tools/browser_agent_tools.py``)
hides the advanced parts per session.
"""

from __future__ import annotations

import copy
from typing import Any

from omnigent.tools.base import Tool
from omnigent.tools.builtins.browser import BrowserClickTool, BrowserTypeTool


def _target_properties(noun: str = "element", prefix: str = "") -> dict[str, Any]:
    """
    Schema properties naming one element by snapshot ref or CSS selector.

    :param noun: What the target is, e.g. ``"element"`` or ``"input element"``.
    :param prefix: Property-name prefix for tools with two targets, e.g. ``"start_"``.
    :returns: The ``ref`` / ``snapshot_id`` / ``selector`` properties.
    """
    return {
        f"{prefix}ref": {"type": "integer", "description": f"Ref of the {noun}."},
        f"{prefix}snapshot_id" if prefix else "snapshot_id": {"type": "string"},
        f"{prefix}selector": {"type": "string", "description": "CSS, instead of ref."},
    }


def _function_schema(
    name: str,
    description: str,
    properties: dict[str, Any],
    required: list[str] | None = None,
) -> dict[str, Any]:
    """
    Build an OpenAI-format function schema with no extra properties.

    :param name: The tool name, e.g. ``"browser_hover"``.
    :param description: The tool description.
    :param properties: JSON-schema properties of the arguments object.
    :param required: Required property names, if any.
    :returns: Dict with ``"type": "function"`` and a ``"function"`` sub-dict.
    """
    parameters: dict[str, Any] = {
        "type": "object",
        "properties": properties,
        "additionalProperties": False,
    }
    if required:
        parameters["required"] = required
    return {
        "type": "function",
        "function": {"name": name, "description": description, "parameters": parameters},
    }


class TrustedBrowserClickTool(BrowserClickTool):
    """``browser_click`` as the desktop app performs it: real mouse input (schema only)."""

    @classmethod
    def description(cls) -> str:
        """:returns: The standard description plus how real clicks behave."""
        return (
            "Click an element, by `ref` (with `snapshot_id`) or CSS `selector`, with real mouse "
            "input; fails if something covers it. Native dropdowns and date, time or color "
            "inputs can't be clicked: set them with browser_type. "
            '`button` "right" or "middle" and `double_click` send those clicks.'
        )

    def get_schema(self) -> dict[str, Any]:
        """:returns: The standard schema plus the ``button`` / ``double_click`` options."""
        schema = copy.deepcopy(super().get_schema())
        schema["function"]["description"] = self.description()
        schema["function"]["parameters"]["properties"].update(
            {
                "button": {"type": "string", "enum": ["left", "right", "middle"]},
                "double_click": {"type": "boolean"},
            }
        )
        return schema


class TrustedBrowserTypeTool(BrowserTypeTool):
    """``browser_type`` as the desktop app performs it: real text input (schema only)."""

    @classmethod
    def description(cls) -> str:
        """:returns: How the desktop app's real text input behaves."""
        return (
            "Replace a field's or editor's content with `text` as real input, by `ref` or CSS "
            "`selector`. Also sets date, time, color and range inputs; a <select> gets the "
            "option whose value or label is `text`."
            " Doesn't press Enter; use browser_press_key."
        )

    def get_schema(self) -> dict[str, Any]:
        """:returns: The standard schema with this description."""
        schema = copy.deepcopy(super().get_schema())
        schema["function"]["description"] = self.description()
        return schema


class _HistoryTool(Tool):
    """Shared shape of the argument-less history tools (schema only)."""

    _DESCRIPTION = ""

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return cls._DESCRIPTION

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(self.name(), self.description(), {})


class BrowserGoBackTool(_HistoryTool):
    """Go back one page in the current tab's history (schema only)."""

    _DESCRIPTION = "Go back one page."

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_go_back"``."""
        return "browser_go_back"


class BrowserGoForwardTool(_HistoryTool):
    """Go forward one page in the current tab's history (schema only)."""

    _DESCRIPTION = "Go forward one page."

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_go_forward"``."""
        return "browser_go_forward"


class BrowserReloadTool(_HistoryTool):
    """Reload the current tab (schema only)."""

    _DESCRIPTION = "Reload the page."

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_reload"``."""
        return "browser_reload"


class BrowserTabsTool(Tool):
    """List, open, select, or close embedded-browser tabs (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_tabs"``."""
        return "browser_tabs"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return (
            "This session's tabs: `list`, `new` (with `url`), `select` or `close` (`tab_id`). "
            "Other browser_* tools act on the current one."
        )

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(
            self.name(),
            self.description(),
            {
                "action": {
                    "type": "string",
                    "enum": ["list", "new", "select", "close"],
                },
                "tab_id": {
                    "type": "string",
                },
                "url": {
                    "type": "string",
                },
            },
            ["action"],
        )


class BrowserHoverTool(Tool):
    """Move the mouse over an element (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_hover"``."""
        return "browser_hover"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "Hover an element, to open menus or tooltips."

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(self.name(), self.description(), _target_properties())


class BrowserDragTool(Tool):
    """Drag one element onto another (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_drag"``."""
        return "browser_drag"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "Drag one element onto another with real mouse input."

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        properties = {
            **_target_properties("element to drag", "start_"),
            **_target_properties("element to drop on", "end_"),
        }
        properties.pop("start_snapshot_id")
        properties.pop("end_snapshot_id")
        properties["snapshot_id"] = _target_properties()["snapshot_id"]
        return _function_schema(self.name(), self.description(), properties)


class BrowserScrollTool(Tool):
    """Scroll the page or a scrollable element (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_scroll"``."""
        return "browser_scroll"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "Scroll the page, or the container around `ref`/`selector`, e.g. to load more."

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(
            self.name(),
            self.description(),
            {
                "direction": {
                    "type": "string",
                    "enum": ["up", "down", "left", "right"],
                },
                "amount": {
                    "type": "integer",
                    "description": "Pixels.",
                },
                **_target_properties("element inside the container to scroll"),
            },
            ["direction"],
        )


class BrowserPressKeyTool(Tool):
    """Press a key or key combination (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_press_key"``."""
        return "browser_press_key"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return (
            "Press a key, e.g. `Enter`, `Escape`, `Shift+Tab` or `Control+a`, on `ref`/`selector` "
            "or the focused element."
        )

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(
            self.name(),
            self.description(),
            {
                "key": {
                    "type": "string",
                },
                **_target_properties("element to focus first"),
            },
            ["key"],
        )


class BrowserSelectOptionTool(Tool):
    """Pick options in a native ``<select>`` (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_select_option"``."""
        return "browser_select_option"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "Choose options of a native <select> by value or label. Click custom ones instead."

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(
            self.name(),
            self.description(),
            {
                **_target_properties("select element"),
                "values": {
                    "type": "array",
                    "items": {"type": "string", "maxLength": 4096},
                    "minItems": 1,
                    "maxItems": 100,
                },
            },
            ["values"],
        )


class BrowserCheckTool(Tool):
    """Check or uncheck a checkbox, radio, or switch (schema only)."""

    @classmethod
    def name(cls) -> str:
        """:returns: ``"browser_check"``."""
        return "browser_check"

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return "Check or uncheck a checkbox, radio or switch."

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(
            self.name(),
            self.description(),
            {
                **_target_properties("checkbox, radio or switch"),
                "checked": {
                    "type": "boolean",
                },
            },
        )


class _HostChromeTool(Tool):
    """A tool only the host's Chrome performs (schema only)."""

    _NAME = ""
    _DESCRIPTION = ""
    _PROPERTIES: dict[str, Any] = {}
    _REQUIRED: tuple[str, ...] = ()

    @classmethod
    def name(cls) -> str:
        """:returns: The tool's name."""
        return cls._NAME

    @classmethod
    def description(cls) -> str:
        """:returns: Human-readable description of the tool."""
        return cls._DESCRIPTION

    def get_schema(self) -> dict[str, Any]:
        """:returns: The OpenAI-format tool schema."""
        return _function_schema(
            self.name(),
            self.description(),
            copy.deepcopy(self._PROPERTIES),
            list(self._REQUIRED),
        )


class BrowserWaitTool(_HostChromeTool):
    """Wait for something on the page (schema only)."""

    _NAME = "browser_wait"
    _DESCRIPTION = "Wait until one condition holds."
    _PROPERTIES = {
        "text": {"type": "string", "description": "Text appears."},
        "text_gone": {"type": "string"},
        "selector": {"type": "string", "description": "CSS element is shown."},
        "url": {"type": "string", "description": "URL contains this."},
        "network_idle": {"type": "boolean"},
        "timeout": {"type": "number", "description": "Seconds, default 10, max 30."},
    }


class BrowserFindTool(_HostChromeTool):
    """Search the page (schema only)."""

    _NAME = "browser_find"
    _DESCRIPTION = "Snapshot lines matching a text or regex, with their refs."
    _PROPERTIES = {"query": {"type": "string"}, "regex": {"type": "boolean"}}
    _REQUIRED = ("query",)


class BrowserEvaluateTool(_HostChromeTool):
    """Run JavaScript in the page (schema only)."""

    _NAME = "browser_evaluate"
    _DESCRIPTION = (
        "Run JavaScript in the page and get its value as JSON: an expression, or a body "
        "with `return`. For reading exactly what you need; it can also change the page."
    )
    _PROPERTIES = {"script": {"type": "string"}}
    _REQUIRED = ("script",)


class BrowserLogsTool(_HostChromeTool):
    """Console errors and failed requests (schema only)."""

    _NAME = "browser_logs"
    _DESCRIPTION = "Recent console errors and warnings, and failed or slow requests, of this tab."


class BrowserDialogTool(_HostChromeTool):
    """Answer a JavaScript dialog (schema only)."""

    _NAME = "browser_dialog"
    _DESCRIPTION = "Accept or dismiss the open alert, confirm or prompt."
    _PROPERTIES = {
        "accept": {"type": "boolean"},
        "text": {"type": "string", "description": "Answer to a prompt."},
    }
    _REQUIRED = ("accept",)


class BrowserRunTool(_HostChromeTool):
    """Several browser steps in one call (schema only)."""

    _NAME = "browser_run"
    _DESCRIPTION = (
        "Run browser tools in order, stopping at the first failure; returns the last "
        'result and what changed. E.g. steps [{"tool":"type","args":{...}},'
        '{"tool":"press_key","args":{"key":"Enter"}},{"tool":"wait","args":{"text":"Done"}}].'
    )
    _PROPERTIES = {
        "steps": {
            "type": "array",
            "maxItems": 20,
            "items": {
                "type": "object",
                "properties": {"tool": {"type": "string"}, "args": {"type": "object"}},
                "required": ["tool"],
            },
        }
    }
    _REQUIRED = ("steps",)


# The advanced tools, in the order they're advertised.
ADVANCED_BROWSER_TOOL_CLASSES: tuple[type[Tool], ...] = (
    BrowserGoBackTool,
    BrowserGoForwardTool,
    BrowserReloadTool,
    BrowserTabsTool,
    BrowserHoverTool,
    BrowserDragTool,
    BrowserScrollTool,
    BrowserPressKeyTool,
    BrowserSelectOptionTool,
    BrowserCheckTool,
    BrowserWaitTool,
    BrowserFindTool,
    BrowserEvaluateTool,
    BrowserLogsTool,
    BrowserDialogTool,
    BrowserRunTool,
)
_TRUSTED_INPUT_CLASSES: tuple[type[Tool], ...] = (TrustedBrowserClickTool, TrustedBrowserTypeTool)


def register_browser_agent_tools(tools: dict[str, Tool]) -> None:
    """
    Complete the browser tool surface the tool manager registered.

    Swaps ``browser_click`` and ``browser_type`` for their trusted-input
    versions (keeping their place) and appends the advanced tools.

    :param tools: The manager's name-to-tool registry, already holding
        the standard five browser tools, e.g. ``{"browser_click": ...}``.
    """
    for cls in _TRUSTED_INPUT_CLASSES:
        if cls.name() in tools:
            tools[cls.name()] = cls()
    for cls in ADVANCED_BROWSER_TOOL_CLASSES:
        tools[cls.name()] = cls()
