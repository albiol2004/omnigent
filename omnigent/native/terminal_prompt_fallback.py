"""Generic fallback detector for unclassified native terminal prompts.

When a native terminal harness stalls on an interactive prompt that its own
structured hook/RPC layer did not classify, this module parses the visible
prompt text and choices, builds a generic elicitation payload for
``POST /v1/sessions/{id}/hooks/native-permission-request``, and converts the
user's verdict back into tmux ``send-keys`` actions.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import re
import subprocess
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from urllib.parse import quote

import httpx

from omnigent.server.schemas import ElicitationResult

_logger = logging.getLogger(__name__)

DEFAULT_UNCLASSIFIED_PROMPT_STALL_SECONDS = 60.0
GENERIC_TERMINAL_PROMPT_MESSAGE = "The agent is waiting on a prompt in its terminal"
GENERIC_TERMINAL_PROMPT_POLICY = "native_terminal_prompt"

_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
_NUMBERED_OPTION_RE = re.compile(r"^(\s*)([>❯●•*])?\s*(\d+)\.\s+(.+?)\s*$")
_ARROW_OPTION_RE = re.compile(r"^(\s*)([>❯])\s+(.+?)\s*$")
_YES_NO_SUFFIX_RE = re.compile(r"(\[[Yy]/[Nn]\]|\([Yy]/[Nn]\))\s*$")
_WRITE_IN_OPTION_RE = re.compile(r"^(?:write-in|other|type something)(?:\b|[….])", re.IGNORECASE)
_FOOTER_HINT_RE = re.compile(
    r"(?:↑/↓|↑↓|enter\s+to\s+select|enter\s+select|enter\s+to\s+confirm|enter\s+confirm|"
    r"esc\s+to\s+cancel|esc\s+skip|esc\s+exit|needs\s+you)",
    re.IGNORECASE,
)
_SELECTION_FOOTER_RE = re.compile(
    r"(?:↑/↓|↑↓|enter\s+(?:to\s+)?(?:select|confirm))",
    re.IGNORECASE,
)
_BOX_RULE_CHARS = frozenset("─━═-┌┐└┘├┤┬┴┼╭╮╰╯│ ")
_MAX_PROMPT_LINES = 30
_MAX_PROMPT_CHARS = 2000
_BOTTOM_FOOTER_LINES = 4


@dataclass(frozen=True)
class TerminalPromptChoice:
    """One parsed selectable choice in an unclassified terminal prompt."""

    index: int
    label: str
    key: str | None = None
    selected: bool = False
    is_write_in: bool = False


@dataclass(frozen=True)
class DetectedTerminalPrompt:
    """A terminal prompt parsed from a stalled pane snapshot."""

    prompt_id: str
    question: str
    prompt_text: str
    choices: tuple[TerminalPromptChoice, ...]
    kind: str  # "numbered" | "arrow" | "yes_no" | "generic"
    footer_hint: str | None = None

    @property
    def elicitation_id(self) -> str:
        """Deterministic elicitation id for this prompt snapshot."""
        return f"elicit_terminal_prompt_{self.prompt_id}"


def strip_ansi(text: str) -> str:
    """Remove ANSI CSI/OSC escape sequences from captured pane text."""
    return _ANSI_ESCAPE_RE.sub("", text)


def _is_rule_line(line: str) -> bool:
    stripped = line.strip()
    return bool(stripped) and set(stripped) <= _BOX_RULE_CHARS


def _is_write_in(label: str) -> bool:
    return bool(_WRITE_IN_OPTION_RE.match(label.strip()))


def _fingerprint(text: str) -> str:
    normalized = "\n".join(line.strip() for line in text.splitlines() if line.strip())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16]


def _extract_question_above(lines: list[str], opt_start: int) -> str:
    candidates: list[str] = []
    for raw in lines[:opt_start]:
        stripped = raw.strip()
        if not stripped or _is_rule_line(stripped):
            continue
        if _FOOTER_HINT_RE.search(stripped) and "?" not in stripped:
            continue
        candidates.append(stripped)
    for line in reversed(candidates):
        if "?" in line:
            return line
    if candidates:
        return candidates[-1]
    return GENERIC_TERMINAL_PROMPT_MESSAGE


def _parse_numbered_choices(
    lines: list[str],
) -> tuple[int, int, list[TerminalPromptChoice]] | None:
    best_start = -1
    best_end = -1
    best_choices: list[TerminalPromptChoice] = []
    i = 0
    while i < len(lines):
        match = _NUMBERED_OPTION_RE.match(lines[i])
        if match is None:
            i += 1
            continue
        start = i
        choices: list[TerminalPromptChoice] = []
        while i < len(lines):
            cur = _NUMBERED_OPTION_RE.match(lines[i])
            if cur is None:
                break
            marker = cur.group(2)
            digit = cur.group(3)
            label = cur.group(4).strip()
            choices.append(
                TerminalPromptChoice(
                    index=len(choices),
                    label=label,
                    key=digit,
                    selected=marker is not None,
                    is_write_in=_is_write_in(label),
                )
            )
            i += 1
        if len(choices) >= 2:
            best_start = start
            best_end = i
            best_choices = choices
    if best_start < 0:
        return None
    return best_start, best_end, best_choices


def _parse_arrow_choices(lines: list[str]) -> tuple[int, int, list[TerminalPromptChoice]] | None:
    """Parse an unnumbered menu where one line starts with ``❯``/``>``."""
    arrow_idx: int | None = None
    for i in range(len(lines) - 1, -1, -1):
        if _ARROW_OPTION_RE.match(lines[i]):
            arrow_idx = i
            break
    if arrow_idx is None:
        return None
    arrow_match = _ARROW_OPTION_RE.match(lines[arrow_idx])
    assert arrow_match is not None
    base_indent = len(arrow_match.group(1))
    # Expand upward and downward over sibling option lines until a blank line,
    # box rule, footer hint, or paragraph headline.
    start = arrow_idx
    while start > 0:
        prev = lines[start - 1]
        stripped = prev.strip()
        if not stripped or _is_rule_line(stripped) or stripped.endswith("?"):
            break
        if _FOOTER_HINT_RE.search(stripped):
            break
        indent = len(prev) - len(prev.lstrip())
        if indent < base_indent:
            break
        if stripped.endswith(":"):
            break
        start -= 1
    end = arrow_idx + 1
    while end < len(lines):
        nxt = lines[end]
        stripped = nxt.strip()
        if not stripped or _is_rule_line(stripped) or _FOOTER_HINT_RE.search(stripped):
            break
        indent = len(nxt) - len(nxt.lstrip())
        if indent < base_indent:
            break
        end += 1
    if end - start < 2:
        return None
    choices: list[TerminalPromptChoice] = []
    for idx in range(start, end):
        raw = lines[idx]
        m = _ARROW_OPTION_RE.match(raw)
        if m is not None:
            label = m.group(3).strip()
            selected = True
        else:
            label = raw.strip()
            selected = False
        if not label:
            continue
        choices.append(
            TerminalPromptChoice(
                index=len(choices),
                label=label,
                key=None,
                selected=selected,
                is_write_in=_is_write_in(label),
            )
        )
    if len(choices) < 2 or not any(c.selected for c in choices):
        return None
    return start, end, choices


def _find_footer_hint(lines: list[str], opt_end: int) -> str | None:
    """Return a key-hint footer line below *opt_end* in the bottom pane region."""
    non_empty_indices = [i for i, line in enumerate(lines) if line.strip()]
    if not non_empty_indices:
        return None
    bottom_indices = set(non_empty_indices[-_BOTTOM_FOOTER_LINES:])
    for idx in reversed(non_empty_indices):
        if idx < opt_end or idx not in bottom_indices:
            continue
        if _FOOTER_HINT_RE.search(lines[idx]):
            return lines[idx].strip()
    return None


def _has_mounted_ready_composer(tail: list[str]) -> bool:
    """Return True if a normal idle or active composer footer appears at the bottom."""
    bottom = "\n".join(tail[-_BOTTOM_FOOTER_LINES:]).lower()
    if "? for shortcuts" in bottom:
        return True
    return "esc to cancel" in bottom and not _SELECTION_FOOTER_RE.search(bottom)


def parse_unclassified_terminal_prompt(pane: str) -> DetectedTerminalPrompt | None:
    """Parse an interactive prompt from any native terminal CLI pane snapshot.

    Returns ``None`` when the pane is empty, shows a normal ready composer at
    the bottom, or contains no recognizable interactive prompt structure.
    """
    if not pane:
        return None
    clean = strip_ansi(pane)
    raw_lines = [line.rstrip() for line in clean.splitlines()]
    while raw_lines and not raw_lines[0].strip():
        raw_lines.pop(0)
    while raw_lines and not raw_lines[-1].strip():
        raw_lines.pop()
    if not raw_lines:
        return None
    tail = raw_lines[-_MAX_PROMPT_LINES:]
    non_empty = [line for line in tail if line.strip()]
    if _has_mounted_ready_composer(non_empty):
        return None
    tail_text = "\n".join(non_empty)
    prompt_text = tail_text[-_MAX_PROMPT_CHARS:]

    # 1. Numbered option menu (cursor marker + options + bottom key-hint footer).
    numbered = _parse_numbered_choices(tail)
    if numbered is not None:
        opt_start, opt_end, choices = numbered
        footer_hint = _find_footer_hint(tail, opt_end)
        if any(c.selected for c in choices) and footer_hint is not None:
            question = _extract_question_above(tail, opt_start)
            return DetectedTerminalPrompt(
                prompt_id=_fingerprint(f"numbered:{question}:{[c.label for c in choices]}"),
                question=question,
                prompt_text=prompt_text,
                choices=tuple(choices),
                kind="numbered",
                footer_hint=footer_hint,
            )

    # 2. Unnumbered arrow-selected menu (cursor marker + options + bottom key-hint footer).
    arrow = _parse_arrow_choices(tail)
    if arrow is not None:
        opt_start, opt_end, choices = arrow
        footer_hint = _find_footer_hint(tail, opt_end)
        if footer_hint is not None:
            question = _extract_question_above(tail, opt_start)
            return DetectedTerminalPrompt(
                prompt_id=_fingerprint(f"arrow:{question}:{[c.label for c in choices]}"),
                question=question,
                prompt_text=prompt_text,
                choices=tuple(choices),
                kind="arrow",
                footer_hint=footer_hint,
            )

    # 3. Classic y/n confirmation prompt on the final line.
    last_line = non_empty[-1].strip()
    if _YES_NO_SUFFIX_RE.search(last_line):
        choices = (
            TerminalPromptChoice(index=0, label="Yes", key="y"),
            TerminalPromptChoice(index=1, label="No", key="n"),
        )
        return DetectedTerminalPrompt(
            prompt_id=_fingerprint(f"yn:{last_line}"),
            question=last_line,
            prompt_text=prompt_text,
            choices=choices,
            kind="yes_no",
            footer_hint=None,
        )

    return None


def to_fallback_elicitation_payload(
    prompt: DetectedTerminalPrompt,
    *,
    agent: str,
) -> dict[str, object]:
    """Build the ``POST /v1/sessions/{id}/hooks/native-permission-request`` body."""
    payload: dict[str, object] = {
        "elicitation_id": prompt.elicitation_id,
        "agent": agent,
        "message": GENERIC_TERMINAL_PROMPT_MESSAGE,
        "content_preview": prompt.prompt_text,
        "operation_type": "terminal_prompt",
        "policy_name": GENERIC_TERMINAL_PROMPT_POLICY,
    }
    if prompt.choices:
        payload["ask_user_question"] = {
            "questions": [
                {
                    "id": "0",
                    "question": prompt.question,
                    "options": [{"label": c.label} for c in prompt.choices],
                    "multiSelect": False,
                }
            ]
        }
    return payload


def _navigate_arrow_choice(
    choices: tuple[TerminalPromptChoice, ...],
    target_index: int,
) -> list[tuple[str, str]]:
    selected_idx = next((c.index for c in choices if c.selected), 0)
    delta = target_index - selected_idx
    actions: list[tuple[str, str]] = []
    key = "Down" if delta > 0 else "Up"
    for _ in range(abs(delta)):
        actions.append(("key", key))
    actions.append(("key", "Enter"))
    return actions


def to_fallback_tui_actions(
    prompt: DetectedTerminalPrompt,
    result: ElicitationResult,
) -> list[tuple[str, str]]:
    """Map a resolved elicitation verdict back into tmux key/text actions."""
    if result.action != "accept":
        if prompt.kind == "yes_no":
            return [("key", "n"), ("key", "Enter")]
        return [("key", "Escape")]

    answer_text: str | None = None
    if isinstance(result.content, dict):
        raw = result.content.get("0")
        if raw is None:
            raw = result.content.get(prompt.question)
        if isinstance(raw, str) and raw:
            answer_text = raw
        elif isinstance(raw, list) and raw and isinstance(raw[0], str):
            answer_text = raw[0]

    if answer_text is None:
        if prompt.kind == "yes_no":
            return [("key", "y"), ("key", "Enter")]
        return [("key", "Enter")]

    matched = next((c for c in prompt.choices if c.label == answer_text), None)
    if matched is not None:
        if matched.key is not None:
            return [("key", matched.key), ("key", "Enter")]
        return _navigate_arrow_choice(prompt.choices, matched.index)

    # Free-form write-in answer.
    write_in = next((c for c in prompt.choices if c.is_write_in), None)
    if write_in is not None:
        select_actions = (
            [("key", write_in.key), ("key", "Enter")]
            if write_in.key is not None
            else _navigate_arrow_choice(prompt.choices, write_in.index)
        )
        return [*select_actions, ("text", answer_text), ("key", "Enter")]
    return [("text", answer_text), ("key", "Enter")]


class UnclassifiedPromptWatch:
    """Tracks how long a pane has stalled on an unclassified interactive prompt."""

    def __init__(self, stall_seconds: float = DEFAULT_UNCLASSIFIED_PROMPT_STALL_SECONDS) -> None:
        self._stall_seconds = stall_seconds
        self._last_pane_digest: str | None = None
        self._unchanged_since: float | None = None
        self._surfaced_prompt: DetectedTerminalPrompt | None = None

    @property
    def surfaced_prompt(self) -> DetectedTerminalPrompt | None:
        """The prompt currently surfaced as an elicitation, if any."""
        return self._surfaced_prompt

    def observe(
        self,
        pane: str | None,
        *,
        now: float,
        has_surfaced_elicitation: bool = False,
    ) -> tuple[DetectedTerminalPrompt | None, DetectedTerminalPrompt | None]:
        """Record one pane snapshot.

        Returns ``(to_surface, to_withdraw)``:

        * ``to_surface`` is non-``None`` once the pane has shown the same
          unclassified interactive prompt with no progress for
          ``stall_seconds`` and no elicitation is currently surfaced for it.
        * ``to_withdraw`` is non-``None`` when a previously surfaced fallback
          prompt disappears from the pane.
        """
        if not pane:
            return None, None
        prompt = parse_unclassified_terminal_prompt(pane)
        if prompt is None:
            self._last_pane_digest = None
            self._unchanged_since = None
            withdrawn = self._surfaced_prompt
            self._surfaced_prompt = None
            return None, withdrawn

        digest = prompt.prompt_id
        withdrawn: DetectedTerminalPrompt | None = None
        if self._surfaced_prompt is not None and self._surfaced_prompt.prompt_id != digest:
            withdrawn = self._surfaced_prompt
            self._surfaced_prompt = None

        if digest != self._last_pane_digest:
            self._last_pane_digest = digest
            self._unchanged_since = now
            return None, withdrawn

        if self._unchanged_since is None:
            self._unchanged_since = now
            return None, withdrawn

        if has_surfaced_elicitation or self._surfaced_prompt is not None:
            return None, withdrawn

        if now - self._unchanged_since >= self._stall_seconds:
            self._surfaced_prompt = prompt
            return prompt, withdrawn
        return None, withdrawn

    def reset(self) -> DetectedTerminalPrompt | None:
        """Clear tracking state and return any previously surfaced prompt."""
        withdrawn = self._surfaced_prompt
        self._last_pane_digest = None
        self._unchanged_since = None
        self._surfaced_prompt = None
        return withdrawn


def send_tmux_actions(
    socket_path: str,
    tmux_target: str,
    actions: Sequence[tuple[str, str]],
) -> None:
    """Send ordered ``("key", key_name)`` and ``("text", literal_text)`` actions via tmux."""
    if not actions:
        return
    key_batch: list[str] = []
    for kind, value in actions:
        if kind == "key":
            key_batch.append(value)
        elif kind == "text":
            if key_batch:
                subprocess.run(
                    ["tmux", "-S", socket_path, "send-keys", "-t", tmux_target, *key_batch],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                )
                key_batch.clear()
            if value:
                subprocess.run(
                    ["tmux", "-S", socket_path, "send-keys", "-l", "-t", tmux_target, "--", value],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                )
        else:
            raise ValueError(f"Unsupported TUI action kind: {kind!r}")
    if key_batch:
        subprocess.run(
            ["tmux", "-S", socket_path, "send-keys", "-t", tmux_target, *key_batch],
            check=True,
            capture_output=True,
            text=True,
            timeout=5.0,
        )


class TerminalPromptFallbackRunner:
    """Drives the generic unclassified-prompt elicitation lifecycle on the runner loop.

    For each stalled prompt detected by :class:`UnclassifiedPromptWatch`:

    1. Skips surfacing if the session already has a pending elicitation (so a
       harness-specific hook/RPC card is never duplicated).
    2. POSTs to ``/v1/sessions/{session_id}/hooks/native-permission-request``
       with the generic message, visible prompt text, and parsed choices.
    3. Re-checks that the exact same prompt is still on screen before sending
       the resolved actions into the tmux pane.
    4. Cancels and posts ``external_elicitation_resolved`` when the prompt
       disappears from the pane out-of-band.
    """

    def __init__(
        self,
        *,
        server_client: httpx.AsyncClient,
        has_pending_elicitations: Callable[[str], Awaitable[bool]] | None = None,
        send_actions: Callable[[str, str, Sequence[tuple[str, str]]], None] = send_tmux_actions,
    ) -> None:
        self._client = server_client
        self._has_pending_elicitations = has_pending_elicitations
        self._send_actions = send_actions
        self._active_tasks: dict[tuple[str, str], asyncio.Task[None]] = {}
        self._withdraw_tasks: set[asyncio.Task[None]] = set()

    def surface(
        self,
        *,
        session_id: str,
        agent: str,
        prompt: DetectedTerminalPrompt,
        socket_path: str,
        tmux_target: str,
        read_pane: Callable[[], str | None],
    ) -> None:
        """Schedule surfacing *prompt* on the current event loop."""
        key = (session_id, prompt.elicitation_id)
        existing = self._active_tasks.get(key)
        if existing is not None and not existing.done():
            return
        task = asyncio.create_task(
            self._run_prompt(
                session_id=session_id,
                agent=agent,
                prompt=prompt,
                socket_path=socket_path,
                tmux_target=tmux_target,
                read_pane=read_pane,
            ),
            name=f"terminal-prompt-fallback-{session_id}",
        )
        self._active_tasks[key] = task
        task.add_done_callback(lambda _done, k=key: self._active_tasks.pop(k, None))

    def withdraw(self, *, session_id: str, elicitation_id: str) -> None:
        """Cancel any in-flight wait and withdraw the card from the server."""
        key = (session_id, elicitation_id)
        task = self._active_tasks.pop(key, None)
        if task is not None and not task.done():
            task.cancel()
        withdraw_task = asyncio.create_task(
            self._post_resolved(session_id, elicitation_id),
            name=f"terminal-prompt-withdraw-{session_id}",
        )
        self._withdraw_tasks.add(withdraw_task)
        withdraw_task.add_done_callback(self._withdraw_tasks.discard)

    async def _run_prompt(
        self,
        *,
        session_id: str,
        agent: str,
        prompt: DetectedTerminalPrompt,
        socket_path: str,
        tmux_target: str,
        read_pane: Callable[[], str | None],
    ) -> None:
        if self._has_pending_elicitations is not None:
            try:
                if await self._has_pending_elicitations(session_id):
                    return
            except Exception:
                _logger.debug(
                    "Could not check pending elicitations before fallback prompt: session=%s",
                    session_id,
                    exc_info=True,
                )
        encoded_id = quote(session_id, safe="")
        url = f"/v1/sessions/{encoded_id}/hooks/native-permission-request"
        body = to_fallback_elicitation_payload(prompt, agent=agent)
        try:
            response = await self._client.post(url, json=body, timeout=httpx.Timeout(3600.0))
        except asyncio.CancelledError:
            raise
        except httpx.HTTPError:
            _logger.warning(
                "Generic terminal prompt elicitation POST failed: session=%s elicitation_id=%s",
                session_id,
                prompt.elicitation_id,
                exc_info=True,
            )
            return
        if response.status_code >= 400 or not response.content:
            return
        try:
            result = ElicitationResult.model_validate(response.json())
        except ValueError:
            return
        fresh_pane = read_pane()
        fresh_prompt = parse_unclassified_terminal_prompt(fresh_pane or "")
        if fresh_prompt is None or fresh_prompt.prompt_id != prompt.prompt_id:
            _logger.info(
                "Terminal prompt %s cleared before fallback verdict delivery; skipping keys",
                prompt.elicitation_id,
            )
            return
        actions = to_fallback_tui_actions(fresh_prompt, result)
        try:
            await asyncio.to_thread(self._send_actions, socket_path, tmux_target, actions)
        except Exception:
            _logger.warning(
                "Failed to deliver fallback terminal prompt answer: session=%s elicitation_id=%s",
                session_id,
                prompt.elicitation_id,
                exc_info=True,
            )

    async def _post_resolved(self, session_id: str, elicitation_id: str) -> None:
        encoded_id = quote(session_id, safe="")
        try:
            await self._client.post(
                f"/v1/sessions/{encoded_id}/events",
                json={
                    "type": "external_elicitation_resolved",
                    "data": {"elicitation_id": elicitation_id},
                },
                timeout=httpx.Timeout(10.0),
            )
        except (httpx.HTTPError, asyncio.CancelledError):
            with contextlib.suppress(Exception):
                _logger.debug(
                    "Failed to withdraw fallback terminal prompt %s for session %s",
                    elicitation_id,
                    session_id,
                )
