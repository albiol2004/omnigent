"""Pure TUI prompt parser for native Antigravity (agy) terminal screens.

Used as a fallback when agy blocks on an interactive prompt (multi-question
chooser with optional write-in, file-access approval, or command permission)
without emitting a corresponding ``CORTEX_STEP_STATUS_WAITING`` RPC step.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

from omnigent.harnesses.antigravity_native.steps import PendingInteraction

_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
_QUESTION_COUNTER_RE = re.compile(r"\bQuestion\s+(\d+)\s*/\s*(\d+)\b", re.IGNORECASE)
_NUMBERED_OPTION_RE = re.compile(r"^\s*(?:[>❯●•*]\s*)?(\d+)\.\s+(.+?)\s*$")
_WRITE_IN_RE = re.compile(r"^write-in(?:\b|[….])", re.IGNORECASE)
_FOOTER_CHROME_RE = re.compile(
    r"(?:↑/↓\s*Navigate|enter\s+Select|esc\s+Skip|→\s*Next|⚑\s*\d+\s*needs you)",
    re.IGNORECASE,
)
_FILE_ACCESS_HEADLINE_RE = re.compile(r"^Allow access to this (?:file|directory)\?", re.IGNORECASE)
_FILE_ACCESS_ACTION_NAMES = frozenset(
    {"file", "file_access", "read_file", "view_file", "write_file", "edit_file", "access_file"}
)

_IDLE_MARKER = "? for shortcuts"
_ACTIVE_MARKER = "esc to cancel"


def _strip_ansi(text: str) -> str:
    return _ANSI_ESCAPE_RE.sub("", text)


def _is_first_run_setup(text: str) -> bool:
    return "↑/↓ Navigate" in text and (
        "Choose your color scheme" in text
        or "Terms of Service & Data Use" in text
        or "Select login method:" in text
    )


def _is_chrome_line(line: str) -> bool:
    stripped = line.strip()
    if not stripped:
        return True
    if stripped == "Antigravity":
        return True
    if set(stripped) <= set("─━═-─┌┐└┘├┤┬┴┼╭╮╰╯│ "):
        return True
    return bool(_FOOTER_CHROME_RE.search(stripped))


def _is_write_in_option(text: str) -> bool:
    return bool(_WRITE_IN_RE.match(text.strip()))


def _prompt_fingerprint(kind: str, payload: str) -> str:
    digest = hashlib.sha256(f"{kind}:{payload}".encode()).hexdigest()
    return digest[:16]


def is_file_access_action(spec: object) -> bool:
    """Return whether a permission *spec* describes a file-access approval."""
    if not isinstance(spec, dict):
        return False
    resource = spec.get("resource")
    if isinstance(resource, dict):
        action = resource.get("action")
        if isinstance(action, str) and action.lower() in _FILE_ACCESS_ACTION_NAMES:
            return True
    desc = spec.get("actionDescription")
    if isinstance(desc, str) and "allow access to this" in desc.lower():
        return True
    return False


def _parse_numbered_options(lines: list[str]) -> tuple[int, list[dict[str, object]]] | None:
    """Find the last contiguous numbered option block in *lines*.

    Returns ``(first_option_line_index, options)`` or ``None`` if fewer than 2
    numbered options are present.
    """
    best_start = -1
    best_options: list[dict[str, object]] = []
    i = 0
    while i < len(lines):
        match = _NUMBERED_OPTION_RE.match(lines[i])
        if match is None:
            i += 1
            continue
        start = i
        options: list[dict[str, object]] = []
        while i < len(lines):
            cur = _NUMBERED_OPTION_RE.match(lines[i])
            if cur is None:
                break
            opt_id = cur.group(1)
            opt_text = cur.group(2).strip()
            option: dict[str, object] = {"id": opt_id, "text": opt_text}
            if _is_write_in_option(opt_text):
                option["write_in"] = True
            options.append(option)
            i += 1
        if len(options) >= 2:
            best_start = start
            best_options = options
    if best_start < 0:
        return None
    return best_start, best_options


def _extract_file_access_target(lines: list[str], headline_idx: int, opt_start: int) -> str:
    headline = lines[headline_idx].strip()
    after_q = headline.split("?", 1)[1].strip() if "?" in headline else ""
    parts: list[str] = [after_q] if after_q else []
    for line in lines[headline_idx + 1 : opt_start]:
        stripped = line.strip()
        if stripped and not _is_chrome_line(stripped):
            parts.append(stripped)
    return " ".join(parts).strip()


def _extract_command_target(lines: list[str], headline_idx: int, opt_start: int) -> str:
    parts: list[str] = []
    for line in lines[headline_idx + 1 : opt_start]:
        stripped = line.strip()
        if stripped and not _is_chrome_line(stripped):
            parts.append(stripped)
    return "\n".join(parts).strip()


def _extract_question_text(lines: list[str], opt_start: int) -> tuple[str, int | None, int | None]:
    """Return ``(question_text, current_index, total_count)`` above *opt_start*."""
    current_idx: int | None = None
    total_count: int | None = None
    candidates: list[str] = []
    for raw in lines[:opt_start]:
        stripped = raw.strip()
        if not stripped:
            if candidates:
                candidates.append("")
            continue
        if _is_chrome_line(stripped):
            continue
        counter = _QUESTION_COUNTER_RE.search(stripped)
        if counter is not None:
            current_idx = int(counter.group(1))
            total_count = int(counter.group(2))
            remainder = _QUESTION_COUNTER_RE.sub("", stripped).strip(" ·:-—")
            if remainder:
                candidates.append(remainder)
            continue
        candidates.append(stripped)
    # Trim blank lines around the question block and keep only the final paragraph.
    while candidates and not candidates[-1]:
        candidates.pop()
    blocks: list[list[str]] = []
    cur: list[str] = []
    for line in candidates:
        if not line:
            if cur:
                blocks.append(cur)
                cur = []
        else:
            cur.append(line)
    if cur:
        blocks.append(cur)
    if not blocks:
        return "Antigravity needs your input", current_idx, total_count
    text = " ".join(blocks[-1]).strip()
    return text or "Antigravity needs your input", current_idx, total_count


def _detect_persist_pattern(options: list[dict[str, object]]) -> str | None:
    for opt in options:
        text = str(opt.get("text", ""))
        match = re.search(r"start with '([^']+)'", text)
        if match is not None:
            return match.group(1)
    return None


def parse_agy_tui_prompt(pane: str) -> PendingInteraction | None:
    """Parse an interactive agy prompt from a captured tmux pane.

    Returns ``None`` when the pane is empty, shows an active/idle composer
    footer, shows the first-run onboarding wizard, or contains no recognized
    prompt.

    Handles:

    * **File-access approvals** (``Allow access to this file? ...``)
    * **Command permissions** (``Run this command?`` / ``Requesting permission for:``)
    * **Question choosers** (single or multi-question ``Question i/N`` with
      numbered options and optional ``Write-in`` option, plus ``↑/↓ Navigate`` /
      ``⚑ N needs you`` hints)

    :param pane: Raw captured tmux pane text.
    :returns: A :class:`PendingInteraction` with ``trajectory_id="tui"`` (and a
        stable ``_tui_fingerprint`` stored in ``spec``), or ``None``.
    """
    if not pane:
        return None
    clean = _strip_ansi(pane)
    if _IDLE_MARKER in clean or _ACTIVE_MARKER in clean:
        return None
    if _is_first_run_setup(clean):
        return None

    tail = [line.rstrip() for line in clean.splitlines() if line.strip()][-30:]
    if not tail:
        return None
    tail_text = "\n".join(tail)

    parsed_opts = _parse_numbered_options(tail)
    if parsed_opts is None:
        return None
    opt_start, options = parsed_opts

    # 1. File-access approval ("Allow access to this file? ...").
    for idx in range(opt_start - 1, -1, -1):
        stripped = tail[idx].strip()
        if _FILE_ACCESS_HEADLINE_RE.match(stripped):
            target = _extract_file_access_target(tail, idx, opt_start)
            headline = stripped.split("?", 1)[0].strip() + "?"
            fp = _prompt_fingerprint("file_access", f"{headline}|{target}|{options}")
            spec: dict[str, object] = {
                "resource": {"action": "file_access", "target": target},
                "actionDescription": headline,
                "options": options,
                "_tui_fingerprint": fp,
            }
            return PendingInteraction(
                kind="permission",
                trajectory_id="tui",
                step_index=0,
                spec=spec,
            )

    # 2. Command permission ("Run this command?" / "Requesting permission for:").
    for idx in range(opt_start - 1, -1, -1):
        stripped = tail[idx].strip()
        if stripped == "Run this command?" or stripped.startswith("Requesting permission for:"):
            if stripped.startswith("Requesting permission for:"):
                inline = stripped.removeprefix("Requesting permission for:").strip()
                extra = _extract_command_target(tail, idx, opt_start)
                target = f"{inline}\n{extra}".strip() if extra else inline
            else:
                target = _extract_command_target(tail, idx, opt_start)
            fp = _prompt_fingerprint("permission", f"{stripped}|{target}|{options}")
            spec = {
                "resource": {"action": "command", "target": target},
                "actionDescription": stripped,
                "options": options,
                "_tui_fingerprint": fp,
            }
            pattern = _detect_persist_pattern(options)
            if pattern is not None:
                spec["persistSuggestionType"] = "PERSIST_SUGGESTION_TYPE_SUGGESTED"
                spec["suggestedPersistPattern"] = pattern
            return PendingInteraction(
                kind="permission",
                trajectory_id="tui",
                step_index=0,
                spec=spec,
            )

    # 3. Question chooser (single or multi-question, optional Write-in).
    has_question_marker = bool(
        _QUESTION_COUNTER_RE.search(tail_text)
        or "↑/↓ Navigate" in tail_text
        or "needs you" in tail_text.lower()
        or "enter Select" in tail_text
    )
    if has_question_marker:
        question_text, current_idx, total_count = _extract_question_text(tail, opt_start)
        q_entry: dict[str, object] = {
            "question": question_text,
            "options": options,
            "is_multi_select": False,
        }
        fp_key = f"{current_idx}/{total_count}|{question_text}|{options}"
        spec = {
            "questions": [q_entry],
            "_tui_fingerprint": _prompt_fingerprint("ask_question", fp_key),
        }
        if current_idx is not None and total_count is not None:
            spec["current_question"] = current_idx
            spec["total_questions"] = total_count
        return PendingInteraction(
            kind="ask_question",
            trajectory_id="tui",
            step_index=current_idx - 1 if current_idx and current_idx > 0 else 0,
            spec=spec,
        )

    return None


def tui_prompt_elicitation_id(pending: PendingInteraction) -> str:
    """Return a deterministic elicitation id for a TUI-detected agy prompt."""
    spec = pending.get("spec")
    fp = spec.get("_tui_fingerprint") if isinstance(spec, dict) else None
    if isinstance(fp, str) and fp:
        return f"elicit_agy_tui_{fp}"
    return f"elicit_agy_tui_{_prompt_fingerprint(pending['kind'], str(spec))}"


def resolve_tui_prompt_target(bridge_dir: Path) -> tuple[str, str] | None:
    """Return ``(socket_path, tmux_target)`` for a live agy pane, or ``None``."""
    from omnigent.harnesses.antigravity_native.bridge import _session_alive, read_tmux_info

    info = read_tmux_info(bridge_dir)
    if info is None:
        return None
    socket_path = info["socket_path"]
    tmux_target = info["tmux_target"]
    if not _session_alive(socket_path, tmux_target):
        return None
    return socket_path, tmux_target
