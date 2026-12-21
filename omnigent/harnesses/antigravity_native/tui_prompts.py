"""Pure TUI prompt parser for native Antigravity (agy) terminal screens.

Used as a fallback when agy blocks on an interactive prompt (multi-question
chooser with optional write-in, file-access approval, or command permission)
without emitting a corresponding ``CORTEX_STEP_STATUS_WAITING`` RPC step.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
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
_CHOOSER_FOOTER_RE = re.compile(
    r"(?:↑/↓\s*Navigate|enter\s+Select|\besc\b)",
    re.IGNORECASE,
)
_FILE_ACCESS_HEADLINE_RE = re.compile(r"^Allow access to this (?:file|directory)\?", re.IGNORECASE)
_WORKSPACE_TRUST_HEADLINE_RE = re.compile(
    r"^Do you trust the contents of this project\?", re.IGNORECASE
)
_ACCESSING_WORKSPACE_RE = re.compile(r"^Accessing workspace:(.*)$", re.IGNORECASE)
_CURSOR_OPTION_RE = re.compile(r"^\s*([>❯●•*])?\s*(.+?)\s*$")
_NUMBERED_CURSOR_RE = re.compile(r"^\s*[>❯●•*]\s*\d+\.")
_TRUST_FOOTER_HINT_RE = re.compile(
    r"^(?:enter\s+to\s+confirm|press\s+enter\b|esc\s+to\b|use\s+arrow\b)",
    re.IGNORECASE,
)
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


def _parse_workspace_trust_prompt(tail: list[str]) -> PendingInteraction | None:
    """Parse agy's workspace trust gate (numbered or unnumbered cursor menu)."""
    headline_idx = -1
    for idx in range(len(tail) - 1, -1, -1):
        if _WORKSPACE_TRUST_HEADLINE_RE.match(tail[idx].strip()):
            headline_idx = idx
            break
    if headline_idx < 0:
        return None

    target = ""
    for idx in range(headline_idx - 1, -1, -1):
        match = _ACCESSING_WORKSPACE_RE.match(tail[idx].strip())
        if match is None:
            continue
        inline = match.group(1).strip()
        if inline:
            target = inline
        else:
            for follow in tail[idx + 1 : headline_idx]:
                stripped = follow.strip()
                if stripped and not _is_chrome_line(stripped):
                    target = stripped
                    break
        break

    options: list[dict[str, object]] = []
    numbered = True
    selected_index: int | None = None
    for line in tail[headline_idx + 1 :]:
        stripped = line.strip()
        if not stripped or _is_chrome_line(stripped):
            continue
        if _TRUST_FOOTER_HINT_RE.match(stripped):
            break
        num_match = _NUMBERED_OPTION_RE.match(line)
        if num_match is not None:
            if _NUMBERED_CURSOR_RE.match(line) and selected_index is None:
                selected_index = len(options)
            options.append({"id": num_match.group(1), "text": num_match.group(2).strip()})
            continue
        numbered = False
        cursor_match = _CURSOR_OPTION_RE.match(line)
        if cursor_match is None:
            continue
        if cursor_match.group(1) and selected_index is None:
            selected_index = len(options)
        options.append({"id": str(len(options) + 1), "text": cursor_match.group(2).strip()})

    if len(options) < 2:
        return None
    headline = tail[headline_idx].strip().split("?", 1)[0].strip() + "?"
    fp = _prompt_fingerprint("workspace_trust", f"{headline}|{target}|{options}")
    spec: dict[str, object] = {
        "resource": {"action": "workspace_trust", "target": target},
        "actionDescription": headline,
        "options": options,
        "_tui_fingerprint": fp,
    }
    if not numbered:
        spec["_tui_unnumbered"] = True
        if selected_index is not None:
            spec["_tui_selected_index"] = selected_index
    return PendingInteraction(
        kind="permission",
        trajectory_id="tui",
        step_index=0,
        spec=spec,
    )


def parse_agy_tui_prompt(pane: str) -> PendingInteraction | None:
    """Parse an interactive agy prompt from a captured tmux pane.

    Returns ``None`` when the pane is empty, shows an active/idle composer
    footer, shows the first-run onboarding wizard, or contains no recognized
    prompt.

    Handles:

    * **Workspace trust gates** (``Do you trust the contents of this project?``)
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

    trust_pending = _parse_workspace_trust_prompt(tail)
    if trust_pending is not None:
        return trust_pending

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
                req_idx = -1
                for prev in range(idx - 1, -1, -1):
                    if tail[prev].strip().startswith("Requesting permission for:"):
                        req_idx = prev
                        break
                if req_idx >= 0:
                    req_line = tail[req_idx].strip()
                    inline = req_line.removeprefix("Requesting permission for:").strip()
                    between = _extract_command_target(tail, req_idx, idx)
                    after = _extract_command_target(tail, idx, opt_start)
                    parts = [part for part in (inline, between, after) if part]
                    target = "\n".join(parts).strip()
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
    # Require both a cursor marker on one of the numbered options and agy's
    # interactive footer below them so plain numbered output never triggers.
    option_lines = tail[opt_start : opt_start + len(options)]
    after_opts_text = "\n".join(tail[opt_start + len(options) :])
    has_cursor_on_option = any(_NUMBERED_CURSOR_RE.match(line) for line in option_lines)
    has_interactive_footer = bool(_CHOOSER_FOOTER_RE.search(after_opts_text))
    if has_cursor_on_option and has_interactive_footer:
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


_RESOLVED_TUI_PROMPT_FILE = "tui_prompt_resolved.txt"


def read_resolved_tui_prompt_eid(bridge_dir: Path) -> str | None:
    """Return the elicitation id of the last resolved TUI prompt, if recorded."""
    path = bridge_dir / _RESOLVED_TUI_PROMPT_FILE
    try:
        value = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return value or None


def write_resolved_tui_prompt_eid(bridge_dir: Path, elicitation_id: str | None) -> None:
    """Record or clear the elicitation id of the last resolved TUI prompt."""
    path = bridge_dir / _RESOLVED_TUI_PROMPT_FILE
    if not elicitation_id:
        with contextlib.suppress(OSError):
            path.unlink()
        return
    try:
        bridge_dir.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(elicitation_id + "\n", encoding="utf-8")
        os.replace(tmp, path)
    except OSError:
        return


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
