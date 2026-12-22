"""Bounded newest-first history selection for forked native sessions."""

from __future__ import annotations

import copy
import json
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from typing import Any

_JsonObject = dict[str, Any]

OMITTED_HISTORY_ITEM_ID = "fork-history-omitted"
OMITTED_HISTORY_NOTE = "[Earlier conversation history was omitted to fit the context window.]"
SHORTENED_MARK = " [shortened]"
_BARE_SHORTENED_MARK = SHORTENED_MARK.strip()

_ENVELOPE_KEYS = frozenset({"id", "response_id", "created_at", "status", "created_by", "object"})
# The only places shortening may touch.
_TEXT_KEYS = ("text", "output", "content", "summary", "compacted_messages")
_TOOL_INPUT_KEYS = {
    "function_call": "arguments",
    "custom_tool_call": "input",
    "tool_use": "input",
    "server_tool_use": "input",
    "mcp_tool_use": "input",
}
_TOOL_ITEM_TYPES = frozenset({"function_call", "function_call_output"})
_SIGNED_BLOCK_TYPES = frozenset({"thinking", "redacted_thinking"})
_FILE_BLOCK_TYPES = frozenset(
    {"image", "document", "input_image", "input_file", "image_url", "file"}
)
REMOVED_FILE_MARK = "[file removed to fit the context window]"
_MIN_HISTORY_BYTE_BUDGET = 16_384
# Reserve headroom for system prompt, tool schemas, JSON framing, and model output.
_BYTES_PER_CONTEXT_TOKEN = 1.5
# Allow scanning past max_bytes only to finish an open tool-call/result pair or locate
# the enclosing user turn without walking hundreds of megabytes of uncompacted history.
_MAX_SCAN_MULTIPLIER = 4
_MAX_ITEMS_TO_CLOSE_PAIR = 2_000


def is_fork_labels(labels: Mapping[str, object] | None) -> bool:
    """Return True when session labels identify a fork (during or after background copy)."""
    if not isinstance(labels, Mapping):
        return False
    from omnigent.stores.conversation_store import (
        FORK_CARRY_HISTORY_LABEL_KEY,
        FORK_SOURCE_LABEL_KEY,
    )

    if labels.get(FORK_CARRY_HISTORY_LABEL_KEY) == "1":
        return True
    source_id = labels.get(FORK_SOURCE_LABEL_KEY)
    return isinstance(source_id, str) and bool(source_id)


def resolve_fork_context_window(
    *,
    snapshot: Mapping[str, object] | None = None,
    model: str | None = None,
) -> int:
    """Resolve the target model's context window in tokens."""
    from omnigent.llms.context_window import DEFAULT_CONTEXT_WINDOW, get_model_context_window

    if isinstance(snapshot, Mapping):
        raw_cw = snapshot.get("context_window")
        if isinstance(raw_cw, int) and not isinstance(raw_cw, bool) and raw_cw > 0:
            return raw_cw
        if not model:
            for key in ("model_override", "llm_model"):
                candidate = snapshot.get(key)
                if isinstance(candidate, str) and candidate.strip():
                    model = candidate.strip()
                    break
    if isinstance(model, str) and model.strip():
        return get_model_context_window(model.strip())
    return DEFAULT_CONTEXT_WINDOW


def fork_history_byte_budget(context_window: int | None) -> int:
    """Conservative UTF-8 content-byte budget for uncompacted fork starting history."""
    from omnigent.llms.context_window import DEFAULT_CONTEXT_WINDOW

    window = (
        context_window
        if isinstance(context_window, int)
        and not isinstance(context_window, bool)
        and context_window > 0
        else DEFAULT_CONTEXT_WINDOW
    )
    return max(_MIN_HISTORY_BYTE_BUDGET, int(window * _BYTES_PER_CONTEXT_TOKEN))


def is_usable_compaction(item: Mapping[str, object]) -> bool:
    """A compaction item with non-empty compacted_messages is self-contained."""
    if item.get("type") != "compaction":
        return False
    compacted = item.get("compacted_messages")
    return isinstance(compacted, list) and len(compacted) > 0


def is_user_message_item(item: Mapping[str, object]) -> bool:
    """Return True for a non-meta user message item."""
    return (
        item.get("type") == "message"
        and item.get("role") == "user"
        and item.get("is_meta") is not True
    )


def estimate_item_content_bytes(item: Mapping[str, object]) -> int:
    """Estimate UTF-8 byte size of an item's model-visible payload (excluding envelope fields)."""
    payload = {key: value for key, value in item.items() if key not in _ENVELOPE_KEYS}
    return len(json.dumps(payload, separators=(",", ":")).encode("utf-8"))


def omitted_history_note_item() -> _JsonObject:
    """Short leading user message indicating earlier history was omitted."""
    return {
        "id": OMITTED_HISTORY_ITEM_ID,
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": OMITTED_HISTORY_NOTE}],
    }


def _call_id(item: Mapping[str, object]) -> str | None:
    raw = item.get("call_id")
    return raw if isinstance(raw, str) and raw else None


def _total_bytes(items: Sequence[Mapping[str, object]]) -> int:
    return sum(estimate_item_content_bytes(item) for item in items)


def _build_units(items: Sequence[_JsonObject]) -> tuple[list[list[_JsonObject]], bool]:
    """Drop orphaned tool halves and group paired calls/results into contiguous units."""
    call_ids = {_call_id(it) for it in items if it.get("type") == "function_call"} - {None}
    out_ids = {_call_id(it) for it in items if it.get("type") == "function_call_output"} - {None}
    paired = call_ids & out_ids
    kept = [it for it in items if it.get("type") not in _TOOL_ITEM_TYPES or _call_id(it) in paired]
    dropped = len(kept) != len(items)

    spans: dict[str, list[int]] = {}
    for idx, it in enumerate(kept):
        if it.get("type") in _TOOL_ITEM_TYPES:
            cid = _call_id(it)
            assert cid is not None
            span = spans.setdefault(cid, [idx, idx])
            span[1] = idx

    # Merge overlapping tool spans so chronological order is kept and no pair is split.
    merged: list[list[int]] = []
    for start, end in sorted(spans.values()):
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])

    units: list[list[_JsonObject]] = []
    pos = 0
    for start, end in merged:
        units.extend([kept[i]] for i in range(pos, start))
        units.append(kept[start : end + 1])
        pos = end + 1
    units.extend([kept[i]] for i in range(pos, len(kept)))
    return units, dropped


def _cut_text(original: str, limit: int) -> str:
    """*original* cut to about *limit* characters, keeping its start and its end."""
    if len(original) <= limit + len(SHORTENED_MARK):
        return original
    head = (limit + 1) // 2
    tail = limit - head
    return original[:head] + SHORTENED_MARK + (original[-tail:] if tail else "")


def _is_embedded_file(block: dict[str, Any]) -> bool:
    """Whether *block* carries file bytes inline (base64 source or ``data:`` URI)."""
    if str(block.get("type")) not in _FILE_BLOCK_TYPES:
        return False
    source = block.get("source")
    if isinstance(source, dict) and isinstance(source.get("data"), str):
        return True
    return any(isinstance(v, str) and v.startswith("data:") for v in block.values())


def _drop_uncuttable_blocks(obj: Any) -> None:
    """Remove signed reasoning and inline files: a cut one makes the model API refuse the chat."""
    if isinstance(obj, dict):
        # Tool inputs are free-form data, never content blocks.
        for key in _TEXT_KEYS:
            _drop_uncuttable_blocks(obj.get(key))
        return
    if not isinstance(obj, list):
        return
    for value in obj:
        _drop_uncuttable_blocks(value)
    kept: list[Any] = []
    for block in obj:
        if isinstance(block, dict) and str(block.get("type")) in _SIGNED_BLOCK_TYPES:
            continue
        if isinstance(block, dict) and _is_embedded_file(block):
            text_type = "input_text" if block["type"].startswith("input_") else "text"
            block = {"type": text_type, "text": REMOVED_FILE_MARK}
        kept.append(block)
    if obj and not kept:
        kept = [{"type": "text", "text": _BARE_SHORTENED_MARK}]
    obj[:] = kept


def _cuttable_slots(obj: Any) -> Iterator[tuple[dict[str, Any], str]]:
    """Yield the ``(container, key)`` places holding plain text or a tool call's input.

    Everything else (ids, names, signatures, encrypted state) is left alone on purpose:
    a cut one makes the harness or the model API refuse the chat.
    """
    if isinstance(obj, list):
        for entry in obj:
            yield from _cuttable_slots(entry)
    elif isinstance(obj, dict):
        for key in _TEXT_KEYS:
            value = obj.get(key)
            if isinstance(value, str):
                yield obj, key
            else:
                yield from _cuttable_slots(value)
        input_key = _TOOL_INPUT_KEYS.get(str(obj.get("type")))
        if input_key is not None and isinstance(obj.get(input_key), (str, dict)):
            yield obj, input_key


def _cut_slot(container: dict[str, Any], key: str, original: Any, limit: int) -> Any:
    """The slot's value at *limit*; an oversized tool input is replaced whole to stay valid."""
    if key in _TEXT_KEYS or container.get("type") == "custom_tool_call":
        return _cut_text(original, limit) if isinstance(original, str) else original
    text = original if isinstance(original, str) else json.dumps(original)
    if len(text) <= limit + len(SHORTENED_MARK):
        return original
    replacement = {"shortened": _cut_text(text, limit)}
    return json.dumps(replacement) if isinstance(original, str) else replacement


def _largest_fitting(low: int, high: int, fits: Callable[[int], bool]) -> int | None:
    """The largest value in ``low..high`` found to satisfy *fits*, or ``None``."""
    best: int | None = None
    while low <= high:
        middle = (low + high) // 2
        if fits(middle):
            best, low = middle, middle + 1
        else:
            high = middle - 1
    return best


def _as_plain_message(items: Sequence[_JsonObject], budget: int) -> list[_JsonObject]:
    """Last resort: the readable text of *items* as one message, which is always valid."""
    newest = items[-1]
    text = "\n\n".join(
        value if isinstance(value, str) else json.dumps(value)
        for value in (container[key] for container, key in _cuttable_slots(list(items)))
        if value
    )
    is_compaction = newest.get("type") == "compaction"
    is_assistant = not is_compaction and newest.get("role") != "user"
    block_type = "output_text" if is_assistant else "input_text"
    if is_compaction and "_text" not in json.dumps(newest["compacted_messages"][:20]):
        block_type = "text"  # Claude's own block shape

    def build(limit: int) -> _JsonObject:
        message = {
            "type": "message",
            "role": "assistant" if is_assistant else "user",
            "content": [
                {"type": block_type, "text": _cut_text(text, limit) or OMITTED_HISTORY_NOTE}
            ],
        }
        if is_compaction:
            # The message already holds the summary's text.
            slim = {k: v for k, v in newest.items() if k != "summary"}
            return {**slim, "compacted_messages": [message]}
        return {**{k: v for k, v in newest.items() if k in _ENVELOPE_KEYS}, **message}

    limit = _largest_fitting(0, len(text), lambda n: _total_bytes([build(n)]) <= budget)
    return [build(limit or 0)]


def _shorten_items_to_budget(items: Sequence[_JsonObject], budget: int) -> list[_JsonObject]:
    """Fit *items* in *budget* by cutting every long text to one common length."""
    if _total_bytes(items) <= budget:
        return list(items)
    work = copy.deepcopy(list(items))
    for item in work:
        _drop_uncuttable_blocks(item)
    if _total_bytes(work) <= budget:
        return work
    slots = [(container, key, container[key]) for container, key in _cuttable_slots(work)]

    def fits(limit: int) -> bool:
        for container, key, original in slots:
            container[key] = _cut_slot(container, key, original, limit)
        return _total_bytes(work) <= budget

    limit = _largest_fitting(0, budget, fits)
    if limit is None:
        return _as_plain_message(items, budget)
    fits(limit)
    return work


def build_fork_starting_history(
    compaction: _JsonObject | None,
    items_asc: Sequence[_JsonObject],
    *,
    max_bytes: int,
    earlier_missing: bool = False,
) -> list[_JsonObject]:
    """Select and bound a fork's starting history from a compaction and chronological items."""
    units, dropped_orphan = _build_units(items_asc)
    missing = earlier_missing or dropped_orphan
    comp_items = [compaction] if compaction is not None else []
    unit_items = [item for unit in units for item in unit]

    if not missing and _total_bytes(comp_items) + _total_bytes(unit_items) <= max_bytes:
        return [*comp_items, *unit_items]

    comp_out: list[_JsonObject] = []
    if compaction is not None:
        comp_budget = int(max_bytes * 0.6)
        comp_out = _shorten_items_to_budget([compaction], comp_budget)
    comp_bytes = _total_bytes(comp_out)

    note = omitted_history_note_item()
    note_bytes = estimate_item_content_bytes(note)
    unit_sizes = [_total_bytes(unit) for unit in units]
    all_units_bytes = sum(unit_sizes)
    need_note = missing or (len(units) > 1 and all_units_bytes > max_bytes - comp_bytes)
    tail_budget = max(0, max_bytes - comp_bytes - (note_bytes if need_note else 0))

    kept_units: list[list[_JsonObject]] = []
    if units:
        acc = 0
        fit_start = len(units)
        for idx in range(len(units) - 1, -1, -1):
            if acc + unit_sizes[idx] > tail_budget:
                break
            acc += unit_sizes[idx]
            fit_start = idx
        if fit_start == len(units):
            kept_units = [_shorten_items_to_budget(units[-1], tail_budget)]
        else:
            start = fit_start
            if fit_start > 0 or missing:
                # Prefer opening on a user message, but not at the price of most of the
                # context: long agent runs can have their only user message at the very end.
                kept_bytes = acc
                for idx in range(fit_start, len(units)):
                    if kept_bytes * 2 < acc:
                        break
                    if len(units[idx]) == 1 and is_user_message_item(units[idx][0]):
                        start = idx
                        break
                    kept_bytes -= unit_sizes[idx]
            kept_units = units[start:]

    result = list(comp_out)
    if need_note:
        result.append(note)
    for unit in kept_units:
        result.extend(unit)
    return result


async def _find_last_usable_compaction_via_pages(
    fetch_compaction_page: Callable[
        [str | None], Awaitable[tuple[list[_JsonObject], bool, str | None]]
    ],
) -> _JsonObject | None:
    """Walk compaction-only pages newest-first until finding a usable compaction item."""
    after: str | None = None
    while True:
        page, has_more, last_id = await fetch_compaction_page(after)
        for item in page:
            if is_usable_compaction(item):
                return item
        if not has_more or not last_id:
            return None
        after = last_id


async def fetch_fork_history_tail(
    fetch_desc_page: Callable[[str | None], Awaitable[tuple[list[_JsonObject], bool, str | None]]],
    *,
    max_bytes: int,
    history_loading: bool = False,
    history_incomplete: bool = False,
    last_usable_compaction: _JsonObject | None = None,
    compaction_resolved: bool = False,
    fetch_compaction_page: (
        Callable[[str | None], Awaitable[tuple[list[_JsonObject], bool, str | None]]] | None
    ) = None,
) -> list[_JsonObject]:
    """Fetch fork starting history newest-first and pass it to ``build_fork_starting_history``."""
    if not compaction_resolved and fetch_compaction_page is not None:
        last_usable_compaction = await _find_last_usable_compaction_via_pages(
            fetch_compaction_page
        )
        compaction_resolved = True

    compaction_item: _JsonObject | None = (
        last_usable_compaction
        if isinstance(last_usable_compaction, dict)
        and is_usable_compaction(last_usable_compaction)
        else None
    )
    target_compaction_id: str | None = (
        compaction_item.get("id")
        if compaction_item is not None and isinstance(compaction_item.get("id"), str)
        else None
    )

    items_desc: list[_JsonObject] = []
    seen_bytes = 0
    open_call_ids: set[str] = set()
    has_user_msg = False
    tail_done = False
    scan_full_at: int | None = None
    skipped_any = False
    after: str | None = None
    max_scan_bytes = max_bytes * _MAX_SCAN_MULTIPLIER

    while True:
        page, has_more, last_id = await fetch_desc_page(after)
        stop = False
        for idx, item in enumerate(page):
            if is_usable_compaction(item) or (
                target_compaction_id is not None and item.get("id") == target_compaction_id
            ):
                if compaction_item is None or is_usable_compaction(item):
                    compaction_item = item
                stop = True
                break
            if tail_done:
                skipped_any = True
                continue
            items_desc.append(item)
            seen_bytes += estimate_item_content_bytes(item)
            if is_user_message_item(item):
                has_user_msg = True
            cid = _call_id(item)
            if cid is not None:
                kind = item.get("type")
                if kind == "function_call_output":
                    open_call_ids.add(cid)
                elif kind == "function_call":
                    open_call_ids.discard(cid)
            if (
                seen_bytes > max_bytes
                and not open_call_ids
                and (has_user_msg or seen_bytes >= max_scan_bytes)
            ):
                if compaction_resolved:
                    skipped_any = has_more or (idx + 1 < len(page))
                    stop = True
                    break
                tail_done = True
        if stop or not has_more:
            break
        if not last_id:
            if compaction_resolved:
                skipped_any = True
            break
        if seen_bytes >= max_scan_bytes and scan_full_at is None:
            scan_full_at = len(items_desc)
        # A huge tool result at the end of a page still needs its call from the next one.
        pair_open = bool(open_call_ids) and (
            scan_full_at is None or len(items_desc) - scan_full_at < _MAX_ITEMS_TO_CLOSE_PAIR
        )
        if not tail_done and seen_bytes >= max_scan_bytes and not pair_open:
            if compaction_resolved:
                skipped_any = True
                break
            tail_done = True
        after = last_id

    return build_fork_starting_history(
        compaction_item,
        list(reversed(items_desc)),
        max_bytes=max_bytes,
        earlier_missing=history_loading or history_incomplete or skipped_any,
    )
