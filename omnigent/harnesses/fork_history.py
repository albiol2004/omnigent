"""Bounded newest-first history selection for forked native sessions."""

from __future__ import annotations

import copy
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

_JsonObject = dict[str, Any]

OMITTED_HISTORY_ITEM_ID = "fork-history-omitted"
OMITTED_HISTORY_NOTE = "[Earlier conversation history was omitted to fit the context window.]"
SHORTENED_MARK = " [shortened]"

_ENVELOPE_KEYS = frozenset({"id", "response_id", "created_at", "status", "created_by", "object"})
_MIN_HISTORY_BYTE_BUDGET = 16_384
# Reserve headroom for system prompt, tool schemas, JSON framing, and model output.
# Using ~1.5 UTF-8 bytes per token of context window targets ~37-50% for typical text
# and stays safely within the window even for dense code/JSON (~2 bytes/token).
_BYTES_PER_CONTEXT_TOKEN = 1.5
# Allow scanning past max_bytes only to finish an open tool-call/result pair or locate
# the enclosing user turn without walking hundreds of megabytes of uncompacted history.
_MAX_SCAN_MULTIPLIER = 4
_NON_TRUNCATED_KEYS = frozenset({"type", "role", "id", "call_id", "name", "namespace", "object"})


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
        if isinstance(context_window, int) and not isinstance(context_window, bool) and context_window > 0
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


def _drop_orphaned_tool_items(items: Sequence[_JsonObject]) -> tuple[list[_JsonObject], bool]:
    """Drop any function_call or function_call_output whose matching counterpart is absent."""
    call_ids: set[str] = set()
    output_ids: set[str] = set()
    for item in items:
        cid = _call_id(item)
        if cid is None:
            continue
        kind = item.get("type")
        if kind == "function_call":
            call_ids.add(cid)
        elif kind == "function_call_output":
            output_ids.add(cid)
    paired = call_ids & output_ids
    kept: list[_JsonObject] = []
    dropped = False
    for item in items:
        kind = item.get("type")
        if kind in {"function_call", "function_call_output"}:
            cid = _call_id(item)
            if cid is None or cid not in paired:
                dropped = True
                continue
        kept.append(item)
    return kept, dropped


def _tool_pair_safe_flags(items: Sequence[_JsonObject]) -> list[bool]:
    """Return per-index flag: True iff keeping items[i:] never splits a tool call from its result."""
    n = len(items)
    earliest_call: dict[str, int] = {}
    earliest_output: dict[str, int] = {}
    for idx, item in enumerate(items):
        cid = _call_id(item)
        if cid is None:
            continue
        kind = item.get("type")
        if kind == "function_call" and cid not in earliest_call:
            earliest_call[cid] = idx
        elif kind == "function_call_output" and cid not in earliest_output:
            earliest_output[cid] = idx

    # For every output at idx referencing a call at c < idx, any start in (c, idx] splits the pair.
    # Symmetrically, if an output appears before its call (unlikely), mark (o, c] unsafe too.
    diff = [0] * (n + 1)
    for idx, item in enumerate(items):
        cid = _call_id(item)
        if cid is None:
            continue
        kind = item.get("type")
        if kind == "function_call_output" and cid in earliest_call:
            call_pos = earliest_call[cid]
            if call_pos < idx:
                diff[call_pos + 1] += 1
                diff[idx + 1] -= 1
        elif kind == "function_call" and cid in earliest_output:
            out_pos = earliest_output[cid]
            if out_pos < idx:
                diff[out_pos + 1] += 1
                diff[idx + 1] -= 1

    safe = [False] * n
    blocked = 0
    for idx in range(n):
        blocked += diff[idx]
        safe[idx] = blocked == 0
    return safe


def _collect_string_slots(obj: Any, *, priority: bool = False) -> list[tuple[Any, Any, int]]:
    """Collect mutable ``(container, key_or_index, length)`` slots holding strings."""
    slots: list[tuple[Any, Any, int]] = []
    if isinstance(obj, dict):
        for key, value in obj.items():
            if key in _NON_TRUNCATED_KEYS or key in _ENVELOPE_KEYS:
                continue
            if isinstance(value, str):
                if priority or key in {"text", "output", "arguments", "summary", "content"}:
                    slots.append((obj, key, len(value)))
                else:
                    slots.append((obj, key, len(value)))
            elif isinstance(value, (dict, list)):
                slots.extend(_collect_string_slots(value, priority=priority))
    elif isinstance(obj, list):
        for idx, value in enumerate(obj):
            if isinstance(value, str):
                slots.append((obj, idx, len(value)))
            elif isinstance(value, (dict, list)):
                slots.extend(_collect_string_slots(value, priority=priority))
    return slots


def _shorten_item_to_budget(item: _JsonObject, max_bytes: int) -> _JsonObject:
    """Return a copy of ``item`` shortened with ``SHORTENED_MARK`` to fit ``max_bytes``."""
    work = copy.deepcopy(item)
    if estimate_item_content_bytes(work) <= max_bytes:
        return work

    bare_mark = SHORTENED_MARK.strip()
    # Repeatedly shorten the longest string slot until the item fits or no slot can shrink further.
    for _ in range(64):
        current_bytes = estimate_item_content_bytes(work)
        if current_bytes <= max_bytes:
            return work
        slots = [
            slot
            for slot in _collect_string_slots(work)
            if isinstance(slot[0][slot[1]], str) and slot[0][slot[1]] != bare_mark and slot[2] > len(bare_mark)
        ]
        if not slots:
            break
        container, key, _ = max(slots, key=lambda s: s[2])
        original = container[key]
        mark = SHORTENED_MARK if original else bare_mark

        # First test the minimal marker; if even that exceeds max_bytes, keep the mark and continue
        # shrinking other large slots.
        container[key] = bare_mark
        if estimate_item_content_bytes(work) > max_bytes:
            continue

        # Binary search the longest prefix such that prefix + mark fits in max_bytes.
        lo = 0
        hi = len(original)
        best = bare_mark
        while lo <= hi:
            mid = (lo + hi) // 2
            candidate = bare_mark if mid == 0 else (original[:mid] + mark)
            container[key] = candidate
            if estimate_item_content_bytes(work) <= max_bytes:
                best = candidate
                lo = mid + 1
            else:
                hi = mid - 1
        container[key] = best
        if estimate_item_content_bytes(work) <= max_bytes:
            return work
    return work


def _select_suffix_within_budget(
    items_asc: Sequence[_JsonObject],
    *,
    max_bytes: int,
) -> tuple[list[_JsonObject], bool]:
    """
    Choose the longest tool-pair-safe suffix fitting within ``max_bytes``,
    preferring to start at a non-meta user message. When even the newest safe
    unit alone exceeds ``max_bytes``, shorten it with ``SHORTENED_MARK`` so the
    result always stays within budget without splitting any tool pair.
    """
    if not items_asc:
        return [], False
    if max_bytes <= 0:
        return [], True

    sizes = [estimate_item_content_bytes(item) for item in items_asc]
    safe = _tool_pair_safe_flags(items_asc)

    acc_bytes = 0
    best_user_start: int | None = None
    best_safe_start: int | None = None
    for idx in range(len(items_asc) - 1, -1, -1):
        acc_bytes += sizes[idx]
        if acc_bytes > max_bytes:
            break
        if safe[idx]:
            best_safe_start = idx
            if is_user_message_item(items_asc[idx]):
                best_user_start = idx

    if best_user_start is not None:
        return list(items_asc[best_user_start:]), best_user_start > 0
    if best_safe_start is not None:
        return list(items_asc[best_safe_start:]), best_safe_start > 0

    newest_safe_start: int | None = None
    for idx in range(len(items_asc) - 1, -1, -1):
        if safe[idx]:
            newest_safe_start = idx
            break
    if newest_safe_start is None:
        return [], True

    unit = list(items_asc[newest_safe_start:])
    if len(unit) == 1:
        shortened = _shorten_item_to_budget(unit[0], max_bytes)
        if estimate_item_content_bytes(shortened) <= max_bytes:
            return [shortened], True
        return [], True

    # Multi-item safe unit (e.g. function_call + huge function_call_output):
    # shorten the largest item(s) to fit together without splitting the pair.
    work = [copy.deepcopy(it) for it in unit]
    work_sizes = [estimate_item_content_bytes(it) for it in work]
    while sum(work_sizes) > max_bytes:
        largest_idx = max(range(len(work)), key=lambda i: work_sizes[i])
        other_bytes = sum(work_sizes) - work_sizes[largest_idx]
        target = max_bytes - other_bytes
        if target <= 0:
            return [], True
        shortened = _shorten_item_to_budget(work[largest_idx], target)
        new_sz = estimate_item_content_bytes(shortened)
        if new_sz >= work_sizes[largest_idx]:
            return [], True
        work[largest_idx] = shortened
        work_sizes[largest_idx] = new_sz
    return work, True


def _build_with_compaction(
    compaction_item: _JsonObject,
    post_items_asc: Sequence[_JsonObject],
    *,
    max_bytes: int,
    truncated_after_compaction: bool,
) -> list[_JsonObject]:
    """
    Build starting history anchored at ``compaction_item``.

    Returns ``[compaction, *post]`` when everything after it fits within ``max_bytes``
    and no items were omitted; otherwise returns ``[compaction, omitted_note, *suffix]``
    with total estimated bytes guaranteed ``<= max_bytes``.
    """
    post_clean, post_dropped = _drop_orphaned_tool_items(post_items_asc)
    comp_bytes = estimate_item_content_bytes(compaction_item)
    post_bytes = sum(estimate_item_content_bytes(it) for it in post_clean)
    if not truncated_after_compaction and not post_dropped and comp_bytes + post_bytes <= max_bytes:
        return [compaction_item, *post_clean]

    note = omitted_history_note_item()
    note_bytes = estimate_item_content_bytes(note)
    if comp_bytes + note_bytes <= max_bytes:
        rem = max_bytes - comp_bytes - note_bytes
        suffix, _ = _select_suffix_within_budget(post_clean, max_bytes=rem)
        return [compaction_item, note, *suffix]

    # The compaction item itself exceeds max_bytes - note_bytes: shorten it to fit.
    if post_clean and note_bytes < max_bytes:
        short_comp = _shorten_item_to_budget(compaction_item, max_bytes - note_bytes)
        if estimate_item_content_bytes(short_comp) + note_bytes <= max_bytes:
            return [short_comp, note]
    short_comp = _shorten_item_to_budget(compaction_item, max_bytes)
    if estimate_item_content_bytes(short_comp) <= max_bytes:
        return [short_comp]
    return []


def select_fork_history_tail(
    items_asc: Sequence[_JsonObject],
    *,
    max_bytes: int,
    truncated_before: bool = False,
    history_loading: bool = False,
    history_incomplete: bool = False,
) -> tuple[list[_JsonObject], bool]:
    """
    Select a fork's starting history from chronological items.

    - If any usable compaction item exists, start at the last (newest) one. When
      everything after it fits, return ``([compaction, ...], False)``. Otherwise
      return ``([compaction, omitted_note, ...newest_that_fits], False)`` so the
      caller does not prepend a second note before the compaction.
    - Otherwise, drop any orphaned tool call/result items, and if everything fits
      and nothing earlier is missing/loading/incomplete, return ``(items, False)``.
    - Otherwise, return ``(suffix, True)`` fitting within ``max_bytes - note_bytes``,
      starting at a non-meta user message where possible and shortening the newest
      safe item with ``SHORTENED_MARK`` if it alone exceeds budget.
    """
    if not items_asc:
        return [], (truncated_before or history_loading or history_incomplete)

    last_compaction_idx: int | None = None
    for idx in range(len(items_asc) - 1, -1, -1):
        if is_usable_compaction(items_asc[idx]):
            last_compaction_idx = idx
            break
    if last_compaction_idx is not None:
        return (
            _build_with_compaction(
                items_asc[last_compaction_idx],
                items_asc[last_compaction_idx + 1 :],
                max_bytes=max_bytes,
                truncated_after_compaction=False,
            ),
            False,
        )

    clean, dropped_orphan = _drop_orphaned_tool_items(items_asc)
    must_omit = truncated_before or history_loading or history_incomplete or dropped_orphan
    total_bytes = sum(estimate_item_content_bytes(item) for item in clean)
    if not must_omit and total_bytes <= max_bytes:
        return list(clean), False

    note_bytes = estimate_item_content_bytes(omitted_history_note_item())
    rem = max(0, max_bytes - note_bytes)
    suffix, _ = _select_suffix_within_budget(clean, max_bytes=rem)
    return suffix, True


async def _find_last_usable_compaction_via_pages(
    fetch_compaction_page: Callable[[str | None], Awaitable[tuple[list[_JsonObject], bool, str | None]]],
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
    """
    Fetch fork starting history newest-first, guaranteeing:
    1. The last usable compaction item always wins, however far back it is.
    2. Total estimated content bytes of the returned items (including any
       compaction item and omission note) never exceed ``max_bytes``.
    3. No orphaned ``function_call`` or ``function_call_output`` is ever returned.
    4. When earlier history was omitted, still loading, or permanently incomplete,
       an omission note is included (before the tail, or right after the compaction).
    """
    if not compaction_resolved and fetch_compaction_page is not None:
        last_usable_compaction = await _find_last_usable_compaction_via_pages(
            fetch_compaction_page
        )
        compaction_resolved = True

    compaction_item: _JsonObject | None = (
        last_usable_compaction if isinstance(last_usable_compaction, dict) and is_usable_compaction(last_usable_compaction) else None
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
    saw_compaction_in_tail = False
    tail_done = False
    truncated_before = False
    after: str | None = None
    max_scan_bytes = max_bytes * _MAX_SCAN_MULTIPLIER

    while True:
        page, has_more, last_id = await fetch_desc_page(after)
        stop = False
        for idx, item in enumerate(page):
            item_id = item.get("id")
            if is_usable_compaction(item) or (
                target_compaction_id is not None and item_id == target_compaction_id
            ):
                if compaction_item is None or is_usable_compaction(item):
                    compaction_item = item
                saw_compaction_in_tail = not tail_done
                stop = True
                break
            if tail_done:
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
            if seen_bytes > max_bytes and (
                (not open_call_ids and has_user_msg) or seen_bytes >= max_scan_bytes
            ):
                truncated_before = has_more or (idx + 1 < len(page))
                if compaction_resolved:
                    stop = True
                    break
                # Standalone callers without a compaction lookup still scan forward
                # solely to find the last usable compaction item without keeping older items.
                tail_done = True
        if stop or not has_more:
            break
        if not last_id:
            break
        after = last_id

    if compaction_item is not None:
        return _build_with_compaction(
            compaction_item,
            list(reversed(items_desc)),
            max_bytes=max_bytes,
            truncated_after_compaction=not saw_compaction_in_tail,
        )

    items_asc = list(reversed(items_desc))
    selected, omitted = select_fork_history_tail(
        items_asc,
        max_bytes=max_bytes,
        truncated_before=truncated_before,
        history_loading=history_loading,
        history_incomplete=history_incomplete,
    )
    if omitted:
        return [omitted_history_note_item(), *selected]
    return selected
