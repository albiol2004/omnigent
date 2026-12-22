"""Bounded newest-first history selection for forked native sessions."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

_JsonObject = dict[str, Any]

OMITTED_HISTORY_ITEM_ID = "fork-history-omitted"
OMITTED_HISTORY_NOTE = "[Earlier conversation history was omitted to fit the context window.]"

_ENVELOPE_KEYS = frozenset({"id", "response_id", "created_at", "status", "created_by", "object"})
_MIN_HISTORY_BYTE_BUDGET = 16_384
# Reserve headroom for system prompt, tool schemas, JSON framing, and model output.
# Using ~1.5 UTF-8 bytes per token of context window targets ~37-50% for typical text
# and stays safely within the window even for dense code/JSON (~2 bytes/token).
_BYTES_PER_CONTEXT_TOKEN = 1.5
# Allow scanning past max_bytes only to finish an open tool-call/result pair or locate
# the enclosing user turn without walking hundreds of megabytes of uncompacted history.
_MAX_SCAN_MULTIPLIER = 4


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


def select_fork_history_tail(
    items_asc: Sequence[_JsonObject],
    *,
    max_bytes: int,
    truncated_before: bool = False,
) -> tuple[list[_JsonObject], bool]:
    """
    Select a fork's starting history from chronological items.

    - If any usable compaction item exists, start at the last (newest) one and do
      not emit an omission note (the compaction represents earlier history).
    - Otherwise, if everything fetched fits in ``max_bytes`` and nothing earlier
      was skipped, return all items with ``omitted=False``.
    - Otherwise, keep the newest suffix within ``max_bytes`` starting at a
      non-meta user message where possible, never splitting a tool call from its
      result, and return ``omitted=True``.
    """
    if not items_asc:
        return [], truncated_before

    last_compaction_idx: int | None = None
    for idx in range(len(items_asc) - 1, -1, -1):
        if is_usable_compaction(items_asc[idx]):
            last_compaction_idx = idx
            break
    if last_compaction_idx is not None:
        return list(items_asc[last_compaction_idx:]), False

    sizes = [estimate_item_content_bytes(item) for item in items_asc]
    if not truncated_before and sum(sizes) <= max_bytes:
        return list(items_asc), False

    safe = _tool_pair_safe_flags(items_asc)
    acc_bytes = 0
    best_user_start: int | None = None
    best_safe_start: int | None = None
    newest_safe_start: int | None = None
    for idx in range(len(items_asc) - 1, -1, -1):
        acc_bytes += sizes[idx]
        if safe[idx] and newest_safe_start is None:
            newest_safe_start = idx
        if acc_bytes <= max_bytes:
            if safe[idx]:
                best_safe_start = idx
                if is_user_message_item(items_asc[idx]):
                    best_user_start = idx

    if best_user_start is not None:
        start = best_user_start
    elif best_safe_start is not None:
        start = best_safe_start
    elif newest_safe_start is not None:
        start = newest_safe_start
    else:
        start = 0
    omitted = truncated_before or start > 0
    return list(items_asc[start:]), omitted


async def fetch_fork_history_tail(
    fetch_desc_page: Callable[[str | None], Awaitable[tuple[list[_JsonObject], bool, str | None]]],
    *,
    max_bytes: int,
) -> list[_JsonObject]:
    """
    Fetch fork starting history newest-first, stopping at the last usable
    compaction item or once ``max_bytes`` of content is collected (finishing any
    open tool-call/result pair).

    :param fetch_desc_page: Async callback taking ``after`` cursor (``None`` for
        the newest page) and returning ``(items_desc, has_more, last_id)``.
    :param max_bytes: Target model content-byte budget.
    :returns: Chronological item list, prefixed with
        :func:`omitted_history_note_item` when earlier history was left out.
    """
    items_desc: list[_JsonObject] = []
    seen_bytes = 0
    open_call_ids: set[str] = set()
    has_user_msg = False
    found_compaction = False
    truncated_before = False
    after: str | None = None
    max_scan_bytes = max_bytes * _MAX_SCAN_MULTIPLIER

    while True:
        page, has_more, last_id = await fetch_desc_page(after)
        stop = False
        for idx, item in enumerate(page):
            if is_usable_compaction(item):
                items_desc.append(item)
                found_compaction = True
                stop = True
                break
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
                stop = True
                break
        if stop or not has_more:
            break
        if not last_id:
            break
        after = last_id

    items_asc = list(reversed(items_desc))
    selected, omitted = select_fork_history_tail(
        items_asc,
        max_bytes=max_bytes,
        truncated_before=False if found_compaction else truncated_before,
    )
    if omitted:
        return [omitted_history_note_item(), *selected]
    return selected
