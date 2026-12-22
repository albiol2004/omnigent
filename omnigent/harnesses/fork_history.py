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
_BARE_SHORTENED_MARK = SHORTENED_MARK.strip()

_ENVELOPE_KEYS = frozenset({"id", "response_id", "created_at", "status", "created_by", "object"})
_NON_TRUNCATED_KEYS = frozenset({"type", "role", "id", "call_id", "name", "namespace", "object"})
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
    if len(original) <= limit:
        return original
    candidate = _BARE_SHORTENED_MARK if limit <= 0 else original[:limit] + SHORTENED_MARK
    return candidate if len(candidate) < len(original) else original


def _is_embedded_file(block: dict[str, Any]) -> bool:
    """Whether *block* carries file bytes inline (base64 source or ``data:`` URI)."""
    if block.get("type") not in _FILE_BLOCK_TYPES:
        return False
    source = block.get("source")
    if isinstance(source, dict) and isinstance(source.get("data"), str):
        return True
    return any(isinstance(v, str) and v.startswith("data:") for v in block.values())


def _drop_uncuttable_blocks(obj: Any) -> None:
    """Remove signed reasoning and inline files: a cut one makes the model API refuse the chat."""
    for value in obj.values() if isinstance(obj, dict) else obj:
        if isinstance(value, (dict, list)):
            _drop_uncuttable_blocks(value)
    if not isinstance(obj, list):
        return
    kept: list[Any] = []
    for block in obj:
        if isinstance(block, dict) and block.get("type") in _SIGNED_BLOCK_TYPES:
            continue
        if isinstance(block, dict) and _is_embedded_file(block):
            text_type = "input_text" if block["type"].startswith("input_") else "text"
            block = {"type": text_type, "text": REMOVED_FILE_MARK}
        kept.append(block)
    if obj and not kept:
        kept = [{"type": "text", "text": _BARE_SHORTENED_MARK}]
    obj[:] = kept


def _iter_slots(obj: Any, *, skip_arguments: bool = False) -> Any:
    """Yield ``(container, key_or_index, value)`` for non-protected entries recursively."""
    if isinstance(obj, dict):
        for key, value in obj.items():
            if (
                key in _NON_TRUNCATED_KEYS
                or key in _ENVELOPE_KEYS
                or (skip_arguments and key == "arguments")
            ):
                continue
            yield obj, key, value
            if isinstance(value, (dict, list)):
                yield from _iter_slots(value)
    elif isinstance(obj, list):
        for idx, value in enumerate(obj):
            yield obj, idx, value
            if isinstance(value, (dict, list)):
                yield from _iter_slots(value)


def _bisect_drop(length: int, fits: Callable[[int], bool]) -> int:
    """Return the smallest prefix drop in ``1..length-1`` that satisfies ``fits``."""
    lo, hi = 1, length - 1
    best = hi
    while lo <= hi:
        mid = (lo + hi) // 2
        if fits(mid):
            best = mid
            hi = mid - 1
        else:
            lo = mid + 1
    return best


def _drop_oldest_entries(
    work: list[_JsonObject],
    budget: int,
    json_slots: list[tuple[_JsonObject, list[Any]]],
    sync_json: Callable[[], None],
) -> None:
    while _total_bytes(work) > budget:
        lists: list[list[Any]] = []
        dicts: list[dict[str, Any]] = []
        for _, wrapper in json_slots:
            root = wrapper[0]
            if isinstance(root, list) and len(root) > 1:
                lists.append(root)
            elif isinstance(root, dict) and len(root) > 1:
                dicts.append(root)
            for _, _, value in _iter_slots(root):
                if isinstance(value, list) and len(value) > 1:
                    lists.append(value)
                elif isinstance(value, dict) and len(value) > 1:
                    dicts.append(value)
        for item in work:
            for _, _, value in _iter_slots(item):
                if isinstance(value, list) and len(value) > 1:
                    lists.append(value)
                elif isinstance(value, dict) and len(value) > 1:
                    dicts.append(value)
        containers = lists or dicts
        if not containers:
            break
        target = max(containers, key=len)
        if isinstance(target, list):
            orig_list = list(target)

            def _apply_list(count: int, _t: list[Any] = target, _o: list[Any] = orig_list) -> bool:
                _t[:] = _o[count:]
                sync_json()
                return _total_bytes(work) <= budget

            _apply_list(_bisect_drop(len(target), _apply_list))
        else:
            orig_items = list(target.items())

            def _apply_dict(
                count: int,
                _t: dict[str, Any] = target,
                _o: list[tuple[str, Any]] = orig_items,
            ) -> bool:
                _t.clear()
                _t.update(_o[count:])
                sync_json()
                return _total_bytes(work) <= budget

            _apply_dict(_bisect_drop(len(target), _apply_dict))

    # Multi-item unit still oversized (e.g. many interleaved parallel tool pairs):
    # drop the oldest item (and its matching call_id partner), never the newest item.
    while _total_bytes(work) > budget and len(work) > 1:
        newest = work[-1]
        newest_cid = _call_id(newest) if newest.get("type") in _TOOL_ITEM_TYPES else None
        drop_idx = next(
            (
                i
                for i, it in enumerate(work[:-1])
                if newest_cid is None or _call_id(it) != newest_cid
            ),
            None,
        )
        if drop_idx is None:
            break
        drop_it = work[drop_idx]
        drop_cid = _call_id(drop_it) if drop_it.get("type") in _TOOL_ITEM_TYPES else None
        if drop_cid is not None:
            work[:] = [
                it
                for it in work
                if not (it.get("type") in _TOOL_ITEM_TYPES and _call_id(it) == drop_cid)
            ]
        else:
            del work[drop_idx]


def _shorten_items_to_budget(items: Sequence[_JsonObject], budget: int) -> list[_JsonObject]:
    """Shorten ``items`` to fit ``budget`` by binary-searching one per-string limit."""
    if _total_bytes(items) <= budget:
        return list(items)

    work = copy.deepcopy(list(items))
    for item in work:
        _drop_uncuttable_blocks(item)
    if _total_bytes(work) <= budget:
        return work
    text_slots: list[tuple[Any, Any, str]] = []
    json_slots: list[tuple[_JsonObject, list[Any]]] = []
    for item in work:
        parsed: list[Any] | None = None
        if item.get("type") == "function_call" and isinstance(item.get("arguments"), str):
            try:
                parsed = [json.loads(item["arguments"])]
            except (ValueError, TypeError):
                parsed = None
        if parsed is not None:
            json_slots.append((item, parsed))
            text_slots.extend((c, k, v) for c, k, v in _iter_slots(parsed) if isinstance(v, str))
        text_slots.extend(
            (c, k, v)
            for c, k, v in _iter_slots(item, skip_arguments=parsed is not None)
            if isinstance(v, str)
        )

    def _sync_json() -> None:
        for item, wrapper in json_slots:
            item["arguments"] = json.dumps(wrapper[0], separators=(",", ":"))

    def _apply_limit(limit: int) -> None:
        for container, key, original in text_slots:
            container[key] = _cut_text(original, limit)
        _sync_json()

    if text_slots:
        max_len = max(len(original) for _, _, original in text_slots)
        _apply_limit(0)
        if _total_bytes(work) <= budget:
            best = 0
            lo, hi = 1, max_len - 1
            while lo <= hi:
                mid = (lo + hi) // 2
                _apply_limit(mid)
                if _total_bytes(work) <= budget:
                    best = mid
                    lo = mid + 1
                else:
                    hi = mid - 1
            _apply_limit(best)
            return work
    if _total_bytes(work) > budget:
        _drop_oldest_entries(work, budget, json_slots, _sync_json)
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
        if not tail_done and seen_bytes >= max_scan_bytes:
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
