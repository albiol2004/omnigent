"""What the agent reads back from a host-Chrome tab: snapshots, changes, waits and searches.

Everything here runs inside an action of ``chrome_browser_agent``, so the caller's
address guard, lock and deadline apply, and what is read is checked before it goes out.
"""

from __future__ import annotations

import asyncio
import contextlib
import difflib
import json
import re
import time
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final

from omnigent.runner.chrome_browser import CdpCommandError
from omnigent.runner.chrome_browser_agent_input import BrowserActionError, PageScriptError

if TYPE_CHECKING:
    from omnigent.runner.chrome_browser_agent import _AgentTab

# Waiting for a page to settle after an action: network and DOM quiet, within a limit.
_SETTLE_QUIET_S: float = 0.15
_SETTLE_MAX_S: float = 2.0
_POLL_S: float = 0.05
_WAIT_POLL_S: float = 0.2
_WAIT_IDLE_S: float = 0.5
DEFAULT_WAIT_S: Final[float] = 10.0
MAX_WAIT_S: Final[float] = 30.0
# A snapshot taken whole, to compare or search.
_WHOLE_TREE: Final[int] = 400_000
_MAX_CHANGES_CHARS: Final[int] = 1500
_MAX_FIND_CHARS: Final[int] = 4000
_MAX_FIND_MATCHES: Final[int] = 30
_MAX_VALUE_CHARS: Final[int] = 10_000
_SIDE_MARK: Final[re.Pattern[str]] = re.compile(r" \[(?:above|below|left|right)\]$")
_REF: Final[re.Pattern[str]] = re.compile(r"\[ref=(\d+)\]")
_WAIT_KEYS: Final[tuple[str, ...]] = ("text", "text_gone", "selector", "url", "network_idle")

# Per tab, the first ref a new document may give, so a ref is never reused in the tab.
ref_floors: dict[str, int] = {}


async def read_snapshot(tab: _AgentTab, args: Mapping[str, Any]) -> dict[str, Any]:
    """The page's snapshot; refs carry on from the tab's earlier documents."""
    script_args = {**args, "first_ref": ref_floors.get(tab.target_id, 1)}
    value = await tab.run_script(await tab.build("browser", "snapshot", script_args))
    try:
        data = json.loads(value)
    except (TypeError, ValueError) as exc:
        raise BrowserActionError(f"snapshot parse failed: {exc}") from exc
    if isinstance(next_ref := data.pop("next_ref", None), int):
        ref_floors[tab.target_id] = next_ref
    return data


async def try_read_tree(tab: _AgentTab) -> dict[str, Any] | None:
    """The whole snapshot, or ``None`` when the page can't be read right now."""
    try:
        data = await read_snapshot(tab, {"limit": _WHOLE_TREE})
    except (BrowserActionError, CdpCommandError, TimeoutError):
        return None
    return data if isinstance(data.get("tree"), str) else None


async def settle_page(tab: _AgentTab) -> None:
    """Wait briefly for the network, then the DOM, to go quiet. Never fails."""
    end = time.monotonic() + _SETTLE_MAX_S
    while not tab.watch.network_idle(_SETTLE_QUIET_S) and time.monotonic() < end:
        await asyncio.sleep(_POLL_S)
    with contextlib.suppress(BrowserActionError, CdpCommandError, TimeoutError):
        await tab.follow_document()
        quiet_ms = int(_SETTLE_QUIET_S * 1000)
        limit_ms = max(quiet_ms, int((end - time.monotonic()) * 1000))
        await asyncio.wait_for(
            tab.evaluate_isolated(
                "new Promise((resolve) => { let timer; "
                "const done = () => { observer.disconnect(); resolve(); }; "
                "const observer = new MutationObserver(() => { clearTimeout(timer); "
                f"timer = setTimeout(done, {quiet_ms}); }}); "
                "observer.observe(document, { subtree: true, childList: true, "
                "attributes: true, characterData: true }); "
                f"timer = setTimeout(done, {quiet_ms}); setTimeout(done, {limit_ms}); }})"
            ),
            timeout=_SETTLE_MAX_S + 0.5,
        )


def _lines(tree: str) -> list[str]:
    """A tree's lines as compared: without the viewport line, indent or side marks."""
    return [
        _SIDE_MARK.sub("", line.strip())
        for line in tree.split("\n")
        if not line.startswith("viewport: ") and line.strip() != "…"
    ]


def _capped(lines: list[str], size: int, more: str) -> str:
    kept: list[str] = []
    used = 0
    for line in lines:
        if used + len(line) + 1 > size:
            if not kept:
                kept.append(line[:size])
            kept.append(more)
            break
        kept.append(line)
        used += len(line) + 1
    return "\n".join(kept)


def describe_changes(before: dict[str, Any] | None, after: dict[str, Any] | None) -> str:
    """What an action did to the snapshot: added, changed (~) and removed (-) lines."""
    if after is None:
        return "couldn't read the page after the action; call browser_snapshot"
    more = "… more; browser_snapshot shows the whole page"
    if before is None or before.get("snapshot_id") != after.get("snapshot_id"):
        return "new page:\n" + _capped(_lines(after["tree"]), _MAX_CHANGES_CHARS, more)
    old, new = _lines(before["tree"]), _lines(after["tree"])
    added: list[str] = []
    removed: list[str] = []
    matcher = difflib.SequenceMatcher(None, old, new, autojunk=False)
    for tag, old_from, old_to, new_from, new_to in matcher.get_opcodes():
        if tag == "equal":
            continue
        gone = old[old_from:old_to]
        for line in new[new_from:new_to]:
            refs = set(_REF.findall(line))
            was = next((each for each in gone if refs & set(_REF.findall(each))), None)
            if was is None:
                added.append(f"+ {line}")
            else:
                gone.remove(was)
                added.append(f"~ {line}")
        removed += [f"- {line}" for line in gone]
    if not added and not removed:
        return "no visible change"
    return _capped(added + removed, _MAX_CHANGES_CHARS, more)


def wait_seconds(args: Mapping[str, Any]) -> float:
    """``browser_wait``'s timeout, checked."""
    timeout = args.get("timeout", DEFAULT_WAIT_S)
    if isinstance(timeout, bool) or not isinstance(timeout, int | float) or not timeout >= 0:
        raise BrowserActionError("timeout must be a number of seconds")
    return min(float(timeout), MAX_WAIT_S)


def _wait_script(kind: str, value: str) -> str:
    if kind == "selector":
        return (
            f"(() => {{ const el = document.querySelector({json.dumps(value)}); "
            "return !!el && el.getClientRects().length > 0; })()"
        )
    if kind == "url":
        return f"location.href.includes({json.dumps(value)})"
    found = (
        "(() => { const read = (doc) => [doc.body ? doc.body.innerText : '', "
        "...[...doc.querySelectorAll('iframe')].map((f) => f.contentDocument ? "
        "read(f.contentDocument) : '')].join(' '); "
        "return read(document).replace(/\\s+/g, ' ').toLowerCase()"
        f".includes({json.dumps(' '.join(value.split()).lower())}); }})()"
    )
    return f"!{found}" if kind == "text_gone" else found


async def wait_for(tab: _AgentTab, args: Mapping[str, Any]) -> dict[str, Any]:
    """``browser_wait``: poll until the one condition given holds, across navigations."""
    given = [key for key in _WAIT_KEYS if args.get(key)]
    if len(given) != 1 or any(key not in (*_WAIT_KEYS, "timeout") for key in args):
        raise BrowserActionError(f"give exactly one of {', '.join(_WAIT_KEYS)}")
    kind = given[0]
    value = args[kind]
    if kind != "network_idle" and (not isinstance(value, str) or len(value) > 1000):
        raise BrowserActionError(f"{kind} must be a string of at most 1000 characters")
    timeout = wait_seconds(args)
    end = time.monotonic() + timeout
    while True:
        # Stops once nothing guards the tab any more.
        tab.require_guard()
        try:
            await tab.follow_document()
            # A page the agent may not see isn't looked at; the final check refuses it.
            if await tab.unseen_error() is None:
                if kind == "network_idle":
                    met = tab.watch.network_idle(_WAIT_IDLE_S)
                else:
                    script = _wait_script(kind, value)
                    met = (await tab.evaluate(script)).get("value") is True
                if met:
                    return {"ok": True, "data": await tab.where()}
        except CdpCommandError:
            pass  # The document was replaced mid-check; look at the next one.
        except PageScriptError as exc:
            if "context" not in str(exc).lower():
                raise
        if time.monotonic() >= end:
            what = "network idle" if kind == "network_idle" else f"{kind} {value!r}"
            raise BrowserActionError(f"timed out after {timeout:g}s waiting for {what}")
        await asyncio.sleep(_WAIT_POLL_S)


async def find(tab: _AgentTab, args: Mapping[str, Any]) -> dict[str, Any]:
    """``browser_find``: the snapshot lines matching a text or regex, with a line around."""
    query = args.get("query")
    if not isinstance(query, str) or not query or len(query) > 200:
        raise BrowserActionError("query must be 1 to 200 characters")
    if any(key not in {"query", "regex"} for key in args):
        raise BrowserActionError("Unsupported browser action argument")
    data = await read_snapshot(tab, {"limit": _WHOLE_TREE})
    lines = str(data.get("tree", "")).split("\n")[1:]
    if args.get("regex"):
        # Matched in the page, where a runaway pattern can be stopped.
        script = (
            f"(() => {{ const re = new RegExp({json.dumps(query)}, 'i'); "
            f"return JSON.stringify({json.dumps(lines)}.flatMap((line, i) => "
            "re.test(line) ? [i] : [])); })()"
        )
        found = json.loads(await tab.evaluate_isolated(script, timeout_ms=2000) or "[]")
    else:
        found = [i for i, line in enumerate(lines) if query.lower() in line.lower()]
    out: list[str] = []
    last = -1
    for index in found[:_MAX_FIND_MATCHES]:
        for near in range(max(index - 1, last + 1), min(index + 2, len(lines))):
            if out and near > last + 1:
                out.append("…")
            out.append(f"{near}{':' if near in found else ' '} {lines[near].strip()}")
            last = near
    return {
        "ok": True,
        "data": {
            "snapshot_id": data.get("snapshot_id"),
            "matches": len(found),
            "lines": _capped(out, _MAX_FIND_CHARS, "… more matches; narrow the query"),
        },
    }


async def evaluate(tab: _AgentTab, args: Mapping[str, Any]) -> dict[str, Any]:
    """``browser_evaluate``: the page's own JavaScript, its result as JSON."""
    script = args.get("script")
    if not isinstance(script, str) or not script.strip() or len(script) > 20_000:
        raise BrowserActionError("script must be 1 to 20000 characters")
    if set(args) != {"script"}:
        raise BrowserActionError("Unsupported browser action argument")
    value = await tab.evaluate_script(script.strip().rstrip(";"))
    if len(value) > _MAX_VALUE_CHARS:
        cut = len(value) - _MAX_VALUE_CHARS
        value = f"{value[:_MAX_VALUE_CHARS]}… ({cut} more characters; return less)"
    return {"ok": True, "data": {"value": value}}


async def logs(tab: _AgentTab, args: Mapping[str, Any]) -> dict[str, Any]:
    """``browser_logs``: what the watch heard of errors and failed or slow requests."""
    if args:
        raise BrowserActionError("Unsupported browser action argument")
    lines = tab.watch.logs()
    # Newest last; the oldest go first when it's too long.
    text = _capped(lines[::-1], _MAX_FIND_CHARS, "… older entries left out")
    return {"ok": True, "data": {"logs": "\n".join(text.split("\n")[::-1]) or "nothing logged"}}
