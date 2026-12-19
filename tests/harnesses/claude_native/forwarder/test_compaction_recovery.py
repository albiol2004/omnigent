"""Compaction recovery tests for Claude-native forwarding."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, overload
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

import omnigent.harnesses.claude_native.forwarder as forwarder
from omnigent.harnesses.claude_native.bridge import (
    ClaudeHookRecord,
    ClaudeTranscriptItem,
    TranscriptReadResult,
    record_hook_event,
)
from omnigent.util.http_retry import RateLimitGate
from tests.harnesses.claude_native.forwarder._support import (
    _get_recorded_request,
    _start_recording_server,
)

# ---------------------------------------------------------------------------
# _persist_native_compaction_item tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_persist_native_compaction_item_posts_compaction_event(tmp_path: Path) -> None:
    """
    ``_persist_native_compaction_item`` queries the latest item and posts a compaction event.

    The function GETs ``/v1/sessions/{id}/items?limit=1&order=desc`` to
    find the most recent persisted item, reads post-compaction messages
    from the Claude session, then POSTs a ``compaction`` event using
    that item's id as ``last_item_id`` and the messages as
    ``compacted_messages``. No transcript is staged, so the snapshot comes
    from the SDK fallback.
    """
    get_response = MagicMock()
    get_response.raise_for_status = MagicMock()
    get_response.json.return_value = {"data": [{"id": "item_123"}]}

    post_response = MagicMock()
    post_response.raise_for_status = MagicMock()

    client = AsyncMock()
    client.get.return_value = get_response
    client.post.return_value = post_response

    # Build a fake message returned by get_session_messages.
    fake_msg = MagicMock()
    fake_msg.type = "assistant"
    fake_msg.message = {"content": [{"type": "text", "text": "hello"}]}

    bridge_dir = tmp_path / "bridge"

    with (
        patch(
            "omnigent.harnesses.claude_native.forwarder.read_claude_session_id",
            return_value="claude-uuid-1",
        ),
        patch(
            "claude_agent_sdk.get_session_messages",
            return_value=[fake_msg],
        ),
    ):
        await forwarder._persist_native_compaction_item(
            client, session_id="conv_test", bridge_dir=bridge_dir, allow_snapshot_fallback=True
        )

    client.get.assert_called_once_with(
        "/v1/sessions/conv_test/items",
        params={"limit": 1, "order": "desc"},
    )
    client.post.assert_called_once()
    post_call = client.post.call_args
    assert post_call[0][0] == "/v1/sessions/conv_test/events"
    body = post_call[1]["json"] if "json" in post_call[1] else post_call[0][1]
    assert body["type"] == "compaction"
    assert body["data"]["last_item_id"] == "item_123"
    assert body["data"]["summary"] is not None
    assert body["data"]["model"] == "unknown"
    assert body["data"]["token_count"] == 0
    # compacted_messages should contain the converted fake message.
    assert body["data"]["compacted_messages"] == [
        {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "text", "text": "hello"}],
            "forwarded_source_ids": ["native-message-0:0:message"],
        },
    ]


@pytest.mark.asyncio
async def test_persist_native_compaction_item_empty_items_uses_fallback(tmp_path: Path) -> None:
    """
    When no items exist, ``last_item_id`` falls back to a generated boundary id.

    If the session has no persisted items yet (e.g. the very first turn
    was compacted before anything was stored), the function generates
    ``compact_boundary_{session_id}`` as the boundary marker instead of
    crashing on an empty list. No transcript is staged, so the snapshot
    comes from the SDK fallback.
    """
    get_response = MagicMock()
    get_response.raise_for_status = MagicMock()
    get_response.json.return_value = {"data": []}

    post_response = MagicMock()
    post_response.raise_for_status = MagicMock()

    client = AsyncMock()
    client.get.return_value = get_response
    client.post.return_value = post_response

    bridge_dir = tmp_path / "bridge"
    fake_msg = MagicMock()
    fake_msg.uuid = "snapshot-message"
    fake_msg.type = "assistant"
    fake_msg.message = {"content": [{"type": "text", "text": "retained context"}]}

    with (
        patch(
            "omnigent.harnesses.claude_native.forwarder.read_claude_session_id",
            return_value="claude-uuid-empty-items",
        ),
        patch("claude_agent_sdk.get_session_messages", return_value=[fake_msg]),
    ):
        await forwarder._persist_native_compaction_item(
            client, session_id="conv_empty", bridge_dir=bridge_dir, allow_snapshot_fallback=True
        )

    post_call = client.post.call_args
    body = post_call[1]["json"] if "json" in post_call[1] else post_call[0][1]
    assert body["data"]["last_item_id"].startswith("compact_boundary_")
    assert body["data"]["compacted_messages"] == [
        {
            "type": "message",
            "role": "assistant",
            "content": fake_msg.message["content"],
            "forwarded_source_ids": ["snapshot-message:0:message"],
        }
    ]


@pytest.mark.asyncio
async def test_compaction_completed_triggers_persist(tmp_path: Path) -> None:
    """
    ``SessionStart source=compact`` triggers both status POST and item persistence.

    When the forwarder processes a ``SessionStart source=compact`` record
    (compaction completed), it must call ``_post_external_compaction_status``
    to surface the status AND ``_persist_native_compaction_item`` to write
    the compaction boundary item.
    """
    bridge_dir = tmp_path / "bridge"
    transcript_path = tmp_path / "session.jsonl"
    transcript_path.write_text("", encoding="utf-8")
    # Initial SessionStart populates transcript_path.
    record_hook_event(
        bridge_dir,
        {
            "hook_event_name": "SessionStart",
            "session_id": "claude-session",
            "transcript_path": str(transcript_path),
        },
    )
    # PreCompact mints the pending token the completion signal consumes.
    # A real compaction always fires PreCompact before the compact
    # SessionStart; the hook path only persists when that token exists.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-session"},
    )
    # Post-compaction SessionStart — the completion signal.
    record_hook_event(
        bridge_dir,
        {
            "hook_event_name": "SessionStart",
            "source": "compact",
            "session_id": "claude-session",
        },
    )
    server, thread, base_url = _start_recording_server()
    persist_called = asyncio.Event()

    async def _persist_side_effect(*args: Any, **kwargs: Any) -> None:
        persist_called.set()

    persist_mock = AsyncMock(side_effect=_persist_side_effect)
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item",
        persist_mock,
    ):
        task = asyncio.create_task(
            forwarder.forward_claude_transcript_to_session(
                base_url=base_url,
                headers={},
                session_id="conv_persist",
                bridge_dir=bridge_dir,
                agent_name="claude-native-ui",
                start_at_end=False,
                poll_interval_s=0.01,
            )
        )
        try:
            # Wait for the compaction-completed status POST to arrive
            # (the leading PreCompact in_progress edge is skipped).
            request = None
            for _ in range(10):
                candidate = await _get_recorded_request(server)
                if (
                    candidate["body"].get("type") == "external_compaction_status"
                    and candidate["body"]["data"].get("status") == "completed"
                ):
                    request = candidate
                    break
            assert request is not None, "compaction-completed status was never posted"
            # Wait for _persist_native_compaction_item to be called
            # (it runs right after the POST in the same await chain).
            await asyncio.wait_for(persist_called.wait(), timeout=5.0)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            server.shutdown()
            server.server_close()
            thread.join(timeout=5.0)

    # The recording server captured the compaction-completed status POST.
    assert request["body"]["type"] == "external_compaction_status"
    assert request["body"]["data"]["status"] == "completed"
    # _persist_native_compaction_item was called with the right session id.
    persist_mock.assert_called_once()
    call_kwargs = persist_mock.call_args
    assert call_kwargs[1]["session_id"] == "conv_persist"


@pytest.mark.asyncio
async def test_compaction_in_progress_does_not_persist(tmp_path: Path) -> None:
    """
    ``PreCompact`` (in_progress) does NOT call ``_persist_native_compaction_item``.

    Only compaction *completion* (``SessionStart source=compact``) writes
    the boundary item. ``PreCompact`` merely forwards the ``in_progress``
    status so the UI shows a spinner — there is no boundary to persist yet.
    """
    bridge_dir = tmp_path / "bridge"
    transcript_path = tmp_path / "session.jsonl"
    transcript_path.write_text("", encoding="utf-8")
    record_hook_event(
        bridge_dir,
        {
            "hook_event_name": "SessionStart",
            "session_id": "claude-session",
            "transcript_path": str(transcript_path),
        },
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-session"},
    )
    server, thread, base_url = _start_recording_server()
    persist_mock = AsyncMock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item",
        persist_mock,
    ):
        task = asyncio.create_task(
            forwarder.forward_claude_transcript_to_session(
                base_url=base_url,
                headers={},
                session_id="conv_no_persist",
                bridge_dir=bridge_dir,
                agent_name="claude-native-ui",
                start_at_end=False,
                poll_interval_s=0.01,
            )
        )
        try:
            # Wait for the in_progress status POST to arrive.
            request = await _get_recorded_request(server)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            server.shutdown()
            server.server_close()
            thread.join(timeout=5.0)

    assert request["body"]["type"] == "external_compaction_status"
    assert request["body"]["data"]["status"] == "in_progress"
    # _persist_native_compaction_item must NOT be called for in_progress.
    persist_mock.assert_not_called()


# ---------------------------------------------------------------------------
# Durable compaction-boundary reconciliation (native resume/replay fix)
# ---------------------------------------------------------------------------


def _compact_summary_item(text: str = "compaction summary text") -> ClaudeTranscriptItem:
    """
    Build a transcript item flagged as a Claude ``isCompactSummary`` record.

    :param text: The continuation-summary text carried by the item.
    :returns: A ``ClaudeTranscriptItem`` with ``is_compact_summary=True``.
    """
    return ClaudeTranscriptItem(
        source_id="summary-uuid:0:compact_summary",
        item_type="message",
        data={"role": "user", "content": [{"type": "input_text", "text": text}]},
        response_id="resp_summary",
        is_compact_summary=True,
    )


def _persist_mock() -> AsyncMock:
    """
    Build an ``AsyncMock`` standing in for ``_persist_native_compaction_item``.

    :returns: An async mock that records calls and returns ``None``.
    """
    return AsyncMock(return_value=None)


@pytest.mark.asyncio
async def test_missing_compact_session_start_still_persists_from_transcript(
    tmp_path: Path,
) -> None:
    """
    A transcript ``isCompactSummary`` record persists the boundary alone.

    Reproduces the core bug: the flaky ``SessionStart source=compact`` hook
    never fires, so only the transcript summary is available. The transcript
    path must still persist exactly one compaction boundary (carrying the
    summary text) once a ``PreCompact`` token is pending.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path="/t/session.jsonl"
    )

    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_missing_hook",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("the summary"),
            retry_tracker=forwarder._PostRetryTracker(),
        )

    assert handled is True
    persist.assert_called_once()
    assert persist.call_args[1]["session_id"] == "conv_missing_hook"
    assert persist.call_args[1]["summary_override"] == "the summary"
    # Boundary marked persisted; pending cleared.
    state = forwarder._read_compaction_state(bridge_dir)
    assert state.pending is None
    assert 1 in state.persisted_seqs


@pytest.mark.asyncio
async def test_normal_hook_after_transcript_does_not_double_persist(tmp_path: Path) -> None:
    """
    The completion hook does not re-persist a boundary the transcript wrote.

    After the transcript path persists the boundary and marks the sequence
    done, a later ``SessionStart source=compact`` hook finds no consumable
    pending token, so ``_consume_pending_compaction`` returns ``None`` and no
    second boundary is written.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )

    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        # Transcript path persists first.
        await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_dedupe",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )
    assert persist.call_count == 1

    # Hook path arrives later — the token is already consumed.
    seq = await forwarder._consume_pending_compaction(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    assert seq is None


@pytest.mark.asyncio
async def test_failed_boundary_post_is_retried_not_consumed(tmp_path: Path) -> None:
    """
    A hard POST failure leaves the summary unconsumed for retry.

    ``_handle_compact_summary_item`` must return ``False`` (so the caller
    holds the transcript cursor before the summary record) and must NOT mark
    the sequence persisted, so the boundary is retried on a later poll rather
    than silently lost — which would make resume reload the full history.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )

    # A definitively-permanent 400 (not an ambiguous/network failure).
    request = httpx.Request("POST", "http://x/events")
    response = httpx.Response(400, request=request)
    failing = AsyncMock(
        side_effect=httpx.HTTPStatusError("bad", request=request, response=response)
    )

    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", failing
    ):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_retry",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )

    assert handled is False
    state = forwarder._read_compaction_state(bridge_dir)
    # Pending still set, nothing persisted — the summary will be retried.
    assert state.pending is not None
    assert state.pending.seq == 1
    assert state.persisted_seqs == ()


@pytest.mark.asyncio
async def test_restart_reattach_does_not_repersist_completed_boundary(tmp_path: Path) -> None:
    """
    An already-persisted boundary is never re-persisted after a rewind.

    Simulates a process restart / cursor rewind that re-reads a summary whose
    boundary already POSTed: ``persisted_seqs`` records the sequence, so
    ``_consume_pending_compaction`` returns ``None`` and
    ``_handle_compact_summary_item`` drops the record without persisting.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    # Durable state as it would exist after a completed compaction: seq 1
    # persisted, but a stale pending token for the same seq lingers (e.g.
    # crash between POST success and mark). The persisted set must win.
    forwarder._write_compaction_state(
        bridge_dir,
        forwarder.CompactionForwardState(
            pending=forwarder._PendingCompaction(seq=1, claude_session_id="claude-1"),
            last_seq=1,
            persisted_seqs=(1,),
        ),
    )

    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_restart",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )

    assert handled is True
    persist.assert_not_called()


@pytest.mark.asyncio
async def test_repeated_compactions_persist_distinct_boundaries(tmp_path: Path) -> None:
    """
    Two compaction cycles persist two distinct boundaries.

    Each ``PreCompact`` mints a fresh monotonic sequence, so a second
    compaction is not blocked by the first's ``persisted_seqs`` entry.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    persist = _persist_mock()

    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        # First compaction.
        await forwarder._note_precompact(
            bridge_dir, claude_session_id="claude-1", transcript_path=None
        )
        await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_repeat",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("first"),
            retry_tracker=forwarder._PostRetryTracker(),
        )
        # Second compaction, later in the same session.
        await forwarder._note_precompact(
            bridge_dir, claude_session_id="claude-1", transcript_path=None
        )
        await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_repeat",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("second"),
            retry_tracker=forwarder._PostRetryTracker(),
        )

    assert persist.call_count == 2
    state = forwarder._read_compaction_state(bridge_dir)
    assert state.pending is None
    assert set(state.persisted_seqs) == {1, 2}


@pytest.mark.asyncio
async def test_historical_summary_without_pending_is_skipped(tmp_path: Path) -> None:
    """
    An ``isCompactSummary`` record with no pending PreCompact is dropped.

    On a cold resume the transcript may contain a historical compact-summary
    record from a prior compaction with no live ``PreCompact`` token. It must
    not persist a spurious boundary, and must not be forwarded as a user
    bubble — ``_handle_compact_summary_item`` returns handled with no persist.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()  # no _note_precompact — no pending token

    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_historical",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )

    assert handled is True
    persist.assert_not_called()
    assert forwarder._read_compaction_state(bridge_dir).persisted_seqs == ()


@pytest.mark.asyncio
async def test_ambiguous_boundary_post_marks_persisted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    An ambiguous POST failure is treated as delivered (no duplicate boundary).

    Mirrors the item-forwarding rule: when the server may already have
    committed the boundary (e.g. a dropped response on a 2xx), retrying would
    risk a duplicate compaction bubble, so the sequence is marked persisted
    and the record advanced.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )

    monkeypatch.setattr("omnigent.util.http_retry.random.random", lambda: 1.0)
    now = [100.0]
    monkeypatch.setattr("omnigent.util.http_retry._clock", lambda: now[0])
    gate = RateLimitGate()
    # Two rate-limited posts before the boundary post, whose wait has run out.
    gate.record_rate_limit(httpx.Response(429))
    gate.record_rate_limit(httpx.Response(429))
    now[0] += 10.0
    ambiguous = AsyncMock(side_effect=httpx.ReadError("connection dropped mid-response"))

    with (
        patch(
            "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", ambiguous
        ),
        patch(
            "omnigent.harnesses.claude_native.forwarder.post_may_have_been_delivered",
            return_value=True,
        ),
    ):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_ambiguous",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(rate_limit_gate=gate),
        )

    assert handled is True
    state = forwarder._read_compaction_state(bridge_dir)
    assert 1 in state.persisted_seqs
    assert state.pending is None
    # An unacknowledged post isn't a success: the shared rate-limit backoff keeps its strikes.
    assert gate.record_rate_limit(httpx.Response(429)) == 4.0


@pytest.mark.asyncio
async def test_precompact_and_summary_same_poll_persists_boundary(tmp_path: Path) -> None:
    """
    P1-1: a PreCompact + summary first visible in one poll persists a boundary.

    The transcript forwarder (which consumes the ``isCompactSummary`` record)
    runs before the hook forwarder (which mints the ``PreCompact`` token)
    within a single poll. Without the pre-items prescan, a ``PreCompact`` and
    its summary that both first appear in the same poll would lose the
    boundary — the summary is consumed with no token yet minted.
    ``_prescan_precompact_edges`` mints the token first, so the summary that
    follows in the same poll finds it.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    # A PreCompact hook is written but the hook cursor has NOT advanced past
    # it yet (mirrors the same-poll ordering: hooks are forwarded AFTER items).
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_same_poll"
    )

    # No pending token before the prescan.
    assert forwarder._read_compaction_state(bridge_dir).pending is None

    # Prescan mints the token BEFORE the transcript summary is processed.
    await forwarder._prescan_precompact_edges(bridge_dir, hook_state)
    state = forwarder._read_compaction_state(bridge_dir)
    assert state.pending is not None
    assert state.pending.seq == 1

    # The summary in the same poll now finds the token and persists once.
    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_same_poll",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("same-poll summary"),
            retry_tracker=forwarder._PostRetryTracker(),
        )

    assert handled is True
    persist.assert_called_once()
    state = forwarder._read_compaction_state(bridge_dir)
    assert 1 in state.persisted_seqs
    assert state.pending is None


@pytest.mark.asyncio
async def test_prescan_is_idempotent_with_hook_phase(tmp_path: Path) -> None:
    """
    P1-1: the prescan and the main hook phase mint one token per PreCompact.

    Both scans see the same ``PreCompact`` record each poll. The
    ``event_cursor`` idempotency key must keep them converging on a single
    pending token — never two — so a re-mint cannot overwrite a token whose
    boundary is mid-persist.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_idem"
    )

    # Prescan mints seq 1.
    await forwarder._prescan_precompact_edges(bridge_dir, hook_state)
    first = forwarder._read_compaction_state(bridge_dir)
    assert first.pending is not None and first.pending.seq == 1
    assert first.last_precompact_cursor == 1

    # The main hook phase would note the SAME edge (same event_cursor=1).
    # It must be a no-op: same seq, no second token.
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None, event_cursor=1
    )
    second = forwarder._read_compaction_state(bridge_dir)
    assert second.pending is not None and second.pending.seq == 1
    assert second.last_seq == 1

    # A genuinely NEW PreCompact edge (higher cursor) mints the next seq.
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None, event_cursor=2
    )
    third = forwarder._read_compaction_state(bridge_dir)
    assert third.pending is not None and third.pending.seq == 2
    assert third.last_precompact_cursor == 2


@pytest.mark.asyncio
async def test_standalone_completion_hook_persists_without_pending(tmp_path: Path) -> None:
    """
    P1-2: a compact SessionStart with no pending token still persists a boundary.

    Restores the legacy standalone-completion safety. When the
    ``PreCompact`` hook was dropped (or the forwarder attached after it
    fired) AND no transcript summary has persisted a boundary, the
    ``SessionStart source=compact`` completion hook must still persist
    exactly one boundary — otherwise resume reloads the full pre-compaction
    history. ``_claim_standalone_completion`` mints the sequence for it.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    # No _note_precompact, no persisted boundary — genuinely standalone.
    seq = await forwarder._claim_standalone_completion(bridge_dir)
    assert seq == 1
    state = forwarder._read_compaction_state(bridge_dir)
    # A pending token is installed so a later transcript summary reconciles
    # against the same sequence instead of double-persisting.
    assert state.pending is not None
    assert state.pending.seq == 1

    # After the caller persists and marks it done, the boundary is recorded.
    await forwarder._mark_compaction_persisted(bridge_dir, seq)
    final = forwarder._read_compaction_state(bridge_dir)
    assert 1 in final.persisted_seqs
    assert final.pending is None


@pytest.mark.asyncio
async def test_completion_hook_after_transcript_persist_is_absorbed(tmp_path: Path) -> None:
    """
    P1-2: a completion hook trailing a transcript-persisted boundary is absorbed.

    The transcript ``isCompactSummary`` path and the
    ``SessionStart source=compact`` hook are two completion signals for the
    SAME compaction. When the transcript path persists first it arms the
    completion-ack window; the trailing hook must be absorbed (return
    ``None``, no new sequence) rather than persist a spurious standalone
    boundary.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )

    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        # Transcript path persists the boundary; arms expect_completion_ack.
        await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_absorb",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )
    assert persist.call_count == 1
    armed = forwarder._read_compaction_state(bridge_dir)
    assert armed.expect_completion_ack is True

    # The trailing completion hook finds no pending token and is absorbed.
    seq = await forwarder._consume_pending_compaction(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    assert seq is None
    seq = await forwarder._claim_standalone_completion(bridge_dir)
    assert seq is None  # absorbed, NOT a new standalone boundary
    after = forwarder._read_compaction_state(bridge_dir)
    assert after.expect_completion_ack is False
    assert after.persisted_seqs == (1,)  # still exactly one boundary


@pytest.mark.asyncio
async def test_precompact_miss_is_counted_and_warned(tmp_path: Path) -> None:
    """
    P1-3: a summary skipped with no token and no boundary is counted as a miss.

    A skipped ``isCompactSummary`` with no pending token AND no boundary ever
    persisted is the observable ``PreCompact``-miss failure mode — it must
    bump the ``precompact_miss`` counter (not be silently dropped). A skip
    that follows a persisted boundary is an expected replay/dedupe and bumps
    ``expected_skip`` instead.
    """
    forwarder._reset_compaction_skip_stats()
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()  # no PreCompact, no persisted boundary

    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_miss",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )

    assert handled is True
    persist.assert_not_called()
    assert forwarder._compaction_skip_stats.precompact_miss == 1
    assert forwarder._compaction_skip_stats.expected_skip == 0

    # A skip AFTER a boundary was persisted is an expected replay, not a miss.
    forwarder._write_compaction_state(
        bridge_dir,
        forwarder.CompactionForwardState(pending=None, last_seq=1, persisted_seqs=(1,)),
    )
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_miss",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )
    assert forwarder._compaction_skip_stats.precompact_miss == 1  # unchanged
    assert forwarder._compaction_skip_stats.expected_skip == 1


@pytest.mark.asyncio
async def test_stale_completion_ack_does_not_swallow_a_later_boundary(
    tmp_path: Path,
) -> None:
    """
    P2-1: a completion ack is bound to its seq and is one-shot per boundary.

    The lost-boundary hazard: compaction A persists via the transcript path
    and arms ``expect_completion_ack``; A's own ``SessionStart source=compact``
    hook never fires (flaky), so the flag stays armed. A later compaction B's
    ``PreCompact`` is *also* dropped, then B's completion hook fires. With a
    bare unattributed flag, B's hook would be absorbed as A's stale ack and
    B's boundary lost.

    Binding the ack to a ``seq`` and making absorption one-shot fixes it: the
    window is consumed exactly once (the trailing hook for A), and any
    *further* standalone completion — B's — falls through to a fresh persist
    instead of being swallowed.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )

    persist = _persist_mock()
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", persist
    ):
        # Compaction A persists via the transcript path → arms the ack for A's seq.
        await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_p21",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )
    armed = forwarder._read_compaction_state(bridge_dir)
    assert armed.expect_completion_ack is True
    assert armed.expect_completion_ack_seq == 1  # bound to A's seq, not a bare bool
    assert armed.persisted_seqs == (1,)

    # A's own trailing completion hook arrives late and is absorbed (one-shot).
    absorbed = await forwarder._claim_standalone_completion(bridge_dir)
    assert absorbed is None
    after_absorb = forwarder._read_compaction_state(bridge_dir)
    assert after_absorb.expect_completion_ack is False
    assert after_absorb.expect_completion_ack_seq == 0  # window closed

    # Compaction B: its PreCompact was dropped too, so B arrives as a
    # standalone completion hook with NO pending token and NO armed ack. It
    # must persist a fresh boundary, not be swallowed as A's stale ack.
    b_seq = await forwarder._claim_standalone_completion(bridge_dir)
    assert b_seq == 2, "B's boundary must be persisted, not lost to a stale ack"
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.pending is not None
    assert final.pending.seq == 2


@pytest.mark.asyncio
async def test_completion_ack_armed_for_unpersisted_seq_biases_to_persist(
    tmp_path: Path,
) -> None:
    """
    P2-1: an ack armed for a seq that is NOT persisted persists (bias-to-safe).

    If durable state is somehow armed (corrupt/partial write, or a legacy
    ``compaction_forwarder.json`` from before ``expect_completion_ack_seq``
    existed so the seq reads back as ``0``) the standalone path cannot prove
    the arriving hook is a duplicate. A lost boundary reloads the full
    pre-compaction history on resume — far worse than an at-most-once
    duplicate — so the path biases to persisting a fresh boundary rather than
    silently absorbing the hook.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    # Legacy/corrupt shape: flag armed but the seq it points at is not in
    # persisted_seqs (here it reads back as 0, mimicking an old state file).
    forwarder._write_compaction_state(
        bridge_dir,
        forwarder.CompactionForwardState(
            pending=None,
            last_seq=1,
            persisted_seqs=(),
            expect_completion_ack=True,
            expect_completion_ack_seq=0,
        ),
    )
    seq = await forwarder._claim_standalone_completion(bridge_dir)
    assert seq == 2, "bias-to-safe: persist rather than absorb an unprovable ack"
    state = forwarder._read_compaction_state(bridge_dir)
    assert state.pending is not None
    assert state.pending.seq == 2


@pytest.mark.asyncio
async def test_standalone_hook_persist_failure_holds_cursor_for_retry(
    tmp_path: Path,
) -> None:
    """
    P2-2: a standalone-completion persist failure holds the hook cursor.

    A ``SessionStart source=compact`` with no pending token and no transcript
    summary is a hook-only standalone compaction. If its boundary POST fails
    transiently the forwarder must NOT advance past the hook (losing the
    boundary, since no transcript summary will ever retry it) — it holds the
    hook cursor and retries next poll, mirroring the transcript path. The
    pending token minted by ``_claim_standalone_completion`` makes the retry
    idempotent: the re-seen hook re-consumes the same seq. A later successful
    POST persists exactly one boundary.
    """
    bridge_dir = tmp_path / "bridge"
    # A lone compact SessionStart (no preceding PreCompact) — standalone.
    record_hook_event(
        bridge_dir,
        {
            "hook_event_name": "SessionStart",
            "source": "compact",
            "session_id": "claude-standalone",
        },
    )
    start_state = forwarder.HookForwardState(event_cursor=0, byte_offset=0)

    request = httpx.Request("POST", "http://test/items")
    response = httpx.Response(503, request=request)
    failing = AsyncMock(
        side_effect=httpx.HTTPStatusError("boom", request=request, response=response)
    )

    async def _run_once(state: forwarder.HookForwardState) -> forwarder.HookForwardState:
        # The best-effort spinner status post is orthogonal to the durable
        # persist under test; stub it so the client mock stays quiet.
        with patch(
            "omnigent.harnesses.claude_native.forwarder._post_external_compaction_status",
            AsyncMock(return_value=None),
        ):
            return await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_p22",
                bridge_dir=bridge_dir,
                state=state,
                retry_tracker=forwarder._PostRetryTracker(),
                dedupe=forwarder._ForwardDedupeState(),
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

    # Poll 1: persist fails → cursor is held BEFORE the compaction hook record,
    # a pending token is minted, and no boundary is marked persisted.
    with patch(
        "omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", failing
    ):
        after_fail = await _run_once(start_state)
    assert failing.await_count == 1
    assert after_fail.event_cursor == start_state.event_cursor  # cursor held
    held = forwarder._read_compaction_state(bridge_dir)
    assert held.pending is not None  # token minted, awaiting a durable persist
    assert not held.persisted_seqs  # nothing marked persisted on failure
    minted_seq = held.pending.seq

    # Poll 2 (retry): the same hook record is re-seen; the persist succeeds and
    # re-consumes the SAME seq (idempotent), marking exactly one boundary.
    ok = _persist_mock()
    with patch("omnigent.harnesses.claude_native.forwarder._persist_native_compaction_item", ok):
        after_ok = await _run_once(after_fail)
    assert ok.await_count == 1
    persisted = forwarder._read_compaction_state(bridge_dir)
    assert persisted.persisted_seqs == (minted_seq,)  # exactly one boundary
    assert persisted.pending is None
    assert after_ok.event_cursor > after_fail.event_cursor  # cursor advanced


@pytest.mark.asyncio
async def test_snapshot_failure_retries_and_can_recover(tmp_path: Path) -> None:
    bridge_dir = tmp_path / "bridge"
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    persist = AsyncMock(
        side_effect=[
            forwarder._CompactionSnapshotError("Transcript is still incomplete"),
            None,
        ]
    )
    with patch.object(forwarder, "_persist_native_compaction_item", persist):
        first = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_snapshot_retry",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=tracker,
        )
        assert first is False
        held = forwarder._read_compaction_state(bridge_dir)
        assert held.pending is not None
        assert held.persisted_seqs == ()

        second = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_snapshot_retry",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=tracker,
        )

    assert second is True
    assert persist.await_count == 2
    recovered = forwarder._read_compaction_state(bridge_dir)
    assert recovered.pending is None
    assert recovered.persisted_seqs == (1,)


@pytest.mark.asyncio
@pytest.mark.parametrize("status_post_fails", [False, True])
async def test_snapshot_failure_backoff_does_not_repeat_read(
    tmp_path: Path, status_post_fails: bool
) -> None:
    bridge_dir = tmp_path / "bridge"
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=60, max_delay_s=60)
    persist = AsyncMock(
        side_effect=forwarder._CompactionSnapshotError("Transcript is still incomplete")
    )
    post_status = AsyncMock(
        side_effect=[httpx.ConnectError("Unavailable"), None] if status_post_fails else None
    )
    client = AsyncMock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", post_status),
    ):
        for _ in range(2):
            handled = await forwarder._handle_compact_summary_item(
                client,
                session_id="conv_snapshot_backoff",
                bridge_dir=bridge_dir,
                item=_compact_summary_item(),
                retry_tracker=tracker,
            )
            assert handled is False

        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        state = await forwarder._ensure_hook_state(
            bridge_dir, start_at_end=False, session_id="conv_snapshot_backoff"
        )

        async def poll_hooks() -> forwarder.HookForwardState:
            return await forwarder._forward_available_status_events(
                client=client,
                session_id="conv_snapshot_backoff",
                bridge_dir=bridge_dir,
                state=state,
                retry_tracker=tracker,
                dedupe=forwarder._ForwardDedupeState(),
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

        for _ in range(3):
            state = await poll_hooks()
            assert state.event_cursor == 0
        assert persist.await_count == 1
        status_attempts = 2 if status_post_fails else 1
        assert post_status.await_count == status_attempts
        post_status.side_effect = None

        # Restart with the saved cursor and a fresh retry tracker.
        state = await forwarder._ensure_hook_state(
            bridge_dir, start_at_end=True, session_id="conv_snapshot_backoff"
        )
        tracker = forwarder._PostRetryTracker(base_delay_s=60, max_delay_s=60)
        state = await poll_hooks()
        assert state.event_cursor == 0
        assert persist.await_count == 2
        assert post_status.await_count == status_attempts

        # Replacing the hook at the same cursor must not suppress its status.
        (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-2"},
        )
        await poll_hooks()
        assert post_status.await_count == status_attempts + 1

    assert forwarder._read_compaction_state(bridge_dir).pending is not None


@pytest.mark.asyncio
async def test_fallback_post_failure_does_not_reset_snapshot_retry_budget(tmp_path: Path) -> None:
    bridge_dir = tmp_path / "bridge"
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    persist = AsyncMock(
        side_effect=[
            *[
                forwarder._CompactionSnapshotError("Missing retained UUID")
                for _ in range(forwarder._COMPACTION_SNAPSHOT_MAX_FAILURES - 1)
            ],
            httpx.ConnectError("Boundary service temporarily unavailable"),
            None,
        ]
    )
    with patch.object(forwarder, "_persist_native_compaction_item", persist):
        for _ in range(forwarder._COMPACTION_SNAPSHOT_MAX_FAILURES):
            assert not await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_fallback_post_retry",
                bridge_dir=bridge_dir,
                item=_compact_summary_item(),
                retry_tracker=tracker,
            )
        assert await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_fallback_post_retry",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=tracker,
        )
    assert persist.await_args_list[-2].kwargs["allow_snapshot_fallback"]
    assert persist.await_args_list[-1].kwargs["allow_snapshot_fallback"]
    assert forwarder._read_compaction_state(bridge_dir).persisted_seqs == (1,)


@pytest.mark.asyncio
@pytest.mark.parametrize("first_path", ["transcript", "hook", "alternating"])
@pytest.mark.parametrize("separate_http_trackers", [False, True])
async def test_exhausted_snapshot_uses_fallback_and_next_cycle_recovers(
    tmp_path: Path,
    first_path: str,
    separate_http_trackers: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    bridge_dir = tmp_path / "bridge"
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    record_hook_event(
        bridge_dir,
        {
            "hook_event_name": "SessionStart",
            "source": "compact",
            "session_id": "claude-1",
        },
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    item_tracker = forwarder._PostRetryTracker() if separate_http_trackers else tracker
    hook_tracker = forwarder._PostRetryTracker() if separate_http_trackers else tracker

    async def persist_with_fallback(*args: Any, **kwargs: Any) -> None:
        if not kwargs["allow_snapshot_fallback"]:
            raise forwarder._CompactionSnapshotError("Invalid metadata")

    persist = AsyncMock(side_effect=persist_with_fallback)
    post_status = AsyncMock()
    client = AsyncMock()
    hook_state = forwarder.HookForwardState(event_cursor=0, byte_offset=0)
    dedupe = forwarder._ForwardDedupeState()

    async def hook_once() -> forwarder.HookForwardState:
        return await forwarder._forward_available_status_events(
            client=client,
            session_id="conv_snapshot_exhausted",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=hook_tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", post_status),
    ):
        for attempt in range(forwarder._COMPACTION_SNAPSHOT_MAX_FAILURES):
            if first_path == "transcript" or (first_path == "alternating" and attempt % 2 == 0):
                handled = await forwarder._handle_compact_summary_item(
                    client,
                    session_id="conv_snapshot_exhausted",
                    bridge_dir=bridge_dir,
                    item=_compact_summary_item(),
                    retry_tracker=item_tracker,
                    compaction_retry_tracker=tracker,
                )
            else:
                hook_state = await hook_once()
                handled = hook_state.event_cursor > 0
        assert handled is True
        assert persist.await_count == forwarder._COMPACTION_SNAPSHOT_MAX_FAILURES
        persisted = forwarder._read_compaction_state(bridge_dir)
        assert persisted.pending is None
        assert persisted.persisted_seqs == (1,)
        assert any(
            record.levelno >= 30 and "snapshot" in record.getMessage() for record in caplog.records
        )

        if first_path == "transcript":
            hook_state = await hook_once()
            assert hook_state.event_cursor > 0
        else:
            assert await forwarder._handle_compact_summary_item(
                client,
                session_id="conv_snapshot_exhausted",
                bridge_dir=bridge_dir,
                item=_compact_summary_item(),
                retry_tracker=item_tracker,
                compaction_retry_tracker=tracker,
            )
        assert persist.await_count == forwarder._COMPACTION_SNAPSHOT_MAX_FAILURES

    post_status.assert_awaited_once_with(
        client, session_id="conv_snapshot_exhausted", status="completed"
    )
    assert all(
        call.kwargs.get("json", {}).get("type") != "compaction"
        for call in client.post.call_args_list
    )
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    successful = _persist_mock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", successful),
        patch.object(forwarder, "_post_external_compaction_status", post_status),
    ):
        assert await forwarder._handle_compact_summary_item(
            client,
            session_id="conv_snapshot_exhausted",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("next genuine compaction"),
            retry_tracker=item_tracker,
            compaction_retry_tracker=tracker,
        )
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        hook_state = await hook_once()
        assert hook_state.event_cursor == 2
        assert post_status.await_count == 2
    successful.assert_awaited_once()
    recovered = forwarder._read_compaction_state(bridge_dir)
    assert recovered.persisted_seqs == (1, 2)
    assert recovered.pending is None


@pytest.mark.asyncio
async def test_exhausted_snapshot_allows_followup_transcript_forwarding(tmp_path: Path) -> None:
    bridge_dir = tmp_path / "bridge"
    transcript = tmp_path / "transcript.jsonl"
    transcript.write_text("\n\n", encoding="utf-8")
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=str(transcript)
    )
    summary = _compact_summary_item()
    followup = ClaudeTranscriptItem(
        source_id="followup:0:message",
        item_type="message",
        data={"role": "assistant", "content": [{"type": "output_text", "text": "follow-up"}]},
        response_id="resp_followup",
    )
    read_result = TranscriptReadResult(
        line_cursor=2,
        byte_offset=2,
        current_response_id="resp_followup",
        items=[summary, followup],
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    state = forwarder.TranscriptForwardState(
        transcript_path=transcript, line_cursor=0, byte_offset=0
    )

    async def persist_with_fallback(*args: Any, **kwargs: Any) -> None:
        if not kwargs["allow_snapshot_fallback"]:
            raise forwarder._CompactionSnapshotError("Invalid metadata")

    persist = AsyncMock(side_effect=persist_with_fallback)
    post_item = AsyncMock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_read_transcript_items_for_state", return_value=read_result),
        patch.object(forwarder, "_post_external_conversation_item", post_item),
    ):
        for _ in range(forwarder._COMPACTION_SNAPSHOT_MAX_FAILURES):
            state = await forwarder._forward_available_items(
                client=AsyncMock(),
                session_id="conv_snapshot_followup",
                bridge_dir=bridge_dir,
                agent_name="claude-native",
                state=state,
                retry_tracker=tracker,
                dedupe=forwarder._ForwardDedupeState(),
            )
        assert state.line_cursor == 2
        assert summary.source_id in state.seen_source_ids
        assert followup.source_id in state.seen_source_ids
        post_item.assert_awaited_once()
        assert post_item.call_args.kwargs["item"] == followup
        assert forwarder._read_compaction_state(bridge_dir).persisted_seqs == (1,)


@pytest.mark.asyncio
async def test_persisted_fallback_survives_restart_and_state_mutations(tmp_path: Path) -> None:
    bridge_dir = tmp_path / "bridge"
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    await forwarder._mark_compaction_persisted(bridge_dir, 1, expect_completion_ack=True)
    # The on-disk state, rather than the previous retry tracker, owns dedupe.
    assert await forwarder._claim_standalone_completion(bridge_dir) is None
    assert forwarder._read_compaction_state(bridge_dir).persisted_seqs == (1,)
    persist = _persist_mock()
    with patch.object(forwarder, "_persist_native_compaction_item", persist):
        assert await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_snapshot_restart",
            bridge_dir=bridge_dir,
            item=_compact_summary_item(),
            retry_tracker=forwarder._PostRetryTracker(),
        )
    persist.assert_not_awaited()
    assert forwarder._read_compaction_state(bridge_dir).persisted_seqs == (1,)

    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    await forwarder._mark_compaction_persisted(bridge_dir, 2, expect_completion_ack=True)
    await forwarder._note_transcript_summary_without_token(bridge_dir)
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    assert await forwarder._discard_pending_compaction(bridge_dir, 3)
    assert await forwarder._claim_standalone_completion(bridge_dir) == 4
    state = forwarder._read_compaction_state(bridge_dir)
    assert state.persisted_seqs == (1, 2)
    assert state.pending is not None
    assert state.pending.seq == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["transcript", "hook"])
async def test_failed_items_get_does_not_mark_boundary_delivered(
    tmp_path: Path, path: str
) -> None:
    bridge_dir = tmp_path / "bridge"
    await forwarder._note_precompact(
        bridge_dir, claude_session_id="claude-1", transcript_path=None
    )
    client = AsyncMock()
    client.get.side_effect = httpx.ReadError("latest-item response lost")
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    # A response-read failure could be ambiguous for a POST, but this GET
    # happened before any boundary event could have reached the server.
    with (
        patch.object(forwarder, "post_may_have_been_delivered", return_value=True),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
    ):
        if path == "transcript":
            assert not await forwarder._handle_compact_summary_item(
                client,
                session_id="conv_snapshot_get",
                bridge_dir=bridge_dir,
                item=_compact_summary_item(),
                retry_tracker=tracker,
            )
        else:
            record_hook_event(
                bridge_dir,
                {
                    "hook_event_name": "SessionStart",
                    "source": "compact",
                    "session_id": "claude-1",
                },
            )
            hook_state = await forwarder._forward_available_status_events(
                client=client,
                session_id="conv_snapshot_get",
                bridge_dir=bridge_dir,
                state=forwarder.HookForwardState(event_cursor=0, byte_offset=0),
                retry_tracker=tracker,
                dedupe=forwarder._ForwardDedupeState(),
                task_subjects={},
                task_statuses={},
                task_order=[],
            )
            assert hook_state.event_cursor == 0
    state = forwarder._read_compaction_state(bridge_dir)
    assert state.pending is not None
    assert state.persisted_seqs == ()
    client.get.assert_awaited_once()
    client.post.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_failure_after_precompact_clears_pending_and_dismisses_spinner(
    tmp_path: Path,
) -> None:
    """
    A ``StopFailure`` after ``PreCompact`` discards the aborted token and spinner.

    When auto-compaction fails with ``invalid_request`` after ``PreCompact``
    fired, Claude emits ``StopFailure`` with no completion hook or summary.
    The forwarder must discard the dangling pending token and emit
    ``external_compaction_status: failed`` so neither ``pending`` nor the
    loading spinner stays stranded. A subagent ``StopFailure`` or a failure
    predating a newer ``PreCompact`` must not disturb the live token.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = forwarder.HookForwardState(event_cursor=0, byte_offset=0)
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_compaction_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    async def poll_hooks(state: forwarder.HookForwardState) -> forwarder.HookForwardState:
        return await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_stop_failure_abort",
            bridge_dir=bridge_dir,
            state=state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    with (
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_compaction_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: PreCompact raises the spinner and mints pending seq 1.
        hook_state = await poll_hooks(hook_state)
        assert hook_state.event_cursor == 1
        assert compaction_statuses == ["in_progress"]
        after_precompact = forwarder._read_compaction_state(bridge_dir)
        assert after_precompact.pending is not None
        assert after_precompact.pending.seq == 1

        # A subagent StopFailure must not discard the parent's pending token.
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "agent_id": "subagent-1",
                "error": "invalid_request",
            },
        )
        hook_state = await poll_hooks(hook_state)
        assert hook_state.event_cursor == 2
        assert compaction_statuses == ["in_progress"]
        assert forwarder._read_compaction_state(bridge_dir).pending is not None

        # Poll 3: parent StopFailure(invalid_request) aborts the compaction.
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        hook_state = await poll_hooks(hook_state)
        assert hook_state.event_cursor == 3
        assert compaction_statuses == ["in_progress", "failed"]
        after_failure = forwarder._read_compaction_state(bridge_dir)
        assert after_failure.pending is None
        assert after_failure.persisted_seqs == ()

        # A subsequent genuine compaction reconciles cleanly.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        persist = _persist_mock()
        with patch.object(forwarder, "_persist_native_compaction_item", persist):
            hook_state = await poll_hooks(hook_state)
        assert hook_state.event_cursor == 5
        persist.assert_awaited_once()
        assert compaction_statuses == ["in_progress", "failed", "in_progress", "completed"]
        final = forwarder._read_compaction_state(bridge_dir)
        assert final.pending is None
        assert final.persisted_seqs == (2,)


@pytest.mark.asyncio
async def test_prescan_skips_precompact_already_followed_by_stop_failure(
    tmp_path: Path,
) -> None:
    """
    ``_prescan_precompact_edges`` skips an already-aborted ``PreCompact``.

    When ``PreCompact`` and its aborting ``StopFailure`` are both already in
    ``hooks.jsonl``, prescanning must not mint a dead pending token (and must
    not overwrite an existing active pending token).
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = forwarder.HookForwardState(event_cursor=0, byte_offset=0)

    await forwarder._prescan_precompact_edges(bridge_dir, hook_state)
    state = forwarder._read_compaction_state(bridge_dir)
    assert state.pending is None
    assert state.last_seq == 0


@pytest.mark.asyncio
async def test_held_compact_session_start_with_aborted_autocompact_preserves_pending_and_seq(
    tmp_path: Path,
) -> None:
    """
    A held ``SessionStart(source=compact)`` plus later failed auto-compaction
    must not overwrite ``pending`` or mint extra sequences across retries.

    Reproduces the compound bug: compaction 1's ``SessionStart(source=compact)``
    is held on a snapshot retry while a subsequent auto-compaction fires
    ``PreCompact`` -> ``StopFailure(invalid_request)``. Prescanning must not
    scan past the held completion hook or clobber compaction 1's pending token
    (and its ``seen_at`` bound), retries must keep reusing seq 1, and once
    compaction 1 persists, the trailing aborted auto-compaction must clear its
    pending token and dismiss its spinner.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = forwarder.HookForwardState(event_cursor=0, byte_offset=0)
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_compaction_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    async def poll_once(
        state: forwarder.HookForwardState,
        persist_mock: AsyncMock,
    ) -> forwarder.HookForwardState:
        await forwarder._prescan_precompact_edges(bridge_dir, state)
        with (
            patch.object(forwarder, "_persist_native_compaction_item", persist_mock),
            patch.object(
                forwarder,
                "_post_external_compaction_status",
                AsyncMock(side_effect=record_compaction_status),
            ),
            patch.object(forwarder, "post_external_session_status", AsyncMock()),
        ):
            return await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_held_abort",
                bridge_dir=bridge_dir,
                state=state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

    # Poll 1: compaction 1 PreCompact is forwarded; pending seq 1 is active.
    hook_state = await poll_once(hook_state, _persist_mock())
    assert hook_state.event_cursor == 1
    initial_pending = forwarder._read_compaction_state(bridge_dir).pending
    assert initial_pending is not None
    assert initial_pending.seq == 1
    initial_seen_at = initial_pending.seen_at

    # Compaction 1's completion hook arrives, followed by a failed auto-compaction.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )

    # Polls 2 and 3: snapshot is not ready yet; cursor stays held before cursor 2.
    failing = AsyncMock(side_effect=forwarder._CompactionSnapshotError("boundary not ready"))
    for _ in range(2):
        hook_state = await poll_once(hook_state, failing)
        assert hook_state.event_cursor == 1
        held = forwarder._read_compaction_state(bridge_dir)
        assert held.pending is not None
        assert held.pending.seq == 1
        assert held.pending.seen_at == initial_seen_at
        assert held.last_seq == 1
        assert held.last_precompact_cursor == 1
    assert all(
        call.kwargs["summary_not_before"] == initial_seen_at for call in failing.await_args_list
    )

    # Poll 4: compaction 1's snapshot succeeds; trailing aborted PreCompact -> StopFailure
    # cleans up its pending token and dismisses its spinner.
    ok = _persist_mock()
    hook_state = await poll_once(hook_state, ok)
    assert hook_state.event_cursor == 4
    ok.assert_awaited_once()
    assert ok.await_args is not None
    assert ok.await_args.kwargs["summary_not_before"] == initial_seen_at
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.last_seq == 2
    assert compaction_statuses == ["in_progress", "completed", "in_progress", "failed"]


@pytest.mark.asyncio
async def test_held_standalone_compact_session_start_retries_idempotently_per_cursor(
    tmp_path: Path,
) -> None:
    """
    A held standalone ``SessionStart(source=compact)`` is idempotent per cursor.

    Retrying a held standalone completion hook — including alongside a later
    aborted ``PreCompact`` -> ``StopFailure`` or even if ``pending`` was
    cleared mid-retry — must never mint extra monotonic sequences via
    ``_claim_standalone_completion``. A genuinely new standalone hook at a
    higher cursor must still mint a fresh sequence.
    """
    bridge_dir = tmp_path / "bridge"
    # PreCompact was dropped; only SessionStart(source=compact) arrived at cursor 1.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
    )
    hook_state = forwarder.HookForwardState(event_cursor=0, byte_offset=0)
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    failing = AsyncMock(
        side_effect=httpx.HTTPStatusError("unavailable", request=request, response=response)
    )

    async def poll_once(
        state: forwarder.HookForwardState,
        persist_mock: AsyncMock,
    ) -> forwarder.HookForwardState:
        await forwarder._prescan_precompact_edges(bridge_dir, state)
        with (
            patch.object(forwarder, "_persist_native_compaction_item", persist_mock),
            patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
            patch.object(forwarder, "post_external_session_status", AsyncMock()),
        ):
            return await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_held_standalone",
                bridge_dir=bridge_dir,
                state=state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

    # Poll 1: standalone claim mints seq 1, then fails 503 and holds cursor 0.
    hook_state = await poll_once(hook_state, failing)
    assert hook_state.event_cursor == 0
    after_first = forwarder._read_compaction_state(bridge_dir)
    assert after_first.pending is not None
    assert after_first.pending.seq == 1
    assert after_first.last_seq == 1

    # A subsequent aborted auto-compaction arrives while cursor 1 is still held.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )

    # Poll 2: still failing 503; prescan must not clobber seq 1 and retry must not bump last_seq.
    hook_state = await poll_once(hook_state, failing)
    assert hook_state.event_cursor == 0
    after_second = forwarder._read_compaction_state(bridge_dir)
    assert after_second.pending is not None
    assert after_second.pending.seq == 1
    assert after_second.last_seq == 1

    # Even if pending is cleared while cursor 1 is still held, re-claiming the
    # same cursor reuses seq 1 instead of minting seq 2.
    assert await forwarder._discard_pending_compaction(bridge_dir, 1)
    hook_state = await poll_once(hook_state, failing)
    assert hook_state.event_cursor == 0
    after_reclaim = forwarder._read_compaction_state(bridge_dir)
    assert after_reclaim.pending is not None
    assert after_reclaim.pending.seq == 1
    assert after_reclaim.last_seq == 1

    # Poll 4: persist succeeds; cursor 1 persists seq 1 and cursors 2-3 clean up.
    ok = _persist_mock()
    hook_state = await poll_once(hook_state, ok)
    assert hook_state.event_cursor == 3
    ok.assert_awaited_once()
    after_ok = forwarder._read_compaction_state(bridge_dir)
    assert after_ok.persisted_seqs == (1,)
    assert after_ok.pending is None
    assert after_ok.last_seq == 2

    # Re-claiming the already-persisted standalone hook key is a no-op; a
    # genuinely new standalone hook identity still mints a fresh sequence.
    claimed_key = after_ok.last_standalone_key
    assert claimed_key is not None
    assert await forwarder._claim_standalone_completion(bridge_dir, claim_key=claimed_key) is None
    assert forwarder._read_compaction_state(bridge_dir).last_seq == 2
    fresh_seq = await forwarder._claim_standalone_completion(
        bridge_dir, claim_key="4:999.0:fresh-fingerprint"
    )
    assert fresh_seq == 3
    assert forwarder._read_compaction_state(bridge_dir).last_seq == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reset_mode",
    [
        "reset_transcript_forward_state",
        "validated_hook_state_truncation",
        "ensure_hook_state_reattach",
    ],
)
async def test_standalone_completion_persists_after_hook_cursor_reset(
    tmp_path: Path,
    reset_mode: str,
) -> None:
    """
    A genuine standalone ``SessionStart(source=compact)`` still persists after a hook cursor reset.

    Regression: keying standalone claim idempotency on ``event_cursor <= last_standalone_cursor``
    silently dropped genuine standalone boundaries at cursors ``1..N`` whenever hook state reset
    via ``reset_transcript_forward_state``, ``_validated_hook_state`` truncation, or
    ``_ensure_hook_state(start_at_end=True)``.
    """
    bridge_dir = tmp_path / "bridge"
    # Advance the first standalone completion to event_cursor=3 so post-reset cursor 1 is lower.
    for _ in range(2):
        record_hook_event(bridge_dir, {"hook_event_name": "Stop", "session_id": "claude-1"})
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_standalone_reset"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()

    async def poll_once(
        state: forwarder.HookForwardState,
        persist_mock: AsyncMock,
    ) -> forwarder.HookForwardState:
        with (
            patch.object(forwarder, "_persist_native_compaction_item", persist_mock),
            patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
            patch.object(forwarder, "post_external_session_status", AsyncMock()),
        ):
            return await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_standalone_reset",
                bridge_dir=bridge_dir,
                state=state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

    first_persist = _persist_mock()
    hook_state = await poll_once(hook_state, first_persist)
    assert hook_state.event_cursor == 3
    first_persist.assert_awaited_once()
    after_first = forwarder._read_compaction_state(bridge_dir)
    assert after_first.persisted_seqs == (1,)
    assert after_first.last_standalone_key is not None

    # Reset hook cursor state via each supported reset path.
    if reset_mode == "reset_transcript_forward_state":
        forwarder.reset_transcript_forward_state(bridge_dir)
        (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
        hook_state = await forwarder._ensure_hook_state(
            bridge_dir, start_at_end=False, session_id="conv_standalone_reset"
        )
    elif reset_mode == "validated_hook_state_truncation":
        (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
        hook_state = forwarder._validated_hook_state(
            bridge_dir, hook_state, session_id="conv_standalone_reset"
        )
    else:
        (bridge_dir / forwarder._HOOK_STATE_FILE).unlink()
        hook_state = await forwarder._ensure_hook_state(
            bridge_dir, start_at_end=True, session_id="conv_standalone_reset"
        )
    assert hook_state.event_cursor == 0

    # A new standalone completion lands at event_cursor=1 (< prior cursor 3) and must persist.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
    )
    second_persist = _persist_mock()
    hook_state = await poll_once(hook_state, second_persist)
    assert hook_state.event_cursor == 1
    second_persist.assert_awaited_once()
    after_second = forwarder._read_compaction_state(bridge_dir)
    assert after_second.persisted_seqs == (1, 2)
    assert after_second.pending is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reset_mode",
    [
        "reset_transcript_forward_state",
        "validated_hook_state_truncation",
        "ensure_hook_state_reattach",
    ],
)
async def test_stop_failure_aborts_predating_precompact_after_hook_cursor_reset(
    tmp_path: Path,
    reset_mode: str,
) -> None:
    """
    A ``StopFailure`` after a hook cursor reset still aborts a predating ``PreCompact`` pending.

    Regression: stale ``pending.precompact_cursor`` (e.g. 3) compared against post-reset
    ``record.event_cursor`` (1) short-circuited ``_stop_failure_aborts_pending`` to ``False``,
    and stale ``last_precompact_cursor`` blocked new ``PreCompact`` hooks at lower cursors.
    """
    bridge_dir = tmp_path / "bridge"
    for _ in range(2):
        record_hook_event(bridge_dir, {"hook_event_name": "Stop", "session_id": "claude-1"})
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_precompact_reset"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    async def poll_once(state: forwarder.HookForwardState) -> forwarder.HookForwardState:
        with (
            patch.object(
                forwarder,
                "_post_external_compaction_status",
                AsyncMock(side_effect=record_status),
            ),
            patch.object(forwarder, "post_external_session_status", AsyncMock()),
        ):
            return await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_precompact_reset",
                bridge_dir=bridge_dir,
                state=state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

    hook_state = await poll_once(hook_state)
    assert hook_state.event_cursor == 3
    before_reset = forwarder._read_compaction_state(bridge_dir)
    assert before_reset.pending is not None
    assert before_reset.pending.seq == 1
    assert before_reset.pending.precompact_cursor == 3
    assert before_reset.last_precompact_cursor == 3
    precompact_seen_at = before_reset.pending.seen_at
    assert precompact_seen_at is not None

    # Reset hook cursors while keeping pending.seq, seen_at, and last_seq intact.
    if reset_mode == "reset_transcript_forward_state":
        forwarder.reset_transcript_forward_state(bridge_dir)
        (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
        hook_state = await forwarder._ensure_hook_state(
            bridge_dir, start_at_end=False, session_id="conv_precompact_reset"
        )
    elif reset_mode == "validated_hook_state_truncation":
        (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
        hook_state = forwarder._validated_hook_state(
            bridge_dir, hook_state, session_id="conv_precompact_reset"
        )
    else:
        (bridge_dir / forwarder._HOOK_STATE_FILE).unlink()
        hook_state = await forwarder._ensure_hook_state(
            bridge_dir, start_at_end=True, session_id="conv_precompact_reset"
        )

    after_reset = forwarder._read_compaction_state(bridge_dir)
    assert after_reset.last_precompact_cursor == 0
    assert after_reset.pending is not None
    assert after_reset.pending.seq == 1
    assert after_reset.pending.seen_at == precompact_seen_at
    assert after_reset.pending.precompact_cursor is None
    assert after_reset.last_seq == 1

    # StopFailure arrives at event_cursor=1 (< old precompact_cursor=3) and must abort pending.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await poll_once(hook_state)
    assert hook_state.event_cursor == 1
    assert compaction_statuses == ["in_progress", "failed"]
    after_abort = forwarder._read_compaction_state(bridge_dir)
    assert after_abort.pending is None

    # A new PreCompact at event_cursor=2 (< old last_precompact_cursor=3) must still mint seq 2.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await poll_once(hook_state)
    assert hook_state.event_cursor == 2
    after_new_precompact = forwarder._read_compaction_state(bridge_dir)
    assert after_new_precompact.pending is not None
    assert after_new_precompact.pending.seq == 2
    assert after_new_precompact.last_precompact_cursor == 2


@pytest.mark.asyncio
async def test_unpersisted_pending_followed_by_same_poll_precompact_summary_and_hook_persists_once(
    tmp_path: Path,
) -> None:
    """
    A dangling unpersisted ``pending`` superseded by a same-poll compaction persists once.

    Regression: skipping ``PreCompact`` in ``_prescan_precompact_edges`` while an earlier
    unpersisted ``pending`` (with no ``StopFailure``) existed caused ``_forward_available_items``
    to consume stale seq 1 and arm ``expect_completion_ack``, after which
    ``_forward_available_status_events`` saw the new ``PreCompact``, minted seq 2 (clearing the
    ack), and let ``SessionStart(source=compact)`` persist a duplicate boundary.
    """
    bridge_dir = tmp_path / "bridge"
    # Poll 1: Compaction 1 fires PreCompact (cursor 1) and leaves an unpersisted pending token
    # with no StopFailure (e.g. permanent 4xx exhaustion or user Esc-abort).
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_no_dup"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    with (
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_no_dup",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
    assert hook_state.event_cursor == 1
    dangling = forwarder._read_compaction_state(bridge_dir)
    assert dangling.pending is not None
    assert dangling.pending.seq == 1
    assert dangling.persisted_seqs == ()

    # Poll 2: Compaction 2 arrives with PreCompact(2), isCompactSummary, and SessionStart(compact).
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
    )
    persist = _persist_mock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(bridge_dir, hook_state)
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_no_dup",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("compaction 2 summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert handled is True
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_no_dup",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 3
    persist.assert_awaited_once()
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.pending is None
    assert final.persisted_seqs == (2,)
    assert final.expect_completion_ack is False


@pytest.mark.asyncio
async def test_legacy_standalone_pending_token_not_aborted_by_stop_failure(
    tmp_path: Path,
) -> None:
    """
    A legacy standalone ``pending`` token without ``is_standalone`` survives ``StopFailure``.

    Regression: older ``compaction_forwarder.json`` files persisted standalone tokens as
    ``{"pending": {"seq": 1}}`` (no ``is_standalone``, ``claude_session_id``, ``transcript_path``,
    or ``precompact_cursor``). ``_stop_failure_aborts_pending`` must treat them as standalone,
    matching ``_pending_compaction_seen_at``, and deserialize legacy ``last_standalone_cursor``
    fields without error.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    (bridge_dir / forwarder._COMPACTION_STATE_FILE).write_text(
        json.dumps(
            {
                "last_seq": 1,
                "persisted_seqs": [],
                "last_standalone_cursor": 3,
                "pending": {"seq": 1},
            }
        ),
        encoding="utf-8",
    )
    loaded = forwarder._read_compaction_state(bridge_dir)
    assert loaded.pending is not None
    assert loaded.pending.seq == 1
    assert loaded.pending.is_standalone is False
    assert loaded.pending.claude_session_id is None
    assert loaded.pending.transcript_path is None
    assert loaded.pending.precompact_cursor is None
    assert loaded.last_standalone_key is None

    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = forwarder.HookForwardState(event_cursor=0, byte_offset=0)
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    with (
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_legacy_standalone",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0),
            dedupe=forwarder._ForwardDedupeState(),
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 1
    assert compaction_statuses == []
    after = forwarder._read_compaction_state(bridge_dir)
    assert after.pending is not None
    assert after.pending.seq == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("via_poll_revalidation", [True, False])
async def test_live_hooks_truncation_same_poll_compaction_persists_once(
    tmp_path: Path,
    via_poll_revalidation: bool,
) -> None:
    """
    Live ``hooks.jsonl`` truncation + same-poll compaction persists exactly once.

    Regression: when ``hooks.jsonl`` shrank below an in-memory ``hook_state.byte_offset``,
    prescan and status-forwarding each independently reset compaction hook cursors without
    persisting the rewound hook state, wiping ``last_precompact_cursor`` mid-poll and
    causing ``PreCompact`` + ``SessionStart(source=compact)`` to mint ``seq=2`` and
    persist a duplicate boundary.
    """
    bridge_dir = tmp_path / "bridge"
    for idx in range(10):
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "Stop", "session_id": "claude-1", "turn": idx},
        )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_trunc_once"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    with patch.object(forwarder, "post_external_session_status", AsyncMock()):
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_trunc_once",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
    assert hook_state.event_cursor == 10
    assert hook_state.byte_offset is not None and hook_state.byte_offset > 500

    # Truncate hooks.jsonl to a much smaller file containing one compaction cycle.
    (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
    )
    assert (bridge_dir / "hooks.jsonl").stat().st_size < hook_state.byte_offset

    persist = _persist_mock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        if via_poll_revalidation:
            hook_state = await forwarder._validate_and_persist_hook_state(
                bridge_dir, hook_state, session_id="conv_trunc_once"
            )
            assert hook_state.event_cursor == 0
            assert hook_state.byte_offset == 0
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_trunc_once"
        )
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_trunc_once",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("post-truncation summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert handled is True
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_trunc_once",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert persist.await_count == 1
    assert hook_state.event_cursor == 2
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.last_seq == 1
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.expect_completion_ack is False


@pytest.mark.asyncio
@pytest.mark.parametrize("via_poll_revalidation", [True, False])
async def test_live_hooks_truncation_same_poll_compact_refusal_dismisses_spinner(
    tmp_path: Path,
    via_poll_revalidation: bool,
) -> None:
    """
    Live ``hooks.jsonl`` truncation + same-poll ``/compact`` refusal dismisses spinner.

    Regression: a double compaction-cursor reset during one poll caused ``PreCompact``
    in the status-forward phase to mint ``seq=2`` over the ``seq=1`` captured by
    ``is_compact_noop``, so deferred spinner dismissal missed ``seq=1`` and stranded
    both the loading spinner and ``pending``.
    """
    bridge_dir = tmp_path / "bridge"
    transcript_path = tmp_path / "session.jsonl"
    transcript_path.write_text("", encoding="utf-8")
    for idx in range(10):
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "Stop", "session_id": "claude-1", "turn": idx},
        )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_trunc_refusal"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    with patch.object(forwarder, "post_external_session_status", AsyncMock()):
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_trunc_refusal",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
    assert hook_state.byte_offset is not None and hook_state.byte_offset > 500

    # Truncate hooks.jsonl and record a fresh PreCompact paired with a /compact refusal.
    (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    assert (bridge_dir / "hooks.jsonl").stat().st_size < hook_state.byte_offset

    transcript_path.write_text(
        json.dumps(
            {
                "type": "system",
                "subtype": "local_command",
                "uuid": "compact-refusal-stdout",
                "isMeta": False,
                "content": (
                    "<local-command-stdout>Not enough messages to compact.</local-command-stdout>"
                ),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    transcript_state = forwarder.TranscriptForwardState(
        transcript_path=transcript_path,
        line_cursor=0,
        byte_offset=0,
    )
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    with (
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "_post_external_conversation_item", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        if via_poll_revalidation:
            hook_state = await forwarder._validate_and_persist_hook_state(
                bridge_dir, hook_state, session_id="conv_trunc_refusal"
            )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_trunc_refusal"
        )
        await forwarder._forward_available_items(
            client=AsyncMock(),
            session_id="conv_trunc_refusal",
            bridge_dir=bridge_dir,
            agent_name="claude-native",
            state=transcript_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
        )
        assert dedupe.pending_compaction_dismiss_seq == 1
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_trunc_refusal",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        dismiss_seq = dedupe.pending_compaction_dismiss_seq
        dedupe.pending_compaction_dismiss_seq = None
        assert dismiss_seq is not None
        await forwarder._maybe_dismiss_stranded_compaction_spinner(
            AsyncMock(),
            session_id="conv_trunc_refusal",
            bridge_dir=bridge_dir,
            seq=dismiss_seq,
        )

    assert compaction_statuses == ["in_progress", "failed"]
    assert hook_state.event_cursor == 1
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.pending is None
    assert final.last_seq == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("via_poll_revalidation", [True, False])
async def test_live_hooks_truncation_with_failing_stop_does_not_inflate_last_seq(
    tmp_path: Path,
    via_poll_revalidation: bool,
) -> None:
    """
    Live ``hooks.jsonl`` truncation + ``[Stop (503), PreCompact]`` keeps ``last_seq == 1``.

    Regression: when ``Stop`` failed with HTTP 503 after truncation, ``hook_state`` kept
    its pre-truncation ``byte_offset`` across polls, so every poll re-triggered
    ``_reset_compaction_hook_cursors`` and minted unbounded ``last_seq`` values.
    """
    bridge_dir = tmp_path / "bridge"
    for idx in range(10):
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "Stop", "session_id": "claude-1", "turn": idx},
        )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_trunc_503"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    with patch.object(forwarder, "post_external_session_status", AsyncMock()):
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_trunc_503",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
    assert hook_state.byte_offset is not None and hook_state.byte_offset > 500

    # Truncate hooks.jsonl and append Stop (which will fail 503) followed by PreCompact.
    (bridge_dir / "hooks.jsonl").write_text("", encoding="utf-8")
    record_hook_event(bridge_dir, {"hook_event_name": "Stop", "session_id": "claude-1"})
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    assert (bridge_dir / "hooks.jsonl").stat().st_size < hook_state.byte_offset

    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    failing_status = AsyncMock(
        side_effect=httpx.HTTPStatusError("unavailable", request=request, response=response)
    )
    with (
        patch.object(forwarder, "post_external_session_status", failing_status),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
    ):
        for _ in range(4):
            if via_poll_revalidation:
                hook_state = await forwarder._validate_and_persist_hook_state(
                    bridge_dir, hook_state, session_id="conv_trunc_503"
                )
            await forwarder._prescan_precompact_edges(
                bridge_dir, hook_state, session_id="conv_trunc_503"
            )
            hook_state = await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_trunc_503",
                bridge_dir=bridge_dir,
                state=hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )
            assert hook_state.event_cursor == 0
            assert hook_state.byte_offset == 0
            compaction_state = forwarder._read_compaction_state(bridge_dir)
            assert compaction_state.last_seq == 1
            assert compaction_state.pending is not None
            assert compaction_state.pending.seq == 1

    # Once Stop recovers, the cursor advances cleanly without minting a second seq.
    with (
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
    ):
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_trunc_503",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
    assert hook_state.event_cursor == 2
    recovered = forwarder._read_compaction_state(bridge_dir)
    assert recovered.last_seq == 1
    assert recovered.pending is not None
    assert recovered.pending.seq == 1


@pytest.mark.asyncio
async def test_post_compaction_stop_failure_does_not_drop_retrying_summary_compaction(
    tmp_path: Path,
) -> None:
    """
    A post-compaction ``StopFailure`` must not discard a retrying ``isCompactSummary`` token.

    Regression: when compaction succeeded (``isCompactSummary`` observed, flaky
    ``SessionStart(source=compact)`` missed) and snapshot/HTTP persistence held ``pending``
    for retry, a subsequent resumed-turn ``StopFailure(rate_limit)`` discarded ``pending``
    and cleared ``compaction-snapshot:{seq}``, permanently dropping the boundary.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_summary_retry_sf"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    with (
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: PreCompact mints pending seq 1.
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_summary_retry_sf",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1
        assert compaction_statuses == ["in_progress"]
        before_summary = forwarder._read_compaction_state(bridge_dir)
        assert before_summary.pending is not None
        assert before_summary.pending.summary_observed is False

        # Poll 2: isCompactSummary arrives (flaky SessionStart(compact) missed),
        # but snapshot read fails and holds transcript cursor for retry.
        persist = AsyncMock(
            side_effect=[
                forwarder._CompactionSnapshotError("boundary not ready"),
                None,
            ]
        )
        with patch.object(forwarder, "_persist_native_compaction_item", persist):
            first_attempt = await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_summary_retry_sf",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("completed compaction summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
        assert first_attempt is False
        observed = forwarder._read_compaction_state(bridge_dir)
        assert observed.pending is not None
        assert observed.pending.seq == 1
        assert observed.pending.summary_observed is True
        assert "compaction-snapshot:1" in tracker._entries
        assert tracker._entries["compaction-snapshot:1"].attempts == 1

        # Resumed post-compaction turn fails with StopFailure(rate_limit).
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "rate_limit"},
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_summary_retry_sf",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 2
        # StopFailure must NOT post compaction failed, discard pending, or clear snapshot retry.
        assert compaction_statuses == ["in_progress"]
        after_stop_failure = forwarder._read_compaction_state(bridge_dir)
        assert after_stop_failure.pending is not None
        assert after_stop_failure.pending.seq == 1
        assert after_stop_failure.pending.summary_observed is True
        assert "compaction-snapshot:1" in tracker._entries
        assert tracker._entries["compaction-snapshot:1"].attempts == 1

        # Poll 3: retry succeeds and persists compaction 1 cleanly.
        with patch.object(forwarder, "_persist_native_compaction_item", persist):
            retry_attempt = await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_summary_retry_sf",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("completed compaction summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
        assert retry_attempt is True
        assert persist.await_count == 2
        final = forwarder._read_compaction_state(bridge_dir)
        assert final.pending is None
        assert final.persisted_seqs == (1,)


@pytest.mark.asyncio
async def test_prescan_does_not_attribute_later_stop_failure_to_earlier_precompact(
    tmp_path: Path,
) -> None:
    """
    Same-poll ``[PreCompact(1), PreCompact(2), StopFailure(3)]`` preserves compaction 1.

    Regression: ``_prescan_precompact_edges`` scanned all later records for any
    ``StopFailure`` without stopping at an intervening ``PreCompact``, falsely marking
    ``PreCompact(1)`` as aborted by compaction 2's ``StopFailure(3)`` and dropping
    compaction 1's ``isCompactSummary``.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_two_precompacts"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = _persist_mock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_two_precompacts"
        )
        after_prescan = forwarder._read_compaction_state(bridge_dir)
        assert after_prescan.pending is not None
        assert after_prescan.pending.seq == 1
        assert after_prescan.pending.precompact_cursor == 1
        assert after_prescan.last_precompact_cursor == 1

        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_two_precompacts",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("compaction 1 summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert handled is True
        persist.assert_awaited_once()
        assert persist.await_args is not None
        assert persist.await_args.kwargs["summary_override"] == "compaction 1 summary"

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_two_precompacts",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 3
    assert compaction_statuses == ["in_progress", "in_progress", "failed"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.last_seq == 2


@pytest.mark.asyncio
async def test_same_poll_precompact_summary_and_stop_failure_persists_boundary(
    tmp_path: Path,
) -> None:
    """
    Same-poll ``PreCompact`` + ``isCompactSummary`` + ``StopFailure`` persists the boundary.

    Regression: when ``SessionStart(source=compact)`` is missing and a resumed turn's
    ``StopFailure(rate_limit)`` lands in the same hook batch as ``PreCompact``,
    ``_prescan_precompact_edges`` must not discard the compaction before
    ``_handle_compact_summary_item`` runs; the transcript summary proves compaction
    succeeded, persists seq 1, and prevents a bogus ``failed`` compaction status.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "rate_limit"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_same_poll_sf"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = _persist_mock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_same_poll_sf"
        )
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_same_poll_sf",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("same-poll compacted summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert handled is True
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_same_poll_sf",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 2
    persist.assert_awaited_once()
    assert persist.await_args is not None
    assert persist.await_args.kwargs["summary_override"] == "same-poll compacted summary"
    assert compaction_statuses == ["in_progress"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.last_seq == 1
    assert final.expect_completion_ack is True
    assert final.expect_completion_ack_seq == 1

    # A trailing SessionStart(source=compact) on the next poll is absorbed cleanly.
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_same_poll_sf",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
    assert hook_state.event_cursor == 3
    persist.assert_awaited_once()
    after_ack = forwarder._read_compaction_state(bridge_dir)
    assert after_ack.persisted_seqs == (1,)
    assert after_ack.last_seq == 1
    assert after_ack.pending is None
    assert after_ack.expect_completion_ack is False


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_kind", ["http_503", "snapshot_error"])
async def test_same_poll_precompact_summary_retry_and_stop_failure_recovers(
    tmp_path: Path,
    failure_kind: str,
) -> None:
    """
    Same-poll ``StopFailure`` must not abort a retrying ``isCompactSummary`` compaction.

    When ``PreCompact``, ``isCompactSummary``, and a subsequent ``StopFailure(rate_limit)``
    all land in one poll and boundary persistence transiently fails (HTTP 503 or snapshot
    not ready), ``summary_observed`` protects the pending token through the hook phase so
    the retry on the next poll persists seq 1 cleanly.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "rate_limit"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_same_poll_retry_sf"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    if failure_kind == "http_503":
        request = httpx.Request("POST", "http://test/events")
        response = httpx.Response(503, request=request)
        first_error: Exception = httpx.HTTPStatusError(
            "unavailable", request=request, response=response
        )
    else:
        first_error = forwarder._CompactionSnapshotError("boundary not ready")

    persist = AsyncMock(side_effect=[first_error, None])
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: summary promotes the deferred PreCompact, fails transiently, and
        # sets summary_observed=True before StopFailure runs in the same poll.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_same_poll_retry_sf"
        )
        first_attempt = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_same_poll_retry_sf",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("retrying same-poll summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert first_attempt is False
        observed = forwarder._read_compaction_state(bridge_dir)
        assert observed.pending is not None
        assert observed.pending.seq == 1
        assert observed.pending.summary_observed is True

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_same_poll_retry_sf",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 2
        assert compaction_statuses == ["in_progress"]
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.seq == 1
        assert after_hooks.pending.summary_observed is True
        if failure_kind == "snapshot_error":
            assert "compaction-snapshot:1" in tracker._entries
            assert tracker._entries["compaction-snapshot:1"].attempts == 1

        # Poll 2: retry succeeds and persists seq 1 cleanly.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_same_poll_retry_sf"
        )
        retry_attempt = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_same_poll_retry_sf",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("retrying same-poll summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )

    assert retry_attempt is True
    assert persist.await_count == 2
    assert compaction_statuses == ["in_progress"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.last_seq == 1


@pytest.mark.asyncio
async def test_same_poll_succeeded_compaction_followed_by_aborted_compaction_both_reconcile(
    tmp_path: Path,
) -> None:
    """
    Same-poll ``[PreCompact(1), StopFailure(2), PreCompact(3), StopFailure(4)]``
    with only ``isCompactSummary(1)`` persists compaction 1 and aborts compaction 3.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "rate_limit"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_two_cycles_sf"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = _persist_mock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_two_cycles_sf"
        )
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_two_cycles_sf",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("compaction 1 summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert handled is True
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_two_cycles_sf",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 4
    persist.assert_awaited_once()
    assert persist.await_args is not None
    assert persist.await_args.kwargs["summary_override"] == "compaction 1 summary"
    assert compaction_statuses == ["in_progress", "in_progress", "failed"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.last_seq == 2


@pytest.mark.asyncio
async def test_same_poll_precompact_and_stop_failure_without_summary_aborts_cleanly(
    tmp_path: Path,
) -> None:
    """
    Genuine ``PreCompact`` + ``StopFailure(invalid_request)`` with no summary aborts cleanly.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_same_poll_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    with (
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_same_poll_abort"
        )
        after_prescan = forwarder._read_compaction_state(bridge_dir)
        assert after_prescan.pending is None
        assert after_prescan.last_seq == 0

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_same_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 2
    assert compaction_statuses == ["in_progress", "failed"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.pending is None
    assert final.persisted_seqs == ()
    assert final.last_seq == 1

    # No stale deferred PreCompact survives to match a later historical summary.
    persist = _persist_mock()
    with patch.object(forwarder, "_persist_native_compaction_item", persist):
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_same_poll_abort",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("stale historical summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
    assert handled is True
    persist.assert_not_awaited()
    assert forwarder._read_compaction_state(bridge_dir).persisted_seqs == ()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_kind", ["http_503", "snapshot_error"])
async def test_same_poll_retrying_summary_followed_by_aborted_compaction_recovers(
    tmp_path: Path,
    failure_kind: str,
) -> None:
    """
    A subsequent aborted ``PreCompact`` -> ``StopFailure`` must not destroy a retrying boundary.

    Regression: in a same-poll batch ``[PreCompact(1), StopFailure(2, rate_limit),
    PreCompact(3), StopFailure(4, invalid_request)]`` where ``isCompactSummary(1)``
    fails transiently (HTTP 503 or ``_CompactionSnapshotError``), ``PreCompact(3)``
    overwrote compaction 1's retrying ``summary_observed=True`` pending token and
    ``StopFailure(4)`` cleared ``pending``, causing the retry to drop compaction 1.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "rate_limit"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_retry_then_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    if failure_kind == "http_503":
        request = httpx.Request("POST", "http://test/events")
        response = httpx.Response(503, request=request)
        first_error: Exception = httpx.HTTPStatusError(
            "unavailable", request=request, response=response
        )
    else:
        first_error = forwarder._CompactionSnapshotError("boundary not ready")

    persist = AsyncMock(side_effect=[first_error, None])
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: isCompactSummary(1) promotes PreCompact(1) and fails transiently;
        # hook phase sees StopFailure(2), PreCompact(3), StopFailure(4).
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_retry_then_abort"
        )
        first_attempt = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_retry_then_abort",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("retrying compaction 1 summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert first_attempt is False
        observed = forwarder._read_compaction_state(bridge_dir)
        assert observed.pending is not None
        assert observed.pending.seq == 1
        assert observed.pending.summary_observed is True
        assert observed.pending.precompact_cursor == 1

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_retry_then_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 4
        assert compaction_statuses == ["in_progress", "in_progress", "failed"]
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.seq == 1
        assert after_hooks.pending.summary_observed is True
        assert after_hooks.pending.precompact_cursor == 1
        assert after_hooks.last_precompact_cursor == 3
        if failure_kind == "snapshot_error":
            assert "compaction-snapshot:1" in tracker._entries
            assert tracker._entries["compaction-snapshot:1"].attempts == 1

        # Poll 2: retry of isCompactSummary(1) persists seq 1 cleanly.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_retry_then_abort"
        )
        retry_attempt = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_retry_then_abort",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("retrying compaction 1 summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert retry_attempt is True
        assert persist.await_count == 2
        recovered = forwarder._read_compaction_state(bridge_dir)
        assert recovered.persisted_seqs == (1,)
        assert recovered.pending is None
        assert recovered.expect_completion_ack is True
        assert recovered.expect_completion_ack_seq == 1

        # Poll 3: a delayed SessionStart(source=compact) acknowledging compaction 1 is absorbed.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_retry_then_abort"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_retry_then_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 5
    assert persist.await_count == 2
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.expect_completion_ack is False


@pytest.mark.asyncio
async def test_retrying_summary_with_subsequent_real_precompact_persists_both(
    tmp_path: Path,
) -> None:
    """
    A non-aborted ``PreCompact`` arriving while compaction 1 is retrying queues cleanly.

    Compaction 1's retry persists ``seq 1`` and promotes the queued second compaction so
    its ``isCompactSummary`` persists ``seq 2`` without losing either boundary.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_retry_then_real"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: PreCompact(1) + isCompactSummary(1) fails transiently.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_retry_then_real"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_retry_then_real",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_retry_then_real",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        # Poll 2: A real second PreCompact(2) arrives while compaction 1 is still retrying.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_retry_then_real"
        )
        mid = forwarder._read_compaction_state(bridge_dir)
        assert mid.pending is not None
        assert mid.pending.seq == 1
        assert mid.pending.summary_observed is True

        # Retry of compaction 1 persists seq 1 and promotes compaction 2's queued token.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_retry_then_real",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        after_first = forwarder._read_compaction_state(bridge_dir)
        assert after_first.persisted_seqs == (1,)
        assert after_first.pending is not None
        assert after_first.pending.seq == 2

        # Compaction 2's summary consumes seq 2 and persists it.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_retry_then_real",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_retry_then_real",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 2
    assert persist.await_count == 3
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.last_seq == 2


@pytest.mark.asyncio
async def test_delayed_compact_session_start_after_intervening_abort_does_not_mint_extra_boundary(
    tmp_path: Path,
) -> None:
    """
    Delayed ``SessionStart(source=compact)`` after an intervening abort is absorbed.

    Regression: in ``[PreCompact(1), isCompactSummary(1) -> persisted seq 1,
    StopFailure(2, rate_limit), PreCompact(3), StopFailure(4, invalid_request)]``,
    ``PreCompact(3)`` cleared ``expect_completion_ack`` for compaction 1 and
    ``StopFailure(4)`` cleared ``pending``, causing a later delayed
    ``SessionStart(source=compact)`` for compaction 1 to mint a duplicate ``seq 3``
    via ``_claim_standalone_completion``.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "rate_limit"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_delayed_ack_after_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = _persist_mock()
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: compaction 1 persists via summary; compaction 3 starts and aborts.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_delayed_ack_after_abort"
        )
        handled = await forwarder._handle_compact_summary_item(
            AsyncMock(),
            session_id="conv_delayed_ack_after_abort",
            bridge_dir=bridge_dir,
            item=_compact_summary_item("compaction 1 summary"),
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
        )
        assert handled is True
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_delayed_ack_after_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 4
        assert compaction_statuses == ["in_progress", "in_progress", "failed"]
        after_abort = forwarder._read_compaction_state(bridge_dir)
        assert after_abort.persisted_seqs == (1,)
        assert after_abort.pending is None
        assert after_abort.last_seq == 2
        assert after_abort.expect_completion_ack is True
        assert after_abort.expect_completion_ack_seq == 1

        # Poll 2: delayed SessionStart(source=compact) acknowledging compaction 1 arrives.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_delayed_ack_after_abort"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_delayed_ack_after_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 5
    assert persist.await_count == 1
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1,)
    assert final.pending is None
    assert final.last_seq == 2
    assert final.expect_completion_ack is False
    assert final.expect_completion_ack_seq == 0


@pytest.mark.asyncio
async def test_retrying_summary_with_queued_real_precompact_survives_third_aborted_compaction(
    tmp_path: Path,
) -> None:
    """
    A third aborted compaction must not destroy a queued real ``PreCompact``.

    Regression: while compaction 1 is retrying (HTTP 503), a real ``PreCompact(2)``
    queues behind it, then ``PreCompact(3)`` + ``StopFailure(4, invalid_request)``
    arrives and aborts compaction 3. With a single-slot ``queued_precompact``,
    ``PreCompact(3)`` overwrote ``PreCompact(2)`` and ``StopFailure(4)`` cleared the
    slot, dropping compaction 2's summary when it ran after compaction 1 recovered.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_retry_queued_then_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: PreCompact(1) + isCompactSummary(1) fails with HTTP 503.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_retry_queued_then_abort"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_retry_queued_then_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_retry_queued_then_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        # Poll 2: Real PreCompact(2) + aborted PreCompact(3) + StopFailure(4) arrive
        # while compaction 1 remains retrying.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_retry_queued_then_abort"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_retry_queued_then_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 4
        assert compaction_statuses == ["in_progress", "in_progress", "in_progress", "failed"]
        mid = forwarder._read_compaction_state(bridge_dir)
        assert mid.pending is not None
        assert mid.pending.seq == 1
        assert mid.pending.summary_observed is True

        # Poll 3: Retry summary 1 successfully, then process summary 2.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_retry_queued_then_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_retry_queued_then_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 3
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.queued_precompacts == ()


@pytest.mark.asyncio
async def test_promoted_queued_precompact_survives_same_poll_deferred_abort(
    tmp_path: Path,
) -> None:
    """
    A queued ``PreCompact`` promoted before hook forwarding survives a same-poll abort.

    Reproduces the live-loop ordering where compaction 1 retries and promotes
    queued ``PreCompact(2)`` into ``pending`` between ``_prescan_precompact_edges``
    and ``_forward_available_status_events``, after which hook forwarding
    processes deferred ``PreCompact(3)`` and ``StopFailure(4, invalid_request)``.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_promoted_same_poll_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Step 1: Compaction 1 fails transiently with HTTP 503.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_promoted_same_poll_abort"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_promoted_same_poll_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_promoted_same_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        # Step 2-3: PreCompact(2), PreCompact(3), and StopFailure(4) arrive;
        # prescan queues token 2 and defers token 3.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_promoted_same_poll_abort"
        )
        after_prescan = forwarder._read_compaction_state(bridge_dir)
        assert after_prescan.pending is not None
        assert after_prescan.pending.seq == 1
        assert [entry.seq for entry in after_prescan.queued_precompacts] == [2]
        assert [entry.event_cursor for entry in after_prescan.deferred_precompacts] == [3]

        # Step 4: Summary 1 retries successfully BEFORE hook forwarding, promoting token 2.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_promoted_same_poll_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        after_retry = forwarder._read_compaction_state(bridge_dir)
        assert after_retry.persisted_seqs == (1,)
        assert after_retry.pending is not None
        assert after_retry.pending.seq == 2
        assert after_retry.pending.summary_observed is False

        # Step 5: Hook forwarding processes PreCompact(2), deferred PreCompact(3), StopFailure(4).
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_promoted_same_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 4
        assert compaction_statuses == ["in_progress", "in_progress", "in_progress", "failed"]
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.seq == 2
        assert after_hooks.pending.precompact_cursor == 2
        assert after_hooks.queued_precompacts == ()

        # Step 6: Summary 2 arrives and persists seq 2.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_promoted_same_poll_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 3
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.queued_precompacts == ()


@pytest.mark.asyncio
async def test_promoted_queued_precompact_survives_split_poll_abort(
    tmp_path: Path,
) -> None:
    """
    A promoted ``PreCompact(2)`` survives when ``PreCompact(3)`` and ``StopFailure(4)``
    land in separate polls before summary 2 arrives.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_promoted_split_poll_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: Compaction 1 fails transiently with HTTP 503.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_promoted_split_poll_abort"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_promoted_split_poll_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_promoted_split_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        # Poll 2: PreCompact(2) queues; summary 1 retries and promotes token 2 into pending.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_promoted_split_poll_abort"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_promoted_split_poll_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_promoted_split_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 2
        after_poll2 = forwarder._read_compaction_state(bridge_dir)
        assert after_poll2.pending is not None
        assert after_poll2.pending.seq == 2

        # Poll 3: PreCompact(3) arrives without StopFailure yet.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_promoted_split_poll_abort"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_promoted_split_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3

        # Poll 4: StopFailure(4) aborts PreCompact(3) and restores token 2.
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_promoted_split_poll_abort"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_promoted_split_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 4
        assert compaction_statuses == ["in_progress", "in_progress", "in_progress", "failed"]
        after_abort = forwarder._read_compaction_state(bridge_dir)
        assert after_abort.pending is not None
        assert after_abort.pending.seq == 2
        assert after_abort.pending.precompact_cursor == 2

        # Poll 5: Summary 2 arrives and persists seq 2.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_promoted_split_poll_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 3
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.queued_precompacts == ()


@pytest.mark.asyncio
async def test_compaction_state_legacy_deserialization_and_cursor_reset_for_queues(
    tmp_path: Path,
) -> None:
    """
    Legacy single-slot disk fields deserialize into FIFO queues, cursor resets
    clear all queued cursors, and deferred promotion preserves open ack queues.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    (bridge_dir / forwarder._COMPACTION_STATE_FILE).write_text(
        json.dumps(
            {
                "last_seq": 3,
                "persisted_seqs": [1],
                "last_precompact_cursor": 4,
                "expect_completion_ack": True,
                "expect_completion_ack_seq": 1,
                "pending": {
                    "seq": 2,
                    "claude_session_id": "claude-1",
                    "precompact_cursor": 2,
                    "summary_observed": True,
                },
                "queued_precompact": {
                    "seq": 3,
                    "claude_session_id": "claude-1",
                    "precompact_cursor": 3,
                },
            }
        ),
        encoding="utf-8",
    )

    loaded = forwarder._read_compaction_state(bridge_dir)
    assert loaded.expect_completion_ack is True
    assert loaded.expect_completion_ack_seq == 1
    assert loaded.expect_completion_ack_seqs == (1,)
    assert len(loaded.queued_precompacts) == 1
    assert loaded.queued_precompacts[0].seq == 3
    assert loaded.queued_precompacts[0].precompact_cursor == 3

    # Queue another PreCompact while pending is retrying, then reset hook cursors.
    await forwarder._note_precompact(
        bridge_dir,
        claude_session_id="claude-1",
        transcript_path=None,
        event_cursor=5,
    )
    forwarder._reset_compaction_hook_cursors(bridge_dir)
    after_reset = forwarder._read_compaction_state(bridge_dir)
    assert after_reset.last_precompact_cursor == 0
    assert after_reset.pending is not None and after_reset.pending.precompact_cursor is None
    assert [entry.seq for entry in after_reset.queued_precompacts] == [3, 4]
    assert all(entry.precompact_cursor is None for entry in after_reset.queued_precompacts)

    # Promoting a deferred PreCompact preserves prior unacknowledged completion acks.
    forwarder._write_compaction_state(
        bridge_dir,
        forwarder.CompactionForwardState(
            pending=None,
            last_seq=2,
            persisted_seqs=(1, 2),
            expect_completion_ack_seqs=(1, 2),
            deferred_precompacts=(
                forwarder._DeferredPreCompact(
                    event_cursor=10,
                    claude_session_id="claude-1",
                ),
            ),
        ),
    )
    promoted = await forwarder._promote_deferred_precompact(bridge_dir)
    assert promoted == 3
    after_promote = forwarder._read_compaction_state(bridge_dir)
    assert after_promote.expect_completion_ack_seqs == (1, 2)
    assert after_promote.expect_completion_ack is True
    assert after_promote.expect_completion_ack_seq == 1


@pytest.mark.asyncio
async def test_two_delayed_completion_hooks_both_absorbed_and_third_standalone_persists(
    tmp_path: Path,
) -> None:
    """
    Two delayed ``SessionStart(source=compact)`` hooks after two persisted compactions
    are both absorbed, while a third genuine standalone hook still persists ``seq 3``.

    Regression: a single-slot ``expect_completion_ack`` window let compaction 2
    overwrite compaction 1's window, so only the first delayed completion hook was
    absorbed and the second minted a duplicate ``seq 3``.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_two_delayed_acks"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
            None,
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: PreCompact(1) + isCompactSummary(1) fails transiently with HTTP 503.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_two_delayed_acks"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_two_delayed_acks",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_two_delayed_acks",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        # Poll 2: PreCompact(2) arrives; compaction 1 retries and persists seq 1,
        # then compaction 2 persists seq 2 before either completion hook arrives.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_two_delayed_acks"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_two_delayed_acks",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_two_delayed_acks",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_two_delayed_acks",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 2
        assert persist.await_count == 3
        before_acks = forwarder._read_compaction_state(bridge_dir)
        assert before_acks.persisted_seqs == (1, 2)
        assert before_acks.pending is None

        # Poll 3: Two delayed SessionStart(source=compact) hooks arrive; both are absorbed.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_two_delayed_acks"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_two_delayed_acks",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 4
        assert persist.await_count == 3
        after_two_acks = forwarder._read_compaction_state(bridge_dir)
        assert after_two_acks.persisted_seqs == (1, 2)
        assert after_two_acks.pending is None
        assert after_two_acks.expect_completion_ack is False
        assert after_two_acks.expect_completion_ack_seq == 0

        # Poll 4: A third genuine standalone SessionStart(source=compact) still mints seq 3.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_two_delayed_acks"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_two_delayed_acks",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert hook_state.event_cursor == 5
    assert persist.await_count == 4
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2, 3)
    assert final.pending is None
    assert final.expect_completion_ack is False
    assert final.expect_completion_ack_seq == 0


@pytest.mark.asyncio
async def test_promoted_queued_precompact_survives_same_poll_abort_followed_by_later_precompact(
    tmp_path: Path,
) -> None:
    """
    A later ``PreCompact(5)`` in the same batch must not prune deferred
    ``PreCompact(3) -> StopFailure(4)`` and let ``StopFailure(4)`` abort
    promoted ``PreCompact(2)``.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_deferred_later_precompact"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
            None,
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Step 1: Compaction 1 fails transiently with HTTP 503.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_later_precompact"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_later_precompact",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_later_precompact",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        # Step 2-3: One batch arrives with PreCompact(2) -> PreCompact(3) ->
        # StopFailure(4, invalid_request) -> PreCompact(5); prescan runs.
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(
            bridge_dir,
            {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_later_precompact"
        )
        after_prescan = forwarder._read_compaction_state(bridge_dir)
        assert [entry.precompact_cursor for entry in after_prescan.queued_precompacts] == [2, 5]
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_prescan.deferred_precompacts
        ] == [(3, 4)]

        # Step 4: Summary 1 retries successfully BEFORE hook forwarding, promoting token 2.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_later_precompact",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

        # Step 5: Hook forwarding processes the full batch.
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_later_precompact",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 5
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_hooks.queued_precompacts] == [5]
        assert after_hooks.deferred_precompacts == ()

        # Step 6: Summary 2 arrives -> persists seq 2, promotes token 5.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_later_precompact",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

        # Step 7: Summary 3 arrives -> persists seq 3.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_later_precompact",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 3 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 4
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2, 3)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()

    assert compaction_statuses == [
        "in_progress",
        "in_progress",
        "in_progress",
        "failed",
        "in_progress",
    ]


@pytest.mark.asyncio
async def test_deferred_precompact_stop_failure_cursor_roundtrip_and_retry_survival(
    tmp_path: Path,
) -> None:
    """
    Deferred ``stop_failure_cursor`` survives disk roundtrip (with legacy
    deserialization compatibility) and mid-batch ``StopFailure`` retry across polls.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    # Legacy entry without stop_failure_cursor + modern entry with stop_failure_cursor.
    (bridge_dir / forwarder._COMPACTION_STATE_FILE).write_text(
        json.dumps(
            {
                "last_seq": 3,
                "persisted_seqs": [1],
                "last_precompact_cursor": 5,
                "pending": {
                    "seq": 2,
                    "claude_session_id": "claude-1",
                    "precompact_cursor": 2,
                },
                "queued_precompacts": [
                    {
                        "seq": 3,
                        "claude_session_id": "claude-1",
                        "precompact_cursor": 5,
                    }
                ],
                "deferred_precompacts": [
                    {"event_cursor": 3, "claude_session_id": "claude-1"},
                    {
                        "event_cursor": 6,
                        "claude_session_id": "claude-1",
                        "stop_failure_cursor": 7,
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    loaded = forwarder._read_compaction_state(bridge_dir)
    assert [
        (entry.event_cursor, entry.stop_failure_cursor) for entry in loaded.deferred_precompacts
    ] == [
        (3, None),
        (6, 7),
    ]

    # Re-prescanning while hook cursor has advanced past PreCompact(3) (cursor 3)
    # but stalled before StopFailure(4) must keep (3, 4) intact until StopFailure(4) runs.
    retry_bridge = tmp_path / "retry_bridge"
    record_hook_event(retry_bridge, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        retry_bridge, start_at_end=False, session_id="conv_deferred_retry_stall"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
            None,
        ]
    )
    status_post = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("transient", request=request, response=response),
            None,
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", status_post),
    ):
        await forwarder._prescan_precompact_edges(
            retry_bridge, hook_state, session_id="conv_deferred_retry_stall"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_retry_stall",
                bridge_dir=retry_bridge,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_retry_stall",
            bridge_dir=retry_bridge,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

        record_hook_event(
            retry_bridge, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
        )
        record_hook_event(
            retry_bridge, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
        )
        record_hook_event(
            retry_bridge,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(
            retry_bridge, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
        )

        await forwarder._prescan_precompact_edges(
            retry_bridge, hook_state, session_id="conv_deferred_retry_stall"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_retry_stall",
                bridge_dir=retry_bridge,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        # Poll 1 stalls on StopFailure(4) after advancing past PreCompact(3).
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_retry_stall",
            bridge_dir=retry_bridge,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3

        # Poll 2 prescans [StopFailure(4), PreCompact(5)]; must preserve deferred (3, 4).
        await forwarder._prescan_precompact_edges(
            retry_bridge, hook_state, session_id="conv_deferred_retry_stall"
        )
        before_retry_hooks = forwarder._read_compaction_state(retry_bridge)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in before_retry_hooks.deferred_precompacts
        ] == [(3, 4)]

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_retry_stall",
            bridge_dir=retry_bridge,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 5
        after_hooks = forwarder._read_compaction_state(retry_bridge)
        assert after_hooks.pending is not None
        assert after_hooks.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_hooks.queued_precompacts] == [5]
        assert after_hooks.deferred_precompacts == ()

        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_retry_stall",
                bridge_dir=retry_bridge,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_retry_stall",
                bridge_dir=retry_bridge,
                item=_compact_summary_item("compaction 3 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 4
    final = forwarder._read_compaction_state(retry_bridge)
    assert final.persisted_seqs == (1, 2, 3)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()


@pytest.mark.asyncio
async def test_interrupted_stop_failure_spinner_dismissal_preserves_deferred_precompact(
    tmp_path: Path,
) -> None:
    """
    Interrupting ``StopFailure(4)`` during spinner dismissal or before hook-cursor
    persistence must preserve deferred ``(3, 4)`` so replay does not abort token 2.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_interrupted_stop_failure"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
            None,
        ]
    )
    status_post = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("transient", request=request, response=response),
            None,
            None,
            None,
        ]
    )
    dismiss_calls = 0

    async def compaction_status_post(_client: Any, *, session_id: str, status: str) -> None:
        nonlocal dismiss_calls
        if status == "failed":
            dismiss_calls += 1
            if dismiss_calls == 1:
                raise asyncio.CancelledError

    real_write_hook_state = forwarder._write_hook_state_async
    cursor4_write_calls = 0

    async def interrupting_write_hook_state(
        write_bridge_dir: Path,
        state: forwarder.HookForwardState,
        **kwargs: Any,
    ) -> None:
        nonlocal cursor4_write_calls
        if state.event_cursor == 4:
            cursor4_write_calls += 1
            if cursor4_write_calls == 1:
                raise asyncio.CancelledError
        await real_write_hook_state(write_bridge_dir, state, **kwargs)

    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=compaction_status_post),
        ),
        patch.object(forwarder, "post_external_session_status", status_post),
        patch.object(
            forwarder,
            "_write_hook_state_async",
            AsyncMock(side_effect=interrupting_write_hook_state),
        ),
    ):
        # Poll 1: PreCompact(1) + summary 1 fails transiently.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_interrupted_stop_failure"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_interrupted_stop_failure",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_interrupted_stop_failure",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        # Stall at hook cursor 3 with deferred (3, 4), pending=2, queued=[5].
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})

        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_interrupted_stop_failure"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_interrupted_stop_failure",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_interrupted_stop_failure",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3

        # Retry 1: CancelledError during spinner dismissal on StopFailure(4).
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_interrupted_stop_failure"
        )
        with pytest.raises(asyncio.CancelledError):
            await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_interrupted_stop_failure",
                bridge_dir=bridge_dir,
                state=hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 3
        after_dismiss_cancel = forwarder._read_compaction_state(bridge_dir)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_dismiss_cancel.deferred_precompacts
        ] == [(3, 4)]
        assert after_dismiss_cancel.pending is not None
        assert after_dismiss_cancel.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_dismiss_cancel.queued_precompacts] == [
            5
        ]

        # Retry 2: Spinner dismissal succeeds, then CancelledError hits before cursor 4 persists.
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_interrupted_stop_failure"
        )
        with pytest.raises(asyncio.CancelledError):
            await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_interrupted_stop_failure",
                bridge_dir=bridge_dir,
                state=reloaded_hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 3
        after_write_cancel = forwarder._read_compaction_state(bridge_dir)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_write_cancel.deferred_precompacts
        ] == [(3, 4)]

        # Retry 3: Prescan and replay complete cleanly without aborting token 2.
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_interrupted_stop_failure"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_interrupted_stop_failure",
            bridge_dir=bridge_dir,
            state=reloaded_hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 5
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_hooks.queued_precompacts] == [5]
        assert after_hooks.deferred_precompacts == ()

        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_interrupted_stop_failure",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_interrupted_stop_failure",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 3 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 4
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2, 3)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()


@pytest.mark.asyncio
async def test_deferred_precompact_cap_overflow_keeps_earliest_entry_and_preserves_pending(
    tmp_path: Path,
) -> None:
    """
    Appending more than ``_MAX_DEFERRED_PRECOMPACTS`` newer ``PreCompact -> StopFailure``
    pairs while stalled at cursor 3 must retain earliest deferred ``(3, 4)`` so
    replaying ``StopFailure(4)`` does not abort token 2 or token 5.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_deferred_cap_overflow"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
            None,
        ]
    )
    status_post = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("transient", request=request, response=response),
            *([None] * 20),
        ]
    )
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", status_post),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_cap_overflow"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_cap_overflow",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_cap_overflow",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})

        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_cap_overflow"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_cap_overflow",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        # Stall at hook cursor 3 with deferred (3, 4), pending=2, queued=[5].
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_cap_overflow",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3

        # Append 16 additional PreCompact -> StopFailure pairs ((6, 7)..(36, 37)).
        for _ in range(forwarder._MAX_DEFERRED_PRECOMPACTS):
            record_hook_event(
                bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
            )
            record_hook_event(
                bridge_dir,
                {
                    "hook_event_name": "StopFailure",
                    "session_id": "claude-1",
                    "error": "invalid_request",
                },
            )

        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_cap_overflow"
        )
        after_prescan = forwarder._read_compaction_state(bridge_dir)
        expected_deferred = [(3, 4)] + [
            (6 + 2 * idx, 7 + 2 * idx) for idx in range(forwarder._MAX_DEFERRED_PRECOMPACTS - 1)
        ]
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_prescan.deferred_precompacts
        ] == expected_deferred

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_cap_overflow",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 37
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_hooks.queued_precompacts] == [5]
        assert after_hooks.deferred_precompacts == ()

        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_cap_overflow",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_cap_overflow",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 3 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 4
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2, 3)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()

    # Disk serialization and deserialization also retain the earliest entries.
    overflow_entries = tuple(
        forwarder._DeferredPreCompact(
            event_cursor=2 * idx + 1,
            claude_session_id="claude-1",
            stop_failure_cursor=2 * idx + 2,
        )
        for idx in range(forwarder._MAX_DEFERRED_PRECOMPACTS + 2)
    )
    roundtrip_bridge = tmp_path / "roundtrip_bridge"
    forwarder._write_compaction_state(
        roundtrip_bridge,
        forwarder.CompactionForwardState(deferred_precompacts=overflow_entries),
    )
    loaded_written = forwarder._read_compaction_state(roundtrip_bridge)
    assert [
        (entry.event_cursor, entry.stop_failure_cursor)
        for entry in loaded_written.deferred_precompacts
    ] == [
        (entry.event_cursor, entry.stop_failure_cursor)
        for entry in overflow_entries[: forwarder._MAX_DEFERRED_PRECOMPACTS]
    ]
    (roundtrip_bridge / forwarder._COMPACTION_STATE_FILE).write_text(
        json.dumps(
            {
                "last_seq": 0,
                "deferred_precompacts": [
                    {
                        "event_cursor": entry.event_cursor,
                        "claude_session_id": entry.claude_session_id,
                        "stop_failure_cursor": entry.stop_failure_cursor,
                    }
                    for entry in overflow_entries
                ],
            }
        ),
        encoding="utf-8",
    )
    loaded_raw = forwarder._read_compaction_state(roundtrip_bridge)
    assert [
        (entry.event_cursor, entry.stop_failure_cursor)
        for entry in loaded_raw.deferred_precompacts
    ] == [
        (entry.event_cursor, entry.stop_failure_cursor)
        for entry in overflow_entries[: forwarder._MAX_DEFERRED_PRECOMPACTS]
    ]


@pytest.mark.asyncio
async def test_interrupted_overflow_stop_failure_replay_preserves_queued_token(
    tmp_path: Path,
) -> None:
    """
    Replaying overflow ``StopFailure(37)`` after cancellation during spinner
    dismissal or before hook-cursor persistence must not abort queued token 5.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_overflow_replay"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
            None,
        ]
    )
    status_post = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("transient", request=request, response=response),
            *([None] * 25),
        ]
    )
    dismiss_37_calls = 0

    async def compaction_status_post(_client: Any, *, session_id: str, status: str) -> None:
        nonlocal dismiss_37_calls
        if (
            status == "failed"
            and forwarder._read_compaction_state(bridge_dir).last_precompact_cursor == 36
        ):
            dismiss_37_calls += 1
            if dismiss_37_calls == 1:
                raise asyncio.CancelledError

    real_write_hook_state = forwarder._write_hook_state_async
    cursor37_write_calls = 0

    async def interrupting_write_hook_state(
        write_bridge_dir: Path,
        state: forwarder.HookForwardState,
        **kwargs: Any,
    ) -> None:
        nonlocal cursor37_write_calls
        if state.event_cursor == 37:
            cursor37_write_calls += 1
            if cursor37_write_calls == 1:
                raise asyncio.CancelledError
        await real_write_hook_state(write_bridge_dir, state, **kwargs)

    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=compaction_status_post),
        ),
        patch.object(forwarder, "post_external_session_status", status_post),
        patch.object(
            forwarder,
            "_write_hook_state_async",
            AsyncMock(side_effect=interrupting_write_hook_state),
        ),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_overflow_replay"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_overflow_replay",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_overflow_replay",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})

        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_overflow_replay"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_overflow_replay",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        # Stall at hook cursor 3 with pending=2, queued=[5], deferred=(3, 4).
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_overflow_replay",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3

        # Append 16 additional PreCompact -> StopFailure pairs ((6, 7)..(36, 37)).
        for _ in range(forwarder._MAX_DEFERRED_PRECOMPACTS):
            record_hook_event(
                bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
            )
            record_hook_event(
                bridge_dir,
                {
                    "hook_event_name": "StopFailure",
                    "session_id": "claude-1",
                    "error": "invalid_request",
                },
            )

        # Attempt 1: CancelledError during spinner dismissal at StopFailure(37).
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_overflow_replay"
        )
        with pytest.raises(asyncio.CancelledError):
            await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_overflow_replay",
                bridge_dir=bridge_dir,
                state=hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 36
        after_dismiss_cancel = forwarder._read_compaction_state(bridge_dir)
        assert after_dismiss_cancel.last_precompact_cursor == 36
        assert after_dismiss_cancel.pending is not None
        assert after_dismiss_cancel.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_dismiss_cancel.queued_precompacts] == [
            5,
            36,
        ]
        assert after_dismiss_cancel.deferred_precompacts == ()

        # Attempt 2: Spinner dismissal and token 36 removal succeed, then
        # CancelledError hits immediately before persisting hook_cursor = 37.
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_overflow_replay"
        )
        with pytest.raises(asyncio.CancelledError):
            await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_overflow_replay",
                bridge_dir=bridge_dir,
                state=reloaded_hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 36
        after_write_cancel = forwarder._read_compaction_state(bridge_dir)
        assert after_write_cancel.last_precompact_cursor == 36
        assert after_write_cancel.pending is not None
        assert after_write_cancel.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_write_cancel.queued_precompacts] == [5]
        assert after_write_cancel.deferred_precompacts == ()

        # Attempt 3: Reload, prescan, and replay StopFailure(37) cleanly.
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_overflow_replay"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_overflow_replay",
            bridge_dir=bridge_dir,
            state=reloaded_hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 37
        after_replay = forwarder._read_compaction_state(bridge_dir)
        assert after_replay.pending is not None
        assert after_replay.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_replay.queued_precompacts] == [5]
        assert after_replay.deferred_precompacts == ()
        assert dismiss_37_calls == 2
        assert cursor37_write_calls >= 2

        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_overflow_replay",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 2 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_overflow_replay",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 3 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 4
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2, 3)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()


@pytest.mark.asyncio
async def test_interrupted_overflow_stop_failure_replay_with_new_precompact_preserves_queued_token(
    tmp_path: Path,
) -> None:
    """
    Appending ``PreCompact(38)`` before replaying overflow ``StopFailure(37)``
    (after token 36 was discarded and cancellation hit before persisting
    ``hook_cursor = 37``) must not abort queued token 5.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_overflow_replay_precompact"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
            None,
            None,
            None,
        ]
    )
    status_post = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("transient", request=request, response=response),
            *([None] * 25),
        ]
    )
    real_write_hook_state = forwarder._write_hook_state_async
    cursor37_write_calls = 0

    async def interrupting_write_hook_state(
        write_bridge_dir: Path,
        state: forwarder.HookForwardState,
        **kwargs: Any,
    ) -> None:
        nonlocal cursor37_write_calls
        if state.event_cursor == 37:
            cursor37_write_calls += 1
            if cursor37_write_calls == 1:
                raise asyncio.CancelledError
        await real_write_hook_state(write_bridge_dir, state, **kwargs)

    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", status_post),
        patch.object(
            forwarder,
            "_write_hook_state_async",
            AsyncMock(side_effect=interrupting_write_hook_state),
        ),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_overflow_replay_precompact"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_overflow_replay_precompact",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_overflow_replay_precompact",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})

        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_overflow_replay_precompact"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_overflow_replay_precompact",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        # Stall at hook cursor 3 with pending=2, queued=[5], deferred=(3, 4).
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_overflow_replay_precompact",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3

        # Append 16 overflow PreCompact -> StopFailure pairs ((6, 7)..(36, 37)).
        for _ in range(forwarder._MAX_DEFERRED_PRECOMPACTS):
            record_hook_event(
                bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
            )
            record_hook_event(
                bridge_dir,
                {
                    "hook_event_name": "StopFailure",
                    "session_id": "claude-1",
                    "error": "invalid_request",
                },
            )

        # Cancel immediately before persisting hook_cursor = 37 (after token 36 is discarded).
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_overflow_replay_precompact"
        )
        with pytest.raises(asyncio.CancelledError):
            await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id="conv_overflow_replay_precompact",
                bridge_dir=bridge_dir,
                state=hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )

        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 36
        after_write_cancel = forwarder._read_compaction_state(bridge_dir)
        assert after_write_cancel.pending is not None
        assert after_write_cancel.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_write_cancel.queued_precompacts] == [5]
        assert after_write_cancel.consumed_stop_failure_cursors == (37,)

        # Append PreCompact(38) before replay so prescan advances last_precompact_cursor to 38.
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})

        fresh_tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
        fresh_dedupe = forwarder._ForwardDedupeState()
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_overflow_replay_precompact"
        )
        after_prescan = forwarder._read_compaction_state(bridge_dir)
        assert after_prescan.last_precompact_cursor == 38
        assert [entry.precompact_cursor for entry in after_prescan.queued_precompacts] == [5, 38]
        assert after_prescan.consumed_stop_failure_cursors == (37,)
        token38_seq = after_prescan.queued_precompacts[1].seq

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_overflow_replay_precompact",
            bridge_dir=bridge_dir,
            state=reloaded_hook_state,
            retry_tracker=fresh_tracker,
            compaction_retry_tracker=fresh_tracker,
            dedupe=fresh_dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 38
        after_replay = forwarder._read_compaction_state(bridge_dir)
        assert after_replay.pending is not None
        assert after_replay.pending.precompact_cursor == 2
        assert [entry.precompact_cursor for entry in after_replay.queued_precompacts] == [5, 38]
        assert after_replay.consumed_stop_failure_cursors == ()
        assert after_replay.deferred_precompacts == ()

        for label in ("compaction 2 summary", "compaction 3 summary", "compaction 4 summary"):
            assert (
                await forwarder._handle_compact_summary_item(
                    AsyncMock(),
                    session_id="conv_overflow_replay_precompact",
                    bridge_dir=bridge_dir,
                    item=_compact_summary_item(label),
                    retry_tracker=fresh_tracker,
                    compaction_retry_tracker=fresh_tracker,
                )
                is True
            )

    assert persist.await_count == 5
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2, 3, token38_seq)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()

    # Serialization, malformed-entry sanitization, earliest-cap, stale-drop, and reset.
    roundtrip_bridge = tmp_path / "consumed_sf_roundtrip"
    overflow_cursors = tuple(range(10, 10 + forwarder._MAX_CONSUMED_STOP_FAILURE_CURSORS + 5))
    forwarder._write_compaction_state(
        roundtrip_bridge,
        forwarder.CompactionForwardState(consumed_stop_failure_cursors=overflow_cursors),
    )
    loaded_written = forwarder._read_compaction_state(roundtrip_bridge)
    assert (
        loaded_written.consumed_stop_failure_cursors
        == overflow_cursors[: forwarder._MAX_CONSUMED_STOP_FAILURE_CURSORS]
    )
    (roundtrip_bridge / forwarder._COMPACTION_STATE_FILE).write_text(
        json.dumps(
            {
                "last_seq": 0,
                "consumed_stop_failure_cursors": [
                    "bad",
                    True,
                    False,
                    -1,
                    None,
                    37,
                    4,
                    37,
                    *reversed(overflow_cursors),
                ],
            }
        ),
        encoding="utf-8",
    )
    loaded_sanitized = forwarder._read_compaction_state(roundtrip_bridge)
    assert loaded_sanitized.consumed_stop_failure_cursors == (
        4,
        *overflow_cursors[: forwarder._MAX_CONSUMED_STOP_FAILURE_CURSORS - 1],
    )
    # Dropping entries <= hook_cursor keeps stale cursors from evicting a new unforwarded cursor.
    assert forwarder._with_consumed_stop_failure_cursor(
        overflow_cursors[: forwarder._MAX_CONSUMED_STOP_FAILURE_CURSORS],
        200,
        hook_cursor=199,
    ) == (200,)
    # Hook cursor reset clears consumed_stop_failure_cursors.
    forwarder._reset_compaction_hook_cursors(roundtrip_bridge)
    assert forwarder._read_compaction_state(roundtrip_bridge).consumed_stop_failure_cursors == ()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["paired_precompact", "transcript_ack", "standalone"])
async def test_completion_replay_after_hook_cursor_write_failure_does_not_duplicate_boundaries(
    tmp_path: Path,
    mode: str,
) -> None:
    """
    Replaying ``SessionStart(source=compact)`` after a hook-cursor write failure
    must not create duplicate compaction boundaries or consume a later token.
    """
    bridge_dir = tmp_path / "bridge"
    if mode in ("paired_precompact", "transcript_ack"):
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id=f"conv_replay_{mode}"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persist = _persist_mock()

    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        if mode in ("paired_precompact", "transcript_ack"):
            await forwarder._prescan_precompact_edges(
                bridge_dir, hook_state, session_id=f"conv_replay_{mode}"
            )
            if mode == "transcript_ack":
                handled = await forwarder._handle_compact_summary_item(
                    AsyncMock(),
                    session_id=f"conv_replay_{mode}",
                    bridge_dir=bridge_dir,
                    item=_compact_summary_item("transcript summary 1"),
                    retry_tracker=tracker,
                    compaction_retry_tracker=tracker,
                )
                assert handled is True
            hook_state = await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id=f"conv_replay_{mode}",
                bridge_dir=bridge_dir,
                state=hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )
            assert hook_state.event_cursor == 1
            completion_cursor = 2
        else:
            completion_cursor = 1

        record_hook_event(
            bridge_dir,
            {"hook_event_name": "SessionStart", "source": "compact", "session_id": "claude-1"},
        )

        real_write_hook_state = forwarder._write_hook_state_async
        fail_next_cursor_write = True

        async def failing_cursor_write(
            write_bridge_dir: Path,
            state: forwarder.HookForwardState,
            **kwargs: Any,
        ) -> None:
            nonlocal fail_next_cursor_write
            if fail_next_cursor_write and state.event_cursor == completion_cursor:
                fail_next_cursor_write = False
                raise OSError("simulated hook-cursor write failure")
            await real_write_hook_state(write_bridge_dir, state, **kwargs)

        with patch.object(
            forwarder,
            "_write_hook_state_async",
            AsyncMock(side_effect=failing_cursor_write),
        ):
            with pytest.raises(OSError, match="simulated hook-cursor write failure"):
                await forwarder._forward_available_status_events(
                    client=AsyncMock(),
                    session_id=f"conv_replay_{mode}",
                    bridge_dir=bridge_dir,
                    state=hook_state,
                    retry_tracker=tracker,
                    compaction_retry_tracker=tracker,
                    dedupe=dedupe,
                    task_subjects={},
                    task_statuses={},
                    task_order=[],
                )

        # Hook cursor did not advance, yet completion identity is durably recorded.
        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == completion_cursor - 1
        after_failure = forwarder._read_compaction_state(bridge_dir)
        assert after_failure.persisted_seqs == (1,)
        assert len(after_failure.reconciled_completion_keys) == 1
        assert after_failure.expect_completion_ack_seqs == ()
        assert persist.await_count == 1

        # Even if a later PreCompact arrives before replay, the replayed completion
        # must not duplicate boundary 1 or consume the newer compaction token.
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        fresh_tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
        fresh_dedupe = forwarder._ForwardDedupeState()
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id=f"conv_replay_{mode}"
        )
        replayed_hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id=f"conv_replay_{mode}",
            bridge_dir=bridge_dir,
            state=reloaded_hook_state,
            retry_tracker=fresh_tracker,
            compaction_retry_tracker=fresh_tracker,
            dedupe=fresh_dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert replayed_hook_state.event_cursor == completion_cursor + 1
    assert persist.await_count == 1
    after_replay = forwarder._read_compaction_state(bridge_dir)
    assert after_replay.persisted_seqs == (1,)
    assert after_replay.pending is not None
    assert after_replay.pending.seq == 2
    assert after_replay.pending.precompact_cursor == completion_cursor + 1


def test_reconciled_completion_keys_bounded_and_legacy_compatible(tmp_path: Path) -> None:
    """
    ``reconciled_completion_keys`` is bounded to ``_MAX_RECONCILED_COMPLETION_KEYS``,
    sanitizes malformed entries, and legacy state without new fields loads cleanly.
    """
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    overflow_keys = tuple(
        f"key-{idx}" for idx in range(forwarder._MAX_RECONCILED_COMPLETION_KEYS + 5)
    )
    forwarder._write_compaction_state(
        bridge_dir,
        forwarder.CompactionForwardState(reconciled_completion_keys=overflow_keys),
    )
    loaded = forwarder._read_compaction_state(bridge_dir)
    assert (
        loaded.reconciled_completion_keys
        == overflow_keys[-forwarder._MAX_RECONCILED_COMPLETION_KEYS :]
    )

    # Legacy JSON without reconciled_completion_keys or consumed_stop_failure_cursors.
    (bridge_dir / forwarder._COMPACTION_STATE_FILE).write_text(
        json.dumps(
            {
                "last_seq": 2,
                "persisted_seqs": [1],
                "last_precompact_cursor": 2,
                "expect_completion_ack": True,
                "expect_completion_ack_seq": 1,
                "pending": {"seq": 2, "claude_session_id": "claude-1"},
            }
        ),
        encoding="utf-8",
    )
    legacy = forwarder._read_compaction_state(bridge_dir)
    assert legacy.last_seq == 2
    assert legacy.persisted_seqs == (1,)
    assert legacy.expect_completion_ack_seqs == (1,)
    assert legacy.pending is not None and legacy.pending.seq == 2
    assert legacy.deferred_precompacts == ()
    assert legacy.queued_precompacts == ()
    assert legacy.superseded_pendings == ()
    assert legacy.consumed_stop_failure_cursors == ()
    assert legacy.reconciled_completion_keys == ()


@pytest.mark.asyncio
async def test_newer_precompact_after_stop_failure_does_not_steal_earlier_summary(
    tmp_path: Path,
) -> None:
    """
    ``PreCompact(1)`` (summary A) -> ``StopFailure(2)`` -> ``PreCompact(3)`` visible
    before the next poll must reconcile summary A against cursor 1 without stealing
    cursor 3, and then persist summary B against cursor 3.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_no_steal"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persisted_summaries: list[str | None] = []

    async def record_persist(_client: Any, **kwargs: Any) -> None:
        persisted_summaries.append(kwargs.get("summary_override"))

    persist = AsyncMock(side_effect=record_persist)
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_no_steal"
        )
        after_prescan = forwarder._read_compaction_state(bridge_dir)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_prescan.deferred_precompacts
        ] == [(1, 2)]
        assert after_prescan.pending is not None
        assert after_prescan.pending.precompact_cursor == 3

        # Summary A reconciles against deferred PreCompact(1) without stealing cursor 3.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_no_steal",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary A"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        after_summary_a = forwarder._read_compaction_state(bridge_dir)
        assert after_summary_a.persisted_seqs == (1,)
        assert after_summary_a.pending is not None
        assert after_summary_a.pending.seq == 2
        assert after_summary_a.pending.precompact_cursor == 3
        assert after_summary_a.pending.summary_observed is False

        # Hook forwarding processes PreCompact(1), StopFailure(2), PreCompact(3);
        # StopFailure(2) must not break cursor 3.
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_no_steal",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.seq == 2
        assert after_hooks.pending.precompact_cursor == 3

        # Summary B arrives for the second compaction and persists cleanly.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_no_steal",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary B"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 2
    assert persisted_summaries == ["summary A", "summary B"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()


@pytest.mark.asyncio
async def test_deferred_binding_preserved_when_hook_cursor_write_fails_at_stop_failure(
    tmp_path: Path,
) -> None:
    """
    When ``PreCompact(1) -> StopFailure(2)`` hits a write failure advancing the hook
    cursor to 2 (after the deferred entry became active), hook cursor stays at 1 and
    ``deferred_precompacts`` is NOT emptied until retry advances the hook cursor.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_deferred_write_fail"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    real_write_hook_state = forwarder._write_hook_state_async
    fail_cursor_2 = True

    async def failing_cursor_2_write(
        write_bridge_dir: Path,
        state: forwarder.HookForwardState,
        **kwargs: Any,
    ) -> None:
        nonlocal fail_cursor_2
        if fail_cursor_2 and state.event_cursor == 2:
            fail_cursor_2 = False
            raise OSError("simulated cursor 2 write failure")
        await real_write_hook_state(write_bridge_dir, state, **kwargs)

    with (
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_write_fail"
        )
        with patch.object(
            forwarder,
            "_write_hook_state_async",
            AsyncMock(side_effect=failing_cursor_2_write),
        ):
            with pytest.raises(OSError, match="simulated cursor 2 write failure"):
                await forwarder._forward_available_status_events(
                    client=AsyncMock(),
                    session_id="conv_deferred_write_fail",
                    bridge_dir=bridge_dir,
                    state=hook_state,
                    retry_tracker=tracker,
                    compaction_retry_tracker=tracker,
                    dedupe=dedupe,
                    task_subjects={},
                    task_statuses={},
                    task_order=[],
                )

        # Cursor stayed at 1, and deferred (1, 2) was NOT prematurely emptied.
        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 1
        after_failure = forwarder._read_compaction_state(bridge_dir)
        assert after_failure.pending is None
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_failure.deferred_precompacts
        ] == [(1, 2)]
        assert after_failure.consumed_stop_failure_cursors == (2,)

        # Retry after write recovers: prescan preserves (1, 2), cursor advances to 2,
        # and deferred/consumed entries are cleanly pruned with no duplicate statuses.
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_deferred_write_fail"
        )
        replayed_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_write_fail",
            bridge_dir=bridge_dir,
            state=reloaded_hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert replayed_state.event_cursor == 2
    assert compaction_statuses == ["in_progress", "failed"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.pending is None
    assert final.persisted_seqs == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()


@pytest.mark.asyncio
async def test_deferred_binding_preserved_when_queued_before_hook_cursor_write_fails(
    tmp_path: Path,
) -> None:
    """
    When a deferred ``PreCompact(2) -> StopFailure(3)`` becomes queued behind an
    unpersisted retrying ``pending`` token and hook-cursor persistence fails at
    cursor 3, hook cursor stays at 2 and ``deferred_precompacts`` stays intact
    until retry advances the cursor.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_deferred_queued_write_fail"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    request = httpx.Request("POST", "http://test/events")
    response = httpx.Response(503, request=request)
    persist = AsyncMock(
        side_effect=[
            httpx.HTTPStatusError("unavailable", request=request, response=response),
            None,
        ]
    )
    compaction_statuses: list[str] = []

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    real_write_hook_state = forwarder._write_hook_state_async
    fail_cursor_3 = True

    async def failing_cursor_3_write(
        write_bridge_dir: Path,
        state: forwarder.HookForwardState,
        **kwargs: Any,
    ) -> None:
        nonlocal fail_cursor_3
        if fail_cursor_3 and state.event_cursor == 3:
            fail_cursor_3 = False
            raise OSError("simulated cursor 3 write failure")
        await real_write_hook_state(write_bridge_dir, state, **kwargs)

    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_queued_write_fail"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_queued_write_fail",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is False
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_queued_write_fail",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_deferred_queued_write_fail"
        )
        with patch.object(
            forwarder,
            "_write_hook_state_async",
            AsyncMock(side_effect=failing_cursor_3_write),
        ):
            with pytest.raises(OSError, match="simulated cursor 3 write failure"):
                await forwarder._forward_available_status_events(
                    client=AsyncMock(),
                    session_id="conv_deferred_queued_write_fail",
                    bridge_dir=bridge_dir,
                    state=hook_state,
                    retry_tracker=tracker,
                    compaction_retry_tracker=tracker,
                    dedupe=dedupe,
                    task_subjects={},
                    task_statuses={},
                    task_order=[],
                )

        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 2
        after_failure = forwarder._read_compaction_state(bridge_dir)
        assert after_failure.pending is not None
        assert after_failure.pending.seq == 1
        assert after_failure.pending.summary_observed is True
        assert after_failure.queued_precompacts == ()
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_failure.deferred_precompacts
        ] == [(2, 3)]
        assert after_failure.consumed_stop_failure_cursors == (3,)

        # Retry recovers: cursor advances to 3, deferred entry is pruned, and
        # retrying summary 1 persists once cleanly.
        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_deferred_queued_write_fail"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_deferred_queued_write_fail",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("compaction 1 summary"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        replayed_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_deferred_queued_write_fail",
            bridge_dir=bridge_dir,
            state=reloaded_hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert replayed_state.event_cursor == 3
    assert persist.await_count == 2
    assert compaction_statuses == ["in_progress", "in_progress", "failed"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.pending is None
    assert final.persisted_seqs == (1,)
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()


@pytest.mark.asyncio
async def test_prescan_and_stop_failure_cursors_linear_and_bounded_for_many_precompacts(
    tmp_path: Path,
) -> None:
    """
    ``_prescan_precompact_edges`` and ``_precompact_stop_failure_cursors`` run in linear
    time on 1,000 consecutive ``PreCompact`` records and bound candidate buffers while
    retaining the earliest deferred entries.
    """
    bridge_dir = tmp_path / "linear_bridge"
    count = 1000
    for _ in range(count):
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_linear_prescan"
    )
    read_result = forwarder._read_hook_events_for_state(bridge_dir, hook_state)
    assert len(read_result.records) == count

    real_match = forwarder._compaction_identifiers_match
    match_calls = 0

    def counting_match(*args: Any, **kwargs: Any) -> bool:
        nonlocal match_calls
        match_calls += 1
        return real_match(*args, **kwargs)

    with patch.object(forwarder, "_compaction_identifiers_match", side_effect=counting_match):
        sf_map = forwarder._precompact_stop_failure_cursors(
            read_result.records,
            parent_claude_session_ids={"claude-1"},
        )
        assert sf_map == {}
        assert match_calls <= 2 * count

        match_calls = 0
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_linear_prescan"
        )
        assert match_calls <= 2 * count

    state = forwarder._read_compaction_state(bridge_dir)
    assert state.last_seq == count
    assert state.last_precompact_cursor == count
    assert state.pending is not None
    assert state.pending.seq == count
    assert state.pending.precompact_cursor == count
    assert len(state.superseded_pendings) == forwarder._MAX_QUEUED_PRECOMPACTS

    # 1,000 PreCompact -> StopFailure pairs also run linearly and retain earliest 16 deferred.
    deferred_bridge = tmp_path / "deferred_linear_bridge"
    pair_count = 1000
    for _ in range(pair_count):
        record_hook_event(
            deferred_bridge, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
        )
        record_hook_event(
            deferred_bridge,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
    deferred_hook_state = await forwarder._ensure_hook_state(
        deferred_bridge, start_at_end=False, session_id="conv_linear_deferred"
    )
    deferred_read = forwarder._read_hook_events_for_state(deferred_bridge, deferred_hook_state)

    with patch.object(forwarder, "_compaction_identifiers_match", side_effect=counting_match):
        match_calls = 0
        sf_pairs = forwarder._precompact_stop_failure_cursors(
            deferred_read.records,
            parent_claude_session_ids={"claude-1"},
        )
        assert len(sf_pairs) == pair_count
        assert match_calls <= 4 * pair_count

        match_calls = 0
        await forwarder._prescan_precompact_edges(
            deferred_bridge, deferred_hook_state, session_id="conv_linear_deferred"
        )
        assert match_calls <= 4 * pair_count

    deferred_state = forwarder._read_compaction_state(deferred_bridge)
    assert len(deferred_state.deferred_precompacts) == forwarder._MAX_DEFERRED_PRECOMPACTS
    assert [
        (entry.event_cursor, entry.stop_failure_cursor)
        for entry in deferred_state.deferred_precompacts
    ] == [(2 * idx + 1, 2 * idx + 2) for idx in range(forwarder._MAX_DEFERRED_PRECOMPACTS)]


@pytest.mark.asyncio
async def test_split_poll_stop_failure_and_newer_precompact_preserves_both_boundaries(
    tmp_path: Path,
) -> None:
    """
    Poll 1 forwards ``PreCompact(1)``; poll 2 sees ``[StopFailure(2), PreCompact(3)]``
    alongside Summary A before hooks and Summary B after hooks.

    Summary A must reconcile against cursor 1 without stealing cursor 3, leaving
    cursor 3 intact for Summary B so both boundaries persist (``persisted_seqs == (1, 2)``).
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_split_poll_both"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persisted_summaries: list[str | None] = []
    compaction_statuses: list[str] = []

    async def record_persist(_client: Any, **kwargs: Any) -> None:
        persisted_summaries.append(kwargs.get("summary_override"))

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = AsyncMock(side_effect=record_persist)
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Poll 1: PreCompact(1) forwarded, installing active unconfirmed pending cursor 1.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_split_poll_both"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_split_poll_both",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1
        after_poll_1 = forwarder._read_compaction_state(bridge_dir)
        assert after_poll_1.pending is not None
        assert after_poll_1.pending.seq == 1
        assert after_poll_1.pending.precompact_cursor == 1
        assert after_poll_1.pending.summary_observed is False

        # Between polls: Summary A completes compaction 1, then StopFailure(2) and PreCompact(3).
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})

        # Poll 2: prescan -> Summary A -> hooks -> Summary B.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_split_poll_both"
        )
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_split_poll_both",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary A"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_split_poll_both",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_split_poll_both",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary B"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 2
    assert persisted_summaries == ["summary A", "summary B"]
    assert compaction_statuses == ["in_progress", "in_progress"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()


@pytest.mark.asyncio
async def test_split_poll_stop_failure_aborts_prior_pending_without_breaking_newer_precompact(
    tmp_path: Path,
) -> None:
    """
    Poll 1 forwards ``PreCompact(1)``; poll 2 sees ``[StopFailure(2), PreCompact(3)]``
    with NO Summary A. ``StopFailure(2)`` dismisses cursor 1 while cursor 3 stays intact
    for Summary B (1 persistence call).
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_split_poll_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persisted_summaries: list[str | None] = []
    compaction_statuses: list[str] = []

    async def record_persist(_client: Any, **kwargs: Any) -> None:
        persisted_summaries.append(kwargs.get("summary_override"))

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = AsyncMock(side_effect=record_persist)
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_split_poll_abort"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_split_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 1

        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})

        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_split_poll_abort"
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_split_poll_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.precompact_cursor == 3
        assert after_hooks.deferred_precompacts == ()
        assert after_hooks.consumed_stop_failure_cursors == ()

        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_split_poll_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary B"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 1
    assert persisted_summaries == ["summary B"]
    assert compaction_statuses == ["in_progress", "failed", "in_progress"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (2,)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.superseded_pendings == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()


@pytest.mark.asyncio
async def test_interrupted_abort_recovery_excludes_consumed_deferred_from_promotion(
    tmp_path: Path,
) -> None:
    """
    ``PreCompact(1) -> StopFailure(2)`` with an ``OSError`` persisting hook cursor 2
    keeps deferred cursor 1 durable for replay cleanup while recording 2 in
    ``consumed_stop_failure_cursors``.

    After reloading state, appending ``PreCompact(3)``, and processing Summary B
    before hook replay, Summary B must skip the consumed deferred entry, consume
    ``PreCompact(3)``, and absorb the trailing completion hook (1 persistence call).
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_interrupted_abort"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persisted_summaries: list[str | None] = []
    compaction_statuses: list[str] = []

    async def record_persist(_client: Any, **kwargs: Any) -> None:
        persisted_summaries.append(kwargs.get("summary_override"))

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = AsyncMock(side_effect=record_persist)
    real_write_hook_state = forwarder._write_hook_state_async
    fail_cursor_2 = True

    async def failing_cursor_2_write(
        write_bridge_dir: Path,
        state: forwarder.HookForwardState,
        **kwargs: Any,
    ) -> None:
        nonlocal fail_cursor_2
        if fail_cursor_2 and state.event_cursor == 2:
            fail_cursor_2 = False
            raise OSError("simulated cursor 2 write failure")
        await real_write_hook_state(write_bridge_dir, state, **kwargs)

    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_interrupted_abort"
        )
        with patch.object(
            forwarder,
            "_write_hook_state_async",
            AsyncMock(side_effect=failing_cursor_2_write),
        ):
            with pytest.raises(OSError, match="simulated cursor 2 write failure"):
                await forwarder._forward_available_status_events(
                    client=AsyncMock(),
                    session_id="conv_interrupted_abort",
                    bridge_dir=bridge_dir,
                    state=hook_state,
                    retry_tracker=tracker,
                    compaction_retry_tracker=tracker,
                    dedupe=dedupe,
                    task_subjects={},
                    task_statuses={},
                    task_order=[],
                )

        # Reload durable state and append PreCompact(3) + SessionStart(source=compact, 4).
        reloaded_hook_state = forwarder._read_hook_state(bridge_dir)
        assert reloaded_hook_state is not None
        assert reloaded_hook_state.event_cursor == 1
        interrupted_compaction = forwarder._read_compaction_state(bridge_dir)
        assert interrupted_compaction.consumed_stop_failure_cursors == (2,)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in interrupted_compaction.deferred_precompacts
        ] == [(1, 2)]

        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        reloaded_tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
        reloaded_dedupe = forwarder._ForwardDedupeState()

        await forwarder._prescan_precompact_edges(
            bridge_dir, reloaded_hook_state, session_id="conv_interrupted_abort"
        )
        # Summary B arrives BEFORE replaying hooks: must skip consumed deferred cursor 1
        # and consume PreCompact(3) instead, while preserving (1, 2) for replay cleanup.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_interrupted_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary B"),
                retry_tracker=reloaded_tracker,
                compaction_retry_tracker=reloaded_tracker,
            )
            is True
        )
        after_summary_b = forwarder._read_compaction_state(bridge_dir)
        assert after_summary_b.persisted_seqs == (2,)
        assert after_summary_b.pending is None
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_summary_b.deferred_precompacts
        ] == [(1, 2)]

        # Deliver the corresponding compact completion hook and replay StopFailure(2).
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "SessionStart",
                "source": "compact",
                "session_id": "claude-1",
            },
        )
        final_hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_interrupted_abort",
            bridge_dir=bridge_dir,
            state=reloaded_hook_state,
            retry_tracker=reloaded_tracker,
            compaction_retry_tracker=reloaded_tracker,
            dedupe=reloaded_dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )

    assert final_hook_state.event_cursor == 4
    assert persist.await_count == 1
    assert persisted_summaries == ["summary B"]
    assert compaction_statuses == ["in_progress", "failed", "in_progress", "completed"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (2,)
    assert final.pending is None
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()


@pytest.mark.asyncio
async def test_prescan_and_stop_failure_cursors_linear_for_distinct_transcript_paths_and_wildcards(
    tmp_path: Path,
) -> None:
    """
    ``_precompact_stop_failure_cursors`` and ``_prescan_precompact_edges`` scale linearly
    with bounded memory when consecutive ``PreCompact`` records share ``session_id`` but
    carry distinct ``transcript_path`` values, as well as mixed wildcard identifiers.
    """
    real_match = forwarder._compaction_identifiers_match
    match_calls = 0

    def counting_match(*args: Any, **kwargs: Any) -> bool:
        nonlocal match_calls
        match_calls += 1
        return real_match(*args, **kwargs)

    # 1. Distinct transcript_path values sharing one session_id: zero cross-comparisons
    #    and strictly bounded open/finalized retention.
    distinct_bridge = tmp_path / "distinct_paths"
    distinct_count = 256
    for idx in range(distinct_count):
        record_hook_event(
            distinct_bridge,
            {
                "hook_event_name": "PreCompact",
                "session_id": "claude-shared",
                "transcript_path": str(tmp_path / f"transcript_{idx}.jsonl"),
            },
        )
    distinct_hook_state = await forwarder._ensure_hook_state(
        distinct_bridge, start_at_end=False, session_id="conv_distinct_paths"
    )
    distinct_read = forwarder._read_hook_events_for_state(distinct_bridge, distinct_hook_state)

    with patch.object(forwarder, "_compaction_identifiers_match", side_effect=counting_match):
        match_calls = 0
        assert (
            forwarder._precompact_stop_failure_cursors(
                distinct_read.records,
                parent_claude_session_ids={"claude-shared"},
            )
            == {}
        )
        assert match_calls == 0

        match_calls = 0
        await forwarder._prescan_precompact_edges(
            distinct_bridge, distinct_hook_state, session_id="conv_distinct_paths"
        )
        assert match_calls == 0

    distinct_state = forwarder._read_compaction_state(distinct_bridge)
    assert distinct_state.last_seq == distinct_count
    assert distinct_state.last_precompact_cursor == distinct_count
    assert len(distinct_state.superseded_pendings) == forwarder._MAX_QUEUED_PRECOMPACTS

    # 2. Mixed concrete + wildcard records: verify exact wildcard matching and linear
    #    comparison scaling (N=256 vs N=64 scales ~4x, not ~16x).
    async def _run_mixed_wildcards(size: int, tag: str) -> tuple[int, int, dict[int, int]]:
        bridge = tmp_path / f"mixed_{tag}"
        for idx in range(size):
            if idx % 8 == 6:
                # Wildcard transcript_path PreCompact closes preceding open entries.
                record_hook_event(
                    bridge,
                    {"hook_event_name": "PreCompact", "session_id": "claude-shared"},
                )
            elif idx % 8 == 7:
                # Wildcard StopFailure aborts the preceding wildcard PreCompact.
                record_hook_event(
                    bridge,
                    {
                        "hook_event_name": "StopFailure",
                        "session_id": None,
                        "transcript_path": None,
                        "error": "invalid_request",
                    },
                )
            else:
                record_hook_event(
                    bridge,
                    {
                        "hook_event_name": "PreCompact",
                        "session_id": "claude-shared",
                        "transcript_path": str(tmp_path / f"{tag}_{idx}.jsonl"),
                    },
                )
        hs = await forwarder._ensure_hook_state(
            bridge, start_at_end=False, session_id=f"conv_{tag}"
        )
        read_res = forwarder._read_hook_events_for_state(bridge, hs)
        with patch.object(forwarder, "_compaction_identifiers_match", side_effect=counting_match):
            nonlocal match_calls
            match_calls = 0
            sf_map = forwarder._precompact_stop_failure_cursors(
                read_res.records,
                parent_claude_session_ids={"claude-shared"},
            )
            sf_calls = match_calls

            match_calls = 0
            await forwarder._prescan_precompact_edges(bridge, hs, session_id=f"conv_{tag}")
            prescan_calls = match_calls
        return sf_calls, prescan_calls, sf_map

    sf_calls_64, prescan_calls_64, sf_map_64 = await _run_mixed_wildcards(64, "n64")
    sf_calls_256, prescan_calls_256, sf_map_256 = await _run_mixed_wildcards(256, "n256")
    assert sf_map_64 == {idx: idx + 2 for idx in range(6, 64, 8)}
    assert sf_map_256 == {idx: idx + 2 for idx in range(6, 256, 8)}
    assert sf_calls_64 > 0 and prescan_calls_64 > 0
    assert sf_calls_256 <= 6 * sf_calls_64
    assert prescan_calls_256 <= 6 * prescan_calls_64
    assert sf_calls_256 <= 2 * 256
    assert prescan_calls_256 <= 2 * 256

    # 3. One long-lived open PreCompact on path-anchor plus 256 churning PreCompacts on
    #    path-churn stays bounded in finalized_non_deferred and retains exact tail/seq.
    churn_bridge = tmp_path / "churn_bridge"
    record_hook_event(
        churn_bridge,
        {
            "hook_event_name": "PreCompact",
            "session_id": "claude-shared",
            "transcript_path": str(tmp_path / "anchor.jsonl"),
        },
    )
    churn_count = 256
    for _ in range(churn_count):
        record_hook_event(
            churn_bridge,
            {
                "hook_event_name": "PreCompact",
                "session_id": "claude-shared",
                "transcript_path": str(tmp_path / "churn.jsonl"),
            },
        )
    churn_hs = await forwarder._ensure_hook_state(
        churn_bridge, start_at_end=False, session_id="conv_churn"
    )
    await forwarder._prescan_precompact_edges(churn_bridge, churn_hs, session_id="conv_churn")
    churn_state = forwarder._read_compaction_state(churn_bridge)
    assert churn_state.last_seq == churn_count + 1
    assert churn_state.last_precompact_cursor == churn_count + 1
    assert len(churn_state.superseded_pendings) == forwarder._MAX_QUEUED_PRECOMPACTS


@pytest.mark.asyncio
async def test_repeated_prescan_before_hook_advancement_preserves_deferred_binding_and_seq_order(
    tmp_path: Path,
) -> None:
    """
    Repeated prescans before hook cursor advancement must keep an already-bound
    deferred ``PreCompact`` solely in ``deferred_precompacts`` (never duplicating
    it into ``pending``, ``queued_precompacts``, or ``superseded_pendings``) so
    later summaries persist in chronological order ``(1, 2)``.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    record_hook_event(
        bridge_dir,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_repeated_prescan"
    )
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persisted_summaries: list[str | None] = []

    async def record_persist(_client: Any, **kwargs: Any) -> None:
        persisted_summaries.append(kwargs.get("summary_override"))

    persist = AsyncMock(side_effect=record_persist)
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(forwarder, "_post_external_compaction_status", AsyncMock()),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # Step 1-2: PreCompact(1) + StopFailure(2), prescan without advancing hook cursor.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_repeated_prescan"
        )
        after_first_prescan = forwarder._read_compaction_state(bridge_dir)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor, entry.seq)
            for entry in after_first_prescan.deferred_precompacts
        ] == [(1, 2, None)]
        assert after_first_prescan.pending is None
        assert after_first_prescan.superseded_pendings == ()

        # Step 3: Append PreCompact(3) and prescan again before hook advancement.
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_repeated_prescan"
        )
        after_second_prescan = forwarder._read_compaction_state(bridge_dir)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor)
            for entry in after_second_prescan.deferred_precompacts
        ] == [(1, 2)]
        assert after_second_prescan.pending is not None
        assert after_second_prescan.pending.precompact_cursor == 3
        assert after_second_prescan.pending.seq == 1
        assert after_second_prescan.queued_precompacts == ()
        assert after_second_prescan.superseded_pendings == ()

        # Step 4: Summary A -> forward hooks -> Summary B.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_repeated_prescan",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary A"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_repeated_prescan",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_repeated_prescan",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary B"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 2
    assert persisted_summaries == ["summary A", "summary B"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.superseded_pendings == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()

    # General case: PreCompact(1) already in deferred_precompacts WITH a pre-assigned seq
    # remains solely in deferred_precompacts across repeated prescans.
    preassigned_bridge = tmp_path / "preassigned_bridge"
    record_hook_event(
        preassigned_bridge, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
    )
    record_hook_event(
        preassigned_bridge,
        {"hook_event_name": "StopFailure", "session_id": "claude-1", "error": "invalid_request"},
    )
    record_hook_event(
        preassigned_bridge, {"hook_event_name": "PreCompact", "session_id": "claude-1"}
    )
    preassigned_hook_state = await forwarder._ensure_hook_state(
        preassigned_bridge, start_at_end=False, session_id="conv_preassigned_deferred"
    )
    forwarder._write_compaction_state(
        preassigned_bridge,
        forwarder.CompactionForwardState(
            last_seq=1,
            deferred_precompacts=(
                forwarder._DeferredPreCompact(
                    event_cursor=1,
                    claude_session_id="claude-1",
                    stop_failure_cursor=2,
                    seq=1,
                ),
            ),
        ),
    )
    await forwarder._prescan_precompact_edges(
        preassigned_bridge, preassigned_hook_state, session_id="conv_preassigned_deferred"
    )
    await forwarder._prescan_precompact_edges(
        preassigned_bridge, preassigned_hook_state, session_id="conv_preassigned_deferred"
    )
    preassigned_after = forwarder._read_compaction_state(preassigned_bridge)
    assert [
        (entry.event_cursor, entry.stop_failure_cursor, entry.seq)
        for entry in preassigned_after.deferred_precompacts
    ] == [(1, 2, 1)]
    assert preassigned_after.pending is not None
    assert preassigned_after.pending.precompact_cursor == 3
    assert preassigned_after.pending.seq == 2
    assert preassigned_after.queued_precompacts == ()
    assert preassigned_after.superseded_pendings == ()


@pytest.mark.asyncio
@pytest.mark.parametrize("intermediate_prescan", [False, True])
async def test_repeated_prescan_after_minted_precompact_preserves_deferred_and_boundaries(
    tmp_path: Path,
    intermediate_prescan: bool,
) -> None:
    """
    Repeated prescans while ``hook_cursor == 0`` must preserve an already-minted
    unconfirmed ``PreCompact(1)`` token's ``seq`` when ``StopFailure(2)`` and
    ``PreCompact(3)`` arrive (both with and without an intermediate prescan after
    ``StopFailure(2)``), binding ``(1, 2, seq=1)`` in ``deferred_precompacts``
    without superseding cursor 1 so both boundaries persist in order ``(1, 2)``.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_repeated_minted_prescan"
    )
    assert hook_state.event_cursor == 0
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persisted_summaries: list[str | None] = []
    compaction_statuses: list[str] = []

    async def record_persist(_client: Any, **kwargs: Any) -> None:
        persisted_summaries.append(kwargs.get("summary_override"))

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = AsyncMock(side_effect=record_persist)
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        # First prescan mints PreCompact(1) as unconfirmed pending with seq=1.
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_repeated_minted_prescan"
        )
        after_first_prescan = forwarder._read_compaction_state(bridge_dir)
        assert after_first_prescan.pending is not None
        assert after_first_prescan.pending.seq == 1
        assert after_first_prescan.pending.precompact_cursor == 1
        assert after_first_prescan.last_precompact_cursor == 1

        # Append StopFailure(2), optionally running an intermediate prescan first.
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        if intermediate_prescan:
            await forwarder._prescan_precompact_edges(
                bridge_dir, hook_state, session_id="conv_repeated_minted_prescan"
            )
            after_intermediate = forwarder._read_compaction_state(bridge_dir)
            assert after_intermediate.pending is not None
            assert after_intermediate.pending.seq == 1
            assert after_intermediate.pending.precompact_cursor == 1
            assert after_intermediate.superseded_pendings == ()

        # Append PreCompact(3) and run prescan again with hook_cursor still at 0.
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_repeated_minted_prescan"
        )
        after_second_prescan = forwarder._read_compaction_state(bridge_dir)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor, entry.seq)
            for entry in after_second_prescan.deferred_precompacts
        ] == [(1, 2, 1)]
        assert after_second_prescan.superseded_pendings == ()
        assert after_second_prescan.pending is not None
        assert after_second_prescan.pending.precompact_cursor == 3
        assert after_second_prescan.pending.seq == 2
        assert after_second_prescan.queued_precompacts == ()

        # Summary A -> forward hooks -> Summary B.
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_repeated_minted_prescan",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary A"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )
        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_repeated_minted_prescan",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3
        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_repeated_minted_prescan",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary B"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 2
    assert persisted_summaries == ["summary A", "summary B"]
    assert compaction_statuses == ["in_progress", "in_progress"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (1, 2)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.superseded_pendings == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()


@pytest.mark.asyncio
async def test_repeated_prescan_after_minted_precompact_aborts_cleanly_without_summary_a(
    tmp_path: Path,
) -> None:
    """
    When ``PreCompact(1)`` was already minted by a prior prescan (``hook_cursor == 0``)
    and genuinely aborts (``[StopFailure(2), PreCompact(3)]`` with no Summary A),
    forwarding hooks dismisses cursor 1 cleanly and preserves cursor 3 for Summary B.
    """
    bridge_dir = tmp_path / "bridge"
    record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
    hook_state = await forwarder._ensure_hook_state(
        bridge_dir, start_at_end=False, session_id="conv_repeated_minted_abort"
    )
    assert hook_state.event_cursor == 0
    tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
    dedupe = forwarder._ForwardDedupeState()
    persisted_summaries: list[str | None] = []
    compaction_statuses: list[str] = []

    async def record_persist(_client: Any, **kwargs: Any) -> None:
        persisted_summaries.append(kwargs.get("summary_override"))

    async def record_status(_client: Any, *, session_id: str, status: str) -> None:
        compaction_statuses.append(status)

    persist = AsyncMock(side_effect=record_persist)
    with (
        patch.object(forwarder, "_persist_native_compaction_item", persist),
        patch.object(
            forwarder,
            "_post_external_compaction_status",
            AsyncMock(side_effect=record_status),
        ),
        patch.object(forwarder, "post_external_session_status", AsyncMock()),
    ):
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_repeated_minted_abort"
        )
        record_hook_event(
            bridge_dir,
            {
                "hook_event_name": "StopFailure",
                "session_id": "claude-1",
                "error": "invalid_request",
            },
        )
        record_hook_event(bridge_dir, {"hook_event_name": "PreCompact", "session_id": "claude-1"})
        await forwarder._prescan_precompact_edges(
            bridge_dir, hook_state, session_id="conv_repeated_minted_abort"
        )
        after_second_prescan = forwarder._read_compaction_state(bridge_dir)
        assert [
            (entry.event_cursor, entry.stop_failure_cursor, entry.seq)
            for entry in after_second_prescan.deferred_precompacts
        ] == [(1, 2, 1)]
        assert after_second_prescan.superseded_pendings == ()

        hook_state = await forwarder._forward_available_status_events(
            client=AsyncMock(),
            session_id="conv_repeated_minted_abort",
            bridge_dir=bridge_dir,
            state=hook_state,
            retry_tracker=tracker,
            compaction_retry_tracker=tracker,
            dedupe=dedupe,
            task_subjects={},
            task_statuses={},
            task_order=[],
        )
        assert hook_state.event_cursor == 3
        after_hooks = forwarder._read_compaction_state(bridge_dir)
        assert after_hooks.pending is not None
        assert after_hooks.pending.precompact_cursor == 3
        assert after_hooks.pending.seq == 2
        assert after_hooks.deferred_precompacts == ()
        assert after_hooks.consumed_stop_failure_cursors == ()

        assert (
            await forwarder._handle_compact_summary_item(
                AsyncMock(),
                session_id="conv_repeated_minted_abort",
                bridge_dir=bridge_dir,
                item=_compact_summary_item("summary B"),
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
            )
            is True
        )

    assert persist.await_count == 1
    assert persisted_summaries == ["summary B"]
    assert compaction_statuses == ["in_progress", "failed", "in_progress"]
    final = forwarder._read_compaction_state(bridge_dir)
    assert final.persisted_seqs == (2,)
    assert final.pending is None
    assert final.queued_precompacts == ()
    assert final.superseded_pendings == ()
    assert final.deferred_precompacts == ()
    assert final.consumed_stop_failure_cursors == ()


class _CountingRecordSequence(Sequence[ClaudeHookRecord]):
    """Sequence proxy that counts element accesses to detect quadratic hook scans."""

    def __init__(self, inner: Sequence[ClaudeHookRecord]) -> None:
        self._inner = inner
        self.accesses = 0

    def __len__(self) -> int:
        return len(self._inner)

    @overload
    def __getitem__(self, index: int) -> ClaudeHookRecord: ...

    @overload
    def __getitem__(self, index: slice) -> Sequence[ClaudeHookRecord]: ...

    def __getitem__(self, index: int | slice) -> ClaudeHookRecord | Sequence[ClaudeHookRecord]:
        if isinstance(index, slice):
            sliced = self._inner[index]
            self.accesses += len(sliced)
            return sliced
        self.accesses += 1
        return self._inner[index]


@pytest.mark.asyncio
async def test_forward_status_events_stop_failure_correlation_scales_linearly(
    tmp_path: Path,
) -> None:
    """
    ``_forward_available_status_events`` correlates consecutive unmatched parent-session
    ``StopFailure`` records in strictly O(N) record accesses (no backward O(N^2) scan),
    and batch precomputation matches ``_preceding_precompact_cursor_for_stop_failure``.
    """

    async def _run_stop_failures(count: int, tag: str) -> int:
        bridge_dir = tmp_path / f"sf_{tag}"
        for _ in range(count):
            record_hook_event(
                bridge_dir,
                {
                    "hook_event_name": "StopFailure",
                    "session_id": "claude-1",
                    "error": "invalid_request",
                    "message": "rate limited",
                },
            )
        hook_state = await forwarder._ensure_hook_state(
            bridge_dir, start_at_end=False, session_id=f"conv_sf_{tag}"
        )
        real_read = forwarder._read_hook_events_for_state
        proxy: _CountingRecordSequence | None = None

        def counting_read(bdir: Path, state: forwarder.HookForwardState) -> Any:
            nonlocal proxy
            res = real_read(bdir, state)
            proxy = _CountingRecordSequence(res.records)
            return replace(res, records=proxy)

        tracker = forwarder._PostRetryTracker(base_delay_s=0, max_delay_s=0)
        dedupe = forwarder._ForwardDedupeState()
        post_status = AsyncMock()
        with (
            patch.object(forwarder, "_read_hook_events_for_state", side_effect=counting_read),
            patch.object(forwarder, "read_seen_claude_session_ids", return_value={"claude-1"}),
            patch.object(forwarder, "post_external_session_status", post_status),
        ):
            updated = await forwarder._forward_available_status_events(
                client=AsyncMock(),
                session_id=f"conv_sf_{tag}",
                bridge_dir=bridge_dir,
                state=hook_state,
                retry_tracker=tracker,
                compaction_retry_tracker=tracker,
                dedupe=dedupe,
                task_subjects={},
                task_statuses={},
                task_order=[],
            )
        assert updated.event_cursor == count
        assert post_status.await_count == count
        assert proxy is not None
        return proxy.accesses

    accesses_64 = await _run_stop_failures(64, "n64")
    accesses_256 = await _run_stop_failures(256, "n256")
    assert accesses_64 > 0
    assert accesses_256 <= 6 * accesses_64
    assert accesses_256 <= 8 * 256

    # Verify exact semantic equivalence with _preceding_precompact_cursor_for_stop_failure
    # across wildcards, distinct transcript paths, subagents, StopFailure, and completion.
    equiv_bridge = tmp_path / "equiv_bridge"
    equiv_events = [
        {"hook_event_name": "PreCompact", "session_id": "claude-1"},
        {
            "hook_event_name": "PreCompact",
            "session_id": "claude-1",
            "transcript_path": str(tmp_path / "t1.jsonl"),
        },
        {
            "hook_event_name": "PreCompact",
            "session_id": "subagent-1",
            "agent_id": "agent-1",
        },
        {
            "hook_event_name": "StopFailure",
            "session_id": "claude-1",
            "transcript_path": str(tmp_path / "t2.jsonl"),
            "error": "invalid_request",
        },
        {
            "hook_event_name": "StopFailure",
            "session_id": "claude-1",
            "transcript_path": str(tmp_path / "t1.jsonl"),
            "error": "invalid_request",
        },
        {
            "hook_event_name": "StopFailure",
            "session_id": None,
            "transcript_path": str(tmp_path / "t2.jsonl"),
            "error": "invalid_request",
        },
        {
            "hook_event_name": "SessionStart",
            "source": "compact",
            "session_id": "claude-1",
        },
        {
            "hook_event_name": "StopFailure",
            "session_id": "claude-1",
            "error": "invalid_request",
        },
    ]
    for ev in equiv_events:
        record_hook_event(equiv_bridge, ev)
    equiv_hs = await forwarder._ensure_hook_state(
        equiv_bridge, start_at_end=False, session_id="conv_equiv"
    )
    equiv_read = forwarder._read_hook_events_for_state(equiv_bridge, equiv_hs)
    batch_map = forwarder._preceding_precompact_cursors_for_stop_failures(
        equiv_read.records, parent_claude_session_ids={"claude-1"}
    )
    for idx, rec in enumerate(equiv_read.records):
        if rec.event_name == "StopFailure":
            expected = forwarder._preceding_precompact_cursor_for_stop_failure(
                equiv_read.records, idx, parent_claude_session_ids={"claude-1"}
            )
            assert batch_map.get(idx) == expected
