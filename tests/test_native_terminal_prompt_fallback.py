"""Tests for the generic unclassified native terminal prompt fallback."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from omnigent.native.terminal_prompt_fallback import (
    DEFAULT_UNCLASSIFIED_PROMPT_STALL_SECONDS,
    GENERIC_TERMINAL_PROMPT_MESSAGE,
    TerminalPromptFallbackRunner,
    UnclassifiedPromptWatch,
    parse_unclassified_terminal_prompt,
    to_fallback_elicitation_payload,
    to_fallback_tui_actions,
)
from omnigent.server.schemas import ElicitationResult

_TRUST_PROMPT = """\
Do you trust this folder and its repository?

/tmp/example-worktree

❯ No, continue without trusting
  Yes, I trust this folder
Enter to confirm · Esc to cancel
"""

_NUMBERED_PROMPT = """\
\x1b[1mQuestion 1/2\x1b[0m
Choose a strategy?
> 1. (Recommended) Fast path
  2. Safe path
  3. Write-in…
↑/↓ Navigate · → Next · enter Select · esc Skip
"""


def test_parse_unclassified_prompts_and_ignore_ready_composer() -> None:
    """Arrow, numbered, and y/n prompts parse choices; ready composers return None."""
    arrow = parse_unclassified_terminal_prompt(_TRUST_PROMPT)
    assert arrow is not None
    assert arrow.kind == "arrow"
    assert arrow.question == "Do you trust this folder and its repository?"
    assert [c.label for c in arrow.choices] == [
        "No, continue without trusting",
        "Yes, I trust this folder",
    ]
    assert arrow.choices[0].selected is True

    numbered = parse_unclassified_terminal_prompt(_NUMBERED_PROMPT)
    assert numbered is not None
    assert numbered.kind == "numbered"
    assert numbered.choices[2].is_write_in is True
    assert to_fallback_tui_actions(
        numbered, ElicitationResult(action="accept", content={"0": "Safe path"})
    ) == [("key", "2"), ("key", "Enter")]
    assert to_fallback_tui_actions(
        numbered, ElicitationResult(action="accept", content={"0": "custom idea"})
    ) == [
        ("key", "3"),
        ("key", "Enter"),
        ("text", "custom idea"),
        ("key", "Enter"),
    ]

    assert to_fallback_tui_actions(
        arrow, ElicitationResult(action="accept", content={"0": "Yes, I trust this folder"})
    ) == [("key", "Down"), ("key", "Enter")]

    payload = to_fallback_elicitation_payload(numbered, agent="antigravity-native")
    assert payload["message"] == GENERIC_TERMINAL_PROMPT_MESSAGE
    assert payload["policy_name"] == "native_terminal_prompt"
    assert "Choose a strategy?" in str(payload["content_preview"])
    assert isinstance(payload["ask_user_question"], dict)

    assert parse_unclassified_terminal_prompt(f"{_NUMBERED_PROMPT}\n> \n? for shortcuts") is None
    assert parse_unclassified_terminal_prompt("") is None


def test_unclassified_prompt_watch_waits_for_stall_and_withdraws() -> None:
    """Watch surfaces only after stall_seconds with no progress, then withdraws on clear."""
    watch = UnclassifiedPromptWatch(stall_seconds=DEFAULT_UNCLASSIFIED_PROMPT_STALL_SECONDS)
    to_surface, to_withdraw = watch.observe(_TRUST_PROMPT, now=10.0)
    assert to_surface is None and to_withdraw is None

    to_surface, to_withdraw = watch.observe(_TRUST_PROMPT, now=69.9)
    assert to_surface is None and to_withdraw is None

    to_surface, to_withdraw = watch.observe(_TRUST_PROMPT, now=70.0)
    assert to_surface is not None and to_withdraw is None

    # Already surfaced: never double-surface.
    again, _ = watch.observe(_TRUST_PROMPT, now=130.0)
    assert again is None

    # Prompt cleared: withdraw the surfaced card.
    cleared, withdrawn = watch.observe("> \n? for shortcuts", now=131.0)
    assert cleared is None and withdrawn is not None
    assert withdrawn.elicitation_id == to_surface.elicitation_id


@pytest.mark.asyncio
async def test_fallback_runner_posts_and_delivers_answer_when_no_elicitation_pending() -> None:
    """Fallback POSTs native-permission-request and sends resolved keys to tmux."""
    posted: list[tuple[str, dict[str, object]]] = []
    sent_actions: list[tuple[str, str, list[tuple[str, str]]]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        posted.append((request.url.path, json.loads(request.content.decode("utf-8"))))
        return httpx.Response(
            200,
            json={"action": "accept", "content": {"0": "Yes, I trust this folder"}},
        )

    prompt = parse_unclassified_terminal_prompt(_TRUST_PROMPT)
    assert prompt is not None

    async with httpx.AsyncClient(
        base_url="http://testserver",
        transport=httpx.MockTransport(_handler),
    ) as client:
        runner = TerminalPromptFallbackRunner(
            server_client=client,
            has_pending_elicitations=lambda _sid: _false_async(),
            send_actions=lambda sock, tgt, actions: sent_actions.append(
                (sock, tgt, list(actions))
            ),
        )
        await runner._run_prompt(
            session_id="conv_123",
            agent="claude-native",
            prompt=prompt,
            socket_path="/tmp/ex/tmux.sock",
            tmux_target="main",
            read_pane=lambda: _TRUST_PROMPT,
        )

    assert len(posted) == 1
    assert posted[0][0] == "/v1/sessions/conv_123/hooks/native-permission-request"
    assert posted[0][1]["message"] == GENERIC_TERMINAL_PROMPT_MESSAGE
    assert sent_actions == [("/tmp/ex/tmux.sock", "main", [("key", "Down"), ("key", "Enter")])]


async def _false_async() -> bool:
    return False


def test_send_tmux_actions_literal_leading_dash_with_real_tmux() -> None:
    """Real tmux accepts literal text starting with '-' (no 'unknown flag -d')."""
    import shutil
    import subprocess
    import tempfile
    import time

    from omnigent.native.terminal_prompt_fallback import send_tmux_actions

    if shutil.which("tmux") is None:
        pytest.skip("tmux not installed")
    # Use a short /tmp dir so the Unix socket path stays below sun_path limits.
    with tempfile.TemporaryDirectory(prefix="og-tx-", dir="/tmp") as sock_dir:
        socket_path = str(Path(sock_dir) / "t.sock")
        target = "dash_test"
        subprocess.run(
            ["tmux", "-S", socket_path, "new-session", "-d", "-s", target, "cat"],
            check=True,
            capture_output=True,
            text=True,
        )
        try:
            send_tmux_actions(socket_path, target, [("text", "-draft"), ("key", "Enter")])
            time.sleep(0.1)
            captured = subprocess.run(
                ["tmux", "-S", socket_path, "capture-pane", "-p", "-t", target],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            assert "-draft" in captured
        finally:
            subprocess.run(
                ["tmux", "-S", socket_path, "kill-server"],
                check=False,
                capture_output=True,
            )


@pytest.mark.asyncio
async def test_fallback_runner_recomputes_moves_from_fresh_cursor() -> None:
    """Choosing No after the cursor moved to Yes computes Down+Enter, not Enter."""
    prompt_cursor_no = """\
Do you trust this folder and its repository?

/tmp/example-worktree

  Yes, I trust this folder
❯ No, continue without trusting
Enter to confirm · Esc to cancel
"""
    prompt_cursor_yes = """\
Do you trust this folder and its repository?

/tmp/example-worktree

❯ Yes, I trust this folder
  No, continue without trusting
Enter to confirm · Esc to cancel
"""
    live = {"pane": prompt_cursor_no}
    sent_actions: list[tuple[str, str, list[tuple[str, str]]]] = []

    def _handler(_request: httpx.Request) -> httpx.Response:
        # Simulate cursor moving to Yes before the verdict arrives.
        live["pane"] = prompt_cursor_yes
        return httpx.Response(
            200,
            json={"action": "accept", "content": {"0": "No, continue without trusting"}},
        )

    prompt = parse_unclassified_terminal_prompt(prompt_cursor_no)
    assert prompt is not None

    async with httpx.AsyncClient(
        base_url="http://testserver",
        transport=httpx.MockTransport(_handler),
    ) as client:
        runner = TerminalPromptFallbackRunner(
            server_client=client,
            has_pending_elicitations=lambda _sid: _false_async(),
            send_actions=lambda sock, tgt, actions: sent_actions.append(
                (sock, tgt, list(actions))
            ),
        )
        await runner._run_prompt(
            session_id="conv_123",
            agent="claude-native",
            prompt=prompt,
            socket_path="/tmp/ex/tmux.sock",
            tmux_target="main",
            read_pane=lambda: live["pane"],
        )

    assert sent_actions == [("/tmp/ex/tmux.sock", "main", [("key", "Down"), ("key", "Enter")])]


def test_parse_unclassified_rejects_prose_and_incomplete_shapes() -> None:
    """Prose with prompt keywords and partial shapes without cursor/options/footer return None."""
    watch = UnclassifiedPromptWatch(stall_seconds=DEFAULT_UNCLASSIFIED_PROMPT_STALL_SECONDS)
    prose = "I updated the docs to allow access to the project."
    assert parse_unclassified_terminal_prompt(prose) is None
    assert watch.observe(prose, now=0.0) == (None, None)
    assert watch.observe(prose, now=120.0) == (None, None)

    incomplete = [
        "Please allow access to this project?\n↑/↓ Navigate · enter Select",
        "> 1. Option A\n  2. Option B",
        "1. Option A\n2. Option B\n↑/↓ Navigate · enter Select",
        "❯ Option A\n  Option B",
    ]
    for sample in incomplete:
        assert parse_unclassified_terminal_prompt(sample) is None, sample
