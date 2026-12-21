"""Tests for Omnigent-managed per-session Claude Code cswap pinning and rotation."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from omnigent.harnesses.claude_native import cswap
from omnigent.harnesses.claude_native.main import (
    _claude_project_dir_for_cwd,
    _ensure_local_claude_resume_transcript,
)
from omnigent.host.connect import _RUNNER_ENV_ALLOWLIST
from omnigent.runner.native import orchestration
from omnigent.server.routes._sessions.common import (
    _ROTATE_CLAUDE_ACCOUNT_TYPE,
    CLIENT_SESSION_EVENT_TYPES,
)

SAMPLE_LIST_JSON = json.dumps(
    {
        "schemaVersion": 1,
        "activeAccountNumber": 1,
        "accounts": [
            {
                "number": 1,
                "email": "alice@org-a.com",
                "organizationUuid": "org-aaa",
                "active": True,
                "plan": "max",
                "usageStatus": "ok",
                "usage": {
                    "fiveHour": {"pct": 92.0},
                    "sevenDay": {"pct": 40.0},
                },
            },
            {
                "number": 2,
                "email": "bob@org-b.com",
                "organizationUuid": "org-bbb",
                "active": False,
                "plan": "max",
                "usageStatus": "ok",
                "usage": {
                    "sevenDay": {"pct": 25.0},
                },
            },
            {
                "number": 3,
                "email": "stale@org-c.com",
                "organizationUuid": "org-ccc",
                "active": False,
                "plan": "pro",
                "usageStatus": "re-login needed",
                "usage": {"sevenDay": {"pct": 0.0}},
            },
            {
                "number": 4,
                "email": "api-key-4@token.local",
                "active": False,
                "plan": "api_key",
                "usageStatus": "ok",
                "usage": {},
            },
        ],
    }
)


def test_parse_cswap_list_json_handles_pct_missing_5h_and_filters() -> None:
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    assert inv.active_account_number == 1
    assert len(inv.accounts) == 4

    s1 = inv.slot_by_number(1)
    s2 = inv.slot_by_number(2)
    s3 = inv.slot_by_number(3)
    s4 = inv.slot_by_number(4)
    assert s1 is not None and s1.five_hour_pct == 92.0 and s1.seven_day_pct == 40.0
    assert s1.is_usable() is True
    assert s1.needs_rotation(threshold_5h_pct=90.0, threshold_7d_pct=95.0) is True

    assert s2 is not None and s2.five_hour_pct is None and s2.seven_day_pct == 25.0
    assert s2.is_usable() is True
    assert s2.needs_rotation(threshold_5h_pct=90.0, threshold_7d_pct=95.0) is False

    assert s3 is not None and s3.is_usable() is False
    assert s4 is not None and s4.is_api_key is True and s4.is_usable() is False


def test_select_launch_slot_affinity_rotation_and_hysteresis() -> None:
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)

    # Slot 1 is over 90% 5h -> picks slot 2 (25% 7d).
    chosen = cswap.select_launch_slot(inv, preferred_slot=1)
    assert chosen is not None and chosen.number == 2

    # Slot 2 is healthy -> preserves affinity even though slot 1 is active.
    kept = cswap.select_launch_slot(inv, preferred_slot=2)
    assert kept is not None and kept.number == 2

    # Explicit request for unusable slot returns None.
    assert cswap.select_launch_slot(inv, explicit_slot=3) is None
    assert cswap.select_launch_slot(inv, explicit_slot=4) is None

    # Hysteresis prevents ping-pong when both slots are hot and close.
    hot_inv = cswap.CswapInventory(
        active_account_number=1,
        accounts=(
            cswap.CswapAccountSlot(number=1, email="a@x", active=True, five_hour_pct=92.0),
            cswap.CswapAccountSlot(number=2, email="b@x", active=False, five_hour_pct=90.0),
        ),
    )
    assert (
        cswap.select_launch_slot(
            hot_inv, preferred_slot=1, exclude_slot=1, hysteresis_pct=10.0, force_rotate=False
        )
        is None
    )
    # Force rotate bypasses hysteresis.
    forced = cswap.select_launch_slot(
        hot_inv, preferred_slot=1, exclude_slot=1, hysteresis_pct=10.0, force_rotate=True
    )
    assert forced is not None and forced.number == 2


def test_active_slot_uses_default_profile_without_duplicating_live_token(
    tmp_path: Path,
) -> None:
    """Catches active-slot launch failing on live-login refusal or duplicating the live token."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    default_dir = tmp_path / "default-claude"
    default_dir.mkdir()

    slot1 = inv.slot_by_number(1)
    assert slot1 is not None and inv.active_account_number == 1
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    with patch("subprocess.run") as run_mock:
        profile1 = cswap.prepare_slot_config_dir(
            slot1, inv, default_config_dir=default_dir, cswap_bin=str(fake_cswap)
        )
    assert profile1.is_default_profile is True
    assert profile1.config_dir == default_dir
    run_mock.assert_not_called()


def test_prepare_slot_config_dir_uses_setup_session_for_non_active_slot(
    tmp_path: Path,
) -> None:
    """Catches broken setup_session sentinel parsing or missing isolation for non-active slots."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    default_dir = tmp_path / "default-claude"
    default_dir.mkdir()

    slot2 = inv.slot_by_number(2)
    assert slot2 is not None
    session_dir = tmp_path / "sessions" / "2-bob-org-b-com"
    session_dir.mkdir(parents=True)
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    stdout = (
        "Some cswap warning line\n"
        + cswap._SETUP_RESULT_PREFIX
        + json.dumps({"session_dir": str(session_dir), "account_num": "2", "email": slot2.email})
        + "\n"
    )
    with patch(
        "subprocess.run",
        return_value=subprocess.CompletedProcess(args=[], returncode=0, stdout=stdout, stderr=""),
    ) as run_mock:
        profile2 = cswap.prepare_slot_config_dir(
            slot2, inv, default_config_dir=default_dir, cswap_bin=str(fake_cswap)
        )
    assert profile2.is_default_profile is False
    assert profile2.config_dir == session_dir
    assert profile2.config_dir != default_dir
    run_mock.assert_called_once()


def test_slot_that_became_non_live_seeds_isolated_profile(tmp_path: Path) -> None:
    """Catches a slot that just became non-live failing to seed an isolated profile normally."""
    inv = cswap.CswapInventory(
        active_account_number=2,
        accounts=(
            cswap.CswapAccountSlot(
                number=1, email="alice@example.com", organization_uuid="org-a", active=False
            ),
            cswap.CswapAccountSlot(
                number=2, email="bob@example.com", organization_uuid="org-b", active=True
            ),
        ),
    )
    default_dir = tmp_path / "default-claude"
    default_dir.mkdir()
    session_dir = tmp_path / "sessions" / "1-alice-example-com"
    session_dir.mkdir(parents=True)
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    slot1 = inv.slot_by_number(1)
    assert slot1 is not None
    stdout = (
        cswap._SETUP_RESULT_PREFIX
        + json.dumps({"session_dir": str(session_dir), "account_num": "1", "email": slot1.email})
        + "\n"
    )
    with patch(
        "subprocess.run",
        return_value=subprocess.CompletedProcess(args=[], returncode=0, stdout=stdout, stderr=""),
    ) as run_mock:
        profile1 = cswap.prepare_slot_config_dir(
            slot1, inv, default_config_dir=default_dir, cswap_bin=str(fake_cswap)
        )
    assert profile1.is_default_profile is False
    assert profile1.config_dir == session_dir
    run_mock.assert_called_once()


def test_prepare_slot_config_dir_raises_when_non_active_setup_session_fails(
    tmp_path: Path,
) -> None:
    """Catches silent fallback to shared default dir when non-active setup_session fails."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    default_dir = tmp_path / "default-claude"
    default_dir.mkdir()

    slot2 = inv.slot_by_number(2)
    assert slot2 is not None and inv.active_account_number == 1
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    with patch(
        "subprocess.run",
        return_value=subprocess.CompletedProcess(
            args=[], returncode=1, stdout="", stderr="SessionError: setup failed\n"
        ),
    ) as run_mock:
        with pytest.raises(cswap.CswapError, match=r"cswap setup_session failed for slot 2"):
            cswap.prepare_slot_config_dir(
                slot2, inv, default_config_dir=default_dir, cswap_bin=str(fake_cswap)
            )
    run_mock.assert_called_once()


def test_resolve_pinned_slot_keeps_pin_when_active_differs_or_over_threshold() -> None:
    """Catches resume/fork silently switching accounts when active slot differs or slot is hot."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    # Slot 1 is over 90% 5h threshold, yet a session pinned to slot 1 must stay on slot 1.
    resolved_hot = cswap.resolve_pinned_launch_slot(inv, pinned_slot=1, session_id="conv_hot")
    assert resolved_hot.number == 1

    # Slot 2 is not the global active slot (slot 1 is active), yet pinned slot 2 stays on slot 2.
    resolved_non_active = cswap.resolve_pinned_launch_slot(
        inv, pinned_slot=2, session_id="conv_non_active"
    )
    assert resolved_non_active.number == 2


def test_resolve_pinned_launch_slot_raises_when_pinned_slot_logged_out_or_missing() -> None:
    """Catches silent account switch when a session's pinned slot is logged out or removed."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)

    with pytest.raises(cswap.CswapError, match="logged out or unavailable"):
        cswap.resolve_pinned_launch_slot(inv, pinned_slot=3, session_id="conv_logged_out")

    with pytest.raises(cswap.CswapError, match="does not exist"):
        cswap.resolve_pinned_launch_slot(inv, pinned_slot=99, session_id="conv_missing")


def test_resolve_pinned_launch_slot_raises_on_email_or_org_mismatch() -> None:
    """Catches silent account switch when a pinned slot number now holds a different account."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)

    with pytest.raises(cswap.CswapPinnedAccountError, match="instead of pinned account"):
        cswap.resolve_pinned_launch_slot(
            inv,
            pinned_slot=1,
            pinned_email="other@org-x.com",
            pinned_org="org-aaa",
            session_id="conv_email_mismatch",
        )

    with pytest.raises(cswap.CswapPinnedAccountError, match="instead of pinned organization"):
        cswap.resolve_pinned_launch_slot(
            inv,
            pinned_slot=1,
            pinned_email="alice@org-a.com",
            pinned_org="org-different",
            session_id="conv_org_mismatch",
        )

    # Matching (email, org) succeeds.
    matched = cswap.resolve_pinned_launch_slot(
        inv,
        pinned_slot=1,
        pinned_email="alice@org-a.com",
        pinned_org="org-aaa",
        session_id="conv_match",
    )
    assert matched.number == 1


def test_resolve_pinned_launch_slot_raises_when_inventory_unavailable() -> None:
    """Catches silent fallback to shared default config dir when cswap inventory is unavailable."""
    with pytest.raises(cswap.CswapError, match="inventory is unavailable"):
        cswap.resolve_pinned_launch_slot(None, pinned_slot=2, session_id="conv_no_inv")

    # Fresh session has no pin labels (orchestration falls back to default launch).
    assert cswap.parse_slot_label({}) is None
    assert cswap.parse_pinned_account_identity({}) == (None, None)


@pytest.mark.asyncio
async def test_monitor_does_not_rotate_live_session_over_threshold_and_sets_label(
    tmp_path: Path,
) -> None:
    """Catches live-session mid-flight rotation when pinned slot exceeds usage threshold."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot1 = inv.slot_by_number(1)
    assert slot1 is not None and slot1.needs_rotation(threshold_5h_pct=90.0, threshold_7d_pct=95.0)

    server_client = MagicMock()
    server_client.patch = AsyncMock()
    handle = orchestration._ClaudeCswapSessionHandle(
        session_id="conv_over_thresh",
        resource_registry=MagicMock(),
        publish_event=MagicMock(),
        server_client=server_client,
        event_dispatcher=None,
        bundle_dir=None,
        agent_name=None,
        agent_spec=None,
        skills_filter="all",
        auth_token_factory=None,
        resolve_launch_config=None,
        record_launch_config=None,
        rebind_bridge=None,
        bridge_dir=tmp_path,
        terminal_id="term-claude-main",
        pinned_slot=slot1,
        config_dir=tmp_path / "slot1",
        rotation_lock=asyncio.Lock(),
        wake_event=asyncio.Event(),
    )
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_over_thresh"] = handle

    async def _load_once() -> cswap.CswapInventory:
        # Remove handle after first poll so the monitor loop exits cleanly on next iteration.
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_over_thresh", None)
        return inv

    try:
        handle.wake_event.set()
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_config",
                return_value=cswap.CswapRotationConfig(enabled=True, poll_interval_s=0.01),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=_load_once,
            ),
            patch(
                "omnigent.runner.native.orchestration._schedule_claude_cswap_rotation"
            ) as schedule_mock,
        ):
            await orchestration._monitor_claude_cswap_rotation("conv_over_thresh", handle)

        schedule_mock.assert_not_called()
        server_client.patch.assert_awaited_once()
        patch_json = server_client.patch.call_args.kwargs["json"]
        assert patch_json == {"labels": {cswap.CLAUDE_ACCOUNT_OVER_THRESHOLD_LABEL_KEY: "true"}}
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_over_thresh", None)


def test_verify_config_dir_account_email_rejects_email_and_org_mismatch(
    tmp_path: Path,
) -> None:
    """Catches prepared profile .claude.json email or organization diverging from persisted pin."""
    config_dir = tmp_path / "slot-3"
    config_dir.mkdir()
    (config_dir / ".claude.json").write_text(
        json.dumps(
            {
                "oauthAccount": {
                    "emailAddress": "actual@example.com",
                    "organizationUuid": "org-actual",
                }
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(cswap.CswapError, match="email mismatch at startup"):
        cswap.verify_config_dir_account_email(
            config_dir,
            "expected@example.com",
            expected_org="org-actual",
            session_id="conv_drift",
        )

    with pytest.raises(cswap.CswapError, match="organization mismatch at startup"):
        cswap.verify_config_dir_account_email(
            config_dir,
            "actual@example.com",
            expected_org="org-expected",
            session_id="conv_drift",
        )

    actual = cswap.verify_config_dir_account_email(
        config_dir,
        "actual@example.com",
        expected_org="org-actual",
        session_id="conv_ok",
    )
    assert actual == "actual@example.com"


@pytest.mark.asyncio
async def test_ensure_local_claude_resume_transcript_targets_isolated_dir_strips_thinking(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "repo"
    workspace.mkdir()
    isolated_config_dir = tmp_path / "cswap-slot-2"
    isolated_config_dir.mkdir()
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()

    fake_items = [
        {
            "id": "item_1",
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Fix the bug"}],
        },
        {
            "id": "item_2",
            "type": "message",
            "role": "assistant",
            "content": [
                {"type": "reasoning", "text": "secret thinking", "signature": "sig_org_a"},
                {"type": "output_text", "text": "Checking now."},
            ],
        },
        {
            "id": "item_3",
            "type": "function_call",
            "call_id": "call_1",
            "name": "Read",
            "arguments": '{"file_path":"app.py"}',
        },
        {
            "id": "item_4",
            "type": "function_call_output",
            "call_id": "call_1",
            "output": "print('ok')",
        },
    ]

    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.json.return_value = {"data": fake_items, "has_more": False}
    fake_client = MagicMock()
    fake_client.get = AsyncMock(return_value=fake_resp)

    new_uuid = "11111111-2222-4333-8444-555555555555"
    written = await _ensure_local_claude_resume_transcript(
        fake_client,
        session_id="conv_test",
        external_session_id=new_uuid,
        workspace=workspace,
        bridge_dir=bridge_dir,
        claude_config_dir=isolated_config_dir,
    )

    assert written is not None
    expected_dir = _claude_project_dir_for_cwd(workspace, config_dir=isolated_config_dir)
    assert written == expected_dir / f"{new_uuid}.jsonl"
    assert written.is_file()

    raw_text = written.read_text(encoding="utf-8")
    assert "sig_org_a" not in raw_text
    assert '"thinking"' not in raw_text
    assert '"signature"' not in raw_text
    assert '"requestId"' not in raw_text
    assert "Fix the bug" in raw_text
    assert "Checking now." in raw_text


@pytest.mark.asyncio
async def test_request_claude_cswap_rotation_queues_when_busy_and_rotates_when_idle(
    tmp_path: Path,
) -> None:
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot1 = inv.slot_by_number(1)
    slot2 = inv.slot_by_number(2)
    assert slot1 is not None and slot2 is not None

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    registry = MagicMock()
    registry.session_turn_is_active.return_value = True
    registry.close_terminal = AsyncMock(return_value=True)

    handle = orchestration._ClaudeCswapSessionHandle(
        session_id="conv_rot",
        resource_registry=registry,
        publish_event=MagicMock(),
        server_client=MagicMock(),
        event_dispatcher=None,
        bundle_dir=None,
        agent_name=None,
        agent_spec=None,
        skills_filter="all",
        auth_token_factory=None,
        resolve_launch_config=None,
        record_launch_config=None,
        rebind_bridge=None,
        bridge_dir=bridge_dir,
        terminal_id="term-claude-main",
        pinned_slot=None,
        config_dir=tmp_path / "slot1",
        rotation_lock=asyncio.Lock(),
        wake_event=asyncio.Event(),
    )
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_rot"] = handle
    try:
        with patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ):
            # Busy turn on unpinned session -> queues instead of killing the pane.
            code, payload = await orchestration.request_claude_cswap_rotation(
                "conv_rot", target_slot=2
            )
            assert code == 200
            assert payload["status"] == "queued"
            assert payload["slot"] == 2
            assert handle.pending_slot == 2
            assert handle.wake_event.is_set()

            # Idle turn on unpinned session -> executes rotation and relaunches.
            registry.session_turn_is_active.return_value = False
            prepared = cswap.PreparedCswapProfile(
                slot=slot2, config_dir=tmp_path / "slot2", is_default_profile=False
            )
            with (
                patch(
                    "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
                    new=AsyncMock(return_value=prepared),
                ),
                patch(
                    "omnigent.harnesses.claude_native.cswap.verify_config_dir_account_email",
                    return_value=slot2.email,
                ),
                patch(
                    "omnigent.runner.native.orchestration._auto_create_claude_terminal",
                    new=AsyncMock(),
                ) as relaunch_mock,
            ):
                code2, payload2 = await orchestration.request_claude_cswap_rotation(
                    "conv_rot", target_slot=2
                )
                assert code2 == 200
                assert payload2["status"] == "rotated"
                assert payload2["slot"] == 2
                registry.close_terminal.assert_awaited_once_with("conv_rot", "term-claude-main")
                relaunch_mock.assert_awaited_once()
                kwargs = relaunch_mock.call_args.kwargs
                assert kwargs["cswap_override_slot"] == 2
                assert kwargs["cswap_force_new_external_session_id"] is True
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_rot", None)


def test_find_account_slot_treats_non_ascii_digits_as_no_match() -> None:
    """Catches ``"²"`` (``str.isdigit()`` true) raising ValueError from ``int()``."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    assert cswap.find_account_slot(inv, "²") is None
    assert cswap.find_account_slot(inv, " 2 ") is None


def test_resolve_pinned_launch_slot_allows_only_explicit_account_changes() -> None:
    """Catches a user-requested rotation being refused on a pinned session, and implicit drift."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)

    explicit = cswap.resolve_pinned_launch_slot(
        inv,
        pinned_slot=1,
        pinned_email="alice@org-a.com",
        explicit_slot=2,
        session_id="conv_pinned",
    )
    assert explicit.number == 2

    forced = cswap.resolve_pinned_launch_slot(
        inv,
        pinned_slot=1,
        pinned_email="alice@org-a.com",
        force_rotate=True,
        session_id="conv_pinned",
    )
    assert forced.number == 2, "force_rotate must move off the pinned slot"

    # Implicit launch (resume): stays on the pin even though slot 1 is over threshold.
    implicit = cswap.resolve_pinned_launch_slot(
        inv, pinned_slot=1, pinned_email="alice@org-a.com", session_id="conv_pinned"
    )
    assert implicit.number == 1


@pytest.mark.parametrize(
    ("pinned_slot", "pinned_email"),
    [(None, "bob@org-b.com"), (1, "bob@org-b.com"), (2, "BOB@org-b.com")],
    ids=["email-only", "slot-reassigned", "slot-and-email-differ-in-case"],
)
def test_force_rotate_never_selects_the_pinned_account(
    pinned_slot: int | None, pinned_email: str
) -> None:
    """Catches rotation re-picking the pinned account on an email-only or stale-slot pin."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)

    forced = cswap.resolve_pinned_launch_slot(
        inv,
        pinned_slot=pinned_slot,
        pinned_email=pinned_email,
        force_rotate=True,
        session_id="conv_pinned",
    )

    assert forced.email.lower() != pinned_email.lower()


@pytest.mark.asyncio
async def test_explicit_rotation_request_on_pinned_session_rotates_instead_of_409(
    tmp_path: Path,
) -> None:
    """Catches ``session_account_pinned`` 409 / refusal for a user-requested account rotation."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot1 = inv.slot_by_number(1)
    slot2 = inv.slot_by_number(2)
    assert slot1 is not None and slot2 is not None

    registry = MagicMock()
    registry.session_turn_is_active.return_value = False
    registry.close_terminal = AsyncMock(return_value=True)
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    handle = orchestration._ClaudeCswapSessionHandle(
        session_id="conv_pinned",
        resource_registry=registry,
        publish_event=MagicMock(),
        server_client=MagicMock(),
        event_dispatcher=None,
        bundle_dir=None,
        agent_name=None,
        agent_spec=None,
        skills_filter="all",
        auth_token_factory=None,
        resolve_launch_config=None,
        record_launch_config=None,
        rebind_bridge=None,
        bridge_dir=bridge_dir,
        terminal_id="term-claude-main",
        pinned_slot=slot1,
        config_dir=tmp_path / "slot1",
        rotation_lock=asyncio.Lock(),
        wake_event=asyncio.Event(),
    )
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_pinned"] = handle
    slot2_dir = tmp_path / "slot2"
    _write_claude_identity(slot2_dir, "bob@org-b.com", "org-bbb")
    prepared = cswap.PreparedCswapProfile(
        slot=slot2, config_dir=slot2_dir, is_default_profile=False
    )
    try:
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
                new=AsyncMock(return_value=prepared),
            ),
            patch(
                "omnigent.runner.native.orchestration._auto_create_claude_terminal",
                new=AsyncMock(),
            ) as relaunch_mock,
        ):
            code, payload = await orchestration.request_claude_cswap_rotation(
                "conv_pinned", target_slot=2
            )
        assert code == 200, payload
        assert payload["status"] == "rotated"
        assert payload["slot"] == 2
        kwargs = relaunch_mock.call_args.kwargs
        assert kwargs["cswap_override_slot"] == 2
        assert kwargs["cswap_force_new_external_session_id"] is True
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_pinned", None)


@pytest.mark.asyncio
async def test_launch_path_refuses_live_login_drift_and_explicit_override(
    tmp_path: Path,
) -> None:
    """Orchestration-level launch path tests for items 1 and 2."""
    from types import SimpleNamespace

    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot1 = inv.slot_by_number(1)
    assert slot1 is not None

    workspace = tmp_path / "repo"
    workspace.mkdir()
    session_init = SimpleNamespace(
        snapshot=SimpleNamespace(
            workspace=str(workspace),
            external_session_id="ext-1",
            labels={
                cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@org-a.com",
                cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-aaa",
            },
        ),
        fork_source_external_id=None,
    )
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    ok_resp = MagicMock()
    ok_resp.status_code = 200
    ok_resp.json.return_value = {}
    server_client = MagicMock()
    server_client.get = AsyncMock(return_value=ok_resp)
    server_client.patch = AsyncMock(return_value=ok_resp)

    with (
        patch(
            "omnigent.runner.native.orchestration._load_claude_launch_metadata",
            new=AsyncMock(
                return_value=orchestration._ClaudeSessionLaunchMetadata(
                    external_session_id="ext-1",
                )
            ),
        ),
        patch(
            "omnigent.inference_config.binding_for_harness",
            return_value=None,
        ),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
    ):
        # Item 1: live-login refusal in prepare_slot_config_dir fails launch with CswapError.
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
                new=AsyncMock(
                    side_effect=cswap.CswapError(
                        "slot 1 (alice@org-a.com) has no isolated profile; "
                        "run `claude-swap session setup 1` once while it is active"
                    )
                ),
            ),
            pytest.raises(cswap.CswapError, match="has no isolated profile"),
        ):
            await orchestration._auto_create_claude_terminal(
                "conv_launch_1",
                registry,
                MagicMock(),
                server_client=server_client,
                session_init=session_init,
            )

        # Item 2: prepared profile with mismatched .claude.json email fails launch with CswapError.
        bad_dir = tmp_path / "bad-profile"
        bad_dir.mkdir()
        (bad_dir / ".claude.json").write_text(
            json.dumps(
                {
                    "oauthAccount": {
                        "emailAddress": "wrong@example.com",
                        "organizationUuid": "org-aaa",
                    }
                }
            ),
            encoding="utf-8",
        )
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
                new=AsyncMock(
                    return_value=cswap.PreparedCswapProfile(
                        slot=slot1, config_dir=bad_dir, is_default_profile=False
                    )
                ),
            ),
            pytest.raises(cswap.CswapError, match="email mismatch at startup"),
        ):
            await orchestration._auto_create_claude_terminal(
                "conv_launch_2",
                registry,
                MagicMock(),
                server_client=server_client,
                session_init=session_init,
            )


@pytest.mark.asyncio
async def test_over_threshold_patch_http_error_logs_session_and_label(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Catches silent non-2xx PATCH failure when updating over-threshold label."""
    import httpx

    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot1 = inv.slot_by_number(1)
    assert slot1 is not None

    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_patch_err")
    err_resp = httpx.Response(500, request=req)
    server_client = MagicMock()
    server_client.patch = AsyncMock(return_value=err_resp)

    handle = orchestration._ClaudeCswapSessionHandle(
        session_id="conv_patch_err",
        resource_registry=MagicMock(),
        publish_event=MagicMock(),
        server_client=server_client,
        event_dispatcher=None,
        bundle_dir=None,
        agent_name=None,
        agent_spec=None,
        skills_filter="all",
        auth_token_factory=None,
        resolve_launch_config=None,
        record_launch_config=None,
        rebind_bridge=None,
        bridge_dir=tmp_path / "bridge",
        terminal_id="term-claude-main",
        pinned_slot=slot1,
        config_dir=tmp_path / "slot1",
        rotation_lock=asyncio.Lock(),
        wake_event=asyncio.Event(),
    )
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_patch_err"] = handle
    try:
        cfg = cswap.CswapRotationConfig(enabled=True, poll_interval_s=0.01)
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_config",
                return_value=cfg,
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
            caplog.at_level("ERROR", logger=orchestration.__name__),
        ):
            task = asyncio.create_task(
                orchestration._monitor_claude_cswap_rotation("conv_patch_err", handle)
            )
            handle.wake_event.set()
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert any(
            "conv_patch_err" in record.message
            and cswap.CLAUDE_ACCOUNT_OVER_THRESHOLD_LABEL_KEY in record.message
            for record in caplog.records
        )
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_patch_err", None)


def test_env_allowlist_and_client_event_type_wired() -> None:
    assert "OMNIGENT_CLAUDE_CSWAP_ROTATION" in _RUNNER_ENV_ALLOWLIST
    assert "CSWAP_DATA_DIR" in _RUNNER_ENV_ALLOWLIST
    assert _ROTATE_CLAUDE_ACCOUNT_TYPE == "rotate_claude_account"
    assert _ROTATE_CLAUDE_ACCOUNT_TYPE in CLIENT_SESSION_EVENT_TYPES


@pytest.mark.asyncio
async def test_legacy_resume_without_session_init_preserves_account_pin(
    tmp_path: Path,
) -> None:
    """Item 1: legacy resume (session_init=None, no cached handle) keeps pinned slot."""
    from types import SimpleNamespace

    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    # Slot 1 is active and hot; slot 2 is the pinned slot for this session.
    slot2 = inv.slot_by_number(2)
    assert slot2 is not None and inv.active_account_number == 1

    workspace = tmp_path / "repo"
    workspace.mkdir()
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    get_resp = MagicMock()
    get_resp.status_code = 200
    get_resp.json.return_value = {
        "external_session_id": "ext-legacy-1",
        "labels": {
            cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "2",
            cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "bob@org-b.com",
            cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-bbb",
        },
    }
    server_client = MagicMock()
    server_client.get = AsyncMock(return_value=get_resp)
    server_client.patch = AsyncMock(return_value=get_resp)

    captured_slots: list[int] = []

    async def _capture_prepare(slot: cswap.CswapAccountSlot, _inv: cswap.CswapInventory) -> None:
        captured_slots.append(slot.number)
        raise cswap.CswapError("stop-after-slot-selection")

    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_legacy_resume", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
            return_value=True,
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
            new=AsyncMock(side_effect=_capture_prepare),
        ),
        pytest.raises(cswap.CswapError, match="stop-after-slot-selection"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_legacy_resume",
            registry,
            MagicMock(),
            server_client=server_client,
            session_init=None,
        )

    assert captured_slots == [2]


def test_verify_config_dir_account_email_fails_closed(tmp_path: Path) -> None:
    """Item 2: missing, malformed, empty .claude.json or missing org must fail CLOSED."""
    # Missing .claude.json
    missing_dir = tmp_path / "missing"
    missing_dir.mkdir()
    with pytest.raises(cswap.CswapError, match="could not be confirmed"):
        cswap.verify_config_dir_account_email(
            missing_dir, "alice@org-a.com", expected_org="org-aaa", session_id="s1"
        )

    # Malformed JSON
    malformed_dir = tmp_path / "malformed"
    malformed_dir.mkdir()
    (malformed_dir / ".claude.json").write_text("{not-json", encoding="utf-8")
    with pytest.raises(cswap.CswapError, match="could not be confirmed"):
        cswap.verify_config_dir_account_email(
            malformed_dir, "alice@org-a.com", expected_org="org-aaa", session_id="s2"
        )

    # Empty JSON object
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    (empty_dir / ".claude.json").write_text("{}", encoding="utf-8")
    with pytest.raises(cswap.CswapError, match="could not be confirmed"):
        cswap.verify_config_dir_account_email(
            empty_dir, "alice@org-a.com", expected_org="org-aaa", session_id="s3"
        )

    # Email matches, but organizationUuid is missing when expected_org is set
    no_org_dir = tmp_path / "no-org"
    no_org_dir.mkdir()
    (no_org_dir / ".claude.json").write_text(
        json.dumps({"oauthAccount": {"emailAddress": "alice@org-a.com"}}),
        encoding="utf-8",
    )
    with pytest.raises(cswap.CswapError, match="organization could not be confirmed"):
        cswap.verify_config_dir_account_email(
            no_org_dir, "alice@org-a.com", expected_org="org-aaa", session_id="s4"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [500, 429])
async def test_pin_patch_failure_aborts_before_terminal_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """A rate-limited pin PATCH must not delay launch past its initialization deadline."""
    from types import SimpleNamespace

    import httpx

    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot2 = inv.slot_by_number(2)
    assert slot2 is not None

    workspace = tmp_path / "repo"
    workspace.mkdir()
    profile_dir = tmp_path / "slot2-profile"
    profile_dir.mkdir()
    (profile_dir / ".claude.json").write_text(
        json.dumps(
            {
                "oauthAccount": {
                    "emailAddress": "bob@org-b.com",
                    "organizationUuid": "org-bbb",
                }
            }
        ),
        encoding="utf-8",
    )

    session_init = SimpleNamespace(
        snapshot=SimpleNamespace(
            workspace=str(workspace),
            external_session_id=None,
            labels={},
            reasoning_effort=None,
            model_override=None,
            cost_control_mode_override=None,
            harness_override=None,
            own_cost_usd=None,
            parent_session_id=None,
            model_dump=dict,
        ),
        fork_source_external_id=None,
    )
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock()
    publish_event = MagicMock()

    waits: list[float] = []

    async def record_wait(delay: float) -> None:
        waits.append(delay)
        raise RuntimeError("unexpected retry wait")

    monkeypatch.setattr("omnigent.util.http_retry._sleep", record_wait)
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status, headers={"Retry-After": "20"})

    server_client = httpx.AsyncClient(
        base_url="http://test", transport=httpx.MockTransport(handle)
    )

    with (
        patch(
            "omnigent.runner.native.orchestration._load_claude_launch_metadata",
            new=AsyncMock(return_value=orchestration._ClaudeSessionLaunchMetadata()),
        ),
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
            return_value=True,
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
            new=AsyncMock(
                return_value=cswap.PreparedCswapProfile(
                    slot=slot2, config_dir=profile_dir, is_default_profile=False
                )
            ),
        ),
        pytest.raises(cswap.CswapError, match="Failed to persist pinned Claude account labels"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_patch_500",
            registry,
            publish_event,
            server_client=server_client,
            session_init=session_init,
        )

    await server_client.aclose()
    assert waits == []
    assert len(requests) == 1
    registry.launch_required_terminal.assert_not_awaited()
    publish_event.assert_not_called()


@pytest.mark.asyncio
async def test_monitor_retries_over_threshold_label_patch_after_failure(tmp_path: Path) -> None:
    """Item 4: failed over-threshold PATCH must be retried on the next poll."""
    import httpx

    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot1 = inv.slot_by_number(1)
    assert slot1 is not None

    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_retry")
    err_resp = httpx.Response(500, request=req)
    ok_resp = httpx.Response(200, request=req)

    patch_mock = AsyncMock(side_effect=[err_resp, ok_resp, ok_resp])
    server_client = MagicMock()
    server_client.patch = patch_mock

    handle = orchestration._ClaudeCswapSessionHandle(
        session_id="conv_retry",
        resource_registry=MagicMock(),
        publish_event=MagicMock(),
        server_client=server_client,
        event_dispatcher=None,
        bundle_dir=None,
        agent_name=None,
        agent_spec=None,
        skills_filter="all",
        auth_token_factory=None,
        resolve_launch_config=None,
        record_launch_config=None,
        rebind_bridge=None,
        bridge_dir=tmp_path / "bridge",
        terminal_id="term-claude-main",
        pinned_slot=slot1,
        config_dir=tmp_path / "slot1",
        rotation_lock=asyncio.Lock(),
        wake_event=asyncio.Event(),
    )
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_retry"] = handle
    try:
        cfg = cswap.CswapRotationConfig(enabled=True, poll_interval_s=0.01)
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_config",
                return_value=cfg,
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
        ):
            task = asyncio.create_task(
                orchestration._monitor_claude_cswap_rotation("conv_retry", handle)
            )
            # First wake: fails with 500; second wake: retries and succeeds; third wake: no-op.
            for _ in range(4):
                handle.wake_event.set()
                await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert patch_mock.await_count == 2
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_retry", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_kind", ["http_500", "timeout"])
@pytest.mark.parametrize("rotation_enabled", [True, False], ids=["rotation_on", "rotation_off"])
async def test_legacy_metadata_failure_aborts_launch_without_picking_slot(
    tmp_path: Path,
    failure_kind: str,
    rotation_enabled: bool,
) -> None:
    """GET 500 or timeout on legacy resume must raise and not launch.

    Bug: with rotation disabled the guard sat inside the rotation-eligibility
    branch, so a failed metadata read launched a possibly pinned session on
    the shared default account.
    """
    from types import SimpleNamespace

    import httpx

    workspace = tmp_path / "repo"
    workspace.mkdir()
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock()

    req = httpx.Request("GET", "http://test/v1/sessions/conv_meta_err")
    server_client = MagicMock()
    server_client.patch = AsyncMock(return_value=httpx.Response(200, request=req))
    if failure_kind == "http_500":
        server_client.get = AsyncMock(return_value=httpx.Response(500, request=req))
    else:
        server_client.get = AsyncMock(side_effect=httpx.ReadTimeout("timed out", request=req))

    prepare_mock = AsyncMock()
    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_meta_err", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
            return_value=rotation_enabled,
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
            return_value="/usr/bin/cswap",
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
            new=prepare_mock,
        ),
        pytest.raises(cswap.CswapError, match="Could not load session metadata"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_meta_err",
            registry,
            MagicMock(),
            server_client=server_client,
            session_init=None,
        )

    prepare_mock.assert_not_awaited()
    registry.launch_required_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_explicit_slot_persists_pin_even_when_transcript_synthesis_raises_oserror(
    tmp_path: Path,
) -> None:
    """Round 5 Item 2: OSError from transcript synthesis must not skip pin PATCH before launch."""
    from types import SimpleNamespace

    import httpx

    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    slot2 = inv.slot_by_number(2)
    assert slot2 is not None

    workspace = tmp_path / "repo"
    workspace.mkdir()
    profile_dir = tmp_path / "slot2-profile"
    profile_dir.mkdir()
    (profile_dir / ".claude.json").write_text(
        json.dumps(
            {
                "oauthAccount": {
                    "emailAddress": "bob@org-b.com",
                    "organizationUuid": "org-bbb",
                }
            }
        ),
        encoding="utf-8",
    )

    session_init = SimpleNamespace(
        snapshot=SimpleNamespace(
            workspace=str(workspace),
            external_session_id=None,
            labels={},
            reasoning_effort=None,
            model_override=None,
            cost_control_mode_override=None,
            harness_override=None,
            own_cost_usd=None,
            parent_session_id=None,
            model_dump=dict,
        ),
        fork_source_external_id=None,
    )

    call_order: list[str] = []
    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_oserr")

    async def _record_patch(*args: object, **kwargs: object) -> httpx.Response:
        call_order.append("patch")
        return httpx.Response(200, request=req)

    async def _stop_at_launch(*args: object, **kwargs: object) -> None:
        call_order.append("launch")
        raise RuntimeError("stop-at-launch")

    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=_stop_at_launch)

    server_client = MagicMock()
    server_client.patch = AsyncMock(side_effect=_record_patch)

    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_oserr", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
            return_value=True,
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
            new=AsyncMock(
                return_value=cswap.PreparedCswapProfile(
                    slot=slot2, config_dir=profile_dir, is_default_profile=False
                )
            ),
        ),
        patch(
            "omnigent.harnesses.claude_native.main._ensure_local_claude_resume_transcript",
            new=AsyncMock(side_effect=OSError("disk full")),
        ),
        pytest.raises(RuntimeError, match="stop-at-launch"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_oserr",
            registry,
            MagicMock(),
            server_client=server_client,
            session_init=session_init,
            cswap_override_slot=2,
            cswap_override_email=slot2.email,
            cswap_force_new_external_session_id=True,
        )

    assert call_order == ["patch", "launch"]
    assert server_client.patch.await_count == 1
    patch_json = server_client.patch.await_args.kwargs["json"]
    assert patch_json["labels"][cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY] == "2"


@pytest.mark.parametrize(
    ("slot_number", "email", "org"),
    [(2, "bob@org-b.com", "org-bbb"), (5, "solo@example.com", None)],
    ids=["new-account-has-org", "new-account-has-no-org"],
)
@pytest.mark.asyncio
async def test_explicit_rotation_repins_session_labels_to_new_account(
    tmp_path: Path, slot_number: int, email: str, org: str | None
) -> None:
    """Catches a rotated session keeping the OLD email/org pin labels (or failing to launch)."""
    from types import SimpleNamespace

    import httpx

    listing = json.loads(SAMPLE_LIST_JSON)
    listing["accounts"].append(
        {
            "number": 5,
            "email": "solo@example.com",
            "active": False,
            "plan": "pro",
            "usageStatus": "ok",
            "usage": {"sevenDay": {"pct": 10.0}},
        }
    )
    inv = cswap.parse_cswap_list_json(json.dumps(listing))
    slot2 = inv.slot_by_number(slot_number)
    assert slot2 is not None

    workspace = tmp_path / "repo"
    workspace.mkdir()
    profile_dir = tmp_path / "slot2-profile"
    profile_dir.mkdir()
    (profile_dir / ".claude.json").write_text(
        json.dumps(
            {
                "oauthAccount": {
                    "emailAddress": email,
                    **({"organizationUuid": org} if org else {}),
                }
            }
        ),
        encoding="utf-8",
    )
    # The session is pinned to slot 1 (alice) before the rotation.
    session_init = SimpleNamespace(
        snapshot=SimpleNamespace(
            workspace=str(workspace),
            external_session_id=None,
            labels={
                cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@org-a.com",
                cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-aaa",
            },
            reasoning_effort=None,
            model_override=None,
            cost_control_mode_override=None,
            harness_override=None,
            own_cost_usd=None,
            parent_session_id=None,
            model_dump=dict,
        ),
        fork_source_external_id=None,
    )
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("stop-at-launch"))
    request = httpx.Request("PATCH", "http://test/v1/sessions/conv_repin")
    server_client = MagicMock()
    server_client.patch = AsyncMock(return_value=httpx.Response(200, request=request))

    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_repin", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
            new=AsyncMock(
                return_value=cswap.PreparedCswapProfile(
                    slot=slot2, config_dir=profile_dir, is_default_profile=False
                )
            ),
        ),
        patch(
            "omnigent.harnesses.claude_native.main._ensure_local_claude_resume_transcript",
            new=AsyncMock(side_effect=OSError("disk full")),
        ),
        pytest.raises(RuntimeError, match="stop-at-launch"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_repin",
            registry,
            MagicMock(),
            server_client=server_client,
            session_init=session_init,
            cswap_override_slot=slot_number,
            cswap_override_email=email,
            cswap_force_new_external_session_id=True,
        )

    assert server_client.patch.await_args is not None
    labels = server_client.patch.await_args.kwargs["json"]["labels"]
    assert labels[cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY] == str(slot_number)
    assert labels[cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY] == email
    # An empty value deletes the label; the old org must not outlive the rotation.
    assert labels[cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY] == (org or "")


def test_inventory_entry_without_email_exposes_null_email_not_a_synthetic_one() -> None:
    """Catches an email-less slot surfacing as ``account-N``, which no selector accepts."""
    inv = cswap.parse_cswap_list_json(
        json.dumps({"accounts": [{"number": 3, "usageStatus": "ok", "usage": {}}]})
    )
    slot = inv.slot_by_number(3)
    assert slot is not None

    wire = cswap.account_to_wire(slot)

    assert wire["email"] is None
    assert wire["slot"] == 3
    assert cswap.find_account_slot(inv, "account-3") is None
    assert cswap.find_account_slot(inv, 3) is slot


@pytest.mark.parametrize(
    "selector",
    [2.0, 2.5, True, "account-3", "٢", " 2 ", "2\n", " bob@org-b.com", "bob@org-b.com "],
)
def test_account_selector_rejects_floats_and_non_selectors(selector: object) -> None:
    """Catches a JSON float such as 2.0 being accepted as slot 2."""
    with pytest.raises(ValueError):
        cswap.parse_account_selector(selector)


def _rotation_handle(
    tmp_path: Path, session_id: str, pinned: cswap.CswapAccountSlot | None
) -> orchestration._ClaudeCswapSessionHandle:
    return orchestration._ClaudeCswapSessionHandle(
        session_id=session_id,
        resource_registry=MagicMock(),
        publish_event=MagicMock(),
        server_client=MagicMock(),
        event_dispatcher=None,
        bundle_dir=None,
        agent_name=None,
        agent_spec=None,
        skills_filter="all",
        auth_token_factory=None,
        resolve_launch_config=None,
        record_launch_config=None,
        rebind_bridge=None,
        bridge_dir=tmp_path,
        terminal_id="term-claude-main",
        pinned_slot=pinned,
        config_dir=tmp_path / "slot1",
        rotation_lock=asyncio.Lock(),
        wake_event=asyncio.Event(),
    )


def _reassigned_inventory(
    *, bob_slot: int | None, slot2_email: str | None
) -> cswap.CswapInventory:
    """Alice on 1, ``slot2_email`` (or none) on 2, and optionally Bob moved to ``bob_slot``."""
    accounts: list[dict[str, object]] = [
        {"number": 1, "email": "alice@org-a.com", "usageStatus": "ok", "usage": {}},
        {"number": 2, "usageStatus": "ok", "usage": {}}
        if slot2_email is None
        else {"number": 2, "email": slot2_email, "usageStatus": "ok", "usage": {}},
    ]
    if bob_slot is not None:
        accounts.append(
            {"number": bob_slot, "email": "bob@org-b.com", "usageStatus": "ok", "usage": {}}
        )
    return cswap.parse_cswap_list_json(json.dumps({"accounts": accounts}))


async def _run_monitor_once(
    handle: orchestration._ClaudeCswapSessionHandle, inventory: cswap.CswapInventory
) -> MagicMock:
    async def _load_once() -> cswap.CswapInventory:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(handle.session_id, None)
        return inventory

    orchestration._CLAUDE_CSWAP_SESSIONS[handle.session_id] = handle
    handle.wake_event.set()
    try:
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_config",
                return_value=cswap.CswapRotationConfig(enabled=True, poll_interval_s=0.01),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async", new=_load_once
            ),
            patch(
                "omnigent.runner.native.orchestration._schedule_claude_cswap_rotation"
            ) as schedule,
        ):
            await orchestration._monitor_claude_cswap_rotation(handle.session_id, handle)
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(handle.session_id, None)
    return schedule


@pytest.mark.asyncio
async def test_queued_rotation_follows_the_requested_account_after_slot_reassignment(
    tmp_path: Path,
) -> None:
    """Catches a queued rotation to Bob switching to whoever now holds Bob's old slot."""
    handle = _rotation_handle(
        tmp_path, "conv_queued_email", cswap.CswapAccountSlot(number=1, email="alice@org-a.com")
    )
    handle.pending_slot, handle.pending_email, handle.pending_force = 2, "bob@org-b.com", True

    schedule = await _run_monitor_once(
        handle, _reassigned_inventory(bob_slot=5, slot2_email="carol@org-c.com")
    )

    schedule.assert_called_once()
    assert schedule.call_args.kwargs["target_slot"].email == "bob@org-b.com"


@pytest.mark.asyncio
async def test_queued_slot_only_rotation_is_dropped_when_the_slot_gains_another_account(
    tmp_path: Path,
) -> None:
    """Catches an email-less queued slot rotating into a different account assigned later."""
    handle = _rotation_handle(
        tmp_path, "conv_queued_slot", cswap.CswapAccountSlot(number=1, email="alice@org-a.com")
    )
    handle.pending_slot, handle.pending_email, handle.pending_force = 2, None, True

    schedule = await _run_monitor_once(
        handle, _reassigned_inventory(bob_slot=None, slot2_email="carol@org-c.com")
    )

    schedule.assert_not_called()
    assert handle.pending_slot is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("inventory", "expected_code", "expected"),
    [
        (_reassigned_inventory(bob_slot=5, slot2_email="carol@org-c.com"), 200, 5),
        (_reassigned_inventory(bob_slot=None, slot2_email="carol@org-c.com"), 409, None),
    ],
    ids=["account-moved", "account-gone"],
)
async def test_rotation_request_resolves_the_account_by_email(
    tmp_path: Path, inventory: cswap.CswapInventory, expected_code: int, expected: int | None
) -> None:
    """Catches a rotation request landing on the stale slot, or hiding that the account is gone."""
    handle = _rotation_handle(
        tmp_path, "conv_by_email", cswap.CswapAccountSlot(number=1, email="alice@org-a.com")
    )
    handle.resource_registry.session_turn_is_active.return_value = True
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_by_email"] = handle
    try:
        with patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inventory),
        ):
            code, payload = await orchestration.request_claude_cswap_rotation(
                "conv_by_email", target_slot=2, target_email="bob@org-b.com"
            )
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_by_email", None)

    assert code == expected_code, payload
    if expected is None:
        assert payload["error"] == "session_account_pinned"
    else:
        assert payload["status"] == "queued" and payload["slot"] == expected
        assert handle.pending_email == "bob@org-b.com"


def test_runner_409_session_account_pinned_stays_a_409_on_the_rotation_event() -> None:
    """Catches the pinned-account refusal collapsing into a generic conflict/500."""
    from types import SimpleNamespace

    from omnigent.errors import ErrorCode, OmnigentError
    from omnigent.server.routes.sessions.routes_events import _rotate_claude_account_runner_ack

    runner_result = SimpleNamespace(
        status_code=409,
        body=json.dumps({"error": "session_account_pinned", "detail": "slot moved"}),
    )

    with pytest.raises(OmnigentError) as raised:
        _rotate_claude_account_runner_ack(runner_result)

    assert raised.value.code == ErrorCode.SESSION_ACCOUNT_PINNED


@pytest.mark.parametrize(
    ("slot2_email", "requested_email"),
    [
        ("carol@org-c.com", "bob@org-b.com"),  # reassigned to another account
        ("alice@org-a.com", "bob@org-b.com"),  # reassigned to the currently pinned account
        ("bob@org-b.com", None),  # requested as an email-less slot, now holds an email
    ],
)
def test_explicit_rotation_handoff_rejects_a_slot_that_changed_account(
    slot2_email: str, requested_email: str | None
) -> None:
    """Catches the final launch reloading the inventory and switching to whoever holds the slot."""
    inventory = _reassigned_inventory(bob_slot=None, slot2_email=slot2_email)

    with pytest.raises(cswap.CswapPinnedAccountError):
        cswap.resolve_pinned_launch_slot(
            inventory,
            pinned_slot=1,
            pinned_email="alice@org-a.com",
            explicit_slot=2,
            explicit_email=requested_email,
            verify_explicit_identity=True,
            force_rotate=True,
        )


def test_explicit_rotation_handoff_accepts_the_account_it_resolved() -> None:
    """Catches the identity check rejecting the unchanged target (case-insensitive email)."""
    with_email = cswap.resolve_pinned_launch_slot(
        _reassigned_inventory(bob_slot=None, slot2_email="Bob@Org-B.com"),
        pinned_slot=1,
        explicit_slot=2,
        explicit_email="bob@org-b.com",
        verify_explicit_identity=True,
        force_rotate=True,
    )
    emailless = cswap.resolve_pinned_launch_slot(
        _reassigned_inventory(bob_slot=None, slot2_email=None),
        pinned_slot=1,
        explicit_slot=2,
        verify_explicit_identity=True,
        force_rotate=True,
    )

    assert with_email.number == 2 and emailless.number == 2


@pytest.mark.asyncio
async def test_rotation_request_is_a_409_when_the_slot_moves_before_the_relaunch(
    tmp_path: Path,
) -> None:
    """Catches the relaunch's pinned-account refusal surfacing as a 503 rotation failure."""
    inventory = _reassigned_inventory(bob_slot=None, slot2_email="bob@org-b.com")
    slot2 = inventory.slot_by_number(2)
    assert slot2 is not None
    handle = _rotation_handle(
        tmp_path, "conv_handoff", cswap.CswapAccountSlot(number=1, email="alice@org-a.com")
    )
    handle.resource_registry.session_turn_is_active.return_value = False
    handle.resource_registry.close_terminal = AsyncMock(return_value=True)
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_handoff"] = handle
    try:
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inventory),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir_async",
                new=AsyncMock(
                    return_value=cswap.PreparedCswapProfile(
                        slot=slot2, config_dir=tmp_path / "slot2", is_default_profile=False
                    )
                ),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.verify_config_dir_account_email",
                return_value=slot2.email,
            ),
            patch(
                "omnigent.runner.native.orchestration._auto_create_claude_terminal",
                new=AsyncMock(side_effect=cswap.CswapPinnedAccountError("slot #2 moved")),
            ) as relaunch,
        ):
            code, payload = await orchestration.request_claude_cswap_rotation(
                "conv_handoff", target_slot=2, target_email="bob@org-b.com"
            )
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_handoff", None)

    assert (code, payload["error"]) == (409, "session_account_pinned"), payload
    # The relaunch receives the resolved identity, not just the slot number.
    assert relaunch.call_args.kwargs["cswap_override_email"] == "bob@org-b.com"


@pytest.mark.asyncio
async def test_queued_rotation_is_not_replaced_by_a_request_that_lands_during_inventory_load(
    tmp_path: Path,
) -> None:
    """Catches the monitor pairing the old queued slot with the identity of a newer request."""
    handle = _rotation_handle(
        tmp_path, "conv_queue_race", cswap.CswapAccountSlot(number=1, email="alice@org-a.com")
    )
    handle.pending_slot, handle.pending_email, handle.pending_force = 2, "bob@org-b.com", True
    inventory = cswap.parse_cswap_list_json(
        json.dumps(
            {
                "accounts": [
                    {"number": 1, "email": "alice@org-a.com", "usageStatus": "ok", "usage": {}},
                    {"number": 2, "email": "bob@org-b.com", "usageStatus": "ok", "usage": {}},
                    {"number": 3, "usageStatus": "ok", "usage": {}},
                ]
            }
        )
    )

    async def _load_while_a_newer_request_queues() -> cswap.CswapInventory:
        # The newer explicit request replaces the queued rotation while the monitor awaits.
        handle.pending_slot, handle.pending_email, handle.pending_force = 3, None, True
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(handle.session_id, None)
        return inventory

    orchestration._CLAUDE_CSWAP_SESSIONS[handle.session_id] = handle
    handle.wake_event.set()
    try:
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_config",
                return_value=cswap.CswapRotationConfig(enabled=True, poll_interval_s=0.01),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=_load_while_a_newer_request_queues,
            ),
            patch(
                "omnigent.runner.native.orchestration._schedule_claude_cswap_rotation"
            ) as schedule,
        ):
            await orchestration._monitor_claude_cswap_rotation(handle.session_id, handle)
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(handle.session_id, None)

    assert not any(call.kwargs["target_slot"].number == 2 for call in schedule.call_args_list), (
        "scheduled the stale slot 2"
    )
    # The newer request survives intact for the next pass.
    assert (handle.pending_slot, handle.pending_email) == (3, None)


def test_explicit_rotation_handoff_is_a_pinned_account_error_when_the_slot_vanished() -> None:
    """Catches a vanished rotation target surfacing as a generic 503 instead of a 409."""
    inventory = _reassigned_inventory(bob_slot=None, slot2_email=None)

    with pytest.raises(cswap.CswapPinnedAccountError):
        cswap.resolve_pinned_launch_slot(
            inventory,
            pinned_slot=1,
            pinned_email="alice@org-a.com",
            explicit_slot=9,
            explicit_email="bob@org-b.com",
            verify_explicit_identity=True,
            force_rotate=True,
        )


@pytest.mark.parametrize(
    "pin",
    [
        {"pinned_slot": 9, "pinned_email": "bob@org-b.com"},  # pinned slot vanished
        {"pinned_slot": None, "pinned_email": "bob@org-b.com"},  # pinned account vanished
    ],
    ids=["slot-gone", "account-gone"],
)
def test_resume_is_a_pinned_account_error_when_the_pinned_account_vanished(
    pin: dict[str, object],
) -> None:
    """Catches a resume of a vanished pinned account surfacing as a 503 instead of a 409."""
    with pytest.raises(cswap.CswapPinnedAccountError):
        cswap.resolve_pinned_launch_slot(
            _reassigned_inventory(bob_slot=None, slot2_email="carol@org-c.com"), **pin
        )


@pytest.mark.parametrize(
    ("expected_email", "expected_org"),
    [("bob@org-b.com", None), (None, "org-bbb")],
    ids=["email", "organization"],
)
def test_prepared_config_holding_another_account_is_a_pinned_account_error(
    tmp_path: Path, expected_email: str | None, expected_org: str | None
) -> None:
    """Catches a prepared config for a different account failing as a generic cswap error."""
    (tmp_path / ".claude.json").write_text(
        json.dumps(
            {"oauthAccount": {"emailAddress": "carol@org-c.com", "organizationUuid": "org-ccc"}}
        )
    )

    with pytest.raises(cswap.CswapPinnedAccountError):
        cswap.verify_config_dir_account_email(
            tmp_path, expected_email, expected_org=expected_org, session_id="conv"
        )


def _write_claude_identity(config_dir: Path, email: str, org: str) -> None:
    config_dir.mkdir(parents=True, exist_ok=True)
    (config_dir / ".claude.json").write_text(
        json.dumps({"oauthAccount": {"emailAddress": email, "organizationUuid": org}}),
        encoding="utf-8",
    )


def _healthy_active_slot_inventory(*, active_slot: int = 1) -> cswap.CswapInventory:
    return cswap.CswapInventory(
        active_account_number=active_slot,
        accounts=(
            cswap.CswapAccountSlot(
                number=1,
                email="alice@example.com",
                organization_uuid="org-a",
                active=(active_slot == 1),
                usage_status="ok",
                five_hour_pct=10.0,
                seven_day_pct=20.0,
            ),
            cswap.CswapAccountSlot(
                number=2,
                email="bob@example.com",
                organization_uuid="org-b",
                active=(active_slot == 2),
                usage_status="ok",
                five_hour_pct=50.0,
                seven_day_pct=50.0,
            ),
        ),
    )


def _launch_session_init(
    workspace: Path,
    *,
    labels: dict[str, str] | None = None,
    external_session_id: str | None = None,
) -> object:
    from types import SimpleNamespace

    return SimpleNamespace(
        snapshot=SimpleNamespace(
            workspace=str(workspace),
            external_session_id=external_session_id,
            labels=dict(labels or {}),
            reasoning_effort=None,
            model_override=None,
            cost_control_mode_override=None,
            harness_override=None,
            own_cost_usd=None,
            parent_session_id=None,
            model_dump=dict,
        ),
        fork_source_external_id=None,
    )


@pytest.mark.asyncio
async def test_active_slot_launch_starts_on_default_profile_with_pin_labels(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end active-slot launch through runner HTTP seam with fake claude binary."""
    import asyncio
    import os
    import stat
    from typing import Any

    import httpx

    from omnigent.runner.app import create_runner_app
    from omnigent.terminals.registry import TerminalRegistry

    sid = "conv_active_launch_e2e"
    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))
    monkeypatch.setenv("OMNIGENT_CLAUDE_CSWAP_ROTATION", "1")
    monkeypatch.setenv("RUNNER_SERVER_URL", "http://broker.test")
    monkeypatch.setenv("OMNIGENT_RUNNER_WORKSPACE", str(workspace))

    env_record = tmp_path / "claude_env.json"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_claude = bin_dir / "claude"
    fake_claude.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, pathlib, sys, time\n"
        "if '--version' in sys.argv or '-v' in sys.argv:\n"
        "    print('2.1.0 (Claude Code)')\n"
        "    sys.exit(0)\n"
        "if '--help' in sys.argv or '-h' in sys.argv:\n"
        "    print('--effort --permission-mode --plugin-dir --settings --append-system-prompt')\n"
        "    sys.exit(0)\n"
        "if '-p' in sys.argv or '--print' in sys.argv:\n"
        "    sys.exit(0)\n"
        f"pathlib.Path({str(env_record)!r}).write_text(\n"
        "    json.dumps({'CLAUDE_CONFIG_DIR': os.environ.get('CLAUDE_CONFIG_DIR'), "
        "'HOME': os.environ.get('HOME'), 'argv': sys.argv[1:]}),\n"
        "    encoding='utf-8',\n"
        ")\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )
    fake_claude.chmod(fake_claude.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ.get('PATH', '')}")
    monkeypatch.setenv("OMNIGENT_CLAUDE_PATH", str(fake_claude))

    inv = _healthy_active_slot_inventory(active_slot=1)
    patched_payloads: list[dict[str, Any]] = []

    def _broker_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/sessions/{sid}":
            return httpx.Response(
                200,
                json={
                    "id": sid,
                    "object": "session",
                    "workspace": str(workspace),
                    "metadata": {"workspace": str(workspace)},
                    "labels": {},
                },
            )
        if request.method == "PATCH" and request.url.path == f"/v1/sessions/{sid}":
            patched_payloads.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": sid})
        return httpx.Response(200, json={"data": []})

    server_client = httpx.AsyncClient(
        base_url="http://broker.test",
        transport=httpx.MockTransport(_broker_handler),
    )

    terminal_registry = TerminalRegistry()
    app = create_runner_app(
        server_client=server_client,
        terminal_registry=terminal_registry,
    )
    transport = httpx.ASGITransport(app=app)
    orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
    orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid, None)
    try:
        with (
            patch("omnigent.inference_config.binding_for_harness", return_value=None),
            patch(
                "omnigent.inference_config.load_runtime_inference_config",
                return_value=MagicMock(),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.prepare_slot_config_dir",
                wraps=cswap.prepare_slot_config_dir,
            ) as prepare_spy,
            patch(
                "omnigent.harnesses.claude_native.forwarder.supervise_forwarder",
                new=AsyncMock(side_effect=asyncio.CancelledError()),
            ),
        ):
            async with httpx.AsyncClient(
                transport=transport, base_url="http://runner.test"
            ) as client:
                resp = await client.post(
                    f"/v1/sessions/{sid}/resources/terminals",
                    json={
                        "terminal": "claude",
                        "session_key": "main",
                        "ensure_native_terminal": True,
                    },
                )

            assert resp.status_code == 200, resp.text
            prepare_spy.assert_called_once()
            # Pin labels were persisted before the terminal started.
            pin_patches = [p for p in patched_payloads if "labels" in p]
            assert pin_patches, patched_payloads
            labels = pin_patches[-1]["labels"]
            assert labels[cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY] == "1"
            assert labels[cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY] == "alice@example.com"
            assert labels[cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY] == "org-a"
            assert labels[cswap.CLAUDE_PROFILE_LABEL_KEY] == cswap.CLAUDE_PROFILE_DEFAULT_VALUE

            # Live default-profile session is registered and visible to the switch guard.
            live = orchestration.list_live_default_profile_claude_sessions()
            assert any(s.session_id == sid and s.slot_number == 1 for s in live)

            # Wait deterministically for the fake claude process to write its env snapshot.
            deadline = asyncio.get_running_loop().time() + 5.0
            while not env_record.exists() and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.02)
            assert env_record.exists(), "fake claude binary did not run"
            recorded = json.loads(env_record.read_text(encoding="utf-8"))
            assert recorded["CLAUDE_CONFIG_DIR"] == str(default_dir)
    finally:
        async with httpx.AsyncClient(
            transport=transport, base_url="http://runner.test"
        ) as client:
            await client.post(f"/v1/sessions/{sid}/reset-state")
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid, None)
        await server_client.aclose()


@pytest.mark.asyncio
async def test_resume_refuses_when_default_profile_identity_changed_in_place(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches silent account drift when default profile's login changed in place."""
    from types import SimpleNamespace

    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    # Default profile now holds Bob's login instead of the session's pinned Alice login.
    _write_claude_identity(default_dir, "bob@example.com", "org-b")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    inv = _healthy_active_slot_inventory(active_slot=1)
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock()
    server_client = MagicMock()
    server_client.patch = AsyncMock()

    pinned_labels = {
        cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
        cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
        cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
        cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
    }
    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_default_drift", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch("subprocess.run") as setup_subprocess,
        pytest.raises(cswap.CswapPinnedAccountError, match="email mismatch at startup"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_default_drift",
            registry,
            MagicMock(),
            auth_token_factory=lambda: None,
            server_client=server_client,
            session_init=_launch_session_init(
                workspace, labels=pinned_labels, external_session_id="ext-1"
            ),
        )

    setup_subprocess.assert_not_called()
    registry.launch_required_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_stopped_default_profile_session_resumes_on_isolated_profile_after_clean_switch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches stopped default-profile sessions bricking after a clean global cswap switch."""
    from types import SimpleNamespace

    import httpx

    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "bob@example.com", "org-b")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    isolated_dir = tmp_path / "sessions" / "1-alice-example-com"
    _write_claude_identity(isolated_dir, "alice@example.com", "org-a")
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")
    stdout = (
        cswap._SETUP_RESULT_PREFIX
        + json.dumps(
            {"session_dir": str(isolated_dir), "account_num": "1", "email": "alice@example.com"}
        )
        + "\n"
    )

    # Clean switch moved global active login to slot 2 (Bob); slot 1 (Alice) is now inactive.
    inv = _healthy_active_slot_inventory(active_slot=2)
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("stop-at-launch"))
    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_default_to_isolated")
    server_client = MagicMock()
    server_client.patch = AsyncMock(return_value=httpx.Response(200, request=req))

    pinned_labels = {
        cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
        cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
        cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
        cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
    }
    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_default_to_isolated", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
            return_value=str(fake_cswap),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch(
            "subprocess.run",
            return_value=subprocess.CompletedProcess(
                args=[], returncode=0, stdout=stdout, stderr=""
            ),
        ),
        patch(
            "omnigent.harnesses.claude_native.main._ensure_local_claude_resume_transcript",
            new=AsyncMock(return_value=None),
        ),
        pytest.raises(RuntimeError, match="stop-at-launch"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_default_to_isolated",
            registry,
            MagicMock(),
            server_client=server_client,
            session_init=_launch_session_init(
                workspace, labels=pinned_labels, external_session_id="ext-1"
            ),
        )

    labels = server_client.patch.await_args.kwargs["json"]["labels"]
    assert labels[cswap.CLAUDE_PROFILE_LABEL_KEY] == cswap.CLAUDE_PROFILE_ISOLATED_VALUE
    launched_spec = registry.launch_required_terminal.await_args.kwargs["spec"]
    assert launched_spec.env["CLAUDE_CONFIG_DIR"] == str(isolated_dir)


@pytest.mark.asyncio
async def test_global_switch_refused_while_live_session_runs_on_default_profile(
    tmp_path: Path,
) -> None:
    """Catches global cswap switch mutating the default profile beneath a live session."""
    inv = _healthy_active_slot_inventory(active_slot=1)
    slot1 = inv.slot_by_number(1)
    slot2 = inv.slot_by_number(2)
    assert slot1 is not None and slot2 is not None

    default_handle = _rotation_handle(tmp_path, "conv_live_default", slot1)
    default_handle.is_default_profile = True
    default_handle.server_client.patch = AsyncMock()

    isolated_handle = _rotation_handle(tmp_path, "conv_live_isolated", slot2)
    isolated_handle.is_default_profile = False

    run_switch = AsyncMock()
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_live_default"] = default_handle
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_live_isolated"] = isolated_handle
    try:
        # Unforced switch away is refused and lists the live default-profile session.
        code, payload = await orchestration.switch_global_claude_cswap_slot(
            2, force=False, inventory=inv, run_switch=run_switch
        )
        assert code == 409, payload
        assert payload["error"] == "claude_default_profile_in_use"
        assert payload["blocking_sessions"] == ["conv_live_default"]
        assert "conv_live_default" in str(payload["detail"])
        assert "conv_live_isolated" not in str(payload["detail"])
        run_switch.assert_not_awaited()
        default_handle.server_client.patch.assert_not_awaited()
        assert default_handle.profile_invalidated is False

        # Removing the default-profile session leaves only the isolated session -> switch succeeds.
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_live_default", None)
        code2, payload2 = await orchestration.switch_global_claude_cswap_slot(
            2, force=False, inventory=inv, run_switch=run_switch
        )
        assert code2 == 200, payload2
        assert payload2["status"] == "switched"
        assert payload2["slot"] == 2
        assert payload2["flagged_sessions"] == []
        run_switch.assert_awaited_once_with(slot2)
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_live_default", None)
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_live_isolated", None)


@pytest.mark.asyncio
async def test_forced_global_switch_flags_default_session_and_next_resume_refuses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches forced global switch failing to flag live sessions or allowing them to resume."""
    from types import SimpleNamespace

    import httpx

    inv = _healthy_active_slot_inventory(active_slot=1)
    slot1 = inv.slot_by_number(1)
    slot2 = inv.slot_by_number(2)
    assert slot1 is not None and slot2 is not None

    call_order: list[str] = []
    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_forced_default")

    async def _record_flag_patch(*args: object, **kwargs: object) -> httpx.Response:
        call_order.append("flag_patch")
        return httpx.Response(200, request=req)

    async def _record_switch(target: cswap.CswapAccountSlot) -> None:
        call_order.append(f"switch:{target.number}")

    handle = _rotation_handle(tmp_path, "conv_forced_default", slot1)
    handle.is_default_profile = True
    handle.server_client.patch = AsyncMock(side_effect=_record_flag_patch)

    orchestration._CLAUDE_CSWAP_SESSIONS["conv_forced_default"] = handle
    try:
        code, payload = await orchestration.switch_global_claude_cswap_slot(
            2, force=True, inventory=inv, run_switch=_record_switch
        )
        assert code == 200, payload
        assert payload["status"] == "switched"
        assert payload["flagged_sessions"] == ["conv_forced_default"]
        assert handle.profile_invalidated is True
        # Flagging must persist BEFORE the global login is switched.
        assert call_order == ["flag_patch", "switch:2"]
        patch_labels = handle.server_client.patch.await_args.kwargs["json"]["labels"]
        assert patch_labels == {cswap.CLAUDE_PROFILE_INVALIDATED_LABEL_KEY: "true"}
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_forced_default", None)

    # Next resume of the flagged session refuses fail-closed even if default dir matches Alice.
    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock()
    flagged_labels = {
        cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
        cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
        cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
        cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
        cswap.CLAUDE_PROFILE_INVALIDATED_LABEL_KEY: "true",
    }
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        pytest.raises(cswap.CswapPinnedAccountError, match="invalidated by a forced global"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_forced_default",
            registry,
            MagicMock(),
            server_client=MagicMock(),
            session_init=_launch_session_init(
                workspace, labels=flagged_labels, external_session_id="ext-1"
            ),
        )
    registry.launch_required_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_forced_global_switch_aborts_when_flag_patch_fails(tmp_path: Path) -> None:
    """Catches forced switch mutating global login when flagging the live session fails."""
    import httpx

    inv = _healthy_active_slot_inventory(active_slot=1)
    slot1 = inv.slot_by_number(1)
    assert slot1 is not None

    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_flag_fail")
    handle = _rotation_handle(tmp_path, "conv_flag_fail", slot1)
    handle.is_default_profile = True
    handle.server_client.patch = AsyncMock(return_value=httpx.Response(500, request=req))
    run_switch = AsyncMock()

    orchestration._CLAUDE_CSWAP_SESSIONS["conv_flag_fail"] = handle
    try:
        code, payload = await orchestration.switch_global_claude_cswap_slot(
            2, force=True, inventory=inv, run_switch=run_switch
        )
        assert code == 503, payload
        assert payload["error"] == "claude_cswap_switch_failed"
        run_switch.assert_not_awaited()
        assert handle.profile_invalidated is False
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_flag_fail", None)


@pytest.mark.asyncio
async def test_forced_switch_does_not_wait_on_rate_limited_invalidation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retrying invalidation lets new sessions escape the switch's captured session list."""
    import httpx

    inv = _healthy_active_slot_inventory(active_slot=1)
    slot = inv.slot_by_number(1)
    assert slot is not None
    handle = _rotation_handle(tmp_path, "conv_rate_limited", slot)
    handle.is_default_profile = True
    request = httpx.Request("PATCH", "http://example.test/v1/sessions/conv_rate_limited")
    handle.server_client.patch = AsyncMock(return_value=httpx.Response(429, request=request))
    waits: list[float] = []
    clock = [0.0]

    async def record_wait(delay: float) -> None:
        waits.append(delay)
        clock[0] += delay

    monkeypatch.setattr("omnigent.util.http_retry._sleep", record_wait)
    monkeypatch.setattr("omnigent.util.http_retry._clock", lambda: clock[0])
    monkeypatch.setitem(orchestration._CLAUDE_CSWAP_SESSIONS, "conv_rate_limited", handle)
    run_switch = AsyncMock()
    code, _ = await orchestration.switch_global_claude_cswap_slot(
        2, force=True, inventory=inv, run_switch=run_switch
    )
    assert code == 503
    assert waits == []
    handle.server_client.patch.assert_awaited_once()
    run_switch.assert_not_awaited()
    assert not handle.profile_invalidated


@pytest.mark.asyncio
async def test_non_active_slot_launch_keeps_isolated_profile(tmp_path: Path) -> None:
    """Catches non-active slot launch losing isolated CLAUDE_CONFIG_DIR or profile label."""
    from types import SimpleNamespace

    import httpx

    workspace = tmp_path / "repo"
    workspace.mkdir()
    isolated_dir = tmp_path / "sessions" / "2-bob-example-com"
    _write_claude_identity(isolated_dir, "bob@example.com", "org-b")
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    # Slot 1 is active and hot; fresh launch selects non-active slot 2.
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    _write_claude_identity(isolated_dir, "bob@org-b.com", "org-bbb")
    stdout = (
        cswap._SETUP_RESULT_PREFIX
        + json.dumps(
            {"session_dir": str(isolated_dir), "account_num": "2", "email": "bob@org-b.com"}
        )
        + "\n"
    )

    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("stop-at-launch"))
    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_non_active_launch")
    server_client = MagicMock()
    server_client.patch = AsyncMock(return_value=httpx.Response(200, request=req))

    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_non_active_launch", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
            return_value=True,
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
            return_value=str(fake_cswap),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch(
            "subprocess.run",
            return_value=subprocess.CompletedProcess(
                args=[], returncode=0, stdout=stdout, stderr=""
            ),
        ) as setup_subprocess,
        pytest.raises(RuntimeError, match="stop-at-launch"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_non_active_launch",
            registry,
            MagicMock(),
            auth_token_factory=lambda: None,
            server_client=server_client,
            session_init=_launch_session_init(workspace),
        )

    setup_subprocess.assert_called_once()
    assert server_client.patch.await_args is not None
    labels = server_client.patch.await_args.kwargs["json"]["labels"]
    assert labels[cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY] == "2"
    assert labels[cswap.CLAUDE_PROFILE_LABEL_KEY] == cswap.CLAUDE_PROFILE_ISOLATED_VALUE
    launched_spec = registry.launch_required_terminal.await_args.kwargs["spec"]
    assert launched_spec.env["CLAUDE_CONFIG_DIR"] == str(isolated_dir)


def test_parse_cswap_list_json_extracts_plan_from_object_payload() -> None:
    """Catches cswap 1.5+ object-shaped plan metadata collapsing to None."""
    raw = json.dumps(
        {
            "activeAccountNumber": 2,
            "accounts": [
                {
                    "number": 2,
                    "email": "bob@ekona.ai",
                    "active": True,
                    "usageStatus": "ok",
                    "plan": {"label": "Ultra", "tier": "default_claude_max_20x"},
                    "usage": {"sevenDay": {"pct": 3.0}},
                }
            ],
        }
    )
    inv = cswap.parse_cswap_list_json(raw)
    slot = inv.slot_by_number(2)
    assert slot is not None
    assert slot.plan == "Ultra"


def test_prepare_slot_config_dir_falls_back_to_default_on_live_login_race(
    tmp_path: Path,
) -> None:
    """Catches a slot becoming live between inventory read and setup_session crashing launch."""
    inv = _healthy_active_slot_inventory(active_slot=1)
    slot2 = inv.slot_by_number(2)
    assert slot2 is not None
    default_dir = tmp_path / "default-claude"
    default_dir.mkdir()
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")
    stderr = "SessionError: Account-2's stored login is the live login right now.\n"

    with patch(
        "subprocess.run",
        return_value=subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr=stderr),
    ):
        profile = cswap.prepare_slot_config_dir(
            slot2, inv, default_config_dir=default_dir, cswap_bin=str(fake_cswap)
        )

    assert profile.is_default_profile is True
    assert profile.config_dir == default_dir


@pytest.mark.asyncio
async def test_rotation_preflight_verifies_identity_before_closing_live_terminal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches rotation killing the pane when target default profile holds another user."""
    inv = _healthy_active_slot_inventory(active_slot=2)
    slot1 = inv.slot_by_number(1)
    slot2 = inv.slot_by_number(2)
    assert slot1 is not None and slot2 is not None

    default_dir = tmp_path / "default-claude"
    # Default profile actually holds Alice even though cswap inventory says slot 2 (Bob) is active.
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    handle = _rotation_handle(tmp_path, "conv_preflight", slot1)
    handle.resource_registry.session_turn_is_active.return_value = False
    handle.resource_registry.close_terminal = AsyncMock()
    orchestration._CLAUDE_CSWAP_SESSIONS["conv_preflight"] = handle
    try:
        with patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ):
            code, payload = await orchestration.request_claude_cswap_rotation(
                "conv_preflight", target_slot=2, target_email="bob@example.com"
            )
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_preflight", None)

    assert code == 409, payload
    assert payload["error"] == "session_account_pinned"
    # The live terminal must NOT be closed when pre-flight identity check fails.
    handle.resource_registry.close_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_rotation_of_existing_session_does_not_overwrite_write_once_external_session_id(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches rotation PATCHing external_session_id onto an existing session (HTTP 400 -> 500)."""
    from types import SimpleNamespace

    import httpx

    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "bob@example.com", "org-b")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    inv = _healthy_active_slot_inventory(active_slot=2)
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("stop-at-launch"))
    req = httpx.Request("PATCH", "http://test/v1/sessions/conv_rot_ext")
    server_client = MagicMock()
    server_client.patch = AsyncMock(return_value=httpx.Response(200, request=req))

    synthesized = tmp_path / "synth.jsonl"
    synthesized.write_text('{"type":"user"}\n', encoding="utf-8")

    pinned_labels = {
        cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
        cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
        cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
    }
    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_rot_ext", None)
    with (
        patch("omnigent.inference_config.binding_for_harness", return_value=None),
        patch(
            "omnigent.inference_config.load_runtime_inference_config",
            return_value=MagicMock(),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
        patch(
            "omnigent.harnesses.claude_native.main._ensure_local_claude_resume_transcript",
            new=AsyncMock(return_value=synthesized),
        ),
        pytest.raises(RuntimeError, match="stop-at-launch"),
    ):
        await orchestration._auto_create_claude_terminal(
            "conv_rot_ext",
            registry,
            MagicMock(),
            server_client=server_client,
            session_init=_launch_session_init(
                workspace, labels=pinned_labels, external_session_id="existing-ext-uuid"
            ),
            cswap_override_slot=2,
            cswap_override_email="bob@example.com",
            cswap_force_new_external_session_id=True,
        )

    patch_json = server_client.patch.await_args.kwargs["json"]
    # Must NOT attempt to overwrite the write-once external_session_id column.
    assert "external_session_id" not in patch_json
    labels = patch_json["labels"]
    assert labels[cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY] == "2"
    assert labels[cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY] == "bob@example.com"
    assert labels[cswap.CLAUDE_PROFILE_LABEL_KEY] == cswap.CLAUDE_PROFILE_DEFAULT_VALUE
    rotated_ext = labels[cswap.CLAUDE_ACCOUNT_EXTERNAL_SESSION_ID_LABEL_KEY]
    assert rotated_ext and rotated_ext != "existing-ext-uuid"


@pytest.mark.asyncio
async def test_rotation_recovers_unstarted_session_when_no_live_handle_exists(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catches rotation deadlocking with 409 when initial launch failed (expired/invalidated)."""
    import httpx

    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "bob@example.com", "org-b")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    inv = _healthy_active_slot_inventory(active_slot=2)
    req = httpx.Request("GET", "http://test/v1/sessions/conv_unstarted/labels")
    server_client = MagicMock()
    server_client.get = AsyncMock(
        return_value=httpx.Response(
            200,
            json={
                "labels": {
                    cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                    cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                }
            },
            request=req,
        )
    )
    relaunch = AsyncMock()
    orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_unstarted", None)
    with (
        patch(
            "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
            return_value=str(fake_cswap),
        ),
        patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            new=AsyncMock(return_value=inv),
        ),
    ):
        code, payload = await orchestration.request_claude_cswap_rotation(
            "conv_unstarted",
            target_slot=2,
            target_email="bob@example.com",
            server_client=server_client,
            relaunch_unstarted=relaunch,
        )

    assert code == 200, payload
    assert payload["status"] == "rotated"
    assert payload["slot"] == 2
    assert payload["email"] == "bob@example.com"
    relaunch.assert_awaited_once_with(2, "bob@example.com")


@pytest.mark.asyncio
async def test_unstarted_rotation_does_not_wait_on_rate_limited_labels(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retrying labels exhausts the rotation deadline before relaunch can finish."""
    import httpx

    inv = _healthy_active_slot_inventory(active_slot=2)
    request = httpx.Request("GET", "http://example.test/v1/sessions/conv_unstarted_429/labels")
    client = MagicMock()
    client.get = AsyncMock(return_value=httpx.Response(429, request=request))
    waits: list[float] = []
    clock = [0.0]

    async def record_wait(delay: float) -> None:
        waits.append(delay)
        clock[0] += delay

    monkeypatch.setattr("omnigent.util.http_retry._sleep", record_wait)
    monkeypatch.setattr("omnigent.util.http_retry._clock", lambda: clock[0])
    monkeypatch.setattr(cswap, "resolve_cswap_binary", lambda: "cswap")
    monkeypatch.setattr(cswap, "load_cswap_inventory_async", AsyncMock(return_value=inv))
    slot = inv.slot_by_number(2)
    assert slot is not None
    prepared = cswap.PreparedCswapProfile(slot=slot, config_dir=tmp_path, is_default_profile=True)
    monkeypatch.setattr(cswap, "prepare_slot_config_dir_async", AsyncMock(return_value=prepared))
    monkeypatch.setattr(cswap, "verify_config_dir_account_email", MagicMock())
    relaunch = AsyncMock()
    code, payload = await orchestration.request_claude_cswap_rotation(
        "conv_unstarted_429", target_slot=2, server_client=client, relaunch_unstarted=relaunch
    )
    assert code == 200, payload
    assert waits == []
    client.get.assert_awaited_once()
    relaunch.assert_awaited_once()


def test_runner_503_rotation_failure_maps_to_runner_unavailable_not_500() -> None:
    """Catches runner 503 rotation errors turning into opaque HTTP 500 internal_error."""
    from types import SimpleNamespace

    from omnigent.errors import ErrorCode, OmnigentError
    from omnigent.server.routes.sessions.routes_events import _rotate_claude_account_runner_ack

    runner_result = SimpleNamespace(
        status_code=503,
        body=json.dumps(
            {"error": "claude_cswap_rotation_failed", "detail": "cswap inventory unavailable"}
        ),
    )

    with pytest.raises(OmnigentError) as raised:
        _rotate_claude_account_runner_ack(runner_result)

    assert raised.value.code == ErrorCode.RUNNER_UNAVAILABLE
    assert "cswap inventory unavailable" in str(raised.value)


@pytest.mark.asyncio
async def test_runner_switch_route_refuses_live_default_session_and_flags_on_force(
    tmp_path: Path,
) -> None:
    """Runner POST /v1/claude-accounts/switch guards live default-profile sessions."""
    import httpx

    from omnigent.runner.app import create_runner_app

    sid = "conv_route_guard"
    inv = _healthy_active_slot_inventory(active_slot=1)
    req = httpx.Request("PATCH", f"http://test/v1/sessions/{sid}")
    patch_mock = AsyncMock(return_value=httpx.Response(200, request=req))

    handle = _rotation_handle(tmp_path, sid, inv.accounts[0])
    handle.is_default_profile = True
    handle.server_client.patch = patch_mock
    orchestration._CLAUDE_CSWAP_SESSIONS[sid] = handle
    switched_slots: list[int] = []

    class _FakeSwitchProc:
        returncode: int | None = 0

        async def communicate(self) -> tuple[bytes, bytes]:
            return (b"", b"")

        async def wait(self) -> int:
            return 0

        def terminate(self) -> None:
            pass

        def kill(self) -> None:
            pass

    async def _fake_exec(*args: object, **_kwargs: object) -> _FakeSwitchProc:
        switched_slots.append(int(str(args[2])))
        return _FakeSwitchProc()

    try:
        app = create_runner_app(server_client=handle.server_client)
        transport = httpx.ASGITransport(app=app)
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
                return_value="/fake/cswap",
            ),
            patch.object(orchestration.asyncio, "create_subprocess_exec", side_effect=_fake_exec),
        ):
            async with httpx.AsyncClient(
                transport=transport, base_url="http://runner.test"
            ) as client:
                bad = await client.post("/v1/claude-accounts/switch", json={"slot": 0})
                assert bad.status_code == 422

                refused = await client.post("/v1/claude-accounts/switch", json={"slot": 2})
                assert refused.status_code == 409, refused.text
                body = refused.json()
                assert body["error"] == "claude_default_profile_in_use"
                assert sid in body["blocking_sessions"]
                patch_mock.assert_not_awaited()
                assert switched_slots == []

                forced = await client.post(
                    "/v1/claude-accounts/switch", json={"slot": 2, "force": True}
                )
                assert forced.status_code == 200, forced.text
                fbody = forced.json()
                assert fbody["status"] == "switched"
                assert sid in fbody["flagged_sessions"]
                assert handle.profile_invalidated is True
                patch_mock.assert_awaited_once()
                assert switched_slots == [2]
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)


@pytest.mark.asyncio
async def test_server_switch_route_coordinates_multiple_runners() -> None:
    """Server POST /v1/claude-accounts/switch runs two-phase prepare/switch/release."""
    import httpx
    from fastapi import FastAPI

    from omnigent.server.routes.harnesses import create_harnesses_router

    seen_calls: list[tuple[str, dict[str, object]]] = []
    fail_last_switch = False

    def _make_runner_client(name: str, *, blocking: list[str]) -> httpx.AsyncClient:
        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            seen_calls.append((name, body))
            phase = body.get("phase")
            if phase == "prepare":
                return httpx.Response(
                    200,
                    json={
                        "status": "prepared",
                        "fence_id": body.get("fence_id"),
                        "blocking_sessions": blocking,
                        "flagged_sessions": [],
                    },
                )
            if phase == "confirm":
                return httpx.Response(
                    200,
                    json={
                        "status": "confirmed",
                        "fence_id": body.get("fence_id"),
                        "fence_expires_at": 100.0 if name == "r1" else 120.0,
                        "blocking_sessions": blocking,
                        "flagged_sessions": [],
                    },
                )
            if phase == "release":
                return httpx.Response(
                    200,
                    json={"status": "released", "fence_id": body.get("fence_id")},
                )
            if fail_last_switch and not body.get("skip_switch"):
                return httpx.Response(
                    503,
                    json={"error": "claude_cswap_switch_failed", "detail": "boom"},
                )
            flagged = blocking if body.get("force") else []
            return httpx.Response(
                200,
                json={
                    "status": "flagged" if body.get("skip_switch") else "switched",
                    "slot": 2,
                    "flagged_sessions": flagged,
                },
            )

        return httpx.AsyncClient(
            base_url=f"http://{name}.test",
            transport=httpx.MockTransport(_handler),
        )

    r1 = _make_runner_client("r1", blocking=["conv_on_r1"])
    r2 = _make_runner_client("r2", blocking=["conv_on_r2"])
    fake_router = MagicMock()
    fake_router.online_runner_clients_for_owner.return_value = [("r1", r1), ("r2", r2)]

    app = FastAPI()
    app.include_router(create_harnesses_router(runner_router=fake_router), prefix="/v1")
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://server.test"
        ) as client:
            refused = await client.post("/v1/claude-accounts/switch", json={"slot": 2})
            assert refused.status_code == 409, refused.text
            assert refused.json()["blocking_sessions"] == ["conv_on_r1", "conv_on_r2"]
            f1 = seen_calls[0][1]["fence_id"]
            f2 = seen_calls[1][1]["fence_id"]
            assert isinstance(f1, str) and f1
            assert isinstance(f2, str) and f2
            assert f1 != f2
            assert seen_calls == [
                ("r1", {"phase": "prepare", "fence_id": f1}),
                ("r2", {"phase": "prepare", "fence_id": f2}),
                ("r1", {"phase": "release", "fence_id": f1}),
                ("r2", {"phase": "release", "fence_id": f2}),
            ]

            seen_calls.clear()
            forced = await client.post(
                "/v1/claude-accounts/switch", json={"slot": 2, "force": True}
            )
            assert forced.status_code == 200, forced.text
            assert forced.json()["flagged_sessions"] == ["conv_on_r1", "conv_on_r2"]
            f1 = seen_calls[0][1]["fence_id"]
            f2 = seen_calls[1][1]["fence_id"]
            assert seen_calls == [
                ("r1", {"phase": "prepare", "fence_id": f1}),
                ("r2", {"phase": "prepare", "fence_id": f2}),
                ("r1", {"phase": "confirm", "fence_id": f1}),
                ("r2", {"phase": "confirm", "fence_id": f2}),
                (
                    "r1",
                    {
                        "target": 2,
                        "force": True,
                        "skip_switch": True,
                        "fence_id": f1,
                        "commit_deadline": 90.0,
                    },
                ),
                (
                    "r2",
                    {
                        "target": 2,
                        "force": True,
                        "skip_switch": False,
                        "fence_id": f2,
                        "commit_deadline": 90.0,
                        "switch_timeout_s": 8.0,
                    },
                ),
                ("r1", {"phase": "release", "fence_id": f1}),
                ("r2", {"phase": "release", "fence_id": f2}),
            ]

            # Failure during switch still releases fences on every prepared runner.
            seen_calls.clear()
            fail_last_switch = True
            failed = await client.post(
                "/v1/claude-accounts/switch", json={"slot": 2, "force": True}
            )
            assert failed.status_code == 503, failed.text
            releases = [name for name, body in seen_calls if body.get("phase") == "release"]
            assert releases == ["r1", "r2"]
    finally:
        await r1.aclose()
        await r2.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_force", ["false", "true", "1", 1, 0, None, {}, []])
async def test_non_boolean_force_never_forces_switch(
    tmp_path: Path,
    raw_force: object,
) -> None:
    """String 'false' and other non-booleans must never coerce to force=True."""
    import httpx
    from fastapi import FastAPI

    from omnigent.runner.app import create_runner_app
    from omnigent.server.routes.harnesses import create_harnesses_router

    assert cswap.parse_bool_flag(raw_force) is False
    assert cswap.parse_bool_flag(True) is True

    sid = "conv_bool_guard"
    inv = _healthy_active_slot_inventory(active_slot=1)
    handle = _rotation_handle(tmp_path, sid, inv.accounts[0])
    handle.is_default_profile = True
    handle.server_client.patch = AsyncMock()
    orchestration._CLAUDE_CSWAP_SESSIONS[sid] = handle
    switched_slots: list[int] = []
    seen_server_calls: list[dict[str, object]] = []
    try:
        runner_app = create_runner_app(server_client=handle.server_client)
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
                return_value="/fake/cswap",
            ),
            patch.object(
                orchestration.asyncio,
                "create_subprocess_exec",
                side_effect=AssertionError("unexpected cswap subprocess spawn"),
            ),
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=runner_app), base_url="http://runner.test"
            ) as client:
                resp = await client.post(
                    "/v1/claude-accounts/switch",
                    json={"slot": 2, "force": raw_force, "dry_run": raw_force},
                )
        assert resp.status_code == 409, resp.text
        assert sid in resp.json()["blocking_sessions"]
        assert switched_slots == []
        handle.server_client.patch.assert_not_awaited()

        def _server_runner(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            seen_server_calls.append(body)
            return httpx.Response(409, json={"error": "claude_default_profile_in_use"})

        r1 = httpx.AsyncClient(
            base_url="http://r1.test", transport=httpx.MockTransport(_server_runner)
        )
        fake_router = MagicMock()
        fake_router.online_runner_clients_for_owner.return_value = [("r1", r1)]
        server_app = FastAPI()
        server_app.include_router(create_harnesses_router(runner_router=fake_router), prefix="/v1")
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=server_app), base_url="http://server.test"
            ) as client:
                sresp = await client.post(
                    "/v1/claude-accounts/switch", json={"slot": 2, "force": raw_force}
                )
        finally:
            await r1.aclose()
        assert sresp.status_code == 409, sresp.text
        assert seen_server_calls == [{"target": 2, "force": False}]
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)


@pytest.mark.asyncio
async def test_two_runner_prepare_fence_closes_interleaving_race(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registration on runner A between prepare and switch on B is refused by the fence."""
    from types import SimpleNamespace
    from typing import Any

    import httpx
    from fastapi import FastAPI

    from omnigent.server.routes.harnesses import create_harnesses_router

    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    inv = _healthy_active_slot_inventory(active_slot=1)
    sid_a = "conv_interleaved_on_a"
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("launch-reached"))
    server_client = MagicMock()
    server_client.patch = AsyncMock()

    runner_a_fence: list[orchestration._ClaudeCswapSwitchFence | None] = [None]
    runner_b_fence: list[orchestration._ClaudeCswapSwitchFence | None] = [None]
    launch_attempt_result: list[BaseException | str] = []
    switched_slots: list[int] = []

    def _swap_runner_state(
        slot_fence: list[orchestration._ClaudeCswapSwitchFence | None],
    ) -> orchestration._ClaudeCswapSwitchFence | None:
        prev = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = slot_fence[0]
        return prev

    async def _run_on_runner(
        name: str,
        slot_fence: list[orchestration._ClaudeCswapSwitchFence | None],
        body: dict[str, object],
    ) -> tuple[int, dict[str, object]]:
        prev = _swap_runner_state(slot_fence)
        try:
            phase = body.get("phase")
            if phase == "prepare":
                return await orchestration.prepare_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
            if phase == "confirm":
                return await orchestration.confirm_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
            if phase == "release":
                return await orchestration.release_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
            return await orchestration.switch_global_claude_cswap_slot(
                int(str(body["target"])),
                force=bool(body.get("force")),
                skip_switch=bool(body.get("skip_switch")),
                fence_id=str(body["fence_id"]),
                inventory=inv,
                run_switch=lambda s: _record_switch(s.number),
            )
        finally:
            slot_fence[0] = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
            orchestration._CLAUDE_CSWAP_SWITCH_FENCE = prev

    async def _record_switch(slot_num: int) -> None:
        switched_slots.append(slot_num)

    class _AsyncHandlerTransport(httpx.AsyncBaseTransport):
        def __init__(self, handler: Any) -> None:
            self._handler = handler

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return await self._handler(request)

    async def _handle_a(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        st, payload = await _run_on_runner("r1", runner_a_fence, body)
        return httpx.Response(st, json=payload)

    async def _handle_b(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if body.get("phase") == "prepare":
            # Deterministic interleaving: attempt registration on runner A AFTER A
            # prepared its fence and BEFORE B switches.
            prev = _swap_runner_state(runner_a_fence)
            try:
                await orchestration._auto_create_claude_terminal(
                    sid_a,
                    registry,
                    MagicMock(),
                    server_client=server_client,
                    session_init=_launch_session_init(
                        workspace,
                        labels={
                            cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                            cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                            cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
                            cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
                        },
                        external_session_id="ext-interleave",
                    ),
                )
                launch_attempt_result.append("launched")
            except BaseException as exc:
                launch_attempt_result.append(exc)
            finally:
                runner_a_fence[0] = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
                orchestration._CLAUDE_CSWAP_SWITCH_FENCE = prev
        st, payload = await _run_on_runner("r2", runner_b_fence, body)
        return httpx.Response(st, json=payload)

    r1 = httpx.AsyncClient(base_url="http://r1.test", transport=_AsyncHandlerTransport(_handle_a))
    r2 = httpx.AsyncClient(base_url="http://r2.test", transport=_AsyncHandlerTransport(_handle_b))
    fake_router = MagicMock()
    fake_router.online_runner_clients_for_owner.return_value = [("r1", r1), ("r2", r2)]
    server_app = FastAPI()
    server_app.include_router(create_harnesses_router(runner_router=fake_router), prefix="/v1")

    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid_a, None)
    orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid_a, None)
    try:
        with (
            patch("omnigent.inference_config.binding_for_harness", return_value=None),
            patch(
                "omnigent.inference_config.load_runtime_inference_config",
                return_value=MagicMock(),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
                return_value=True,
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=server_app), base_url="http://server.test"
            ) as client:
                resp = await client.post("/v1/claude-accounts/switch", json={"slot": 2})

            assert resp.status_code == 200, resp.text
            assert resp.json()["flagged_sessions"] == []
            assert switched_slots == [2]
            # The interleaved launch on runner A was refused by the switch fence.
            assert len(launch_attempt_result) == 1
            exc = launch_attempt_result[0]
            assert isinstance(exc, cswap.CswapError), exc
            assert "switch is in progress" in str(exc)
            assert sid_a not in orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES
            assert sid_a not in orchestration._CLAUDE_CSWAP_SESSIONS
            registry.launch_required_terminal.assert_not_awaited()
            # Both runner fences were released after the switch completed.
            assert runner_a_fence[0] is None
            assert runner_b_fence[0] is None

            # Once released, a new default-profile launch on A proceeds past the fence.
            with pytest.raises(RuntimeError, match="launch-reached"):
                await orchestration._auto_create_claude_terminal(
                    sid_a,
                    registry,
                    MagicMock(),
                    server_client=server_client,
                    session_init=_launch_session_init(
                        workspace,
                        labels={
                            cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                            cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                            cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
                            cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
                        },
                        external_session_id="ext-interleave",
                    ),
                )
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid_a, None)
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid_a, None)
        await r1.aclose()
        await r2.aclose()


@pytest.mark.asyncio
async def test_switch_fence_ttl_expires_via_injected_clock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expired switch fence never wedges launches and rejects stale commits."""
    from types import SimpleNamespace

    import httpx

    now = [100.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None

    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))
    inv = _healthy_active_slot_inventory(active_slot=1)
    sid = "conv_ttl_fence"
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("launch-reached"))
    server_client = MagicMock()
    server_client.patch = AsyncMock(
        return_value=httpx.Response(200, request=httpx.Request("PATCH", "http://test"))
    )
    try:
        st, prep = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id="fence-1", ttl_s=10.0
        )
        assert st == 200 and prep["status"] == "prepared"

        with (
            patch("omnigent.inference_config.binding_for_harness", return_value=None),
            patch(
                "omnigent.inference_config.load_runtime_inference_config",
                return_value=MagicMock(),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
                return_value=True,
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
        ):
            # Before TTL expiry, launch is refused with a retryable error.
            now[0] = 109.9
            with pytest.raises(cswap.CswapError, match="switch is in progress"):
                await orchestration._auto_create_claude_terminal(
                    sid,
                    registry,
                    MagicMock(),
                    server_client=server_client,
                    session_init=_launch_session_init(
                        workspace,
                        labels={
                            cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                            cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                            cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
                            cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
                        },
                        external_session_id="ext-ttl",
                    ),
                )

            # At TTL expiry, stale commit is refused and launch is unblocked.
            now[0] = 110.0
            commit_st, commit_body = await orchestration.switch_global_claude_cswap_slot(
                2, fence_id="fence-1", inventory=inv, run_switch=AsyncMock()
            )
            assert commit_st == 409
            assert commit_body["error"] == "claude_switch_fence_expired"

            with pytest.raises(RuntimeError, match="launch-reached"):
                await orchestration._auto_create_claude_terminal(
                    sid,
                    registry,
                    MagicMock(),
                    server_client=server_client,
                    session_init=_launch_session_init(
                        workspace,
                        labels={
                            cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                            cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                            cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
                            cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
                        },
                        external_session_id="ext-ttl",
                    ),
                )
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid, None)


@pytest.mark.asyncio
async def test_staggered_prepare_fence_expiry_refuses_commit_via_injected_clock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Staggered prepares (A at t=0, B at t=32) abort with 409 when A expires at t=60."""
    from types import SimpleNamespace
    from typing import Any

    import httpx
    from fastapi import FastAPI

    from omnigent.server.routes.harnesses import create_harnesses_router

    now = [0.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])

    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    inv = _healthy_active_slot_inventory(active_slot=1)
    sid_a = "conv_staggered_on_a"
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("launch-reached"))
    server_client = MagicMock()
    server_client.patch = AsyncMock()

    runner_a_fence: list[orchestration._ClaudeCswapSwitchFence | None] = [None]
    runner_b_fence: list[orchestration._ClaudeCswapSwitchFence | None] = [None]
    runner_a_pending: dict[str, orchestration._PendingDefaultProfileLaunch] = {}
    runner_b_pending: dict[str, orchestration._PendingDefaultProfileLaunch] = {}
    switched_slots: list[int] = []
    launch_results: list[str] = []

    async def _run_on_runner(
        slot_fence: list[orchestration._ClaudeCswapSwitchFence | None],
        slot_pending: dict[str, orchestration._PendingDefaultProfileLaunch],
        body: dict[str, object],
    ) -> tuple[int, dict[str, object]]:
        prev_fence = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
        prev_pending = dict(orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES)
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = slot_fence[0]
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.clear()
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.update(slot_pending)
        try:
            phase = body.get("phase")
            if phase == "prepare":
                return await orchestration.prepare_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
            if phase == "confirm":
                return await orchestration.confirm_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
            if phase == "release":
                return await orchestration.release_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )

            async def _record_switch(slot: Any) -> None:
                switched_slots.append(slot.number)

            return await orchestration.switch_global_claude_cswap_slot(
                int(str(body["target"])),
                force=bool(body.get("force")),
                skip_switch=bool(body.get("skip_switch")),
                fence_id=str(body["fence_id"]),
                inventory=inv,
                run_switch=_record_switch,
            )
        finally:
            slot_fence[0] = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
            slot_pending.clear()
            slot_pending.update(orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES)
            orchestration._CLAUDE_CSWAP_SWITCH_FENCE = prev_fence
            orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.clear()
            orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.update(prev_pending)

    class _AsyncHandlerTransport(httpx.AsyncBaseTransport):
        def __init__(self, handler: Any) -> None:
            self._handler = handler

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return await self._handler(request)

    async def _handle_a(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        st, payload = await _run_on_runner(runner_a_fence, runner_a_pending, body)
        return httpx.Response(st, json=payload)

    async def _handle_b(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if body.get("phase") == "prepare":
            now[0] = 32.0
            st, payload = await _run_on_runner(runner_b_fence, runner_b_pending, body)
            # Advance past A's 60s TTL while B's fence (expires at 92s) is still valid.
            now[0] = 61.0
            prev_fence = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
            prev_pending = dict(orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES)
            orchestration._CLAUDE_CSWAP_SWITCH_FENCE = runner_a_fence[0]
            orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.clear()
            orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.update(runner_a_pending)
            try:
                try:
                    await orchestration._auto_create_claude_terminal(
                        sid_a,
                        registry,
                        MagicMock(),
                        server_client=server_client,
                        session_init=_launch_session_init(
                            workspace,
                            labels={
                                cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                                cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                                cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
                                cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
                            },
                            external_session_id="ext-staggered",
                        ),
                    )
                except RuntimeError as exc:
                    assert "launch-reached" in str(exc)
                    launch_results.append("launched")
            finally:
                runner_a_fence[0] = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
                runner_a_pending.clear()
                runner_a_pending.update(orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES)
                orchestration._CLAUDE_CSWAP_SWITCH_FENCE = prev_fence
                orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.clear()
                orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.update(prev_pending)
            return httpx.Response(st, json=payload)
        st, payload = await _run_on_runner(runner_b_fence, runner_b_pending, body)
        return httpx.Response(st, json=payload)

    r1 = httpx.AsyncClient(base_url="http://r1.test", transport=_AsyncHandlerTransport(_handle_a))
    r2 = httpx.AsyncClient(base_url="http://r2.test", transport=_AsyncHandlerTransport(_handle_b))
    fake_router = MagicMock()
    fake_router.online_runner_clients_for_owner.return_value = [("r1", r1), ("r2", r2)]
    server_app = FastAPI()
    server_app.include_router(create_harnesses_router(runner_router=fake_router), prefix="/v1")

    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid_a, None)
    orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid_a, None)
    try:
        with (
            patch("omnigent.inference_config.binding_for_harness", return_value=None),
            patch(
                "omnigent.inference_config.load_runtime_inference_config",
                return_value=MagicMock(),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
                return_value=True,
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=server_app), base_url="http://server.test"
            ) as client:
                resp = await client.post("/v1/claude-accounts/switch", json={"slot": 2})

        assert launch_results == ["launched"]
        assert resp.status_code == 409, resp.text
        assert resp.json()["error"] == "claude_switch_fence_expired"
        assert switched_slots == []
        assert runner_a_fence[0] is None
        assert runner_b_fence[0] is None
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid_a, None)
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid_a, None)
        await r1.aclose()
        await r2.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fail_runner", "fail_mode", "expected_error"),
    [
        ("r1", "expired", "claude_switch_fence_expired"),
        ("r2", "replaced", "claude_switch_in_progress"),
        ("r1", "unavailable", "runner_unavailable"),
        ("r2", "blocking", "claude_default_profile_in_use"),
        ("r1", "mismatch", "claude_switch_fence_expired"),
        ("r2", "missing_expiry", "claude_switch_fence_expired"),
    ],
)
async def test_confirm_failure_aborts_with_409_and_releases_all_fences(
    fail_runner: str,
    fail_mode: str,
    expected_error: str,
) -> None:
    """Any runner confirm failure or newly listed session aborts with 409 and releases all."""
    import httpx
    from fastapi import FastAPI

    from omnigent.server.routes.harnesses import create_harnesses_router

    seen_calls: list[tuple[str, dict[str, object]]] = []

    def _make_runner(name: str) -> httpx.AsyncClient:
        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            seen_calls.append((name, body))
            phase = body.get("phase")
            if phase == "prepare":
                return httpx.Response(
                    200,
                    json={
                        "status": "prepared",
                        "fence_id": body.get("fence_id"),
                        "blocking_sessions": [],
                        "flagged_sessions": [],
                    },
                )
            if phase == "confirm":
                if name == fail_runner:
                    if fail_mode == "expired":
                        return httpx.Response(
                            409,
                            json={"error": "claude_switch_fence_expired", "detail": "expired"},
                        )
                    if fail_mode == "replaced":
                        return httpx.Response(
                            409,
                            json={"error": "claude_switch_in_progress", "detail": "replaced"},
                        )
                    if fail_mode == "unavailable":
                        return httpx.Response(
                            503,
                            json={"error": "runner_unavailable", "detail": "down"},
                        )
                    if fail_mode == "mismatch":
                        return httpx.Response(
                            200,
                            json={
                                "status": "confirmed",
                                "fence_id": "other-fence",
                                "fence_expires_at": 100.0,
                                "blocking_sessions": [],
                            },
                        )
                    if fail_mode == "missing_expiry":
                        return httpx.Response(
                            200,
                            json={
                                "status": "confirmed",
                                "fence_id": body.get("fence_id"),
                                "blocking_sessions": [],
                            },
                        )
                    return httpx.Response(
                        200,
                        json={
                            "status": "confirmed",
                            "fence_id": body.get("fence_id"),
                            "fence_expires_at": 100.0,
                            "blocking_sessions": ["conv_appeared_late"],
                        },
                    )
                return httpx.Response(
                    200,
                    json={
                        "status": "confirmed",
                        "fence_id": body.get("fence_id"),
                        "fence_expires_at": 100.0,
                        "blocking_sessions": [],
                    },
                )
            if phase == "release":
                return httpx.Response(
                    200, json={"status": "released", "fence_id": body.get("fence_id")}
                )
            raise AssertionError(f"commit must not run after confirm failure: {body}")

        return httpx.AsyncClient(
            base_url=f"http://{name}.test", transport=httpx.MockTransport(_handler)
        )

    r1 = _make_runner("r1")
    r2 = _make_runner("r2")
    fake_router = MagicMock()
    fake_router.online_runner_clients_for_owner.return_value = [("r1", r1), ("r2", r2)]
    app = FastAPI()
    app.include_router(create_harnesses_router(runner_router=fake_router), prefix="/v1")
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://server.test"
        ) as client:
            resp = await client.post("/v1/claude-accounts/switch", json={"slot": 2})
        assert resp.status_code == 409, resp.text
        assert resp.json()["error"] == expected_error
        if fail_mode == "blocking":
            assert resp.json()["blocking_sessions"] == ["conv_appeared_late"]
        releases = [name for name, body in seen_calls if body.get("phase") == "release"]
        assert releases == ["r1", "r2"]
        commits = [body for _name, body in seen_calls if body.get("phase") is None]
        assert commits == []
    finally:
        await r1.aclose()
        await r2.aclose()


@pytest.mark.asyncio
async def test_prepare_never_silently_recreates_fence_and_confirm_extends_ttl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reusing a fence id is refused both while active and after expiry/release."""
    import httpx

    from omnigent.runner.app import create_runner_app

    now = [200.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    fid = "fence-no-reuse-check"
    try:
        st, prep = await orchestration.prepare_claude_cswap_switch_fence(fence_id=fid, ttl_s=20.0)
        assert st == 200 and prep["fence_id"] == fid
        assert orchestration._CLAUDE_CSWAP_SWITCH_FENCE is not None
        assert orchestration._CLAUDE_CSWAP_SWITCH_FENCE.expires_at == 220.0

        # Duplicate prepare while active must be refused and must NOT extend TTL.
        now[0] = 210.0
        st_dup, body_dup = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id=fid, ttl_s=60.0
        )
        assert st_dup == 409 and body_dup["error"] == "claude_switch_in_progress"
        assert orchestration._CLAUDE_CSWAP_SWITCH_FENCE.expires_at == 220.0

        # Confirm via runner HTTP route validates fence, re-lists sessions, and extends deadline.
        runner_app = create_runner_app(server_client=MagicMock())
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=runner_app), base_url="http://runner.test"
        ) as client:
            cresp = await client.post(
                "/v1/claude-accounts/switch",
                json={"phase": "confirm", "fence_id": fid, "fence_ttl_s": 30.0},
            )
        assert cresp.status_code == 200, cresp.text
        assert cresp.json()["status"] == "confirmed"
        assert cresp.json()["fence_id"] == fid
        assert cresp.json()["fence_expires_at"] == 240.0
        assert orchestration._CLAUDE_CSWAP_SWITCH_FENCE.expires_at == 240.0

        # After expiry, reusing the same fence_id must fail instead of silently re-creating.
        now[0] = 240.0
        st_reuse, body_reuse = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id=fid, ttl_s=20.0
        )
        assert st_reuse == 409 and body_reuse["error"] == "claude_switch_fence_reused"
        assert orchestration._CLAUDE_CSWAP_SWITCH_FENCE is None
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None


@pytest.mark.asyncio
async def test_public_rotation_route_recovers_unstarted_session_without_name_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST /v1/sessions/{id}/events rotate_claude_account works after failed start."""
    import httpx

    from omnigent.runner.app import create_runner_app
    from omnigent.terminals.registry import TerminalRegistry

    sid = "conv_rot_after_fail"
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "bob@example.com", "org-b")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    inv = _healthy_active_slot_inventory(active_slot=2)

    def _broker(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/v1/sessions/{sid}/labels":
            return httpx.Response(
                200,
                json={
                    "labels": {
                        cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                        cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                    }
                },
            )
        return httpx.Response(404, json={"detail": "not found"})

    server_client = httpx.AsyncClient(
        base_url="http://broker.test", transport=httpx.MockTransport(_broker)
    )
    pm = MagicMock()
    pm.get_client = AsyncMock(side_effect=cswap.CswapError("initial-start-failed"))
    app = create_runner_app(
        process_manager=pm,
        server_client=server_client,
        terminal_registry=TerminalRegistry(),
    )
    orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
    auto_create_mock = AsyncMock(return_value=None)
    try:
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
                return_value=str(fake_cswap),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
            patch(
                "omnigent.runner.native.orchestration._auto_create_claude_terminal",
                new=auto_create_mock,
            ),
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://runner.test"
            ) as client:
                # Real session init records harness_override=claude-native, then
                # initial terminal start fails so no live handle exists.
                init_resp = await client.post(
                    "/v1/sessions",
                    json={
                        "session_id": sid,
                        "agent_id": "agent_test",
                        "session_init": {
                            "protocol_version": 2,
                            "server_version": "0.0.0",
                            "session_id": sid,
                            "agent_id": "agent_test",
                            "snapshot": {
                                "created_at": 1,
                                "updated_at": 1,
                                "workspace": str(tmp_path),
                                "harness_override": "claude-native",
                                "labels": {
                                    cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                                    cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                                },
                            },
                        },
                    },
                )
                assert init_resp.status_code >= 400 or (
                    sid not in orchestration._CLAUDE_CSWAP_SESSIONS
                )
                auto_create_mock.reset_mock()
                resp = await client.post(
                    f"/v1/sessions/{sid}/events",
                    json={
                        "type": "rotate_claude_account",
                        "slot": 2,
                        "email": "bob@example.com",
                        "force": "false",
                    },
                )
        # If event_dispatcher were undefined, _relaunch_unstarted_claude would raise NameError.
        assert resp.status_code == 200, resp.text
        assert resp.json()["status"] == "rotated"
        auto_create_mock.assert_awaited_once()
        kwargs = auto_create_mock.await_args.kwargs
        assert kwargs["cswap_override_slot"] == 2
        assert kwargs["cswap_override_email"] == "bob@example.com"
        assert kwargs["event_dispatcher"] is None
    finally:
        await server_client.aclose()
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)


@pytest.mark.asyncio
async def test_switch_catches_session_registered_during_inventory_load(
    tmp_path: Path,
) -> None:
    """Deterministic interleaving: session added during inventory load is never missed."""
    from typing import Any

    import httpx

    sid = "conv_race_inject"
    inv = _healthy_active_slot_inventory(active_slot=1)
    req = httpx.Request("PATCH", f"http://test/v1/sessions/{sid}")
    handle = _rotation_handle(tmp_path, sid, inv.accounts[0])
    handle.is_default_profile = True
    handle.server_client.patch = AsyncMock(return_value=httpx.Response(200, request=req))
    run_switch = AsyncMock()

    async def _inventory_injects_session(**_kw: Any) -> Any:
        # Simulate a session appearing mid-inventory load.
        orchestration._CLAUDE_CSWAP_SESSIONS[sid] = handle
        return inv

    orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
    try:
        with patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            side_effect=_inventory_injects_session,
        ):
            code, payload = await orchestration.switch_global_claude_cswap_slot(
                2, force=False, run_switch=run_switch
            )
        assert code == 409, payload
        assert sid in payload["blocking_sessions"]
        run_switch.assert_not_awaited()

        # On force=True, the session must be flagged before switch runs (never 200 unflagged).
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
        handle.profile_invalidated = False
        with patch(
            "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
            side_effect=_inventory_injects_session,
        ):
            code, payload = await orchestration.switch_global_claude_cswap_slot(
                2, force=True, run_switch=run_switch
            )
        assert code == 200, payload
        assert sid in payload["flagged_sessions"]
        assert handle.profile_invalidated is True
        server_client = handle.server_client
        assert server_client.patch.await_count == 1
        run_switch.assert_awaited_once()
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)


@pytest.mark.asyncio
async def test_concurrent_launch_and_switch_are_serialized_without_unflagged_200(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deterministic interleaving: switch during launch inventory load forces launch re-read."""
    import asyncio
    from types import SimpleNamespace
    from typing import Any

    sid = "conv_concurrent_launch"
    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    inv_before = _healthy_active_slot_inventory(active_slot=1)
    inv_after = _healthy_active_slot_inventory(active_slot=2)

    launch_loaded_first = asyncio.Event()
    switch_done = asyncio.Event()
    load_count = 0

    async def _launch_inventory_loader(**_kw: Any) -> Any:
        nonlocal load_count
        load_count += 1
        if load_count == 1:
            launch_loaded_first.set()
            await switch_done.wait()
            return inv_before
        # By the retry load, the switch has completed and rotated the default profile to Bob.
        _write_claude_identity(default_dir, "bob@example.com", "org-b")
        return inv_after

    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock()
    server_client = MagicMock()
    server_client.patch = AsyncMock()

    orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
    orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid, None)
    run_switch = AsyncMock()
    try:
        with (
            patch("omnigent.inference_config.binding_for_harness", return_value=None),
            patch(
                "omnigent.inference_config.load_runtime_inference_config",
                return_value=MagicMock(),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
                return_value=True,
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                side_effect=_launch_inventory_loader,
            ),
        ):
            launch_task = asyncio.create_task(
                orchestration._auto_create_claude_terminal(
                    sid,
                    registry,
                    MagicMock(),
                    server_client=server_client,
                    session_init=_launch_session_init(
                        workspace,
                        labels={
                            cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                            cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                            cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
                            cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
                        },
                        external_session_id="ext-1",
                    ),
                )
            )
            await launch_loaded_first.wait()
            # Switch runs while launch is between inventory load and lock registration.
            code, payload = await orchestration.switch_global_claude_cswap_slot(
                2, force=False, inventory=inv_before, run_switch=run_switch
            )
            assert code == 200, payload
            run_switch.assert_awaited_once()
            switch_done.set()

            # Launch must detect the epoch bump, reload inventory (slot 2 active),
            # refuse to launch on the stale default profile for Alice, and NOT
            # invoke launch_required_terminal.
            with pytest.raises(cswap.CswapError):
                await launch_task
            assert load_count == 2
            registry.launch_required_terminal.assert_not_awaited()
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid, None)
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid, None)


@pytest.mark.asyncio
async def test_confirm_to_commit_deadline_refuses_r4_sequence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R4 sequence: prepare A@0, B@32, confirm A@32 (exp 77), B@40 (exp 92), commit@78 -> 409."""
    from types import SimpleNamespace
    from typing import Any

    import httpx
    from fastapi import FastAPI

    from omnigent.server.routes.harnesses import create_harnesses_router

    now = [0.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])

    workspace = tmp_path / "repo"
    workspace.mkdir()
    default_dir = tmp_path / "default-claude"
    _write_claude_identity(default_dir, "alice@example.com", "org-a")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(default_dir))

    inv = _healthy_active_slot_inventory(active_slot=1)
    sid_a = "conv_r4_race_on_a"
    registry = MagicMock()
    registry.get_launch_metadata.return_value = SimpleNamespace(
        side_chat=False, resume_cost_usd=None, workspace=str(workspace)
    )
    registry.launch_required_terminal = AsyncMock(side_effect=RuntimeError("launch-reached"))
    server_client = MagicMock()
    server_client.patch = AsyncMock()

    runner_a_fence: list[orchestration._ClaudeCswapSwitchFence | None] = [None]
    runner_b_fence: list[orchestration._ClaudeCswapSwitchFence | None] = [None]
    switched_slots: list[int] = []
    seen_commit_deadlines: list[float | None] = []
    launch_at_78: list[str] = []

    async def _run_on_runner(
        slot_fence: list[orchestration._ClaudeCswapSwitchFence | None],
        body: dict[str, object],
    ) -> tuple[int, dict[str, object]]:
        prev_fence = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = slot_fence[0]
        try:
            phase = body.get("phase")
            if phase == "prepare":
                return await orchestration.prepare_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
            if phase == "confirm":
                return await orchestration.confirm_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
            if phase == "release":
                return await orchestration.release_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )

            raw_deadline = body.get("commit_deadline")
            deadline = float(raw_deadline) if isinstance(raw_deadline, (int, float)) else None
            seen_commit_deadlines.append(deadline)

            async def _record_switch(slot: Any) -> None:
                switched_slots.append(slot.number)

            return await orchestration.switch_global_claude_cswap_slot(
                int(str(body["target"])),
                force=bool(body.get("force")),
                skip_switch=bool(body.get("skip_switch")),
                fence_id=str(body["fence_id"]),
                commit_deadline=deadline,
                switch_timeout_s=(
                    float(body["switch_timeout_s"])
                    if isinstance(body.get("switch_timeout_s"), (int, float))
                    else None
                ),
                inventory=inv,
                run_switch=_record_switch,
            )
        finally:
            slot_fence[0] = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
            orchestration._CLAUDE_CSWAP_SWITCH_FENCE = prev_fence

    class _AsyncHandlerTransport(httpx.AsyncBaseTransport):
        def __init__(self, handler: Any) -> None:
            self._handler = handler

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return await self._handler(request)

    async def _handle_a(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        phase = body.get("phase")
        if phase == "prepare":
            now[0] = 0.0
        elif phase == "confirm":
            now[0] = 32.0
        st, payload = await _run_on_runner(runner_a_fence, body)
        return httpx.Response(st, json=payload)

    async def _handle_b(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        phase = body.get("phase")
        if phase == "prepare":
            now[0] = 32.0
        elif phase == "confirm":
            now[0] = 40.0
        elif phase is None:
            now[0] = 78.0
            # A expired at 77s, so launching on A at 78s succeeds.
            prev_fence = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
            orchestration._CLAUDE_CSWAP_SWITCH_FENCE = runner_a_fence[0]
            try:
                with pytest.raises(RuntimeError, match="launch-reached"):
                    await orchestration._auto_create_claude_terminal(
                        sid_a,
                        registry,
                        MagicMock(),
                        server_client=server_client,
                        session_init=_launch_session_init(
                            workspace,
                            labels={
                                cswap.CLAUDE_ACCOUNT_SLOT_LABEL_KEY: "1",
                                cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: "alice@example.com",
                                cswap.CLAUDE_ACCOUNT_ORG_LABEL_KEY: "org-a",
                                cswap.CLAUDE_PROFILE_LABEL_KEY: cswap.CLAUDE_PROFILE_DEFAULT_VALUE,
                            },
                            external_session_id="ext-r4-race",
                        ),
                    )
                launch_at_78.append("launched")
            finally:
                runner_a_fence[0] = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
                orchestration._CLAUDE_CSWAP_SWITCH_FENCE = prev_fence
        st, payload = await _run_on_runner(runner_b_fence, body)
        return httpx.Response(st, json=payload)

    r1 = httpx.AsyncClient(base_url="http://r1.test", transport=_AsyncHandlerTransport(_handle_a))
    r2 = httpx.AsyncClient(base_url="http://r2.test", transport=_AsyncHandlerTransport(_handle_b))
    fake_router = MagicMock()
    fake_router.online_runner_clients_for_owner.return_value = [("r1", r1), ("r2", r2)]
    server_app = FastAPI()
    server_app.include_router(
        create_harnesses_router(runner_router=fake_router, switch_safety_margin_s=10.0),
        prefix="/v1",
    )

    prev_used = set(orchestration._CLAUDE_CSWAP_USED_FENCE_IDS)
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid_a, None)
    orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid_a, None)
    try:
        with (
            patch("omnigent.inference_config.binding_for_harness", return_value=None),
            patch(
                "omnigent.inference_config.load_runtime_inference_config",
                return_value=MagicMock(),
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.cswap_rotation_enabled",
                return_value=True,
            ),
            patch(
                "omnigent.harnesses.claude_native.cswap.load_cswap_inventory_async",
                new=AsyncMock(return_value=inv),
            ),
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=server_app), base_url="http://server.test"
            ) as client:
                resp = await client.post("/v1/claude-accounts/switch", json={"slot": 2})

        assert launch_at_78 == ["launched"]
        assert seen_commit_deadlines == [67.0]
        assert resp.status_code == 409, resp.text
        assert resp.json()["error"] == "claude_switch_fence_expired"
        assert switched_slots == []
        assert runner_a_fence[0] is None
        assert runner_b_fence[0] is None
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.clear()
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.update(prev_used)
        orchestration._CLAUDE_CSWAP_SESSIONS.pop(sid_a, None)
        orchestration._CLAUDE_CSWAP_PENDING_DEFAULT_LAUNCHES.pop(sid_a, None)
        await r1.aclose()
        await r2.aclose()


@pytest.mark.asyncio
async def test_switch_timeout_reports_failure_and_releases_fences(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Switch timeout fails without reporting switched, and bounds duration below margin."""
    import asyncio
    from typing import Any

    now = [100.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])
    inv = _healthy_active_slot_inventory(active_slot=1)
    seen_timeouts: list[float | None] = []
    real_wait_for = asyncio.wait_for

    async def _timeout_wait_for(aw: Any, timeout: float | None = None) -> Any:
        seen_timeouts.append(timeout)
        if hasattr(aw, "close"):
            aw.close()
        raise TimeoutError("simulated timeout")

    prev_used = set(orchestration._CLAUDE_CSWAP_USED_FENCE_IDS)
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    try:
        st, _ = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id="fence-timeout", ttl_s=60.0
        )
        assert st == 200
        with patch.object(orchestration.asyncio, "wait_for", side_effect=_timeout_wait_for):
            code, payload = await orchestration.switch_global_claude_cswap_slot(
                2,
                fence_id="fence-timeout",
                commit_deadline=150.0,
                switch_timeout_s=8.0,
                inventory=inv,
                run_switch=AsyncMock(),
            )
        assert seen_timeouts == [8.0]
        assert seen_timeouts[0] is not None and seen_timeouts[0] < 10.0
        assert code == 503, payload
        assert payload["error"] == "claude_cswap_switch_failed"
        assert payload.get("status") != "switched"
        assert "timed out" in str(payload["detail"])
        assert real_wait_for is asyncio.wait_for
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.clear()
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.update(prev_used)


@pytest.mark.asyncio
async def test_fence_id_never_reused_after_1100_cycles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After 1,024+ intervening prepare/release cycles, the original fence id is still rejected."""
    now = [0.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])
    prev_used = set(orchestration._CLAUDE_CSWAP_USED_FENCE_IDS)
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    original_id = "fence-original-no-reuse"
    try:
        st1, body1 = await orchestration.prepare_claude_cswap_switch_fence(fence_id=original_id)
        assert st1 == 200 and body1["fence_id"] == original_id
        rel1, _ = await orchestration.release_claude_cswap_switch_fence(fence_id=original_id)
        assert rel1 == 200

        st_dup, body_dup = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id=original_id
        )
        assert st_dup == 409 and body_dup["error"] == "claude_switch_fence_reused"

        for _ in range(1100):
            st_n, body_n = await orchestration.prepare_claude_cswap_switch_fence()
            assert st_n == 200
            fid = str(body_n["fence_id"])
            assert fid != original_id
            rel_n, _ = await orchestration.release_claude_cswap_switch_fence(fence_id=fid)
            assert rel_n == 200

        st_after, body_after = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id=original_id
        )
        assert st_after == 409
        assert body_after["error"] == "claude_switch_fence_reused"
        assert orchestration._CLAUDE_CSWAP_SWITCH_FENCE is None
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.clear()
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.update(prev_used)


@pytest.mark.asyncio
async def test_prepare_timeout_on_second_runner_releases_both_runners() -> None:
    """When runner B acquires its fence and prepare times out, broker releases A and B."""
    from typing import Any

    import httpx
    from fastapi import FastAPI

    from omnigent.server.routes.harnesses import create_harnesses_router

    seen_calls: list[tuple[str, dict[str, object]]] = []
    fences: dict[str, orchestration._ClaudeCswapSwitchFence | None] = {"r1": None, "r2": None}

    class _AsyncHandlerTransport(httpx.AsyncBaseTransport):
        def __init__(self, handler: Any) -> None:
            self._handler = handler

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return await self._handler(request)

    async def _dispatch(name: str, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_calls.append((name, body))
        prev = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = fences[name]
        try:
            phase = body.get("phase")
            if phase == "prepare":
                await orchestration.prepare_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
                if name == "r2":
                    raise httpx.ReadTimeout("timed out after B acquired fence")
                return httpx.Response(
                    200,
                    json={
                        "status": "prepared",
                        "fence_id": body.get("fence_id"),
                        "blocking_sessions": [],
                        "flagged_sessions": [],
                    },
                )
            if phase == "release":
                st, payload = await orchestration.release_claude_cswap_switch_fence(
                    fence_id=str(body["fence_id"])
                )
                return httpx.Response(st, json=payload)
            raise AssertionError(f"unexpected call after prepare timeout: {name} {body}")
        finally:
            fences[name] = orchestration._CLAUDE_CSWAP_SWITCH_FENCE
            orchestration._CLAUDE_CSWAP_SWITCH_FENCE = prev

    r1 = httpx.AsyncClient(
        base_url="http://r1.test",
        transport=_AsyncHandlerTransport(lambda req: _dispatch("r1", req)),
    )
    r2 = httpx.AsyncClient(
        base_url="http://r2.test",
        transport=_AsyncHandlerTransport(lambda req: _dispatch("r2", req)),
    )
    fake_router = MagicMock()
    fake_router.online_runner_clients_for_owner.return_value = [("r1", r1), ("r2", r2)]
    app = FastAPI()
    app.include_router(create_harnesses_router(runner_router=fake_router), prefix="/v1")

    prev_used = set(orchestration._CLAUDE_CSWAP_USED_FENCE_IDS)
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://server.test"
        ) as client:
            resp = await client.post("/v1/claude-accounts/switch", json={"slot": 2})

        assert resp.status_code == 503, resp.text
        assert resp.json()["error"] == "runner_unavailable"
        prep_ids = {
            name: body["fence_id"]
            for name, body in seen_calls
            if body.get("phase") == "prepare"
        }
        releases = [
            (name, body["fence_id"])
            for name, body in seen_calls
            if body.get("phase") == "release"
        ]
        assert releases == [("r1", prep_ids["r1"]), ("r2", prep_ids["r2"])]
        assert fences["r1"] is None
        assert fences["r2"] is None
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.clear()
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.update(prev_used)
        await r1.aclose()
        await r2.aclose()


@pytest.mark.asyncio
async def test_switch_subprocess_timeout_holds_fence_until_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Timed-out switch terminates, awaits exit, and keeps fence/lock held until exit."""
    import asyncio
    from typing import Any

    now = [100.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])
    inv = _healthy_active_slot_inventory(active_slot=1)
    events: list[str] = []
    terminate_called = asyncio.Event()
    allow_exit = asyncio.Event()
    real_wait_for = asyncio.wait_for
    communicate_calls = [0]

    class _FakeSubprocess:
        def __init__(self) -> None:
            self.returncode: int | None = None

        async def communicate(self) -> tuple[bytes, bytes]:
            await asyncio.Event().wait()
            return (b"", b"")

        def terminate(self) -> None:
            events.append("terminate")
            terminate_called.set()

        def kill(self) -> None:
            events.append("kill")

        async def wait(self) -> int:
            await allow_exit.wait()
            self.returncode = -15
            events.append("exit")
            return -15

    fake_proc = _FakeSubprocess()

    async def _fake_exec(*args: object, **_kwargs: object) -> _FakeSubprocess:
        assert args == ("/fake/cswap", "switch", "2")
        events.append("spawn")
        return fake_proc

    async def _controlled_wait_for(aw: Any, timeout: float | None = None) -> Any:
        communicate_calls[0] += 1
        if communicate_calls[0] == 1:
            assert timeout == 8.0
            if hasattr(aw, "close"):
                aw.close()
            raise TimeoutError("simulated switch timeout")
        return await real_wait_for(aw, timeout=timeout)

    prev_used = set(orchestration._CLAUDE_CSWAP_USED_FENCE_IDS)
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    try:
        st, _ = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id="fence-wait-exit", ttl_s=60.0
        )
        assert st == 200
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
                return_value="/fake/cswap",
            ),
            patch.object(orchestration.asyncio, "create_subprocess_exec", side_effect=_fake_exec),
            patch.object(orchestration.asyncio, "wait_for", side_effect=_controlled_wait_for),
        ):
            switch_task = asyncio.create_task(
                orchestration.switch_global_claude_cswap_slot(
                    2,
                    fence_id="fence-wait-exit",
                    commit_deadline=150.0,
                    switch_timeout_s=8.0,
                    inventory=inv,
                )
            )
            await terminate_called.wait()
            assert events == ["spawn", "terminate"]
            assert not switch_task.done()
            assert orchestration._active_switch_fence() is not None

            async def _attempt_launch() -> bool:
                async with orchestration._claude_cswap_switch_lock():
                    return orchestration._active_switch_fence() is None

            release_task = asyncio.create_task(
                orchestration.release_claude_cswap_switch_fence(fence_id="fence-wait-exit")
            )
            launch_task = asyncio.create_task(_attempt_launch())
            await asyncio.sleep(0)
            assert not release_task.done()
            assert not launch_task.done()
            assert orchestration._active_switch_fence() is not None

            allow_exit.set()
            code, payload = await switch_task
            rel_code, rel_payload = await release_task
            launch_allowed = await launch_task

        assert events == ["spawn", "terminate", "exit"]
        assert code == 503, payload
        assert payload["error"] == "claude_cswap_switch_failed"
        assert payload["fence_held"] is False
        assert rel_code == 200, rel_payload
        assert orchestration._active_switch_fence() is None
        assert launch_allowed is True
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.clear()
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.update(prev_used)


@pytest.mark.asyncio
async def test_switch_subprocess_unkillable_keeps_fence_until_ttl_and_returns_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When terminate and kill cannot confirm exit, fence stays held until TTL and returns 503."""
    from typing import Any

    now = [100.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])
    inv = _healthy_active_slot_inventory(active_slot=1)
    events: list[str] = []
    seen_timeouts: list[float | None] = []

    class _UnkillableProc:
        returncode: int | None = None

        async def communicate(self) -> tuple[bytes, bytes]:
            return (b"", b"")

        def terminate(self) -> None:
            events.append("terminate")

        def kill(self) -> None:
            events.append("kill")

        async def wait(self) -> int:
            return 0

    async def _fake_exec(*_args: object, **_kwargs: object) -> _UnkillableProc:
        events.append("spawn")
        return _UnkillableProc()

    async def _always_timeout(aw: Any, timeout: float | None = None) -> Any:
        seen_timeouts.append(timeout)
        if hasattr(aw, "close"):
            aw.close()
        raise TimeoutError("simulated unkillable timeout")

    prev_used = set(orchestration._CLAUDE_CSWAP_USED_FENCE_IDS)
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    try:
        st, _ = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id="fence-unkillable", ttl_s=60.0
        )
        assert st == 200
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
                return_value="/fake/cswap",
            ),
            patch.object(orchestration.asyncio, "create_subprocess_exec", side_effect=_fake_exec),
            patch.object(orchestration.asyncio, "wait_for", side_effect=_always_timeout),
        ):
            code, payload = await orchestration.switch_global_claude_cswap_slot(
                2,
                fence_id="fence-unkillable",
                commit_deadline=150.0,
                switch_timeout_s=8.0,
                inventory=inv,
            )

        assert events == ["spawn", "terminate", "kill"]
        assert seen_timeouts == [
            8.0,
            orchestration._CLAUDE_CSWAP_SWITCH_TERMINATE_GRACE_S,
            orchestration._CLAUDE_CSWAP_SWITCH_KILL_GRACE_S,
        ]
        assert code == 503, payload
        assert payload["error"] == "claude_cswap_switch_failed"
        assert payload["fence_held"] is True

        active = orchestration._active_switch_fence()
        assert active is not None
        assert active.fence_id == "fence-unkillable"
        assert active.hold_until_ttl is True

        rel_code, rel_payload = await orchestration.release_claude_cswap_switch_fence(
            fence_id="fence-unkillable"
        )
        assert rel_code == 503, rel_payload
        assert rel_payload["fence_held"] is True
        assert orchestration._active_switch_fence() is not None

        now[0] = 161.0
        assert orchestration._active_switch_fence() is None
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.clear()
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.update(prev_used)


@pytest.mark.asyncio
async def test_switch_subprocess_kills_after_terminate_grace_and_waits_for_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Process ignoring SIGTERM is SIGKILLed and fence is held until exit is confirmed."""
    from typing import Any

    now = [100.0]
    monkeypatch.setattr(orchestration, "_CLAUDE_CSWAP_CLOCK", lambda: now[0])
    inv = _healthy_active_slot_inventory(active_slot=1)
    events: list[str] = []
    wait_for_calls = [0]

    class _TermIgnoringProc:
        def __init__(self) -> None:
            self.returncode: int | None = None

        async def communicate(self) -> tuple[bytes, bytes]:
            return (b"", b"")

        def terminate(self) -> None:
            events.append("terminate")

        def kill(self) -> None:
            events.append("kill")
            self.returncode = -9

        async def wait(self) -> int:
            events.append("exit")
            return -9

    fake_proc = _TermIgnoringProc()

    async def _fake_exec(*_args: object, **_kwargs: object) -> _TermIgnoringProc:
        events.append("spawn")
        return fake_proc

    async def _fake_wait_for(aw: Any, timeout: float | None = None) -> Any:
        wait_for_calls[0] += 1
        if wait_for_calls[0] in (1, 2):
            if hasattr(aw, "close"):
                aw.close()
            raise TimeoutError("still alive")
        return await aw

    prev_used = set(orchestration._CLAUDE_CSWAP_USED_FENCE_IDS)
    orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
    try:
        st, _ = await orchestration.prepare_claude_cswap_switch_fence(
            fence_id="fence-sigkill", ttl_s=60.0
        )
        assert st == 200
        with (
            patch(
                "omnigent.harnesses.claude_native.cswap.resolve_cswap_binary",
                return_value="/fake/cswap",
            ),
            patch.object(orchestration.asyncio, "create_subprocess_exec", side_effect=_fake_exec),
            patch.object(orchestration.asyncio, "wait_for", side_effect=_fake_wait_for),
        ):
            code, payload = await orchestration.switch_global_claude_cswap_slot(
                2,
                fence_id="fence-sigkill",
                commit_deadline=150.0,
                switch_timeout_s=8.0,
                inventory=inv,
            )

        assert events == ["spawn", "terminate", "kill", "exit"]
        assert code == 503, payload
        assert payload["fence_held"] is False
        rel_code, _ = await orchestration.release_claude_cswap_switch_fence(
            fence_id="fence-sigkill"
        )
        assert rel_code == 200
        assert orchestration._active_switch_fence() is None
    finally:
        orchestration._CLAUDE_CSWAP_SWITCH_FENCE = None
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.clear()
        orchestration._CLAUDE_CSWAP_USED_FENCE_IDS.update(prev_used)


@pytest.mark.asyncio
@pytest.mark.parametrize("commit_failure", ["fence_held", "read_timeout"])
async def test_broker_does_not_release_fences_when_switch_exit_unconfirmed(
    commit_failure: str,
) -> None:
    """Broker skips release when commit returns fence_held=True or times out."""
    import httpx
    from fastapi import FastAPI

    from omnigent.server.routes.harnesses import create_harnesses_router

    seen_calls: list[tuple[str, dict[str, object]]] = []

    def _make_runner_client(name: str) -> httpx.AsyncClient:
        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            seen_calls.append((name, body))
            phase = body.get("phase")
            if phase == "prepare":
                return httpx.Response(
                    200,
                    json={
                        "status": "prepared",
                        "fence_id": body.get("fence_id"),
                        "blocking_sessions": [],
                        "flagged_sessions": [],
                    },
                )
            if phase == "confirm":
                return httpx.Response(
                    200,
                    json={
                        "status": "confirmed",
                        "fence_id": body.get("fence_id"),
                        "fence_expires_at": 120.0,
                        "blocking_sessions": [],
                        "flagged_sessions": [],
                    },
                )
            if phase == "release":
                raise AssertionError(f"must not release fence on {name} when switch unconfirmed")
            if commit_failure == "read_timeout":
                raise httpx.ReadTimeout("switch request timed out while subprocess may run")
            return httpx.Response(
                503,
                json={
                    "error": "claude_cswap_switch_failed",
                    "fence_held": True,
                    "detail": "switch subprocess could not be confirmed exited",
                },
            )

        return httpx.AsyncClient(
            base_url=f"http://{name}.test",
            transport=httpx.MockTransport(_handler),
        )

    r1 = _make_runner_client("r1")
    r2 = _make_runner_client("r2")
    fake_router = MagicMock()
    fake_router.online_runner_clients_for_owner.return_value = [("r1", r1), ("r2", r2)]
    app = FastAPI()
    app.include_router(create_harnesses_router(runner_router=fake_router), prefix="/v1")
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://server.test"
        ) as client:
            resp = await client.post("/v1/claude-accounts/switch", json={"slot": 2})

        assert resp.status_code == 503, resp.text
        releases = [name for name, body in seen_calls if body.get("phase") == "release"]
        assert releases == []
    finally:
        await r1.aclose()
        await r2.aclose()
