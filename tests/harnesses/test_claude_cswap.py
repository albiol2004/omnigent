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


def test_prepare_slot_config_dir_uses_isolated_session_dir_even_for_active_slot(
    tmp_path: Path,
) -> None:
    """Catches live-session account drift when the active slot reuses the shared default dir."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    default_dir = tmp_path / "default-claude"
    default_dir.mkdir()

    slot1 = inv.slot_by_number(1)
    assert slot1 is not None and inv.active_account_number == 1
    session_dir = tmp_path / "sessions" / "1-alice-org-a-com"
    session_dir.mkdir(parents=True)
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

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
    assert profile1.config_dir != default_dir
    run_mock.assert_called_once()


def test_prepare_slot_config_dir_uses_setup_session_for_non_active_slot(
    tmp_path: Path,
) -> None:
    """Catches broken setup_session sentinel parsing for non-active cswap slots."""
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
    run_mock.assert_called_once()


def test_prepare_slot_config_dir_falls_back_to_default_on_live_login_refusal(
    tmp_path: Path,
) -> None:
    """Catches active-slot launch crash when setup_session refuses to duplicate the live login."""
    inv = cswap.parse_cswap_list_json(SAMPLE_LIST_JSON)
    default_dir = tmp_path / "default-claude"
    default_dir.mkdir()

    slot1 = inv.slot_by_number(1)
    assert slot1 is not None and inv.active_account_number == 1
    fake_cswap = tmp_path / "cswap"
    fake_cswap.write_text("#!/usr/bin/env python3\n", encoding="utf-8")

    stderr = (
        "claude_swap.session.SessionError: Account-1's stored login is the live login right now, "
        "so a session would be a second copy of the same login.\n"
    )
    with patch(
        "subprocess.run",
        return_value=subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr=stderr),
    ) as run_mock:
        profile1 = cswap.prepare_slot_config_dir(
            slot1, inv, default_config_dir=default_dir, cswap_bin=str(fake_cswap)
        )
    assert profile1.is_default_profile is True
    assert profile1.config_dir == default_dir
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

    with pytest.raises(cswap.CswapError, match="instead of pinned account"):
        cswap.resolve_pinned_launch_slot(
            inv,
            pinned_slot=1,
            pinned_email="other@org-x.com",
            pinned_org="org-aaa",
            session_id="conv_email_mismatch",
        )

    with pytest.raises(cswap.CswapError, match="instead of pinned organization"):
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
        assert patch_json == {
            "labels": {cswap.CLAUDE_ACCOUNT_OVER_THRESHOLD_LABEL_KEY: "true"}
        }
    finally:
        orchestration._CLAUDE_CSWAP_SESSIONS.pop("conv_over_thresh", None)


def test_verify_config_dir_account_email_warns_on_mismatch_and_labels_use_actual_email(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Catches stale omnigent.claude_account_email label diverging from .claude.json at startup."""
    config_dir = tmp_path / "slot-3"
    config_dir.mkdir()
    (config_dir / ".claude.json").write_text(
        json.dumps({"oauthAccount": {"emailAddress": "actual@example.com"}}),
        encoding="utf-8",
    )
    slot = cswap.CswapAccountSlot(
        number=3,
        email="expected@example.com",
        organization_uuid="org-3",
    )

    with caplog.at_level("WARNING", logger=cswap.__name__):
        actual = cswap.verify_config_dir_account_email(
            config_dir, slot.email, session_id="conv_drift"
        )

    assert actual == "actual@example.com"
    assert any("mismatch at startup" in record.message for record in caplog.records)
    labels = cswap.build_account_labels(slot, actual_email=actual)
    assert labels[cswap.CLAUDE_ACCOUNT_EMAIL_LABEL_KEY] == "actual@example.com"


@pytest.mark.asyncio
async def test_ensure_local_claude_resume_transcript_targets_isolated_config_dir_and_strips_thinking(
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
        pinned_slot=slot1,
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
            # Busy turn -> queues instead of killing the pane.
            code, payload = await orchestration.request_claude_cswap_rotation("conv_rot")
            assert code == 200
            assert payload["status"] == "queued"
            assert payload["slot"] == 2
            assert handle.pending_slot == 2
            assert handle.wake_event.is_set()

            # Idle turn -> executes rotation and calls _auto_create_claude_terminal with new slot.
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
                    "omnigent.runner.native.orchestration._auto_create_claude_terminal",
                    new=AsyncMock(),
                ) as relaunch_mock,
            ):
                code2, payload2 = await orchestration.request_claude_cswap_rotation("conv_rot")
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


def test_env_allowlist_and_client_event_type_wired() -> None:
    assert "OMNIGENT_CLAUDE_CSWAP_ROTATION" in _RUNNER_ENV_ALLOWLIST
    assert "CSWAP_DATA_DIR" in _RUNNER_ENV_ALLOWLIST
    assert _ROTATE_CLAUDE_ACCOUNT_TYPE == "rotate_claude_account"
    assert _ROTATE_CLAUDE_ACCOUNT_TYPE in CLIENT_SESSION_EVENT_TYPES
