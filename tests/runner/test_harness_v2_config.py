"""Tests for OMNIGENT_HARNESS_V2 flag parsing, capability export, and host env passthrough."""

from __future__ import annotations

import pytest

from omnigent.host.connect import _build_runner_env
from omnigent.runner.harness_v2_config import (
    CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR,
    DEFAULT_V2_HARNESSES,
    DSH_ACP_FLAG_ENV_VAR,
    HARNESS_V2_ENV_VAR,
    SUPPORTED_V2_HARNESSES,
    enabled_v2_harnesses,
    harness_v2_capabilities,
    is_claude_account_switch_v2_enabled,
    is_harness_v2_enabled,
    normalize_v2_harness_id,
)


def test_unset_flag_defaults_to_claude_codex_opencode() -> None:
    assert DEFAULT_V2_HARNESSES == ("claude", "codex", "opencode")
    assert enabled_v2_harnesses(env={}) == DEFAULT_V2_HARNESSES
    assert harness_v2_capabilities(env={}) == [
        "structured-harness-v1",
        "harness-v2:claude",
        "harness-v2:codex",
        "harness-v2:opencode",
    ]
    assert is_harness_v2_enabled("claude", env={}) is True
    assert is_harness_v2_enabled("codex", env={}) is True
    assert is_harness_v2_enabled("opencode", env={}) is True
    assert is_harness_v2_enabled("agy", env={}) is False
    assert is_harness_v2_enabled("cursor", env={}) is False
    assert is_harness_v2_enabled("deepseek", env={}) is False


@pytest.mark.parametrize(
    "raw_value",
    ["", "   ", "none", "NONE", "0", "false", "False", "off", "no"],
)
def test_disabled_flag_values_leave_v2_harnesses_and_capabilities_empty(
    raw_value: str,
) -> None:
    env = {HARNESS_V2_ENV_VAR: raw_value}
    assert enabled_v2_harnesses(env=env) == ()
    assert harness_v2_capabilities(env=env) == []
    assert not is_harness_v2_enabled("claude", env=env)
    assert not is_harness_v2_enabled("codex", env=env)
    assert not is_harness_v2_enabled("opencode", env=env)
    assert not is_harness_v2_enabled("agy", env=env)


@pytest.mark.parametrize("raw_value", ["1", "true", "yes", "on", "  ALL  ", "*"])
def test_all_value_enables_every_supported_v2_harness_sorted(raw_value: str) -> None:
    env = {HARNESS_V2_ENV_VAR: raw_value}
    assert enabled_v2_harnesses(env=env) == SUPPORTED_V2_HARNESSES
    assert set(SUPPORTED_V2_HARNESSES) == {
        "agy",
        "claude",
        "codex",
        "cursor",
        "deepseek",
        "fake",
        "opencode",
    }
    assert harness_v2_capabilities(env=env) == [
        "structured-harness-v1",
        "harness-v2:agy",
        "harness-v2:claude",
        "harness-v2:codex",
        "harness-v2:cursor",
        "harness-v2:fake",
        "harness-v2:opencode",
    ]
    env_with_dsh = {HARNESS_V2_ENV_VAR: raw_value, DSH_ACP_FLAG_ENV_VAR: "1"}
    assert "harness-v2:deepseek" in harness_v2_capabilities(env=env_with_dsh)


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ("-claude", ("codex", "opencode")),
        ("-claude-native", ("codex", "opencode")),
        ("-claude,-codex", ("opencode",)),
        ("default,-opencode", ("claude", "codex")),
        ("all,-cursor", ("agy", "claude", "codex", "deepseek", "fake", "opencode")),
        ("default,agy,-opencode", ("agy", "claude", "codex")),
        ("claude,codex,-claude", ("codex",)),
    ],
)
def test_opt_out_and_base_tokens(raw_value: str, expected: tuple[str, ...]) -> None:
    env = {HARNESS_V2_ENV_VAR: raw_value}
    assert enabled_v2_harnesses(env=env) == expected


def test_csv_list_trims_sorts_deduplicates_and_formats_capabilities() -> None:
    env = {HARNESS_V2_ENV_VAR: "opencode, agy, OpenCode, "}
    assert enabled_v2_harnesses(env=env) == ("agy", "opencode")
    assert harness_v2_capabilities(env=env) == [
        "structured-harness-v1",
        "harness-v2:agy",
        "harness-v2:opencode",
    ]


@pytest.mark.parametrize(
    ("alias", "canonical"),
    [
        ("antigravity", "agy"),
        ("antigravity-native", "agy"),
        ("native-antigravity", "agy"),
        ("claude-native", "claude"),
        ("claude_sdk", "claude"),
        ("codex-native", "codex"),
        ("cursor-agent", "cursor"),
        ("dsh", "deepseek"),
        ("opencode-native", "opencode"),
        ("fake", "fake"),
    ],
)
def test_aliases_normalize_to_canonical_v2_harness_ids(alias: str, canonical: str) -> None:
    assert normalize_v2_harness_id(alias) == canonical
    env = {HARNESS_V2_ENV_VAR: alias}
    assert enabled_v2_harnesses(env=env) == (canonical,)
    assert is_harness_v2_enabled(canonical, env=env)
    assert is_harness_v2_enabled(alias, env=env)


def test_unknown_tokens_are_ignored_without_dropping_valid_harnesses() -> None:
    env = {HARNESS_V2_ENV_VAR: "unknown-harness, claude-native, bogus"}
    assert enabled_v2_harnesses(env=env) == ("claude",)
    assert is_harness_v2_enabled("claude", env=env)
    assert not is_harness_v2_enabled("unknown-harness", env=env)
    assert normalize_v2_harness_id("unknown-harness") is None


def test_flag_reads_os_environ_live_without_startup_caching(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(HARNESS_V2_ENV_VAR, raising=False)
    assert enabled_v2_harnesses() == DEFAULT_V2_HARNESSES
    assert harness_v2_capabilities() == [
        "structured-harness-v1",
        "harness-v2:claude",
        "harness-v2:codex",
        "harness-v2:opencode",
    ]

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "opencode, antigravity")
    assert enabled_v2_harnesses() == ("agy", "opencode")
    assert is_harness_v2_enabled("antigravity")
    assert harness_v2_capabilities() == [
        "structured-harness-v1",
        "harness-v2:agy",
        "harness-v2:opencode",
    ]

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, "none")
    assert enabled_v2_harnesses() == ()
    assert harness_v2_capabilities() == []


def test_build_runner_env_forwards_omnigent_harness_v2_when_set() -> None:
    env_with_flag = _build_runner_env(
        {HARNESS_V2_ENV_VAR: "opencode,agy", "UNRELATED_SECRET": "drop-me"},
        server_url="http://127.0.0.1:6767",
        runner_id="runner_test",
        binding_token="bind_tok",
        workspace="/tmp/ws",
        parent_pid=1234,
    )
    assert env_with_flag[HARNESS_V2_ENV_VAR] == "opencode,agy"
    assert "UNRELATED_SECRET" not in env_with_flag

    env_without_flag = _build_runner_env(
        {},
        server_url="http://127.0.0.1:6767",
        runner_id="runner_test",
        binding_token="bind_tok",
        workspace="/tmp/ws",
        parent_pid=1234,
    )
    assert HARNESS_V2_ENV_VAR not in env_without_flag


def test_claude_account_switch_v2_flag_defaults_off_and_only_enables_on_truthy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert is_claude_account_switch_v2_enabled(env={}) is False
    for falsy in ("", "   ", "0", "false", "FALSE", "no", "off", "maybe", "2"):
        assert (
            is_claude_account_switch_v2_enabled(env={CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR: falsy})
            is False
        )
    for truthy in ("1", "true", "TRUE", " yes ", "On"):
        assert (
            is_claude_account_switch_v2_enabled(env={CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR: truthy})
            is True
        )

    monkeypatch.delenv(CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR, raising=False)
    assert is_claude_account_switch_v2_enabled() is False
    monkeypatch.setenv(CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR, "true")
    assert is_claude_account_switch_v2_enabled() is True
    monkeypatch.setenv(CLAUDE_ACCOUNT_SWITCH_V2_ENV_VAR, "0")
    assert is_claude_account_switch_v2_enabled() is False


@pytest.mark.parametrize("enabled", ["cursor", "all"])
def test_cursor_sdk_stays_on_v1_where_its_policy_hook_runs(
    monkeypatch: pytest.MonkeyPatch, enabled: str
) -> None:
    """Moving the SDK harness to v2 would let tools run past an Omnigent deny."""
    from omnigent.runner.app import _should_delegate_harness_v2

    monkeypatch.setenv(HARNESS_V2_ENV_VAR, enabled)
    assert _should_delegate_harness_v2("cursor") is False
    assert _should_delegate_harness_v2("cursor-native") is True
