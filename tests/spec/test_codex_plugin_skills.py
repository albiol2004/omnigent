from __future__ import annotations

import json
import logging
import subprocess
import threading
from pathlib import Path
from unittest.mock import Mock

import pytest

from omnigent.spec import codex_plugin_skills
from omnigent.spec.codex_plugin_skills import (
    _CACHE_TTL_SECONDS,
    _FAILURE_BACKOFF_SECONDS,
    discover_codex_plugin_skills,
    refresh_codex_plugin_inventory,
    reset_plugin_inventory_cache,
    wait_for_background_refresh,
)
from omnigent.spec.skill_sources import SkillSourceContext, resolve_harness_skills


def _skill(root: Path, name: str = "review", *, hidden: bool = False) -> Path:
    directory = root / name
    directory.mkdir(parents=True)
    (directory / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: {name} description\n"
        f"user-invocable: {str(not hidden).lower()}\n---\nInstructions\n"
    )
    return directory


def _plugin(
    codex_home: Path, name: str = "toolkit", version: str = "1.0.0", *, enabled: bool = True
) -> Path:
    root = codex_home / "plugins" / "cache" / "market" / name / version
    (root / ".codex-plugin").mkdir(parents=True)
    (root / ".codex-plugin" / "plugin.json").write_text(
        json.dumps({"name": name, "version": version})
    )
    if enabled:
        config_path = codex_home / "config.toml"
        header = f'[plugins."{name}@market"]'
        existing = config_path.read_text() if config_path.exists() else ""
        if header not in existing:
            config_path.write_text(f"{existing}{header}\nenabled = true\n")
    return root


def _entry(
    name: str = "toolkit", version: str = "1.0.0", **overrides: object
) -> dict[str, object]:
    return {
        "marketplaceName": "market",
        "name": name,
        "version": version,
        "enabled": True,
        **overrides,
    }


def _inventory(cli: Mock, *entries: dict[str, object]) -> None:
    cli.return_value = subprocess.CompletedProcess(
        [], 0, stdout=json.dumps({"installed": entries, "available": [_entry("uninstalled")]})
    )


@pytest.fixture(autouse=True)
def clean_cache(monkeypatch: pytest.MonkeyPatch):
    wait_for_background_refresh(timeout=10.0)
    now = [100.0]
    monkeypatch.setattr(codex_plugin_skills, "_clock", lambda: now[0])
    reset_plugin_inventory_cache()
    yield now
    wait_for_background_refresh(timeout=2.0)
    reset_plugin_inventory_cache()


@pytest.fixture(autouse=True)
def codex_cli(monkeypatch: pytest.MonkeyPatch) -> Mock:
    monkeypatch.setattr("omnigent.inner.codex_executor._find_codex_cli", lambda: "/test/codex")
    cli = Mock()
    _inventory(cli, _entry())
    monkeypatch.setattr("omnigent.spec.codex_plugin_skills.subprocess.run", cli)
    return cli


@pytest.fixture(autouse=True)
def loaded_skills(monkeypatch: pytest.MonkeyPatch) -> Mock:
    query = Mock(return_value=[])
    monkeypatch.setattr(
        "omnigent.harnesses.codex_native.skill_discovery.loaded_codex_skills", query
    )
    return query


def _discover(
    home: Path,
    skills_filter: str | list[str] = "all",
    *,
    codex_home: Path | None = None,
    warnings: list[str] | None = None,
    sync: bool = False,
) -> dict[str, Path | None]:
    target = codex_home if codex_home is not None else home / ".codex"
    if sync:
        refresh_codex_plugin_inventory(target)
    ctx = SkillSourceContext(
        roots=(),
        home=home,
        skills_filter=skills_filter,
        bundle_dir=None,
        codex_home=codex_home,
        warnings=warnings,
    )
    result = {s.name: s.skill_dir for s in resolve_harness_skills(ctx, "codex-native")}
    if sync:
        wait_for_background_refresh()
    return result


def test_first_call_never_waits_for_hanging_inventory(tmp_path: Path, codex_cli: Mock) -> None:
    codex_home = tmp_path / ".codex"
    skill = _skill(_plugin(codex_home) / "skills")
    started = threading.Event()
    release = threading.Event()

    def hang(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        started.set()
        release.wait(timeout=5.0)
        return subprocess.CompletedProcess(
            [], 0, stdout=json.dumps({"installed": [_entry()], "available": []})
        )

    codex_cli.side_effect = hang
    try:
        # Must return immediately with on-disk skills even though codex never answers.
        assert _discover(tmp_path) == {"toolkit:review": skill}
        assert started.wait(timeout=1.0)
        # Subsequent call during hang still returns immediately without spawning again.
        assert _discover(tmp_path) == {"toolkit:review": skill}
        assert codex_cli.call_count == 1
    finally:
        release.set()
        assert wait_for_background_refresh(timeout=2.0)


def test_config_and_cache_changes_invalidate_without_losing_skills(
    tmp_path: Path, codex_cli: Mock, clean_cache: list[float]
) -> None:
    codex_home = tmp_path / ".codex"
    old_skill = _skill(_plugin(codex_home, version="1.0.0") / "skills")
    _inventory(codex_cli, _entry(version="1.0.0"))
    assert _discover(tmp_path, sync=True) == {"toolkit:review": old_skill}
    assert codex_cli.call_count == 1

    # Unchanged fingerprint within TTL reuses cache without spawning CLI.
    assert _discover(tmp_path) == {"toolkit:review": old_skill}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 1

    # New version appears on disk: returns last-known list immediately and refreshes in background.
    new_skill = _skill(_plugin(codex_home, version="2.0.0") / "skills")
    _inventory(codex_cli, _entry(version="2.0.0"))
    assert _discover(tmp_path) == {"toolkit:review": old_skill}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 2
    assert _discover(tmp_path) == {"toolkit:review": new_skill}

    # Changing config.toml disables toolkit immediately, even before background refresh completes.
    (codex_home / "config.toml").write_text('[plugins."toolkit@market"]\nenabled = false\n')
    _inventory(codex_cli, _entry(version="2.0.0", enabled=False))
    assert _discover(tmp_path) == {}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 3
    assert _discover(tmp_path) == {}

    # Re-enabling starts a refresh immediately and restores skills once refreshed.
    (codex_home / "config.toml").write_text('[plugins."toolkit@market"]\nenabled = true\n')
    _inventory(codex_cli, _entry(version="2.0.0", enabled=True))
    assert _discover(tmp_path) == {}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 4
    assert _discover(tmp_path) == {"toolkit:review": new_skill}

    # TTL expiry with injected clock triggers a background refresh even without file changes.
    clean_cache[0] += _CACHE_TTL_SECONDS + 1.0
    assert _discover(tmp_path) == {"toolkit:review": new_skill}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 5


@pytest.mark.parametrize(
    "case",
    [
        "disabled",
        "entry-removed",
        "folder-removed",
        "skill-removed",
        "skill-changed",
        "skill-renamed",
    ],
)
def test_cached_skill_state_table_with_failing_refresh(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock, case: str
) -> None:
    import shutil

    codex_home = tmp_path / ".codex"
    plugin_dir = _plugin(codex_home, "toolkit", "1.0.0")
    skill_dir = _skill(plugin_dir / "skills")
    _inventory(codex_cli, _entry("toolkit", "1.0.0"))
    assert _discover(tmp_path, sync=True) == {"toolkit:review": skill_dir}

    codex_cli.side_effect = subprocess.TimeoutExpired("codex", 5)
    loaded_skills.side_effect = RuntimeError("unavailable")

    if case == "disabled":
        (codex_home / "config.toml").write_text('[plugins."toolkit@market"]\nenabled = false\n')
    elif case == "entry-removed":
        (codex_home / "config.toml").write_text("")
    elif case == "folder-removed":
        shutil.rmtree(plugin_dir)
    elif case == "skill-removed":
        (skill_dir / "SKILL.md").unlink()
    elif case == "skill-changed":
        (skill_dir / "SKILL.md").write_text(
            "---\nname: review\ndescription: updated description\n---\nUpdated body\n"
        )
    elif case == "skill-renamed":
        (skill_dir / "SKILL.md").write_text(
            "---\nname: audit\ndescription: renamed description\n---\nRenamed body\n"
        )

    ctx = SkillSourceContext((), tmp_path, "all", None, codex_home=codex_home)
    skills = resolve_harness_skills(ctx, "codex-native")
    assert wait_for_background_refresh()
    if case == "skill-changed":
        assert [s.name for s in skills] == ["toolkit:review"]
        assert skills[0].description == "updated description"
        assert skills[0].content == "Updated body"
    elif case == "skill-renamed":
        assert [s.name for s in skills] == ["toolkit:audit"]
        assert skills[0].description == "renamed description"
        assert skills[0].content == "Renamed body"
    else:
        assert skills == []


def test_single_flight_refresh_runs_one_process_at_a_time(tmp_path: Path, codex_cli: Mock) -> None:
    home_a = tmp_path / "a"
    home_b = tmp_path / "b"
    _skill(_plugin(home_a) / "skills")
    _skill(_plugin(home_b) / "skills")
    active = 0
    max_active = 0
    lock = threading.Lock()
    entered = threading.Event()
    release = threading.Event()

    def slow(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
            entered.set()
        try:
            release.wait(timeout=2.0)
        finally:
            with lock:
                active -= 1
        return subprocess.CompletedProcess(
            [], 0, stdout=json.dumps({"installed": [_entry()], "available": []})
        )

    codex_cli.side_effect = slow
    try:
        discover_codex_plugin_skills(home_a, "all")
        assert entered.wait(timeout=1.0)
        discover_codex_plugin_skills(home_b, "all")
        discover_codex_plugin_skills(home_a, "all")
    finally:
        release.set()
        assert wait_for_background_refresh(timeout=2.0)

    assert max_active == 1


def test_disk_scan_honors_disabled_plugin_in_config(tmp_path: Path) -> None:
    codex_home = tmp_path / ".codex"
    enabled = _skill(_plugin(codex_home, "keep") / "skills")
    _skill(_plugin(codex_home, "drop", enabled=False) / "skills")
    (codex_home / "config.toml").write_text(
        '[plugins."keep@market"]\nenabled = true\n[plugins."drop@market"]\nenabled = false\n'
    )

    assert _discover(tmp_path) == {"keep:review": enabled}


def test_failure_backoff_with_injected_clock(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock, clean_cache: list[float]
) -> None:
    codex_home = tmp_path / ".codex"
    skill = _skill(_plugin(codex_home) / "skills")
    codex_cli.side_effect = subprocess.TimeoutExpired("codex", 5)
    loaded_skills.side_effect = RuntimeError("unavailable")

    warnings: list[str] = []
    # Cold start falls back to on-disk scan and schedules refresh.
    assert _discover(tmp_path, warnings=warnings) == {"toolkit:review": skill}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 1

    # Before backoff elapses, no new subprocess is spawned and disk skills remain available.
    clean_cache[0] += _FAILURE_BACKOFF_SECONDS - 1.0
    warnings = []
    assert _discover(tmp_path, warnings=warnings) == {"toolkit:review": skill}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 1
    assert len(warnings) == 1

    # After backoff elapses, a retry is scheduled.
    _inventory(codex_cli, _entry())
    codex_cli.side_effect = None
    clean_cache[0] += 2.0
    assert _discover(tmp_path) == {"toolkit:review": skill}
    assert wait_for_background_refresh()
    assert codex_cli.call_count == 2


def test_enabled_plugin_skills_keep_namespaces_and_standalone_skills(
    tmp_path: Path, codex_cli: Mock
) -> None:
    codex_home = tmp_path / ".codex"
    standalone = _skill(codex_home / "skills")
    first = _skill(_plugin(codex_home) / "skills")
    second = _skill(_plugin(codex_home, "other") / "skills")
    _skill(_plugin(codex_home, "disabled") / "skills")
    _skill(_plugin(codex_home, "uninstalled") / "skills")
    _inventory(
        codex_cli, _entry(), _entry("other"), _entry("disabled", enabled=False), _entry("missing")
    )

    warnings: list[str] = []
    assert _discover(tmp_path, warnings=warnings, sync=True) == {
        "review": standalone,
        "toolkit:review": first,
        "other:review": second,
    }
    assert warnings == []


def test_plugin_updates_follow_the_inventory_version(tmp_path: Path, codex_cli: Mock) -> None:
    codex_home = tmp_path / ".codex"
    old = _skill(_plugin(codex_home, version="1.9.0") / "skills")
    new = _skill(_plugin(codex_home, version="1.10.0") / "skills")
    _skill(_plugin(codex_home, version="99.0.0") / "skills", "unused")

    _inventory(codex_cli, _entry(version="1.9.0"))
    assert _discover(tmp_path, sync=True) == {"toolkit:review": old}
    _inventory(codex_cli, _entry(version="1.10.0"))
    assert _discover(tmp_path, sync=True) == {"toolkit:review": new}


@pytest.mark.parametrize(
    "skills_filter,expected",
    [
        ("none", set()),
        ([], set()),
        (["review"], {"toolkit:review"}),
        (["toolkit:review"], {"toolkit:review"}),
        (["missing"], set()),
        ("all", {"toolkit:review"}),
    ],
)
def test_plugin_skill_filters(
    tmp_path: Path, codex_cli: Mock, skills_filter: str | list[str], expected: set[str]
) -> None:
    codex_home = tmp_path / ".codex"
    root = _plugin(codex_home)
    _skill(root / "skills")
    _skill(root / "skills", "hidden", hidden=True)

    warnings: list[str] = []
    assert set(_discover(tmp_path, skills_filter, warnings=warnings)) == expected
    assert warnings == []
    if skills_filter == "none" or skills_filter == []:
        codex_cli.assert_not_called()


@pytest.mark.parametrize("paths", ["./custom", ["./custom", "./extra"], []])
def test_plugin_manifest_skill_paths(tmp_path: Path, paths: str | list[str]) -> None:
    codex_home = tmp_path / ".codex"
    root = _plugin(codex_home)
    (root / ".codex-plugin/plugin.json").write_text(
        json.dumps({"name": "toolkit", "skills": paths})
    )
    _skill(root / "skills", "default")
    _skill(root / "custom", "custom")
    _skill(root / "extra", "extra")
    _skill(root / ".codex-plugin/migrated-command-skills", "command")

    expected = {"toolkit:command"}
    if paths:
        expected.add("toolkit:custom")
        if isinstance(paths, list):
            expected.add("toolkit:extra")
    else:
        expected.add("toolkit:default")
    assert set(_discover(tmp_path, sync=True)) == expected


def test_plugin_skill_uses_frontmatter_name(tmp_path: Path) -> None:
    codex_home = tmp_path / ".codex"
    directory = _skill(_plugin(codex_home) / "skills")
    renamed = directory.with_name("directory-name")
    directory.rename(renamed)

    assert _discover(tmp_path, sync=True) == {"toolkit:review": renamed}


def test_plugin_manifest_can_point_to_a_single_skill(tmp_path: Path) -> None:
    codex_home = tmp_path / ".codex"
    root = _plugin(codex_home)
    skill = _skill(root / "skills")
    (root / ".codex-plugin/plugin.json").write_text(
        json.dumps({"name": "toolkit", "skills": "./skills/review"})
    )

    assert _discover(tmp_path, sync=True) == {"toolkit:review": skill}

    (skill / "SKILL.md").write_text("---\nname: [\n---\n")
    assert _discover(tmp_path, sync=True) == {}


def test_plugin_inventory_uses_session_home_and_workspace(tmp_path: Path, codex_cli: Mock) -> None:
    codex_home = tmp_path / "custom"
    skill = _skill(_plugin(codex_home) / "skills")
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    refresh_codex_plugin_inventory(codex_home, cwd=workspace)
    ctx = SkillSourceContext(
        roots=(workspace,),
        home=tmp_path,
        skills_filter="all",
        bundle_dir=None,
        codex_home=codex_home,
    )

    assert {s.name: s.skill_dir for s in resolve_harness_skills(ctx, "codex-native")} == {
        "toolkit:review": skill
    }
    args, kwargs = codex_cli.call_args
    assert args == (["/test/codex", "plugin", "list", "--json"],)
    assert kwargs["env"]["CODEX_HOME"] == str(codex_home)
    assert kwargs["cwd"] == workspace
    assert kwargs["stdin"] is subprocess.DEVNULL
    assert kwargs["timeout"] == 5


@pytest.mark.parametrize(
    "failure",
    [
        None,
        FileNotFoundError(),
        subprocess.TimeoutExpired("codex", 5),
        subprocess.CalledProcessError(
            1, "codex", stderr="failed to load configured marketplace snapshot(s)"
        ),
    ],
    ids=["cli-missing", "cli-unrunnable", "timeout", "nonzero-exit"],
)
def test_unavailable_plugin_inventory_keeps_standalone_and_enabled_plugin_skills(
    tmp_path: Path,
    codex_cli: Mock,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    failure: Exception | None,
    loaded_skills: Mock,
) -> None:
    codex_home = tmp_path / ".codex"
    standalone = _skill(codex_home / "skills")
    enabled = _skill(_plugin(codex_home) / "skills")
    disabled = _skill(_plugin(codex_home, "disabled") / "skills")
    _skill(_plugin(codex_home, "uninstalled") / "skills")
    outside = _skill(tmp_path / "outside-cache", "outside-only")
    escaped = _plugin(codex_home, "escape") / "skills"
    escaped.symlink_to(outside.parent, target_is_directory=True)
    loaded_skills.return_value = [
        {"name": "toolkit:review", "path": str(enabled / "SKILL.md"), "enabled": True},
        {"name": "disabled:review", "path": str(disabled / "SKILL.md"), "enabled": False},
        {"name": "review", "path": str(standalone / "SKILL.md"), "enabled": True},
        {"name": "outside-only", "path": str(outside / "SKILL.md"), "enabled": True},
        {
            "name": "escape:outside-only",
            "path": str(escaped / outside.name / "SKILL.md"),
            "enabled": True,
        },
    ]
    if failure is None:
        monkeypatch.setattr("omnigent.inner.codex_executor._find_codex_cli", lambda: None)
    else:
        codex_cli.side_effect = failure
    warnings: list[str] = []

    expected = {"review": standalone}
    if failure is not None:
        expected["toolkit:review"] = enabled
    with caplog.at_level(logging.INFO, logger="omnigent.spec.codex_plugin_skills"):
        assert _discover(tmp_path, warnings=warnings, sync=True) == expected
    logged = [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if record.name == "omnigent.spec.codex_plugin_skills"
    ]
    if failure is None:
        codex_cli.assert_not_called()
        loaded_skills.assert_not_called()
        message = "Codex plugin skills unavailable: `codex` was not found on the host"
        assert warnings == [f"{message}."]
        assert logged == [(logging.WARNING, message)]
    else:
        loaded_skills.assert_called_once_with("/test/codex", codex_home, codex_home, errors=[])
        assert warnings == []
        assert [level for level, _ in logged] == [logging.INFO]
        assert logged[0][1].startswith("Codex plugin inventory unavailable: ")


@pytest.mark.parametrize("skills_filter", ["all", ["selected"], ["toolkit:selected"]])
def test_unavailable_inventory_uses_codex_selected_version_and_name(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock, skills_filter: str | list[str]
) -> None:
    codex_home = tmp_path / ".codex"
    _skill(_plugin(codex_home, version="99.0.0") / "skills", "unused")
    selected = _skill(_plugin(codex_home, version="local") / "skills", "directory-name")
    (selected / "SKILL.md").write_text(
        "---\nname: selected\ndescription: selected description\n---\nInstructions\n"
    )
    hidden = _skill(selected.parent, "hidden", hidden=True)
    loaded_skills.return_value = [
        {"name": "toolkit:selected", "path": str(selected / "SKILL.md"), "enabled": True},
        {"name": "toolkit:hidden", "path": str(hidden / "SKILL.md"), "enabled": True},
    ]
    codex_cli.side_effect = subprocess.CalledProcessError(1, "codex")

    assert _discover(tmp_path, skills_filter, sync=True) == {"toolkit:selected": selected}
    assert _discover(tmp_path, ["missing"]) == {}


@pytest.mark.parametrize(
    "failure,summary",
    [
        (
            FileNotFoundError(2, "No such file or directory", "/private/bin/codex"),
            "`codex plugin list` could not be run (FileNotFoundError)",
        ),
        (subprocess.TimeoutExpired("codex", 5), "`codex plugin list` timed out after 5s"),
        (subprocess.CalledProcessError(2, "codex"), "`codex plugin list` exited 2"),
        (
            subprocess.CalledProcessError(
                1, "codex", stderr="Error: secret-token /Users/alice/.codex/config.toml\n"
            ),
            "`codex plugin list` exited 1",
        ),
    ],
)
def test_unavailable_plugin_sources_keep_last_known_and_standalone_skills_and_warn(
    tmp_path: Path,
    codex_cli: Mock,
    loaded_skills: Mock,
    caplog: pytest.LogCaptureFixture,
    failure: Exception,
    summary: str,
) -> None:
    codex_home = tmp_path / ".codex"
    standalone = _skill(codex_home / "skills")
    disk_skill = _skill(_plugin(codex_home) / "skills")
    codex_cli.side_effect = failure
    loaded_skills.side_effect = RuntimeError("secret-catalog-detail")
    warnings: list[str] = []

    with caplog.at_level(logging.WARNING, logger="omnigent.spec.codex_plugin_skills"):
        assert _discover(tmp_path, warnings=warnings, sync=True) == {
            "review": standalone,
            "toolkit:review": disk_skill,
        }

    message = (
        f"Codex plugin skills unavailable: {summary} and "
        "`codex app-server` could not list skills (RuntimeError)"
    )
    assert warnings == [f"{message}."]
    assert "secret" not in warnings[0]
    assert "/" not in warnings[0]
    assert [record.getMessage() for record in caplog.records] == [message]


def test_loaded_skill_errors_keep_found_skills_and_warn(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock, caplog: pytest.LogCaptureFixture
) -> None:
    codex_home = tmp_path / ".codex"
    enabled = _skill(_plugin(codex_home) / "skills")
    codex_cli.side_effect = subprocess.CalledProcessError(1, "codex", stderr="secret stderr\n")

    def partial_catalog(*_args: object, errors: list[str]) -> list[dict[str, object]]:
        errors.append("/Users/alice/.codex/config.toml: secret detail")
        return [{"name": "toolkit:review", "path": str(enabled / "SKILL.md"), "enabled": True}]

    loaded_skills.side_effect = partial_catalog
    warnings: list[str] = []

    with caplog.at_level(logging.WARNING, logger="omnigent.spec.codex_plugin_skills"):
        assert _discover(tmp_path, warnings=warnings, sync=True) == {"toolkit:review": enabled}

    message = (
        "Codex plugin skills may be incomplete: `codex plugin list` exited 1 and "
        "`codex app-server` reported 1 error(s) loading skills"
    )
    assert warnings == [f"{message}."]
    assert [record.getMessage() for record in caplog.records] == [message]


@pytest.mark.parametrize("failure", [OSError(), TimeoutError(), RuntimeError(), ValueError()])
def test_failed_loaded_skill_query_keeps_standalone_and_disk_skills(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock, failure: Exception
) -> None:
    codex_home = tmp_path / ".codex"
    standalone = _skill(codex_home / "skills")
    disk_skill = _skill(_plugin(codex_home) / "skills")
    codex_cli.side_effect = subprocess.CalledProcessError(1, "codex")
    loaded_skills.side_effect = failure
    warnings: list[str] = []

    assert _discover(tmp_path, warnings=warnings, sync=True) == {
        "review": standalone,
        "toolkit:review": disk_skill,
    }
    assert warnings == [
        "Codex plugin skills unavailable: `codex plugin list` exited 1 and "
        f"`codex app-server` could not list skills ({type(failure).__name__})."
    ]


def test_missing_codex_without_a_plugin_cache_does_not_warn(
    tmp_path: Path, codex_cli: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("omnigent.inner.codex_executor._find_codex_cli", lambda: None)
    standalone = _skill(tmp_path / ".codex" / "skills")
    warnings: list[str] = []
    assert _discover(tmp_path, warnings=warnings) == {"review": standalone}
    assert warnings == []
    codex_cli.assert_not_called()


def test_unavailable_plugin_sources_without_a_collector_only_log(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock, caplog: pytest.LogCaptureFixture
) -> None:
    disk_skill = _skill(_plugin(tmp_path / ".codex") / "skills")
    codex_cli.side_effect = subprocess.CalledProcessError(1, "codex")
    loaded_skills.side_effect = TimeoutError()
    with caplog.at_level(logging.WARNING, logger="omnigent.spec.codex_plugin_skills"):
        assert _discover(tmp_path, sync=True) == {"toolkit:review": disk_skill}
    assert [record.getMessage() for record in caplog.records] == [
        "Codex plugin skills unavailable: `codex plugin list` exited 1 and "
        "`codex app-server` could not list skills (TimeoutError)"
    ]


def test_loaded_skill_query_uses_workspace_and_preserves_healthy_inventory(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock
) -> None:
    codex_home = tmp_path / ".codex"
    disk_skill = _skill(_plugin(codex_home) / "skills")
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    refresh_codex_plugin_inventory(codex_home, cwd=workspace)
    ctx = SkillSourceContext((workspace,), tmp_path, "all", None, codex_home=codex_home)
    assert len(resolve_harness_skills(ctx, "codex-native")) == 1
    loaded_skills.assert_not_called()
    codex_cli.side_effect = subprocess.CalledProcessError(1, "codex")
    refresh_codex_plugin_inventory(codex_home, cwd=workspace)
    assert resolve_harness_skills(ctx, "codex-native") == []
    loaded_skills.assert_called_once_with("/test/codex", codex_home, workspace, errors=[])
    assert disk_skill.exists()


def test_loaded_skill_query_skips_unreadable_plugin(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock
) -> None:
    codex_home = tmp_path / ".codex"
    good = _skill(_plugin(codex_home) / "skills")
    bad = _skill(_plugin(codex_home, "bad") / "skills")
    (bad / "SKILL.md").write_text("---\nname: [\n---\n")
    loaded_skills.return_value = [
        {"name": "bad:review", "path": str(bad / "SKILL.md"), "enabled": True},
        {"name": "toolkit:review", "path": str(good / "SKILL.md"), "enabled": True},
    ]
    codex_cli.side_effect = subprocess.CalledProcessError(1, "codex")
    assert _discover(tmp_path, sync=True) == {"toolkit:review": good}


@pytest.mark.parametrize("output", ["{", "[]", '{"installed": {}}', '{"installed": [null, {}]}'])
def test_malformed_plugin_inventory(
    tmp_path: Path, codex_cli: Mock, loaded_skills: Mock, output: str
) -> None:
    disk_skill = _skill(_plugin(tmp_path / ".codex") / "skills")
    codex_cli.return_value = subprocess.CompletedProcess([], 0, stdout=output)
    loaded_skills.side_effect = RuntimeError("unavailable")
    warnings: list[str] = []
    unreadable = not output.startswith('{"installed": [')
    expected = {"toolkit:review": disk_skill} if unreadable else {}
    assert _discover(tmp_path, warnings=warnings, sync=True) == expected
    assert loaded_skills.call_count == len(warnings) == int(unreadable)


@pytest.mark.parametrize("manifest", ["{", "[]", "{}", '{"name": 42}'])
def test_bad_plugin_manifest_does_not_hide_other_plugins(
    tmp_path: Path, codex_cli: Mock, manifest: str
) -> None:
    codex_home = tmp_path / ".codex"
    root = _plugin(codex_home)
    _skill(root / "skills")
    (root / ".codex-plugin/plugin.json").write_text(manifest)
    _skill(_plugin(codex_home, "healthy") / "skills")
    _inventory(codex_cli, _entry(), _entry("healthy"))

    assert set(_discover(tmp_path, sync=True)) == {"healthy:review"}
