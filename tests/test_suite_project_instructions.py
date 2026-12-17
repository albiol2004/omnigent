"""Tests for Suite project instructions resolution and native harness wiring."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from omnigent.harnesses.antigravity_native.bridge import (
    agy_gemini_dir,
    seed_isolated_agy_home,
    write_agent_instructions,
)
from omnigent.harnesses.claude_native import bridge as claude_bridge
from omnigent.harnesses.cursor_native import bridge as cursor_bridge
from omnigent.inner.codex_executor import _populate_codex_home_config
from omnigent.suite_project_instructions import resolve_suite_project_instructions


def _setup_suite_map(
    home: Path,
    repos: dict[str, dict[str, object]],
    *,
    version: object = 1,
) -> Path:
    suite_dir = home / ".omnigent" / "suite-instructions"
    projects_dir = suite_dir / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    (suite_dir / "repo-map.json").write_text(
        json.dumps({"version": version, "repos": repos}),
        encoding="utf-8",
    )
    return projects_dir


def _write_project_md(home: Path, name: str, content: str) -> Path:
    projects_dir = home / ".omnigent" / "suite-instructions" / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    path = projects_dir / name
    path.write_text(content, encoding="utf-8")
    return path


class TestResolveSuiteProjectInstructions:
    def test_matches_exact_repo_root_and_subdirectory(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        repo = tmp_path / "repos" / "alpha"
        sub = repo / "crates" / "core"
        sub.mkdir(parents=True)
        sibling = tmp_path / "repos" / "alpha-other"
        sibling.mkdir(parents=True)

        md = _write_project_md(home, "proj-alpha.md", "  # Alpha Rules\nUse cargo nextest.\n  ")
        _setup_suite_map(home, {str(repo): {"projectId": "p1", "file": str(md)}})

        assert resolve_suite_project_instructions(repo, home_dir=home) == (
            "# Alpha Rules\nUse cargo nextest."
        )
        assert resolve_suite_project_instructions(sub, home_dir=home) == (
            "# Alpha Rules\nUse cargo nextest."
        )
        # Sibling directory sharing a string prefix must NOT match.
        assert resolve_suite_project_instructions(sibling, home_dir=home) is None

    def test_longest_prefix_wins_for_nested_repos(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        outer = tmp_path / "repos"
        inner = outer / "nested-repo"
        sub = inner / "src"
        sub.mkdir(parents=True)

        outer_md = _write_project_md(home, "outer.md", "Outer rules")
        inner_md = _write_project_md(home, "inner.md", "Inner rules")
        _setup_suite_map(
            home,
            {
                str(outer): {"projectId": "outer", "file": str(outer_md)},
                str(inner): {"projectId": "inner", "file": str(inner_md)},
            },
        )

        assert resolve_suite_project_instructions(sub, home_dir=home) == "Inner rules"
        assert resolve_suite_project_instructions(outer, home_dir=home) == "Outer rules"

    def test_matches_git_worktree_via_commondir(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        main_repo = tmp_path / "repos" / "suite-native"
        wt_gitdir = main_repo / ".git" / "worktrees" / "feat-1"
        wt_gitdir.mkdir(parents=True)
        (wt_gitdir / "commondir").write_text("../..\n", encoding="utf-8")

        # Worktree lives completely outside the parent repo tree.
        wt_root = tmp_path / "external-worktrees" / "feat-1"
        wt_sub = wt_root / "crates" / "ui"
        wt_sub.mkdir(parents=True)
        (wt_root / ".git").write_text(f"gitdir: {wt_gitdir}\n", encoding="utf-8")

        md = _write_project_md(home, "suite-native.md", "Worktree project guidance")
        _setup_suite_map(home, {str(main_repo): {"projectId": "sn", "file": str(md)}})

        assert resolve_suite_project_instructions(wt_root, home_dir=home) == (
            "Worktree project guidance"
        )
        assert resolve_suite_project_instructions(wt_sub, home_dir=home) == (
            "Worktree project guidance"
        )

    def test_matches_git_worktree_without_commondir_file(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        main_repo = tmp_path / "repos" / "work-hub"
        wt_gitdir = main_repo / ".git" / "worktrees" / "bugfix"
        wt_gitdir.mkdir(parents=True)

        wt_root = tmp_path / "wt-bugfix"
        wt_root.mkdir(parents=True)
        (wt_root / ".git").write_text(f"gitdir: {wt_gitdir}\n", encoding="utf-8")

        md = _write_project_md(home, "work-hub.md", "Fallback worktree match")
        _setup_suite_map(home, {str(main_repo): {"projectId": "wh", "file": str(md)}})

        assert resolve_suite_project_instructions(wt_root, home_dir=home) == (
            "Fallback worktree match"
        )

    def test_rejects_path_traversal_and_symlink_escape(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        repo = tmp_path / "repo"
        repo.mkdir()
        secret = tmp_path / "outside-secret.md"
        secret.write_text("TOP SECRET", encoding="utf-8")

        projects_dir = home / ".omnigent" / "suite-instructions" / "projects"
        projects_dir.mkdir(parents=True)

        # 1. Direct outside-projects absolute path.
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": str(secret)}})
        assert resolve_suite_project_instructions(repo, home_dir=home) is None

        # 2. Path traversal via `..` escaping projects/.
        traversal = str(projects_dir / ".." / ".." / ".." / "outside-secret.md")
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": traversal}})
        assert resolve_suite_project_instructions(repo, home_dir=home) is None

        # 3. Symlink inside projects/ pointing outside projects/.
        escaping_link = projects_dir / "escape.md"
        escaping_link.symlink_to(secret)
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": str(escaping_link)}})
        assert resolve_suite_project_instructions(repo, home_dir=home) is None

        # 4. Relative path rejected.
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": "projects/ok.md"}})
        assert resolve_suite_project_instructions(repo, home_dir=home) is None

    def test_handles_invalid_maps_empty_files_and_64kib_cap(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        repo = tmp_path / "repo"
        repo.mkdir()

        # Missing repo-map.json / None workspace.
        assert resolve_suite_project_instructions(repo, home_dir=home) is None
        assert resolve_suite_project_instructions(None, home_dir=home) is None

        # Wrong schema version (including bool True which == 1 in Python).
        md = _write_project_md(home, "p.md", "valid")
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": str(md)}}, version=2)
        assert resolve_suite_project_instructions(repo, home_dir=home) is None
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": str(md)}}, version=True)
        assert resolve_suite_project_instructions(repo, home_dir=home) is None

        # Whitespace-only file returns None.
        empty_md = _write_project_md(home, "empty.md", "   \n\t\n ")
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": str(empty_md)}})
        assert resolve_suite_project_instructions(repo, home_dir=home) is None

        # File > 64 KiB (with multi-byte UTF-8 across the boundary) is cleanly capped.
        big_prefix = "a" * (64 * 1024 - 1)
        big_md = _write_project_md(home, "big.md", big_prefix + "\u2603" + "tail")
        _setup_suite_map(home, {str(repo): {"projectId": "p", "file": str(big_md)}})
        resolved = resolve_suite_project_instructions(repo, home_dir=home)
        assert resolved == big_prefix


class TestHarnessWiring:
    def test_antigravity_seeds_project_instructions_without_dirtying_repo(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake_home = tmp_path / "home"
        repo = tmp_path / "repos" / "my-repo"
        repo.mkdir(parents=True)
        (repo / "README.md").write_text("# repo\n", encoding="utf-8")

        real_rules = fake_home / ".gemini" / "config" / "rules"
        real_rules.mkdir(parents=True)
        (real_rules / "suite_instructions.md").write_text("Personal rules.\n", encoding="utf-8")

        md = _write_project_md(fake_home, "my-repo.md", "Project-specific Antigravity rules.")
        _setup_suite_map(fake_home, {str(repo): {"projectId": "p1", "file": str(md)}})
        monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))

        bridge_dir = tmp_path / "bridge"
        bridge_dir.mkdir()
        seed_isolated_agy_home(bridge_dir, trusted_workspace=repo)
        write_agent_instructions(bridge_dir, "Omnigent core startup.")

        iso_rules = agy_gemini_dir(bridge_dir) / "config" / "rules"
        assert (iso_rules / "suite_instructions.md").read_text(encoding="utf-8") == (
            "Personal rules.\n"
        )
        proj_rule = (iso_rules / "suite_project_instructions.md").read_text(encoding="utf-8")
        assert proj_rule.startswith("---\ntrigger: always_on\n---\n\n")
        assert "Project-specific Antigravity rules." in proj_rule
        assert "Omnigent core startup." in (iso_rules / "omnigent_instructions.md").read_text(
            encoding="utf-8"
        )

        # Zero files written inside the repository.
        assert sorted(p.name for p in repo.iterdir()) == ["README.md"]

        # Re-seeding for an unmapped workspace removes stale project rules cleanly.
        other_repo = tmp_path / "repos" / "unmapped"
        other_repo.mkdir(parents=True)
        seed_isolated_agy_home(bridge_dir, trusted_workspace=other_repo)
        assert not (iso_rules / "suite_project_instructions.md").exists()

    def test_claude_native_appends_project_instructions_preserving_existing_prompt(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake_home = tmp_path / "home"
        repo = tmp_path / "repos" / "claude-repo"
        repo.mkdir(parents=True)
        (repo / "CLAUDE.md").write_text("Repo CLAUDE.md\n", encoding="utf-8")

        md = _write_project_md(fake_home, "claude-repo.md", "Suite project rules for Claude.")
        _setup_suite_map(fake_home, {str(repo): {"projectId": "c1", "file": str(md)}})
        monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))
        claude_root = tmp_path / "omnigent-claude" / "claude-native"
        monkeypatch.setattr(claude_bridge, "_BRIDGE_ROOT", claude_root)
        monkeypatch.setattr(claude_bridge, "_TRUSTED_PARENT", tmp_path)

        bridge_dir = claude_root / "sess-1"
        bridge_dir.mkdir(parents=True)

        # Preserves both agent append_system_prompt and caller's --append-system-prompt.
        args = claude_bridge.augment_claude_args(
            ("--append-system-prompt", "Caller extra prompt."),
            bridge_dir=bridge_dir,
            workspace=repo,
            append_system_prompt="Agent startup prompt.",
            defer_inherited_mcp_discovery=True,
        )
        idx = args.index("--append-system-prompt-file")
        prompt_path = Path(args[idx + 1])
        assert prompt_path == bridge_dir / claude_bridge.CLAUDE_STARTUP_PROMPT_FILE
        merged = prompt_path.read_text(encoding="utf-8")
        assert "Agent startup prompt." in merged
        assert "Suite project rules for Claude." in merged
        assert "Caller extra prompt." in merged
        assert merged.index("Agent startup prompt.") < merged.index(
            "Suite project rules for Claude."
        )
        assert merged.index("Suite project rules for Claude.") < merged.index(
            "Caller extra prompt."
        )

        # Resuming session routes the composed instructions through SessionStart context file.
        resume_bridge = claude_root / "sess-resume"
        resume_bridge.mkdir(parents=True)
        claude_bridge.augment_claude_args(
            ("--resume", "sess-123"),
            bridge_dir=resume_bridge,
            workspace=repo,
            append_system_prompt="Agent startup prompt.",
            defer_inherited_mcp_discovery=True,
        )
        startup_ctx = (resume_bridge / claude_bridge.CLAUDE_STARTUP_CONTEXT_FILE).read_text(
            encoding="utf-8"
        )
        assert "Agent startup prompt." in startup_ctx
        assert "Suite project rules for Claude." in startup_ctx

        # Repo and CLAUDE.md were never mutated.
        assert sorted(p.name for p in repo.iterdir()) == ["CLAUDE.md"]
        assert (repo / "CLAUDE.md").read_text(encoding="utf-8") == "Repo CLAUDE.md\n"

    def test_codex_native_composes_isolated_agents_md_without_touching_real_home(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake_home = tmp_path / "home"
        real_codex = fake_home / ".codex"
        real_codex.mkdir(parents=True)
        real_agents = real_codex / "AGENTS.md"
        real_agents.write_text("User global Codex instructions.\n", encoding="utf-8")
        real_override = real_codex / "AGENTS.override.md"
        real_override.write_text("User override Codex instructions.\n", encoding="utf-8")

        repo = tmp_path / "repos" / "codex-repo"
        repo.mkdir(parents=True)
        (repo / "Cargo.toml").write_text("[package]\nname = 'x'\n", encoding="utf-8")

        md = _write_project_md(fake_home, "codex-repo.md", "Suite project rules for Codex.")
        _setup_suite_map(fake_home, {str(repo): {"projectId": "x1", "file": str(md)}})
        monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))

        session_codex_home = tmp_path / "session-codex-home"
        session_codex_home.mkdir()

        _populate_codex_home_config(
            session_codex_home,
            real_codex,
            workspace_dir=repo,
        )
        # Re-running (e.g. cold resume) must not duplicate instructions.
        _populate_codex_home_config(
            session_codex_home,
            real_codex,
            workspace_dir=repo,
        )

        iso_agents = session_codex_home / "AGENTS.md"
        assert iso_agents.is_file() and not iso_agents.is_symlink()
        iso_text = iso_agents.read_text(encoding="utf-8")
        assert iso_text == "User global Codex instructions.\n\nSuite project rules for Codex.\n"

        iso_override = session_codex_home / "AGENTS.override.md"
        assert iso_override.is_file() and not iso_override.is_symlink()
        assert (
            iso_override.read_text(encoding="utf-8")
            == "User override Codex instructions.\n\nSuite project rules for Codex.\n"
        )

        # User's real ~/.codex files and repo are completely untouched!
        assert real_agents.read_text(encoding="utf-8") == "User global Codex instructions.\n"
        assert real_override.read_text(encoding="utf-8") == "User override Codex instructions.\n"
        assert sorted(p.name for p in repo.iterdir()) == ["Cargo.toml"]

        # Minimal config (e.g. title workers) must NOT inject project instructions.
        minimal_home = tmp_path / "minimal-codex-home"
        minimal_home.mkdir()
        _populate_codex_home_config(
            minimal_home,
            real_codex,
            minimal_config=True,
            workspace_dir=repo,
        )
        assert not (minimal_home / "AGENTS.md").exists()

        # Works even when the user has no real ~/.codex directory yet.
        fresh_home = tmp_path / "fresh-codex-home"
        fresh_home.mkdir()
        _populate_codex_home_config(
            fresh_home,
            fake_home / ".codex-nonexistent",
            workspace_dir=repo,
        )
        assert (fresh_home / "AGENTS.md").read_text(encoding="utf-8") == (
            "Suite project rules for Codex.\n"
        )

        # If project instructions are later removed, re-seeding restores the symlink.
        unmapped = tmp_path / "repos" / "unmapped"
        unmapped.mkdir(parents=True)
        _populate_codex_home_config(
            session_codex_home,
            real_codex,
            workspace_dir=unmapped,
        )
        assert iso_agents.is_symlink()
        assert iso_agents.read_text(encoding="utf-8") == "User global Codex instructions.\n"

    def test_cursor_native_plugin_writes_isolated_rule_without_dirtying_repo(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake_home = tmp_path / "home"
        repo = tmp_path / "repos" / "cursor-repo"
        repo.mkdir(parents=True)
        (repo / "index.ts").write_text("export {};\n", encoding="utf-8")

        md = _write_project_md(fake_home, "cursor-repo.md", "Suite project rules for Cursor.")
        _setup_suite_map(fake_home, {str(repo): {"projectId": "cur1", "file": str(md)}})
        monkeypatch.setenv("HOME", str(fake_home))
        monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))
        cursor_root = tmp_path / "omnigent-cursor" / "cursor-native"
        monkeypatch.setattr(cursor_bridge, "_BRIDGE_ROOT", cursor_root)

        bridge_dir = cursor_root / "cursor-bridge"
        bridge_dir.mkdir(parents=True)
        plugin_dir = cursor_bridge.write_cursor_plugin(bridge_dir, workspace=repo)

        rule_file = plugin_dir / "rules" / "suite-project-instructions.mdc"
        assert rule_file.is_file()
        content = rule_file.read_text(encoding="utf-8")
        assert "alwaysApply: true" in content
        assert "Suite project rules for Cursor." in content
        # Zero files written inside the repository.
        assert sorted(p.name for p in repo.iterdir()) == ["index.ts"]

        # Re-writing for an unmapped workspace clears any stale rule file.
        unmapped = tmp_path / "repos" / "unmapped-cursor"
        unmapped.mkdir(parents=True)
        cursor_bridge.write_cursor_plugin(bridge_dir, workspace=unmapped)
        assert not rule_file.exists()
