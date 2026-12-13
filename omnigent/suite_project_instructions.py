"""Zero-git-dirt loader for Suite project & personal-by-project instructions.

Reads ``~/.omnigent/suite-instructions/repo-map.json`` to resolve a workspace
directory (including git worktrees via their ``.git`` file / ``commondir``) to a
Suite-managed markdown instructions file under
``~/.omnigent/suite-instructions/projects/``.

Stdlib-only and strictly non-fatal: any missing file, malformed JSON, path
traversal / symlink escape, or I/O error returns ``None`` so native harness
launches are never disrupted.
"""

from __future__ import annotations

import json
import logging
import stat
from pathlib import Path

_logger = logging.getLogger(__name__)

_SUITE_INSTRUCTIONS_REL = Path(".omnigent") / "suite-instructions"
_REPO_MAP_FILENAME = "repo-map.json"
_PROJECTS_DIRNAME = "projects"
_SUPPORTED_SCHEMA_VERSION = 1
_MAX_INSTRUCTION_BYTES = 64 * 1024
_MAX_GITFILE_BYTES = 4 * 1024
_MAX_REPO_MAP_BYTES = 1024 * 1024


def _normalize_path(raw: Path | str) -> Path | None:
    """Return an expanded, resolved absolute path, or ``None`` if invalid."""
    try:
        if isinstance(raw, str) and not raw.strip():
            return None
        path = Path(raw).expanduser()
        return path.resolve(strict=False)
    except (OSError, RuntimeError, ValueError):
        return None


def _read_bounded_regular_file(path: Path, max_bytes: int) -> bytes | None:
    """Read up to *max_bytes* from a regular file; return ``None`` on error."""
    try:
        st = path.stat()
        if not stat.S_ISREG(st.st_mode):
            return None
        with path.open("rb") as handle:
            return handle.read(max_bytes)
    except OSError:
        return None


def _resolve_git_worktree_common_roots(workspace: Path) -> list[Path]:
    """Return parent common repo root(s) if *workspace* is inside a git worktree.

    Walks *workspace* and its ancestors looking for ``.git``. When ``.git`` is a
    directory, *workspace* is inside a standard checkout whose repo root is
    already an ancestor of *workspace*. When ``.git`` is a regular file with a
    ``gitdir:`` pointer (as in git worktrees), resolves the common git dir via
    ``<gitdir>/commondir`` (falling back to ``<common>/.git/worktrees/<name>``)
    and returns the common repository root(s).
    """
    current = workspace
    while True:
        dot_git = current / ".git"
        try:
            if dot_git.is_dir():
                return []
            if dot_git.is_file():
                return _common_roots_from_gitfile(dot_git)
        except OSError:
            return []
        parent = current.parent
        if parent == current:
            return []
        current = parent


def _common_roots_from_gitfile(dot_git: Path) -> list[Path]:
    """Extract common repo root path(s) from a worktree ``.git`` file."""
    raw = _read_bounded_regular_file(dot_git, _MAX_GITFILE_BYTES)
    if not raw:
        return []
    try:
        content = raw.decode("utf-8")
    except UnicodeDecodeError:
        return []

    gitdir_value: str | None = None
    for line in content.splitlines():
        stripped = line.strip()
        if stripped.startswith("gitdir:"):
            gitdir_value = stripped[len("gitdir:") :].strip()
            break
    if not gitdir_value:
        return []

    gitdir_path = Path(gitdir_value)
    if not gitdir_path.is_absolute():
        gitdir_path = dot_git.parent / gitdir_path
    resolved_gitdir = _normalize_path(gitdir_path)
    if resolved_gitdir is None:
        return []

    common_git_dir: Path | None = None
    commondir_raw = _read_bounded_regular_file(resolved_gitdir / "commondir", _MAX_GITFILE_BYTES)
    if commondir_raw:
        try:
            commondir_str = commondir_raw.decode("utf-8").strip()
        except UnicodeDecodeError:
            commondir_str = ""
        if commondir_str:
            candidate = Path(commondir_str)
            if not candidate.is_absolute():
                candidate = resolved_gitdir / candidate
            common_git_dir = _normalize_path(candidate)

    if common_git_dir is None and resolved_gitdir.parent.name == "worktrees":
        common_git_dir = _normalize_path(resolved_gitdir.parent.parent)

    if common_git_dir is None:
        return []

    roots: list[Path] = []
    if common_git_dir.name == ".git":
        roots.append(common_git_dir.parent)
    roots.append(common_git_dir)
    return roots


def _match_repo_file(candidates: list[Path], repos: dict[object, object]) -> str | None:
    """Return the mapped instruction file for the longest-prefix repo match."""
    normalized_entries: list[tuple[Path, str]] = []
    for raw_root, raw_meta in repos.items():
        if not isinstance(raw_root, str) or not raw_root.strip():
            continue
        if not isinstance(raw_meta, dict):
            continue
        raw_file = raw_meta.get("file")
        if not isinstance(raw_file, str) or not raw_file.strip():
            continue
        root_path = Path(raw_root).expanduser()
        if not root_path.is_absolute():
            continue
        normalized_root = _normalize_path(root_path)
        if normalized_root is None:
            continue
        normalized_entries.append((normalized_root, raw_file))

    best_score: tuple[int, int, int] | None = None
    best_file: str | None = None
    for idx, candidate in enumerate(candidates):
        # Earlier candidates (direct workspace) win ties over worktree fallback.
        priority = -idx
        for repo_root, file_path in normalized_entries:
            if candidate.is_relative_to(repo_root):
                score = (len(repo_root.parts), len(str(repo_root)), priority)
                if best_score is None or score > best_score:
                    best_score = score
                    best_file = file_path
    return best_file


def _read_contained_markdown(raw_file: str, projects_dir: Path) -> str | None:
    """Read up to 64 KiB from *raw_file* iff it stays strictly inside *projects_dir*."""
    raw_path = Path(raw_file)
    if not raw_path.is_absolute():
        return None
    try:
        projects_root = projects_dir.resolve(strict=True)
        if not projects_root.is_dir():
            return None
        target = raw_path.resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return None

    if target == projects_root or not target.is_relative_to(projects_root):
        return None

    raw_bytes = _read_bounded_regular_file(target, _MAX_INSTRUCTION_BYTES)
    if not raw_bytes:
        return None

    text: str | None = None
    for trim in range(4):
        chunk = raw_bytes[: len(raw_bytes) - trim] if trim else raw_bytes
        try:
            text = chunk.decode("utf-8")
            break
        except UnicodeDecodeError:
            # Only trim an incomplete trailing UTF-8 sequence when we hit the
            # exact 64 KiB read cap; otherwise reject invalid UTF-8 outright.
            if len(raw_bytes) < _MAX_INSTRUCTION_BYTES:
                return None
    if text is None:
        return None

    trimmed = text.strip()
    return trimmed or None


def resolve_suite_project_instructions(
    workspace_dir: Path | str | None,
    home_dir: Path | None = None,
) -> str | None:
    """Resolve Suite project instructions for *workspace_dir*, or ``None``.

    Looks up *workspace_dir* (and, for git worktrees, the parent common repo
    root) in ``<home>/.omnigent/suite-instructions/repo-map.json`` using
    longest-prefix matching, verifies that the target markdown file resolves
    strictly inside ``<home>/.omnigent/suite-instructions/projects/``, and
    returns up to 64 KiB of trimmed UTF-8 text.

    Strictly non-fatal: returns ``None`` if *workspace_dir* is absent/unmatched,
    the map or target file is missing/malformed/invalid, or any filesystem error
    occurs.

    :param workspace_dir: Session working directory (or ``None``).
    :param home_dir: Optional home directory override; defaults to ``Path.home()``.
    :returns: Trimmed project instructions markdown, or ``None``.
    """
    try:
        if workspace_dir is None:
            return None
        resolved_workspace = _normalize_path(workspace_dir)
        if resolved_workspace is None or not resolved_workspace.is_absolute():
            return None

        base_home = Path(home_dir) if home_dir is not None else Path.home()
        suite_dir = base_home / _SUITE_INSTRUCTIONS_REL
        repo_map_path = suite_dir / _REPO_MAP_FILENAME
        projects_dir = suite_dir / _PROJECTS_DIRNAME

        raw_map = _read_bounded_regular_file(repo_map_path, _MAX_REPO_MAP_BYTES)
        if not raw_map:
            return None
        try:
            data = json.loads(raw_map.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            return None

        if not isinstance(data, dict):
            return None
        version = data.get("version")
        if type(version) is not int or version != _SUPPORTED_SCHEMA_VERSION:
            return None
        repos = data.get("repos")
        if not isinstance(repos, dict) or not repos:
            return None

        candidates = [resolved_workspace]
        for common_root in _resolve_git_worktree_common_roots(resolved_workspace):
            if common_root not in candidates:
                candidates.append(common_root)

        matched_file = _match_repo_file(candidates, repos)
        if matched_file is None:
            return None

        return _read_contained_markdown(matched_file, projects_dir)
    except Exception:
        _logger.debug(
            "Failed to resolve Suite project instructions for %r",
            workspace_dir,
            exc_info=True,
        )
        return None
