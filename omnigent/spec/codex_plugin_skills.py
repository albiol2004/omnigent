"""Discover plugin skills from disk/cache with bounded background inventory refresh."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import subprocess
import threading
import time
import tomllib
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

import yaml

from omnigent.errors import OmnigentError
from omnigent.spec.parser import _discover_skills, _parse_skill
from omnigent.spec.types import SkillSpec

_log = logging.getLogger(__name__)

_CACHE_TTL_SECONDS = 300.0
_FAILURE_BACKOFF_SECONDS = 60.0
_INVENTORY_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True)
class _CachedPluginSkill:
    spec: SkillSpec
    marketplace: str | None = None
    plugin: str | None = None
    version: str | None = None


@dataclass(frozen=True)
class _InventoryCacheEntry:
    fingerprint: tuple[object, ...]
    skills: tuple[_CachedPluginSkill, ...]
    fetched_at: float
    last_attempt_at: float
    authoritative: bool
    last_failed: bool = False
    warning: tuple[str, str] | None = None


_cache_lock = threading.Lock()
_inventory_cache: dict[Path, _InventoryCacheEntry] = {}
_refresh_lock = threading.Lock()
_refresh_running = False
_active_refresh_key: tuple[Path, tuple[object, ...]] | None = None
_pending_refresh: tuple[Path, str, Path | None, tuple[object, ...]] | None = None
_refresh_thread: threading.Thread | None = None
_clock: Callable[[], float] = time.monotonic


def reset_plugin_inventory_cache() -> None:
    """Clear the in-memory plugin inventory cache (intended for tests)."""
    with _cache_lock:
        _inventory_cache.clear()


def _is_path_segment(part: object) -> bool:
    """Whether *part* names exactly one directory level under the plugin cache."""
    return isinstance(part, str) and part not in {"", ".", ".."} and Path(part).name == part


def _stat_sig(path: Path) -> tuple[int, int] | None:
    try:
        st = path.stat()
    except OSError:
        return None
    return (st.st_mtime_ns, st.st_size)


def _config_sig(path: Path) -> tuple[int, int, str] | None:
    try:
        st = path.stat()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None
    return (st.st_mtime_ns, st.st_size, digest)


def _cache_fingerprint(codex_home: Path) -> tuple[object, ...]:
    """Build a lightweight fingerprint for config content and plugin cache state."""
    entries: list[object] = [("config", _config_sig(codex_home / "config.toml"))]
    cache = codex_home / "plugins" / "cache"
    entries.append(("cache", _stat_sig(cache)))
    if not cache.is_dir():
        return tuple(entries)
    try:
        marketplaces = sorted(p for p in cache.iterdir() if p.is_dir())
    except OSError:
        return tuple(entries)
    for mp in marketplaces:
        entries.append(("mp", mp.name, _stat_sig(mp)))
        try:
            plugins = sorted(p for p in mp.iterdir() if p.is_dir())
        except OSError:
            continue
        for plugin in plugins:
            entries.append(("pl", mp.name, plugin.name, _stat_sig(plugin)))
            try:
                versions = sorted(p for p in plugin.iterdir() if p.is_dir())
            except OSError:
                continue
            for ver in versions:
                entries.append(
                    (
                        "ver",
                        mp.name,
                        plugin.name,
                        ver.name,
                        _stat_sig(ver),
                        _stat_sig(ver / ".codex-plugin" / "plugin.json"),
                        _stat_sig(ver / ".claude-plugin" / "plugin.json"),
                    )
                )
    return tuple(entries)


def _read_disabled_plugins(codex_home: Path) -> set[str]:
    """Return plugin keys explicitly marked ``enabled = false`` in config.toml."""
    config_path = codex_home / "config.toml"
    try:
        data = tomllib.loads(config_path.read_bytes().decode("utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return set()
    plugins = data.get("plugins")
    if not isinstance(plugins, dict):
        return set()
    disabled: set[str] = set()
    for key, value in plugins.items():
        if isinstance(key, str) and isinstance(value, dict) and value.get("enabled") is False:
            disabled.add(key)
    return disabled


def _version_sort_key(name: str) -> tuple[int, tuple[int, ...], str]:
    core = name.split("-", 1)[0].split("+", 1)[0]
    parts = core.split(".")
    if parts and all(part.isdigit() for part in parts):
        return (1, tuple(int(part) for part in parts), name)
    return (0, (), name)


def _scan_plugins_on_disk(codex_home: Path) -> list[object]:
    """Discover installed plugins directly from ``plugins/cache`` without spawning Codex."""
    cache = codex_home / "plugins" / "cache"
    if not cache.is_dir():
        return []
    disabled = _read_disabled_plugins(codex_home)
    out: list[object] = []
    try:
        marketplaces = sorted(
            p for p in cache.iterdir() if p.is_dir() and _is_path_segment(p.name)
        )
    except OSError:
        return []
    for mp in marketplaces:
        try:
            plugins = sorted(p for p in mp.iterdir() if p.is_dir() and _is_path_segment(p.name))
        except OSError:
            continue
        for plugin in plugins:
            if f"{plugin.name}@{mp.name}" in disabled or plugin.name in disabled:
                continue
            try:
                versions = [
                    v
                    for v in plugin.iterdir()
                    if v.is_dir()
                    and not v.is_symlink()
                    and _is_path_segment(v.name)
                    and (
                        (v / ".codex-plugin" / "plugin.json").is_file()
                        or (v / ".claude-plugin" / "plugin.json").is_file()
                    )
                ]
            except OSError:
                continue
            if not versions:
                continue
            chosen = max(versions, key=lambda v: _version_sort_key(v.name))
            out.append(
                {
                    "marketplaceName": mp.name,
                    "name": plugin.name,
                    "version": chosen.name,
                    "enabled": True,
                }
            )
    return out


def _skill_roots(root: Path, paths: object) -> list[Path]:
    """Resolve manifest skill paths and Codex's migrated command skills."""
    if isinstance(paths, str):
        paths = [paths]
    roots: set[Path] = set()
    if isinstance(paths, list):
        for path in paths:
            if not isinstance(path, str) or not path.startswith("./") or path == "./":
                continue
            relative = Path(path[2:])
            if relative.is_absolute() or ".." in relative.parts:
                continue
            resolved = (root / relative).resolve()
            if resolved.is_relative_to(root.resolve()):
                roots.add(resolved)
    if not roots:
        roots.add(root / "skills")
    roots.add(root / ".codex-plugin" / "migrated-command-skills")
    return sorted(roots)


def _inventory_failure(exc: Exception) -> tuple[str, str]:
    """Summarize a failed ``codex plugin list`` for the menu and keep its output for the log.

    Catalog warnings reach session editors, so the summary names only the
    command and how it failed; stderr and exception text can carry host paths
    and stay in the host log.
    """
    if isinstance(exc, subprocess.CalledProcessError):
        return f"`codex plugin list` exited {exc.returncode}", " ".join(
            str(exc.stderr or "").split()
        )
    if isinstance(exc, subprocess.TimeoutExpired):
        return f"`codex plugin list` timed out after {exc.timeout:g}s", ""
    if isinstance(exc, ValueError):
        return "`codex plugin list` returned unreadable output", str(exc)
    return "`codex plugin list` could not be run", str(exc)


def _report_plugin_skills(message: str, detail: str, warnings: list[str] | None) -> None:
    """Tell the host log and the caller's menu why plugin skills are missing."""
    if detail:
        _log.warning("%s: %s", message, detail)
    else:
        _log.warning("%s", message)
    if warnings is not None:
        warnings.append(f"{message}; see the host log for details." if detail else f"{message}.")


def _without_inventory(summary: str, detail: str, warnings: list[str] | None) -> list[SkillSpec]:
    """Omit plugin skills, telling the host log and the caller's menu why."""
    _report_plugin_skills(f"Codex plugin skills unavailable: {summary}", detail, warnings)
    return []


def _inventory_plugins(codex_path: str, codex_home: Path, cwd: Path | None) -> list[object]:
    """Return the installed entries of ``codex plugin list --json``.

    :raises OSError, subprocess.SubprocessError, ValueError: The inventory is unreadable.
    """
    result = subprocess.run(
        [codex_path, "plugin", "list", "--json"],
        cwd=cwd or codex_home,
        env={**os.environ, "CODEX_HOME": str(codex_home)},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=_INVENTORY_TIMEOUT_SECONDS,
        check=True,
    )
    inventory = json.loads(result.stdout)
    plugins = inventory.get("installed") if isinstance(inventory, dict) else None
    if not isinstance(plugins, list):
        raise ValueError("inventory has no list of installed plugins")
    return plugins


def _loaded_plugin_skills(
    codex_path: str,
    codex_home: Path,
    skills_filter: str | list[str],
    cwd: Path | None,
    errors: list[str],
) -> list[_CachedPluginSkill]:
    """Use Codex's effective configuration and version selection when inventory fails.

    Failures Codex reports while loading skills are appended to ``errors``.

    :raises OSError, RuntimeError, TimeoutError, ValueError: Codex could not list its skills.
    """
    from omnigent.harnesses.codex_native.skill_discovery import loaded_codex_skills

    skills = loaded_codex_skills(codex_path, codex_home, cwd or codex_home, errors=errors)
    cache = (codex_home / "plugins" / "cache").resolve()
    filter_names = set(skills_filter) if isinstance(skills_filter, list) else None
    out: list[_CachedPluginSkill] = []
    for skill in skills:
        name, path = skill.get("name"), skill.get("path")
        if skill.get("enabled") is not True or not isinstance(name, str):
            continue
        if not isinstance(path, str):
            continue
        resolved = Path(path).resolve()
        if not resolved.is_relative_to(cache):
            continue
        if (
            filter_names is not None
            and name not in filter_names
            and name.partition(":")[2] not in filter_names
        ):
            continue
        try:
            spec = _parse_skill(Path(path))
        except (OmnigentError, OSError, yaml.YAMLError) as exc:
            _log.warning("Could not read loaded Codex skill %r: %s", name, exc)
            continue
        rel_parts = resolved.relative_to(cache).parts
        marketplace = rel_parts[0] if len(rel_parts) >= 3 else None
        plugin = rel_parts[1] if len(rel_parts) >= 3 else None
        version = rel_parts[2] if len(rel_parts) >= 3 else None
        out.append(
            _CachedPluginSkill(
                spec=replace(spec, name=name, display_name=None),
                marketplace=marketplace,
                plugin=plugin,
                version=version,
            )
        )
    return out


def _skills_from_plugins(cache: Path, plugins: list[object]) -> list[_CachedPluginSkill]:
    out: list[_CachedPluginSkill] = []
    for plugin in plugins:
        if not isinstance(plugin, dict) or plugin.get("enabled") is not True:
            continue
        parts = [plugin.get(key) for key in ("marketplaceName", "name", "version")]
        if not all(_is_path_segment(part) for part in parts):
            continue
        mp_name, plugin_name, version = cast(list[str], parts)
        root = cache.joinpath(mp_name, plugin_name, version)
        manifest_path = root / ".codex-plugin" / "plugin.json"
        if not manifest_path.is_file():
            manifest_path = root / ".claude-plugin" / "plugin.json"
        try:
            manifest = json.loads(manifest_path.read_text())
        except (OSError, ValueError):
            continue
        namespace = manifest.get("name") if isinstance(manifest, dict) else None
        if not isinstance(namespace, str) or not namespace:
            continue
        for skills_dir in _skill_roots(root, manifest.get("skills")):
            skipped: list[str] = []
            try:
                specs = (
                    [_parse_skill(skills_dir / "SKILL.md")]
                    if (skills_dir / "SKILL.md").is_file()
                    else _discover_skills(skills_dir, skipped=skipped)
                )
            except (OmnigentError, OSError, yaml.YAMLError) as exc:
                _log.warning(
                    "Plugin %r: could not read skills under %s: %s", namespace, skills_dir, exc
                )
                continue
            for spec in specs:
                # Codex keys plugin skills by frontmatter name, not directory.
                base = spec.display_name or spec.name
                name = f"{namespace}:{base}"
                out.append(
                    _CachedPluginSkill(
                        spec=replace(spec, name=name, display_name=None),
                        marketplace=mp_name,
                        plugin=plugin_name,
                        version=version,
                    )
                )
            for detail in skipped:
                _log.warning("Plugin %r: skipped skill: %s", namespace, detail)
    return out


def _filter_cached_entries_against_current_state(
    codex_home: Path, cached: tuple[_CachedPluginSkill, ...]
) -> tuple[_CachedPluginSkill, ...]:
    """Drop skills disabled in current ``config.toml`` or removed from ``plugins/cache``."""
    cache = codex_home / "plugins" / "cache"
    disabled = _read_disabled_plugins(codex_home)
    out: list[_CachedPluginSkill] = []
    for item in cached:
        if item.plugin is not None:
            if item.plugin in disabled:
                continue
            if item.marketplace is not None and f"{item.plugin}@{item.marketplace}" in disabled:
                continue
        if item.marketplace is not None and item.plugin is not None and item.version is not None:
            if not (cache / item.marketplace / item.plugin / item.version).is_dir():
                continue
        out.append(item)
    return tuple(out)


def _filter_cached_against_current_state(
    codex_home: Path, cached: tuple[_CachedPluginSkill, ...]
) -> list[SkillSpec]:
    return [item.spec for item in _filter_cached_entries_against_current_state(codex_home, cached)]


def _filter_plugin_skills(
    skills: tuple[SkillSpec, ...] | list[SkillSpec], skills_filter: str | list[str]
) -> list[SkillSpec]:
    if skills_filter == "none" or skills_filter == []:
        return []
    if not isinstance(skills_filter, list):
        return list(skills)
    filter_names = set(skills_filter)
    return [
        spec
        for spec in skills
        if spec.name in filter_names or spec.name.partition(":")[2] in filter_names
    ]


def _run_inventory_refresh(
    cache_key: Path,
    codex_path: str,
    cwd: Path | None,
    fingerprint: tuple[object, ...],
) -> _InventoryCacheEntry:
    """Query Codex plugin inventory (with ``skills/list`` fallback) and update cache."""
    cache = cache_key / "plugins" / "cache"
    now = _clock()
    warning: tuple[str, str] | None = None
    skills: tuple[_CachedPluginSkill, ...]
    authoritative = False
    last_failed = False

    try:
        plugins = _inventory_plugins(codex_path, cache_key, cwd)
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        summary, detail = _inventory_failure(exc)
        _log.info("Codex plugin inventory unavailable: %s", detail or summary)
        catalog_errors: list[str] = []
        try:
            loaded = _loaded_plugin_skills(codex_path, cache_key, "all", cwd, catalog_errors)
        except (OSError, RuntimeError, TimeoutError, ValueError) as catalog_exc:
            catalog_detail = str(catalog_exc) or type(catalog_exc).__name__
            message = (
                f"Codex plugin skills unavailable: {summary} "
                "and `codex app-server` could not list skills"
            )
            full_detail = f"{detail}; {catalog_detail}" if detail else catalog_detail
            _report_plugin_skills(message, full_detail, None)
            warning = (message, full_detail)
            last_failed = True
            with _cache_lock:
                existing = _inventory_cache.get(cache_key)
                prev_skills = existing.skills if existing is not None else None
            if prev_skills is not None:
                skills = _filter_cached_entries_against_current_state(cache_key, prev_skills)
            else:
                skills = tuple(_skills_from_plugins(cache, _scan_plugins_on_disk(cache_key)))
        else:
            skills = tuple(loaded)
            authoritative = True
            if catalog_errors:
                message = (
                    f"Codex plugin skills may be incomplete: {summary} and "
                    "`codex app-server` reported errors loading skills"
                )
                full_detail = "; ".join([detail, *catalog_errors] if detail else catalog_errors)
                _report_plugin_skills(message, full_detail, None)
                warning = (message, full_detail)
    else:
        skills = tuple(_skills_from_plugins(cache, plugins))
        authoritative = True

    entry = _InventoryCacheEntry(
        fingerprint=fingerprint,
        skills=skills,
        fetched_at=now if authoritative else 0.0,
        last_attempt_at=now,
        authoritative=authoritative,
        last_failed=last_failed,
        warning=warning,
    )
    with _cache_lock:
        _inventory_cache[cache_key] = entry
    return entry


def refresh_codex_plugin_inventory(
    codex_home: Path,
    *,
    cwd: Path | None = None,
) -> tuple[SkillSpec, ...] | None:
    """Synchronously refresh the plugin inventory cache for *codex_home*.

    Intended for explicit background refreshes and unit tests; turn startup
    calls :func:`discover_codex_plugin_skills` which never waits for Codex.
    """
    from omnigent.inner.codex_executor import _find_codex_cli

    cache_key = codex_home.resolve()
    if not (cache_key / "plugins" / "cache").is_dir():
        return ()
    if (codex_path := _find_codex_cli()) is None:
        return None
    fingerprint = _cache_fingerprint(cache_key)
    entry = _run_inventory_refresh(cache_key, codex_path, cwd, fingerprint)
    return tuple(_filter_cached_against_current_state(cache_key, entry.skills))


def _refresh_worker() -> None:
    global _active_refresh_key, _pending_refresh, _refresh_running, _refresh_thread
    try:
        while True:
            with _refresh_lock:
                item = _pending_refresh
                _pending_refresh = None
                if item is None:
                    return
                _active_refresh_key = (item[0], item[3])
            cache_key, codex_path, cwd, fingerprint = item
            try:
                _run_inventory_refresh(cache_key, codex_path, cwd, fingerprint)
            except (
                OSError,
                subprocess.SubprocessError,
                ValueError,
                RuntimeError,
                TimeoutError,
                yaml.YAMLError,
                OmnigentError,
            ):
                _log.exception("Background Codex plugin inventory refresh failed")
    finally:
        with _refresh_lock:
            _active_refresh_key = None
            _refresh_running = False
            _refresh_thread = None


def _schedule_background_refresh(
    cache_key: Path,
    codex_path: str,
    cwd: Path | None,
    fingerprint: tuple[object, ...],
) -> None:
    """Run at most one background inventory subprocess at a time."""
    global _pending_refresh, _refresh_running, _refresh_thread
    key = (cache_key, fingerprint)
    with _refresh_lock:
        if _refresh_running:
            if _active_refresh_key == key:
                return
            _pending_refresh = (cache_key, codex_path, cwd, fingerprint)
            return
        _pending_refresh = (cache_key, codex_path, cwd, fingerprint)
        _refresh_running = True
        thread = threading.Thread(
            target=_refresh_worker,
            name="codex-plugin-inventory",
            daemon=True,
        )
        _refresh_thread = thread
    thread.start()


def wait_for_background_refresh(timeout: float = 5.0) -> bool:
    """Wait for any in-flight background inventory refresh (intended for tests)."""
    with _refresh_lock:
        thread = _refresh_thread
    if thread is None:
        return True
    thread.join(timeout=timeout)
    return not thread.is_alive()


def discover_codex_plugin_skills(
    codex_home: Path,
    skills_filter: str | list[str],
    *,
    cwd: Path | None = None,
    warnings: list[str] | None = None,
) -> list[SkillSpec]:
    """Return Codex plugin skills without blocking on inventory subprocesses.

    Reads the per-``CODEX_HOME`` cache immediately (or scans ``plugins/cache``
    on cold start so no skills silently disappear). When the cache is missing,
    expired, or invalidated by ``config.toml`` or plugin cache changes, a
    bounded single-flight background refresh runs in the background.
    """
    from omnigent.inner.codex_executor import _find_codex_cli

    if skills_filter == "none" or skills_filter == []:
        return []
    cache_key = codex_home.resolve()
    cache = cache_key / "plugins" / "cache"
    if not cache.is_dir():
        return []
    if (codex_path := _find_codex_cli()) is None:
        return _without_inventory("`codex` was not found on the host", "", warnings)

    now = _clock()
    fingerprint = _cache_fingerprint(cache_key)
    with _cache_lock:
        entry = _inventory_cache.get(cache_key)

    if entry is not None:
        stale_fingerprint = entry.fingerprint != fingerprint
        expired = not entry.authoritative or (now - entry.fetched_at) >= _CACHE_TTL_SECONDS
        backoff_elapsed = (now - entry.last_attempt_at) >= _FAILURE_BACKOFF_SECONDS
        if stale_fingerprint or (expired and backoff_elapsed):
            _schedule_background_refresh(cache_key, codex_path, cwd, fingerprint)
        if warnings is not None and entry.warning is not None:
            message, detail = entry.warning
            warnings.append(
                f"{message}; see the host log for details." if detail else f"{message}."
            )
        current_skills = _filter_cached_against_current_state(cache_key, entry.skills)
        return _filter_plugin_skills(current_skills, skills_filter)

    # Cold start: scan on-disk plugin cache immediately and refresh in background.
    disk_skills = tuple(_skills_from_plugins(cache, _scan_plugins_on_disk(cache_key)))
    with _cache_lock:
        _inventory_cache.setdefault(
            cache_key,
            _InventoryCacheEntry(
                fingerprint=fingerprint,
                skills=disk_skills,
                fetched_at=0.0,
                last_attempt_at=now,
                authoritative=False,
            ),
        )
    _schedule_background_refresh(cache_key, codex_path, cwd, fingerprint)
    current = _filter_cached_against_current_state(cache_key, disk_skills)
    return _filter_plugin_skills(current, skills_filter)
