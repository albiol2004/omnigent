"""Unit tests for OMG_HARNESSD_ENTRY resolution in realproc broker harness."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.runner.harnessd._broker_harness import HarnessdProcess, resolve_harnessd_entry


@pytest.mark.parametrize("raw_value", [None, "", "   \t\n"])
def test_resolve_harnessd_entry_requires_env_var_instead_of_falling_back(
    monkeypatch: pytest.MonkeyPatch,
    raw_value: str | None,
) -> None:
    """Guards against silently running realproc tests against an older harnessd bundle."""
    if raw_value is None:
        monkeypatch.delenv("OMG_HARNESSD_ENTRY", raising=False)
    else:
        monkeypatch.setenv("OMG_HARNESSD_ENTRY", raw_value)

    with pytest.raises(RuntimeError, match="OMG_HARNESSD_ENTRY"):
        resolve_harnessd_entry()


def test_resolve_harnessd_entry_raises_when_configured_file_missing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Guards against unclear failures when OMG_HARNESSD_ENTRY points to a missing path."""
    missing = tmp_path / "missing-harnessd.mjs"
    monkeypatch.setenv("OMG_HARNESSD_ENTRY", str(missing))

    with pytest.raises(FileNotFoundError, match="OMG_HARNESSD_ENTRY=") as exc_info:
        resolve_harnessd_entry()

    assert str(missing) in str(exc_info.value)


def test_resolve_harnessd_entry_returns_existing_bundle_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    bundle = tmp_path / "harnessd.mjs"
    bundle.write_text("// stub bundle\n", encoding="utf-8")
    monkeypatch.setenv("OMG_HARNESSD_ENTRY", str(bundle))

    assert resolve_harnessd_entry() == bundle


def test_harnessd_process_accepts_explicit_entry_without_env_var(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("OMG_HARNESSD_ENTRY", raising=False)
    bundle = tmp_path / "explicit-harnessd.mjs"
    bundle.write_text("// stub bundle\n", encoding="utf-8")

    proc = HarnessdProcess(tmp_path, harnessd_entry=bundle)
    assert proc.harnessd_entry == bundle
