"""Tests for ``omg-harnessd`` socket/token/state path resolution and directory security."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest

from omnigent.runner.harnessd.errors import (
    HarnessdSocketSecurityError,
    HarnessdUnsupportedPlatformError,
)
from omnigent.runner.harnessd.paths import (
    MAX_SOCKET_PATH_BYTES,
    read_private_token,
    resolve_harnessd_paths,
    verify_private_socket_dir,
)


def test_resolve_paths_prefers_xdg_runtime_dir_and_falls_back_to_tmpdir() -> None:
    xdg = resolve_harnessd_paths(
        env={"XDG_RUNTIME_DIR": "/run/user/1000", "TMPDIR": "/var/tmp"},
        uid=1000,
        platform="linux",
        home=Path("/home/alice"),
    )
    assert xdg.runtime_dir == Path("/run/user/1000/omg-1000")
    assert xdg.socket_path == Path("/run/user/1000/omg-1000/harnessd.sock")
    assert xdg.token_path == Path("/run/user/1000/omg-1000/harnessd.token")
    assert xdg.state_dir == Path("/home/alice/.local/state/omnigent/harnessd")
    assert xdg.session_state_dir("sess-1") == Path(
        "/home/alice/.local/state/omnigent/harnessd/sessions/sess-1"
    )

    tmp = resolve_harnessd_paths(
        env={"TMPDIR": "/var/tmp"},
        uid=501,
        platform="darwin",
        home=Path("/Users/alice"),
    )
    assert tmp.runtime_dir == Path("/var/tmp/omg-501")
    assert tmp.socket_path == Path("/var/tmp/omg-501/harnessd.sock")
    assert tmp.state_dir == Path("/Users/alice/Library/Application Support/Suite/harnessd")


def test_resolve_paths_respects_state_dir_override() -> None:
    paths = resolve_harnessd_paths(
        env={"XDG_RUNTIME_DIR": "/run/user/1000", "OMG_HARNESSD_STATE_DIR": "/tmp/custom-state"},
        uid=1000,
        platform="linux",
    )
    assert paths.state_dir == Path("/tmp/custom-state")


def test_socket_path_over_96_utf8_bytes_falls_back_to_hashed_tmp_dir() -> None:
    long_base = "/var/folders/" + ("very_long_segment_" * 5)
    preferred_dir = Path(long_base) / "omg-501"
    preferred_socket = preferred_dir / "harnessd.sock"
    assert len(str(preferred_socket).encode("utf-8")) > MAX_SOCKET_PATH_BYTES

    resolved = resolve_harnessd_paths(
        env={"TMPDIR": long_base},
        uid=501,
        platform="darwin",
        home=Path("/Users/alice"),
    )
    expected_digest = hashlib.sha256(str(preferred_dir).encode("utf-8")).hexdigest()[:12]
    assert resolved.runtime_dir == Path(f"/tmp/omg-501/{expected_digest}")
    assert resolved.socket_path == Path(f"/tmp/omg-501/{expected_digest}/harnessd.sock")
    assert resolved.token_path == Path(f"/tmp/omg-501/{expected_digest}/harnessd.token")
    assert len(str(resolved.socket_path).encode("utf-8")) <= MAX_SOCKET_PATH_BYTES


def test_win32_platform_fails_fast_on_path_and_security_helpers(tmp_path: Path) -> None:
    with pytest.raises(HarnessdUnsupportedPlatformError):
        resolve_harnessd_paths(env={}, uid=1000, platform="win32")
    with pytest.raises(HarnessdUnsupportedPlatformError):
        verify_private_socket_dir(tmp_path / "harnessd.sock", uid=1000, platform="win32")
    with pytest.raises(HarnessdUnsupportedPlatformError):
        read_private_token(tmp_path / "harnessd.token", uid=1000, platform="win32")


def test_verify_private_socket_dir_accepts_0700_and_rejects_0755(tmp_path: Path) -> None:
    private_dir = tmp_path / "private"
    private_dir.mkdir(mode=0o700)
    os.chmod(private_dir, 0o700)
    assert verify_private_socket_dir(private_dir / "harnessd.sock", uid=os.getuid()) == private_dir

    world_readable = tmp_path / "world"
    world_readable.mkdir()
    os.chmod(world_readable, 0o755)
    with pytest.raises(HarnessdSocketSecurityError, match="group/other"):
        verify_private_socket_dir(world_readable / "harnessd.sock", uid=os.getuid())


def test_verify_private_socket_dir_rejects_symlinks_and_wrong_uid(tmp_path: Path) -> None:
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    os.chmod(real_dir, 0o700)

    symlink_dir = tmp_path / "link_dir"
    symlink_dir.symlink_to(real_dir)
    with pytest.raises(HarnessdSocketSecurityError, match="symlink"):
        verify_private_socket_dir(symlink_dir / "harnessd.sock", uid=os.getuid())

    symlink_sock = real_dir / "harnessd.sock"
    symlink_sock.symlink_to(tmp_path / "elsewhere.sock")
    with pytest.raises(HarnessdSocketSecurityError, match="symlink"):
        verify_private_socket_dir(symlink_sock, uid=os.getuid())

    with pytest.raises(HarnessdSocketSecurityError, match="owned by uid"):
        verify_private_socket_dir(real_dir / "other.sock", uid=os.getuid() + 1)


def test_read_private_token_enforces_0600_regular_file(tmp_path: Path) -> None:
    token_file = tmp_path / "harnessd.token"
    token_file.write_text("deadbeef01\n", encoding="utf-8")
    os.chmod(token_file, 0o600)
    assert read_private_token(token_file, uid=os.getuid()) == "deadbeef01"

    os.chmod(token_file, 0o644)
    with pytest.raises(HarnessdSocketSecurityError, match="group/other"):
        read_private_token(token_file, uid=os.getuid())

    symlink_token = tmp_path / "token.link"
    symlink_token.symlink_to(token_file)
    with pytest.raises(HarnessdSocketSecurityError, match="symlink"):
        read_private_token(symlink_token, uid=os.getuid())
