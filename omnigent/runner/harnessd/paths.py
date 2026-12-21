"""Runtime socket, bearer token, and state path resolution for ``omg-harnessd``.

Matches ``omg-harnessd`` path resolution and socket directory security checks:
- Preferred runtime directory: ``${XDG_RUNTIME_DIR:-$TMPDIR}/omg-<uid>``
- Fallback when UTF-8 socket path exceeds 96 bytes (below macOS 104-byte ``sun_path`` limit):
  ``/tmp/omg-<uid>/<sha256(preferred_dir)[:12]>/harnessd.sock``
- Private directory verification via ``os.lstat`` (non-symlink dir, owned by UID, mode ``0700``).
- Fails fast on ``win32``.
"""

from __future__ import annotations

import hashlib
import os
import stat
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from omnigent.runner.harnessd.errors import (
    HarnessdSocketSecurityError,
    HarnessdUnsupportedPlatformError,
)

MAX_SOCKET_PATH_BYTES = 96
SOCKET_FILENAME = "harnessd.sock"
TOKEN_FILENAME = "harnessd.token"
STATE_DIR_ENV_VAR = "OMG_HARNESSD_STATE_DIR"
SOCKET_PATH_ENV_VAR = "OMG_HARNESSD_SOCKET"
TOKEN_FILE_ENV_VAR = "OMG_HARNESSD_TOKEN_FILE"


def _require_supported_platform(platform: str | None = None) -> str:
    effective = sys.platform if platform is None else platform
    if effective.lower().startswith("win"):
        raise HarnessdUnsupportedPlatformError(
            f"omg-harnessd Unix Domain Socket IPC is unsupported on platform {effective!r}"
        )
    return effective


def _resolve_uid(uid: int | None) -> int:
    if uid is not None:
        return uid
    getuid = getattr(os, "getuid", None)
    if getuid is None:
        raise HarnessdUnsupportedPlatformError("os.getuid is unavailable on this platform")
    return int(getuid())


@dataclass(frozen=True)
class HarnessdPaths:
    """Resolved runtime socket, bearer token, and persistent journal/state paths."""

    runtime_dir: Path
    socket_path: Path
    token_path: Path
    state_dir: Path

    def session_state_dir(self, session_id: str) -> Path:
        """Return the persistent journal/state directory for *session_id*."""
        return self.state_dir / "sessions" / session_id


def resolve_harnessd_paths(
    *,
    env: Mapping[str, str] | None = None,
    uid: int | None = None,
    platform: str | None = None,
    home: Path | str | None = None,
) -> HarnessdPaths:
    """Resolve ``omg-harnessd`` socket, token, and state paths with exact daemon parity.

    :param env: Environment mapping; defaults to :data:`os.environ`.
    :param uid: Effective numeric UID; defaults to ``os.getuid()``.
    :param platform: Target platform string; defaults to :data:`sys.platform`.
    :param home: Home directory override for persistent state resolution.
    :returns: :class:`HarnessdPaths` containing socket, token, and state paths.
    :raises HarnessdUnsupportedPlatformError: On ``win32``.
    """
    effective_platform = _require_supported_platform(platform)
    effective_uid = _resolve_uid(uid)
    source = os.environ if env is None else env

    raw_base = (source.get("XDG_RUNTIME_DIR") or "").strip()
    if not raw_base:
        raw_base = (source.get("TMPDIR") or "").strip()
    if not raw_base:
        raw_base = "/tmp"

    preferred_dir = Path(raw_base) / f"omg-{effective_uid}"
    preferred_socket = preferred_dir / SOCKET_FILENAME

    if len(str(preferred_socket).encode("utf-8")) > MAX_SOCKET_PATH_BYTES:
        digest = hashlib.sha256(str(preferred_dir).encode("utf-8")).hexdigest()[:12]
        runtime_dir = Path("/tmp") / f"omg-{effective_uid}" / digest
        socket_path = runtime_dir / SOCKET_FILENAME
    else:
        runtime_dir = preferred_dir
        socket_path = preferred_socket

    socket_override = (source.get(SOCKET_PATH_ENV_VAR) or "").strip()
    token_override = (source.get(TOKEN_FILE_ENV_VAR) or "").strip()
    if socket_override:
        socket_path = Path(socket_override)
        runtime_dir = socket_path.parent
    token_path = Path(token_override) if token_override else runtime_dir / TOKEN_FILENAME

    state_override = (source.get(STATE_DIR_ENV_VAR) or "").strip()
    if state_override:
        state_dir = Path(state_override)
    else:
        if home is not None:
            effective_home = Path(home)
        else:
            env_home = (source.get("HOME") or "").strip()
            effective_home = Path(env_home) if env_home else Path.home()
        if effective_platform == "darwin":
            state_dir = effective_home / "Library" / "Application Support" / "Suite" / "harnessd"
        else:
            state_dir = effective_home / ".local" / "state" / "omnigent" / "harnessd"

    return HarnessdPaths(
        runtime_dir=runtime_dir,
        socket_path=socket_path,
        token_path=token_path,
        state_dir=state_dir,
    )


def resolve_socket_path(
    *,
    env: Mapping[str, str] | None = None,
    uid: int | None = None,
    platform: str | None = None,
    home: Path | str | None = None,
) -> Path:
    """Resolve the ``omg-harnessd`` socket path (honors ``OMG_HARNESSD_SOCKET``)."""
    return resolve_harnessd_paths(env=env, uid=uid, platform=platform, home=home).socket_path


def resolve_token_path(
    *,
    env: Mapping[str, str] | None = None,
    uid: int | None = None,
    platform: str | None = None,
    home: Path | str | None = None,
) -> Path:
    """Resolve the ``omg-harnessd`` token path (honors ``OMG_HARNESSD_TOKEN_FILE``)."""
    return resolve_harnessd_paths(env=env, uid=uid, platform=platform, home=home).token_path


def verify_private_socket_dir(
    socket_path: Path | str,
    uid: int | None = None,
    *,
    platform: str | None = None,
) -> Path:
    """Verify via ``os.lstat`` that *socket_path*'s parent directory is private to *uid*.

    Refuses symlinks, non-directories, wrong UID ownership, or any group/other
    permission bits (``st_mode & 0o077 != 0``) before connecting or transmitting
    a bearer token. Also refuses a symlink at *socket_path* itself if present.

    :param socket_path: Path to ``harnessd.sock``.
    :param uid: Expected owner UID; defaults to ``os.getuid()``.
    :param platform: Target platform string; defaults to :data:`sys.platform`.
    :returns: The verified parent directory :class:`Path`.
    :raises HarnessdUnsupportedPlatformError: On ``win32``.
    :raises HarnessdSocketSecurityError: When any ownership, type, or mode check fails.
    """
    _require_supported_platform(platform)
    expected_uid = _resolve_uid(uid)
    sock = Path(socket_path)
    parent = sock.parent

    try:
        dir_stat = os.lstat(parent)
    except OSError as exc:
        raise HarnessdSocketSecurityError(
            f"Cannot lstat harnessd socket directory {parent}: {exc}"
        ) from exc

    if stat.S_ISLNK(dir_stat.st_mode) or not stat.S_ISDIR(dir_stat.st_mode):
        raise HarnessdSocketSecurityError(
            f"Refusing harnessd socket directory {parent}: must be a real directory, not a symlink"
        )
    if dir_stat.st_uid != expected_uid:
        raise HarnessdSocketSecurityError(
            f"Refusing harnessd socket directory {parent}: owned by uid {dir_stat.st_uid}, "
            f"expected {expected_uid}"
        )
    if (dir_stat.st_mode & 0o077) != 0:
        dir_mode = stat.S_IMODE(dir_stat.st_mode)
        raise HarnessdSocketSecurityError(
            f"Refusing harnessd socket directory {parent}: mode {dir_mode:#o} "
            "exposes group/other permissions (expected 0o700)"
        )

    try:
        sock_stat = os.lstat(sock)
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise HarnessdSocketSecurityError(f"Cannot lstat harnessd socket {sock}: {exc}") from exc
    else:
        if stat.S_ISLNK(sock_stat.st_mode):
            raise HarnessdSocketSecurityError(
                f"Refusing harnessd socket {sock}: path must not be a symlink"
            )

    return parent


def read_private_token(
    token_path: Path | str,
    uid: int | None = None,
    *,
    platform: str | None = None,
) -> str:
    """Verify and read the ``0600`` bearer token file at *token_path*.

    :param token_path: Path to ``harnessd.token``.
    :param uid: Expected owner UID; defaults to ``os.getuid()``.
    :param platform: Target platform string; defaults to :data:`sys.platform`.
    :returns: Trimmed non-empty bearer token string.
    :raises HarnessdUnsupportedPlatformError: On ``win32``.
    :raises HarnessdSocketSecurityError: On missing, symlinked, wrong-UID, over-permissive,
        or empty token files.
    """
    _require_supported_platform(platform)
    expected_uid = _resolve_uid(uid)
    path = Path(token_path)

    try:
        token_stat = os.lstat(path)
    except OSError as exc:
        raise HarnessdSocketSecurityError(
            f"Cannot lstat harnessd token file {path}: {exc}"
        ) from exc

    if stat.S_ISLNK(token_stat.st_mode) or not stat.S_ISREG(token_stat.st_mode):
        raise HarnessdSocketSecurityError(
            f"Refusing harnessd token file {path}: must be a regular file, not a symlink"
        )
    if token_stat.st_uid != expected_uid:
        raise HarnessdSocketSecurityError(
            f"Refusing harnessd token file {path}: owned by uid {token_stat.st_uid}, "
            f"expected {expected_uid}"
        )
    if (token_stat.st_mode & 0o077) != 0:
        raise HarnessdSocketSecurityError(
            f"Refusing harnessd token file {path}: mode {stat.S_IMODE(token_stat.st_mode):#o} "
            "exposes group/other permissions (expected 0o600)"
        )

    try:
        token = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise HarnessdSocketSecurityError(
            f"Cannot read harnessd token file {path}: {exc}"
        ) from exc

    if not token:
        raise HarnessdSocketSecurityError(f"Harnessd token file {path} is empty")
    return token


__all__ = [
    "MAX_SOCKET_PATH_BYTES",
    "SOCKET_FILENAME",
    "SOCKET_PATH_ENV_VAR",
    "STATE_DIR_ENV_VAR",
    "TOKEN_FILENAME",
    "TOKEN_FILE_ENV_VAR",
    "HarnessdPaths",
    "read_private_token",
    "resolve_harnessd_paths",
    "resolve_socket_path",
    "resolve_token_path",
    "verify_private_socket_dir",
]
