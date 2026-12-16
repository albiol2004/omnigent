"""Cross-process SQLite writer ownership shared with omnigentd."""

import logging
import os
import tempfile
from pathlib import Path
from urllib.parse import unquote, urlsplit

from sqlalchemy.engine import make_url

_logger = logging.getLogger(__name__)
_holders: list["WriterFence"] = []
_platform_warning_logged = False


def sqlite_path(url: str) -> Path | None:
    parsed = make_url(url)
    if (
        parsed.get_backend_name() != "sqlite"
        or not parsed.database
        or parsed.database == ":memory:"
    ):
        return None
    if parsed.query.get("mode") == "memory":
        return None
    database = parsed.database
    uri_flag = parsed.query.get("uri", "")
    if isinstance(uri_flag, tuple):
        uri_flag = uri_flag[-1] if uri_flag else ""
    if uri_flag.lower() in ("true", "1", "yes", "on") and database.startswith("file:"):
        database = unquote(urlsplit(database).path)
        if database == ":memory:":
            return None
    return Path(database).absolute()


def _lock_dir(db: Path) -> Path:
    configured = os.environ.get("OMNIGENT_LOCK_DIR")
    home = os.environ.get("HOME")
    if not home:
        import pwd

        home = pwd.getpwuid(os.getuid()).pw_dir
    path = Path(configured) if configured else Path(home) / ".local/state/omnigent/locks"
    resolved = path.resolve()
    db_dir = db.resolve(strict=True).parent
    identity = (db_dir.stat().st_dev, db_dir.stat().st_ino)
    for ancestor in (resolved, *resolved.parents):
        if ancestor == db_dir:
            raise RuntimeError(
                f"lock directory {path} is inside {db_dir}, the directory of the database"
            )
        try:
            stat = ancestor.stat()
        except FileNotFoundError:
            continue
        if (stat.st_dev, stat.st_ino) == identity:
            raise RuntimeError(
                f"lock directory {path} is inside {db_dir}, the directory of the database"
            )
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return resolved


class WriterFence:
    def __init__(self, path: Path, identity: tuple[int, int], fd: int, db_fd: int):
        self.path = path
        self.identity = identity
        self.fd = fd
        self.db_fd = db_fd

    def close(self) -> None:
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1
        if self.db_fd >= 0:
            os.close(self.db_fd)
            self.db_fd = -1

    def verify_identity(self, path: Path | None = None) -> None:
        path = path or self.path
        try:
            stat = os.stat(os.path.realpath(path))
            now = (stat.st_dev, stat.st_ino)
            if now == self.identity:
                return
            description = f"dev {now[0]} inode {now[1]}"
        except OSError as error:
            description = str(error)
        raise RuntimeError(
            f"database {path} changed under the running broker: "
            f"dev {self.identity[0]} inode {self.identity[1]} became {description}"
        )


def acquire(path: Path, *, token: str | None = None) -> WriterFence:
    import fcntl

    path = Path(path).absolute()
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    os.close(fd)
    db_fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    stat = os.fstat(db_fd)
    identity = (stat.st_dev, stat.st_ino)
    try:
        lock_dir = _lock_dir(path)
    except BaseException:
        os.close(db_fd)
        raise
    stem = f"omg-{identity[0]}-{identity[1]}"
    switch_path = lock_dir / f"{stem}.switch"
    owner_path = lock_dir / f"{stem}.owner"
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC
    try:
        switch = os.open(switch_path, flags, 0o600)
    except BaseException:
        os.close(db_fd)
        raise
    try:
        try:
            fcntl.flock(switch, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            matches = False
            if token:
                try:
                    token_fd = os.open(switch_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
                    with os.fdopen(token_fd, encoding="utf-8") as token_file:
                        matches = token_file.read().strip() == token
                except (OSError, UnicodeError):
                    pass
            if not matches:
                raise RuntimeError(
                    f"switch in progress: {switch_path} is held by another process; not starting"
                ) from None
        owner = os.open(owner_path, flags, 0o600)
        try:
            try:
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError(f"another broker owns {owner_path}; not starting") from None
            fence = WriterFence(path, identity, owner, db_fd)
            fence.verify_identity()
            return fence
        except BaseException:
            os.close(owner)
            raise
    except BaseException:
        os.close(db_fd)
        raise
    finally:
        os.close(switch)


def _write_rollback_marker(fence: WriterFence) -> None:
    from omnigent.update_check import (
        _read_build_info,
        _read_installed_wheel_info,
        _read_package_checkout_sha,
    )

    # Editable checkouts: _build_info is stale, so the package's own repo HEAD wins.
    sha = _read_package_checkout_sha()
    if not sha:
        build_info = _read_build_info()
        sha = build_info[1] if build_info else ""
    if not sha:
        install_info = _read_installed_wheel_info()
        sha = install_info.commit_sha if install_info and install_info.commit_sha else "unknown"
    lock_dir = _lock_dir(fence.path)
    marker = lock_dir / f"omg-{fence.identity[0]}-{fence.identity[1]}.rs-rollback"
    fd, temporary = tempfile.mkstemp(prefix=".rs-rollback-", dir=lock_dir)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as marker_file:
            marker_file.write(f"rs-rollback-2 {sha}\n")
        os.replace(temporary, marker)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def hold_for_process(
    url: str, *, write_marker: bool = False, token: str | None = None
) -> WriterFence | None:
    path = sqlite_path(url)
    if path is None:
        return None
    try:
        import fcntl  # noqa: F401
    except ImportError:
        global _platform_warning_logged
        if not _platform_warning_logged:
            _logger.warning("writer fence unavailable on this platform")
            _platform_warning_logged = True
        return None
    stat = path.stat() if path.exists() else None
    for fence in _holders:
        if fence.fd >= 0 and fence.path == path:
            verify_or_exit(fence, path)
            if write_marker:
                _write_rollback_marker(fence)
            return fence
        if fence.fd >= 0 and stat and fence.identity == (stat.st_dev, stat.st_ino):
            fence.verify_identity(path)
            if write_marker:
                _write_rollback_marker(fence)
            return fence
    fence = acquire(path, token=token)
    try:
        if write_marker:
            _write_rollback_marker(fence)
    except BaseException:
        fence.close()
        raise
    _holders.append(fence)
    return fence


def fence_for_url(url: str) -> WriterFence | None:
    path = sqlite_path(url)
    if path is None:
        return None
    for fence in _holders:
        if fence.fd < 0:
            continue
        if path == fence.path or os.path.realpath(path) == os.path.realpath(fence.path):
            return fence
        try:
            stat = path.stat()
            if (stat.st_dev, stat.st_ino) == fence.identity:
                return fence
        except OSError:
            pass
    return None


def release_all() -> None:
    """Close and clear all held writer fences (used by test teardown)."""
    for fence in _holders:
        fence.close()
    _holders.clear()


def verify_or_exit(fence: WriterFence, path: Path | None = None) -> None:
    try:
        fence.verify_identity(path)
    except RuntimeError as error:
        _logger.error("%s", error)
        os._exit(1)


def guard_engine(engine: object, url: str) -> None:
    from sqlalchemy import event

    fence = fence_for_url(url)
    if fence is not None:
        path = sqlite_path(url)
        verify_or_exit(fence, path)

        @event.listens_for(engine, "do_connect", insert=True)
        def _verify_before_open(
            _dialect: object, _record: object, _args: object, _kwargs: object
        ) -> None:
            verify_or_exit(fence, path)

        @event.listens_for(engine, "connect", insert=True)
        def _verify_writer_identity(_connection: object, _record: object) -> None:
            verify_or_exit(fence, path)
