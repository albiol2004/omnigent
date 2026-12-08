"""Host-side branch listing, repo remote and shared repo config (``.suite/worktree.toml``).

Backs the ``host.repo_request`` frame: ``list_branches`` feeds the base-branch
picker, ``read_repo_remote`` keys the personal layer by remote, ``clone_repo``
clones a repo onto the host, and
``read_repo_config`` / ``write_repo_config`` manage one fixed file in the repo's
main checkout. Nothing here ever stages or commits.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import logging
import os
import re
import shutil
import stat
import subprocess
import threading
import tomllib
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from omnigent.host.git_worktree import _GIT_TIMEOUT_S, WorktreeError, _run_git
from omnigent.host.worktree_setup import _kill_process_group

_logger = logging.getLogger(__name__)

REPO_CONFIG_DIRNAME = ".suite"
REPO_CONFIG_FILENAME = "worktree.toml"
# Hard cap on the config body, in bytes.
REPO_CONFIG_MAX_BYTES = 64 * 1024

DEFAULT_BRANCH_LIMIT = 200
MAX_BRANCH_LIMIT = 1000

_REFS_HEADS = "refs/heads/"
_REFS_REMOTES = "refs/remotes/"


class RepoConfigError(Exception):
    """A repo-config operation failed.

    :param message: User-facing reason.
    :param code: ``"invalid"`` (bad path/repo/unsafe target), ``"conflict"``
        (stale ``if_match``), or ``"unprocessable"`` (bad content).
    :param current_sha256: Current file digest on a ``"conflict"``, else ``None``.
    """

    def __init__(self, message: str, *, code: str = "invalid", current_sha256: str | None = None):
        """Initialize with the failure details.

        :param message: User-facing reason.
        :param code: Failure class, see the class docstring.
        :param current_sha256: Digest of the file now on disk, if known.
        """
        super().__init__(message)
        self.message = message
        self.code = code
        self.current_sha256 = current_sha256


def _git_bytes(args: list[str], *, cwd: str) -> subprocess.CompletedProcess[bytes]:
    """Run git with raw byte output so non-UTF-8 ref names cannot break decoding.

    :param args: Git argv after ``git``.
    :param cwd: Directory to run in.
    :returns: The completed process (bytes stdout/stderr).
    :raises WorktreeError: If git is missing or exceeds the git timeout.
    """
    try:
        return subprocess.run(
            ["git", *args],
            cwd=cwd,
            env={**os.environ, "LC_ALL": "C", "GIT_TERMINAL_PROMPT": "0"},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=_GIT_TIMEOUT_S,
            check=False,
        )
    except FileNotFoundError as exc:
        raise WorktreeError("git is not installed on the host") from exc
    except subprocess.TimeoutExpired as exc:
        raise WorktreeError(f"git command timed out after {_GIT_TIMEOUT_S:.0f}s") from exc


def _ref_exists(repo_root: str, ref: str) -> bool:
    """Return whether the fully qualified ``ref`` resolves to an object."""
    return _git_bytes(["rev-parse", "--verify", "--quiet", ref], cwd=repo_root).returncode == 0


def _default_base(repo_root: str) -> str | None:
    """Resolve the repo's default base branch using fully qualified refs only.

    :param repo_root: Main checkout path.
    :returns: ``origin/<default>``, else ``origin/main``, else ``main``, else ``None``.
    """
    symref = _git_bytes(["symbolic-ref", "--quiet", "refs/remotes/origin/HEAD"], cwd=repo_root)
    if symref.returncode == 0:
        target = symref.stdout.decode("utf-8", errors="replace").strip()
        if target.startswith(_REFS_REMOTES) and _ref_exists(repo_root, target):
            return target[len(_REFS_REMOTES) :]
    if _ref_exists(repo_root, "refs/remotes/origin/main"):
        return "origin/main"
    if _ref_exists(repo_root, "refs/heads/main"):
        return "main"
    return None


def list_branches(*, repo_path: str, limit: int = DEFAULT_BRANCH_LIMIT) -> dict[str, Any]:
    """List local and remote-tracking branches of the repo containing ``repo_path``.

    :param repo_path: Any directory inside the repo (main checkout or linked worktree).
    :param limit: Max branches returned across local and remote, clamped to
        ``1..MAX_BRANCH_LIMIT``.
    :returns: ``{repo_root, default_base, local, remote, truncated}``; entries are
        newest tip commit first.
    :raises RepoConfigError: If ``repo_path`` has no usable main checkout.
    :raises WorktreeError: If git fails.
    """
    limit = max(1, min(limit, MAX_BRANCH_LIMIT))
    repo_root = _main_checkout(repo_path)
    result = _git_bytes(
        [
            "for-each-ref",
            "--format=%(refname)%00%(committerdate:unix)%00%(worktreepath)",
            "refs/heads",
            "refs/remotes",
        ],
        cwd=repo_root,
    )
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise WorktreeError(f"git for-each-ref failed (exit {result.returncode}): {detail}")

    entries: list[tuple[int, str, bool, str | None]] = []
    for raw_line in result.stdout.split(b"\n"):
        if not raw_line:
            continue
        refname_raw, _, rest = raw_line.partition(b"\0")
        timestamp_raw, _, worktree_raw = rest.partition(b"\0")
        refname = refname_raw.decode("utf-8", errors="replace")
        is_local = refname.startswith(_REFS_HEADS)
        if not is_local and not refname.startswith(_REFS_REMOTES):
            continue
        if not is_local and refname.endswith("/HEAD"):
            continue
        try:
            updated_at = int(timestamp_raw)
        except ValueError:
            updated_at = 0
        checked_out = worktree_raw.decode("utf-8", errors="replace") or None
        prefix = _REFS_HEADS if is_local else _REFS_REMOTES
        entries.append((updated_at, refname[len(prefix) :], is_local, checked_out))

    entries.sort(key=lambda entry: (-entry[0], entry[1]))
    truncated = len(entries) > limit
    local: list[dict[str, Any]] = []
    remote: list[dict[str, Any]] = []
    for updated_at, name, is_local, checked_out in entries[:limit]:
        if is_local:
            local.append({"name": name, "updated_at": updated_at, "checked_out_at": checked_out})
        else:
            remote.append({"name": name, "updated_at": updated_at})
    return {
        "repo_root": repo_root,
        "default_base": _default_base(repo_root),
        "local": local,
        "remote": remote,
        "truncated": truncated,
    }


def _toplevel(path: str) -> str | None:
    """Return git's work-tree root for ``path`` (honours ``core.worktree``), else ``None``."""
    probe = _run_git(["rev-parse", "--show-toplevel"], cwd=path)
    top = probe.stdout.strip()
    return top if probe.returncode == 0 and top else None


def _absolute_git_dir(path: str, flag: str) -> str:
    """Return ``git rev-parse <flag>`` (``--git-dir``/``--git-common-dir``) as an absolute path."""
    probe = _run_git(["rev-parse", "--path-format=absolute", flag], cwd=path)
    if probe.returncode != 0:
        raise RepoConfigError(f"not a git repository: {path}")
    return probe.stdout.strip()


def _main_checkout(repo_path: str) -> str:
    """Resolve the main checkout (not a linked worktree) from git's own view.

    Works for separate git dirs, ``core.worktree`` and submodules. A result
    inside the git common dir is refused.

    :param repo_path: Any directory inside the repo.
    :returns: Absolute main checkout path.
    :raises RepoConfigError: If the path is not in a git work tree, the repo is
        bare, or no safe main checkout can be determined.
    """
    try:
        if not Path(repo_path).is_dir():
            raise RepoConfigError(f"path is not a directory: {repo_path}")
        own_top = _toplevel(repo_path)
        if own_top is None:
            raise RepoConfigError(f"not inside a git work tree: {repo_path}")
        common_dir = _absolute_git_dir(repo_path, "--git-common-dir")
        main = own_top
        if os.path.realpath(_absolute_git_dir(repo_path, "--git-dir")) != os.path.realpath(
            common_dir
        ):
            # Linked worktree: the first `worktree list` entry is the main one.
            listing = _run_git(["worktree", "list", "--porcelain"], cwd=repo_path)
            first = listing.stdout.split("\n\n", 1)[0].splitlines()
            if listing.returncode != 0 or not first or not first[0].startswith("worktree "):
                raise RepoConfigError("could not resolve the main checkout")
            if "bare" in first:
                raise RepoConfigError("bare repositories have no main checkout")
            listed = first[0][len("worktree ") :]
            resolved = _toplevel(listed) if Path(listed).is_dir() else None
            if resolved is None:
                configured = _run_git(
                    ["--git-dir", common_dir, "config", "--get", "core.worktree"], cwd=common_dir
                ).stdout.strip()
                if not configured:
                    raise RepoConfigError("could not resolve the main checkout")
                resolved = _toplevel(str((Path(common_dir) / configured).resolve()))
            if resolved is None:
                raise RepoConfigError("could not resolve the main checkout")
            main = resolved
        real_main = os.path.realpath(main)
        real_common = os.path.realpath(common_dir)
        if real_main == real_common or real_main.startswith(real_common + os.sep):
            raise RepoConfigError("refusing to use a path inside the git directory")
        return main
    except WorktreeError as exc:
        raise RepoConfigError(exc.message) from exc


def _config_paths(repo_root: str) -> tuple[Path, Path]:
    """Return the fixed ``(.suite dir, worktree.toml)`` paths under ``repo_root``."""
    suite_dir = Path(repo_root) / REPO_CONFIG_DIRNAME
    return suite_dir, suite_dir / REPO_CONFIG_FILENAME


def _require_plain(path: Path, *, want_dir: bool) -> os.stat_result | None:
    """lstat ``path``; refuse a symlink or wrong type, return ``None`` if absent.

    :param path: Target to inspect without following symlinks.
    :param want_dir: Whether a directory (else a regular file) is required.
    :returns: The lstat result, or ``None`` when ``path`` does not exist.
    :raises RepoConfigError: If ``path`` is a symlink or not the required type.
    """
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if stat.S_ISLNK(info.st_mode):
        raise RepoConfigError(f"refusing to use a symlink: {path}")
    if want_dir and not stat.S_ISDIR(info.st_mode):
        raise RepoConfigError(f"not a directory: {path}")
    if not want_dir and not stat.S_ISREG(info.st_mode):
        raise RepoConfigError(f"not a regular file: {path}")
    return info


def _unusable_message(config_file: Path, reason: str) -> str:
    """Message for an existing config that cannot be served, with the fix."""
    return f"existing config is {reason}; edit or remove {config_file} on the host"


def _read_current(repo_root: str) -> bytes | None:
    """Return the config bytes, ``None`` when absent; refuses unsafe targets."""
    suite_dir, config_file = _config_paths(repo_root)
    if _require_plain(suite_dir, want_dir=True) is None:
        return None
    info = _require_plain(config_file, want_dir=False)
    if info is None:
        return None
    if info.st_size > REPO_CONFIG_MAX_BYTES:
        raise RepoConfigError(
            _unusable_message(config_file, f"larger than {REPO_CONFIG_MAX_BYTES} bytes"),
            code="unprocessable",
        )
    return config_file.read_bytes()


def _read_config_at(dir_fd: int, config_file: Path) -> tuple[bytes, int] | None:
    """Read ``worktree.toml`` relative to ``dir_fd`` without following symlinks.

    :returns: ``(bytes, mode)``, or ``None`` when the file is absent.
    :raises RepoConfigError: For a symlink, non-regular file, or oversized file.
    """
    try:
        fd = os.open(
            REPO_CONFIG_FILENAME, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd
        )
    except FileNotFoundError:
        return None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise RepoConfigError(f"refusing to use a symlink: {config_file}") from exc
        raise
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise RepoConfigError(f"not a regular file: {config_file}")
        if info.st_size > REPO_CONFIG_MAX_BYTES:
            raise RepoConfigError(
                _unusable_message(config_file, f"larger than {REPO_CONFIG_MAX_BYTES} bytes"),
                code="unprocessable",
            )
        return handle.read(), stat.S_IMODE(info.st_mode)


def _open_suite_dir(suite_dir: Path) -> int:
    """Open ``.suite`` as a directory fd, refusing a symlink (swapped or not)."""
    try:
        return os.open(suite_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        if exc.errno == errno.ELOOP or (exc.errno == errno.ENOTDIR and suite_dir.is_symlink()):
            raise RepoConfigError(f"refusing to use a symlink: {suite_dir}") from exc
        if exc.errno == errno.ENOTDIR:
            raise RepoConfigError(f"not a directory: {suite_dir}") from exc
        raise


def read_repo_config(*, repo_path: str) -> dict[str, Any]:
    """Read the repo's shared ``.suite/worktree.toml``.

    :param repo_path: Any directory inside the repo.
    :returns: ``{repo_root, exists, content, sha256, size}``.
    :raises RepoConfigError: On a non-repo path, unsafe target, or oversized /
        non-UTF-8 file.
    """
    repo_root = _main_checkout(repo_path)
    data = _read_current(repo_root)
    if data is None:
        return {
            "repo_root": repo_root,
            "exists": False,
            "content": None,
            "sha256": None,
            "size": 0,
        }
    try:
        content = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RepoConfigError(
            _unusable_message(_config_paths(repo_root)[1], "not valid UTF-8"),
            code="unprocessable",
        ) from exc
    return {
        "repo_root": repo_root,
        "exists": True,
        "content": content,
        "sha256": hashlib.sha256(data).hexdigest(),
        "size": len(data),
    }


def write_repo_config(*, repo_path: str, content: str, if_match: str | None) -> dict[str, Any]:
    """Atomically write ``<main checkout>/.suite/worktree.toml``.

    :param repo_path: Any directory inside the repo.
    :param content: New TOML text (UTF-8, at most ``REPO_CONFIG_MAX_BYTES``).
    :param if_match: sha256 of the bytes being replaced, or ``None`` when the
        file must not exist yet.
    :returns: ``{repo_root, sha256, size}`` of the written file.
    :raises RepoConfigError: ``conflict`` on a stale ``if_match``, ``unprocessable``
        on oversized/invalid content, ``invalid`` for unsafe targets or non-repos.
    """
    try:
        data = content.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise RepoConfigError("content is not valid UTF-8", code="unprocessable") from exc
    if len(data) > REPO_CONFIG_MAX_BYTES:
        raise RepoConfigError(
            f"content exceeds {REPO_CONFIG_MAX_BYTES} bytes", code="unprocessable"
        )
    try:
        tomllib.loads(content)
    except tomllib.TOMLDecodeError as exc:
        raise RepoConfigError(f"invalid TOML: {exc}", code="unprocessable") from exc

    repo_root = _main_checkout(repo_path)
    suite_dir, config_file = _config_paths(repo_root)
    if _require_plain(suite_dir, want_dir=True) is None:
        with contextlib.suppress(FileExistsError):
            suite_dir.mkdir(mode=0o755)
    dir_fd = _open_suite_dir(suite_dir)
    try:
        # Serialise writers on this host across the if_match check and the rename.
        fcntl.flock(dir_fd, fcntl.LOCK_EX)
        existing = _read_config_at(dir_fd, config_file)
        if existing is not None:
            try:
                existing[0].decode("utf-8")
            except UnicodeDecodeError as exc:
                raise RepoConfigError(
                    _unusable_message(config_file, "not valid UTF-8"), code="unprocessable"
                ) from exc
        current_sha = hashlib.sha256(existing[0]).hexdigest() if existing is not None else None
        if if_match != current_sha:
            raise RepoConfigError(
                "config changed since it was read"
                if existing is not None
                else "config does not exist yet; send if_match=null",
                code="conflict",
                current_sha256=current_sha,
            )
        mode = existing[1] if existing is not None else 0o644
        tmp_name = f".{REPO_CONFIG_FILENAME}.{uuid.uuid4().hex}"
        fd = os.open(
            tmp_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=dir_fd,
        )
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fchmod(handle.fileno(), mode)
                os.fsync(handle.fileno())
            os.replace(tmp_name, REPO_CONFIG_FILENAME, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp_name, dir_fd=dir_fd)
            raise
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return {"repo_root": repo_root, "sha256": hashlib.sha256(data).hexdigest(), "size": len(data)}


_HOST_PORT_RE = re.compile(r"[^/@:\[\]]+(?::\d*)?|\[[0-9A-Fa-f:.]+\](?::\d*)?")


def normalize_remote_url(url: str) -> str | None:
    """Drop credentials, query and fragment, and lowercase the scheme and host of a git remote.

    :param url: ``remote.origin.url``, e.g. ``"https://user:tok@GitHub.com/a/b.git"``
        or ``"git@GitHub.com:a/b.git"``.
    :returns: e.g. ``"https://github.com/a/b.git"`` / ``"github.com:a/b.git"``; a
        local path is returned unchanged; ``None`` when the URL may still hold
        credentials after stripping (an ``@`` left in the path).
    """
    url = url.strip()
    if "://" in url:
        scheme, _, rest = url.partition("://")
        rest = re.split(r"[?#]", rest, maxsplit=1)[0]
        authority, slash, path = rest.partition("/")
        if "@" in path:
            # ``u:p/w@host/x``: a ``/`` in the userinfo splits it early. Strip it only when
            # the part before the ``/`` cannot be a host and one ``@`` marks the host.
            if "@" in authority or _HOST_PORT_RE.fullmatch(authority) or rest.count("@") != 1:
                return None
            authority, slash, path = rest.partition("@")[2].partition("/")
        host = authority.rpartition("@")[2].lower()
        return f"{scheme.lower()}://{host}{slash}{path}"
    # scp-like ``[user@]host:path``; a colon after a slash makes it a local path.
    head = url.partition("/")[0]
    if "@" in head and ":" in head.rpartition("@")[2]:
        url = url[len(head.rpartition("@")[0]) + 1 :]
    host_part, colon, path = url.partition(":")
    if colon and "/" not in host_part and host_part:
        if "@" in host_part or "@" in path:
            return None
        return f"{host_part.lower()}:{path}"
    return url


_NETWORK_SCHEMES = frozenset({"https", "http", "ssh", "git", "git+ssh", "ssh+git"})
_REPO_KEY_RE = re.compile(r"[a-z0-9._-]+(?:/[a-z0-9._~+-]+){2,}")
_REPO_KEY_MAX = 512


def remote_key(url: str | None) -> str | None:
    """Shared repository key (lowercase ``host/path``) of a git remote, so one repo has one key.

    :param url: ``remote.origin.url`` as configured; not :func:`normalize_remote_url` output,
        which recovers some credential forms that have no key.
    :returns: e.g. ``"github.com/a/b"`` for ``git@github.com:a/b.git`` and
        ``https://github.com/a/b``; ``None`` for a local path, a non-git scheme, or
        anything outside the key grammar (one path segment, ``..``, ``%``, spaces).
    """
    url = (url or "").strip()
    if "://" in url:
        scheme, _, rest = url.partition("://")
        if scheme.lower() not in _NETWORK_SCHEMES:
            return None
        authority, _, path = re.split(r"[?#]", rest, maxsplit=1)[0].partition("/")
        host = re.sub(r":\d*\Z", "", authority.rpartition("@")[2])
    else:
        # scp ``[user@]host:path``; a colon after the first slash makes it a local path.
        user_end = url.partition("/")[0].rfind("@") + 1
        host, _, path = url[user_end:].partition(":")
        if "/" in host or host.lower() == "local":
            return None
    # A one-letter host is a Windows drive; an ``@`` in the path may end credentials.
    if len(host) < 2 or "@" in path:
        return None
    path = re.sub(r"/{2,}", "/", path).strip("/")
    if path.lower().endswith(".git"):
        path = path[:-4].rstrip("/")
    key = f"{host}/{path}".lower()
    if len(key) > _REPO_KEY_MAX or not _REPO_KEY_RE.fullmatch(key) or key.endswith(".git"):
        return None
    return None if {".", ".."} & set(key.split("/")) else key


def read_repo_remote(*, repo_path: str) -> dict[str, Any]:
    """Read the repo's ``remote.origin.url``, without credentials.

    :param repo_path: Any directory inside the repo.
    :returns: ``{repo_root, remote_url, remote_key}``; ``remote_url`` is ``None``
        without an origin (or when it cannot be stripped safely), and ``remote_key``
        is the :func:`remote_key` of the configured URL.
    :raises RepoConfigError: On a non-repo path or bare repo.
    """
    repo_root = _main_checkout(repo_path)
    probe = _run_git(["config", "--get", "remote.origin.url"], cwd=repo_root)
    url = probe.stdout.strip() if probe.returncode == 0 else ""
    normalized = normalize_remote_url(url) if url else None
    return {"repo_root": repo_root, "remote_url": normalized, "remote_key": remote_key(url)}


_CLONE_SCHEMES = frozenset({"https", "ssh", "git+ssh"})
# Destinations being cloned into, so a failing call never removes another's files.
_CLONING: set[str] = set()
_CLONING_LOCK = threading.Lock()


def clone_url_error(url: str) -> str | None:
    """Why ``url`` may not be cloned, or ``None`` when it may.

    Only credential-free https, ssh, git+ssh and scp-form network URLs pass; local
    paths, ``file://``, transport helpers (``ext::``) and option-like values do not.
    The message never repeats the URL, which may hold a secret.
    """
    if url.startswith("-") or "::" in url or any(c <= " " or c == "\x7f" for c in url):
        return "url is not a network git URL"
    if "?" in url or "#" in url:
        return "url must not carry a query or fragment"
    if "://" in url:
        scheme, _, rest = url.partition("://")
        if scheme not in _CLONE_SCHEMES:
            return "url must use https, ssh or git+ssh"
        user, _, host = rest.partition("/")[0].rpartition("@")
        # An https username is often a token; an ssh username is only a login name.
        if user and (scheme == "https" or ":" in user):
            return "url must not carry credentials"
    else:
        head = url.partition("/")[0]
        user, _, host = head.rpartition("@")
        if "@" in head and ":" in user:
            return "url must not carry credentials"
    if user.startswith("-") or host.startswith("-") or remote_key(url) is None:
        return "url is not a network git URL"
    return None


def _clone_ssh_env() -> dict[str, str]:
    """Make the user's own ssh choice non-interactive.

    :returns: The ``GIT_SSH_COMMAND`` override, or nothing when ``GIT_SSH``
        (which cannot take arguments) picks the program.
    """
    command = os.environ.get("GIT_SSH_COMMAND")
    if not command:
        if os.environ.get("GIT_SSH"):
            return {}
        # Read from "/" so only the host's own config applies, not an enclosing repo's.
        configured = _run_git(["config", "--get", "core.sshCommand"], cwd="/", timeout=10)
        command = configured.stdout.strip() or "ssh"
    return {"GIT_SSH_COMMAND": f"{command} -o BatchMode=yes"}


def _run_clone(url: str, destination: str) -> int | None:
    """Run ``git clone`` with the host's own credentials.

    Output is discarded: it can name credentials and host paths.

    :returns: git's exit code, or ``None`` when it ran past the git timeout.
    """
    process = subprocess.Popen(
        [
            "git",
            "-c",
            "protocol.allow=never",
            "-c",
            "protocol.https.allow=always",
            "-c",
            "protocol.ssh.allow=always",
            "clone",
            "--",
            url,
            destination,
        ],
        cwd=os.path.dirname(destination),
        env={
            **os.environ,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_ALLOW_PROTOCOL": "https:ssh",
            **_clone_ssh_env(),
            "SSH_ASKPASS_REQUIRE": "never",
        },
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        # No controlling terminal for ssh to prompt on, and one group to kill.
        start_new_session=True,
    )
    try:
        return process.wait(timeout=_GIT_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return None
    finally:
        if process.poll() is None:
            _kill_process_group(process)
            process.wait()


def _remove_clone_leftovers(staging: Path) -> None:
    """Delete the temporary directory of a clone that did not reach its destination."""
    if staging.is_dir() and not staging.is_symlink():
        shutil.rmtree(staging)


def clone_repo(*, url: str, destination: str) -> dict[str, Any]:
    """Clone ``url`` into ``destination``, which must be absent or an empty directory.

    The destination must be under the home directory; a missing parent is created
    (one level only). The clone runs in a temporary sibling renamed into place.

    :param url: Credential-free network git URL.
    :param destination: Absolute host path for the checkout.
    :returns: ``{path, remote_url, remote_key}``.
    :raises RepoConfigError: ``invalid`` (URL), ``invalid_destination``,
        ``destination_not_allowed``, ``destination_not_empty`` or ``clone_failed``.
    """
    reason = clone_url_error(url)
    if reason is not None:
        raise RepoConfigError(reason)
    if not os.path.isabs(destination) or ".." in Path(destination).parts:
        raise RepoConfigError(
            "destination must be an absolute path without '..'", code="invalid_destination"
        )
    target = Path(os.path.normpath(destination))
    if target.is_symlink():
        raise RepoConfigError("destination must not be a symlink", code="invalid_destination")
    home = Path(os.path.realpath(Path.home()))
    if not Path(os.path.realpath(target.parent)).is_relative_to(home):
        raise RepoConfigError(
            "destination must be under the home directory", code="destination_not_allowed"
        )
    with _CLONING_LOCK:
        if str(target) in _CLONING:
            raise RepoConfigError(
                "a clone into this destination is already running", code="destination_not_empty"
            )
        _CLONING.add(str(target))
    try:
        _clone_into(url, target)
    except OSError as exc:
        raise RepoConfigError(
            f"destination cannot be used: {exc.strerror or 'I/O error'}",
            code="invalid_destination",
        ) from exc
    finally:
        with _CLONING_LOCK:
            _CLONING.discard(str(target))
    return {
        "path": str(target),
        "remote_url": normalize_remote_url(url),
        "remote_key": remote_key(url),
    }


def _clone_into(url: str, target: Path) -> None:
    """Clone into a temporary sibling of ``target``, then rename it into place."""
    not_empty = RepoConfigError(
        "destination exists and is not empty", code="destination_not_empty"
    )
    if os.path.lexists(target) and (not target.is_dir() or any(target.iterdir())):
        raise not_empty
    target.parent.mkdir(exist_ok=True)
    staging = target.parent / f".clone-{uuid.uuid4().hex}"
    staging.mkdir()
    try:
        returncode = _run_clone(url, str(staging))
        if returncode is None:
            raise RepoConfigError(
                f"git clone timed out after {_GIT_TIMEOUT_S:.0f}s", code="clone_failed"
            )
        if returncode != 0:
            raise RepoConfigError(
                f"git clone failed (exit {returncode}); check the URL and the host's "
                "git credentials",
                code="clone_failed",
            )
        try:
            # Replaces an empty directory only, so files added meanwhile survive.
            os.rename(staging, target)
        except OSError as exc:
            if exc.errno in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOTDIR):
                raise not_empty from exc
            raise
    finally:
        _remove_clone_leftovers(staging)


@dataclass
class RepoRequestOutcome:
    """Frame-ready outcome of one repo request.

    :param data: Result payload on success.
    :param error: Failure message, else ``None``.
    :param code: Failure class (``invalid``/``conflict``/``unprocessable``/
        ``invalid_destination``/``destination_not_allowed``/``destination_not_empty``/
        ``clone_failed``), else ``None``.
    :param current_sha256: Current digest accompanying a ``conflict``.
    """

    data: dict[str, Any] | None = None
    error: str | None = None
    code: str | None = None
    current_sha256: str | None = None


def run_repo_request(op: str, params: dict[str, Any]) -> RepoRequestOutcome:
    """Dispatch one ``host.repo_request`` operation.

    :param op: ``"branches"``, ``"repo_config_read"``, ``"repo_config_write"``,
        ``"repo_remote_read"``, ``"repo_native_hooks_read"`` or ``"repo_clone"``.
    :param params: Operation arguments (``path`` plus ``limit`` / ``content`` / ``if_match``
        / ``url``; ``path`` is the destination of a clone).
    :returns: The outcome; failures are captured, never raised.
    """
    path = params.get("path")
    if not isinstance(path, str) or not path:
        return RepoRequestOutcome(error="path is required", code="invalid")
    try:
        if op == "branches":
            limit = params.get("limit")
            limit = limit if isinstance(limit, int) else DEFAULT_BRANCH_LIMIT
            return RepoRequestOutcome(data=list_branches(repo_path=path, limit=limit))
        if op == "repo_config_read":
            return RepoRequestOutcome(data=read_repo_config(repo_path=path))
        if op == "repo_remote_read":
            return RepoRequestOutcome(data=read_repo_remote(repo_path=path))
        if op == "repo_clone":
            url = params.get("url")
            if not isinstance(url, str):
                return RepoRequestOutcome(error="url is required", code="invalid")
            return RepoRequestOutcome(data=clone_repo(url=url, destination=path))
        if op == "repo_native_hooks_read":
            from omnigent.host.repo_native_hooks import read_repo_native_hooks

            return RepoRequestOutcome(data=read_repo_native_hooks(repo_path=path))
        if op == "repo_config_write":
            content = params.get("content")
            if_match = params.get("if_match")
            if not isinstance(content, str) or not (if_match is None or isinstance(if_match, str)):
                return RepoRequestOutcome(
                    error="content and if_match are malformed", code="invalid"
                )
            return RepoRequestOutcome(
                data=write_repo_config(repo_path=path, content=content, if_match=if_match)
            )
    except RepoConfigError as exc:
        return RepoRequestOutcome(
            error=exc.message, code=exc.code, current_sha256=exc.current_sha256
        )
    except WorktreeError as exc:
        return RepoRequestOutcome(error=exc.message, code="invalid")
    except OSError as exc:
        return RepoRequestOutcome(
            error=f"repo config I/O failed: {exc.strerror or exc}", code="invalid"
        )
    except Exception:
        # An unexpected failure must still answer the waiting route, not go silent.
        _logger.exception("repo request %r failed", op)
        return RepoRequestOutcome(error=f"repo request {op!r} failed unexpectedly")
    return RepoRequestOutcome(error=f"unknown repo request op: {op}", code="invalid")
