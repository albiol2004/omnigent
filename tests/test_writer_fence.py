import fcntl
import os
import sqlite3
import subprocess
import sys

import click
import pytest
from click.testing import CliRunner

from omnigent.db import writer_fence


@pytest.fixture
def paths(tmp_path, monkeypatch):
    monkeypatch.setenv("OMNIGENT_LOCK_DIR", str(tmp_path / "locks"))
    db = tmp_path / "data" / "chat.db"
    db.parent.mkdir()
    db.touch()
    return db, tmp_path / "locks"


def test_exclusive_owner_switch_and_release(paths):
    # Catches concurrent writers and switches that do not exclude startup.
    db, locks = paths
    held = writer_fence.acquire(db)
    stat = db.stat()
    owner = locks / f"omg-{stat.st_dev}-{stat.st_ino}.owner"
    switch = locks / f"omg-{stat.st_dev}-{stat.st_ino}.switch"
    assert owner.exists() and switch.exists()
    with pytest.raises(RuntimeError, match="another broker owns") as error:
        writer_fence.acquire(db)
    assert str(error.value) == f"another broker owns {owner}; not starting"
    fd = os.open(switch, os.O_RDWR)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    with pytest.raises(RuntimeError) as error:
        writer_fence.acquire(db)
    assert (
        str(error.value)
        == f"switch in progress: {switch} is held by another process; not starting"
    )
    os.close(fd)
    held.close()
    writer_fence.acquire(db).close()


def test_aliases_and_replacement(paths, monkeypatch, caplog):
    # Catches alias bypass and connections opened after a database swap.
    from omnigent.db.utils import _create_engine

    db, _ = paths
    symlink = db.parent / "symlink.db"
    symlink.symlink_to(db)
    hardlink = db.parent / "hardlink.db"
    os.link(db, hardlink)
    held = writer_fence.acquire(db)
    for alias in (symlink, hardlink):
        with pytest.raises(RuntimeError, match="another broker owns"):
            writer_fence.acquire(alias)
    monkeypatch.setattr(writer_fence, "_holders", [held])
    engine = _create_engine(f"sqlite:///{db}")
    db.unlink()
    db.touch()
    with pytest.raises(RuntimeError, match="changed under the running broker"):
        held.verify_identity()
    monkeypatch.setattr(
        writer_fence.os, "_exit", lambda code: (_ for _ in ()).throw(SystemExit(code))
    )
    with pytest.raises(SystemExit):
        engine.connect()
    assert "changed under the running broker" in caplog.text
    engine.dispose()
    held.close()


def test_lock_directory_is_outside_database_directory(paths, monkeypatch):
    # Catches locks lost during a directory replacement.
    db, locks = paths
    monkeypatch.setenv("OMNIGENT_LOCK_DIR", str(db.parent / "locks"))
    with pytest.raises(RuntimeError, match="inside"):
        writer_fence.acquire(db)
    monkeypatch.setenv("OMNIGENT_LOCK_DIR", str(locks))
    writer_fence.acquire(db).close()
    assert locks.is_dir()


def test_upgrade_refuses_existing_owner(paths):
    # Catches maintenance migrations racing the broker.
    from omnigent.cli import debug_db_upgrade

    db, _ = paths
    held = writer_fence.acquire(db)
    result = CliRunner().invoke(debug_db_upgrade, [f"sqlite:///{db}"])
    assert result.exit_code != 0
    assert "another broker owns" in str(result.exception) or "another broker owns" in result.output
    held.close()


def test_resume_lookup_never_initializes_database(paths, monkeypatch):
    # Catches a read-only resume triggering migrations or creating tables.
    from omnigent import chat, resume_dispatch

    db, _ = paths
    db.chmod(0o400)
    monkeypatch.setattr(chat, "_omnigent_persistent_dir", lambda: db.parent)
    with pytest.raises(click.ClickException):
        resume_dispatch._read_wrapper_label_local(conv_id="00000000-0000-0000-0000-000000000001")
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall() == []


def test_server_writes_atomic_rollback_marker(paths, monkeypatch):
    # Catches broker starts that leave stale rollback version metadata.
    from omnigent import update_check

    db, locks = paths
    monkeypatch.setattr(update_check, "_read_package_checkout_sha", lambda: None)
    monkeypatch.setattr(update_check, "_read_build_info", lambda: (1.0, "abc123"))
    monkeypatch.setattr(writer_fence, "_holders", [])
    fence = writer_fence.hold_for_process(f"sqlite:///{db}", write_marker=True)
    assert fence is not None
    stat = db.stat()
    marker = locks / f"omg-{stat.st_dev}-{stat.st_ino}.rs-rollback"
    assert marker.read_text() == "rs-rollback-2 abc123\n"
    assert marker.stat().st_mode & 0o777 == 0o600
    fence.close()


def test_switch_token_allows_only_matching_handoff(paths, monkeypatch):
    # Catches unauthorized switch bypass.
    db, locks = paths
    initial = writer_fence.acquire(db)
    initial.close()
    stat = db.stat()
    switch = locks / f"omg-{stat.st_dev}-{stat.st_ino}.switch"
    fd = os.open(switch, os.O_RDWR)
    try:
        os.write(fd, b" handoff-token\n")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        token = "wrong-token"
        with pytest.raises(RuntimeError, match="switch in progress"):
            writer_fence.acquire(db, token=token)
        token = "handoff-token"
        fence = writer_fence.acquire(db, token=token)
        token = "handoff-token"
        with pytest.raises(RuntimeError, match="another broker owns"):
            writer_fence.acquire(db, token=token)
        fence.close()
    finally:
        os.close(fd)


def test_factory_rejects_an_existing_owner(paths):
    from omnigent.db.utils import _create_engine

    db, _ = paths
    held = writer_fence.acquire(db)
    try:
        with pytest.raises(RuntimeError, match="another broker owns"):
            _create_engine(f"sqlite:///{db}")
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "from omnigent.db.utils import _create_engine; "
                "import sys; _create_engine(sys.argv[1])",
                f"sqlite:///{db}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode != 0
        assert "another broker owns" in result.stderr
    finally:
        held.close()


def test_migration_retry_rejects_an_existing_owner(paths):
    # Catches migration retry opening a writer without acquiring the fence.
    from omnigent.db.utils import run_migrations_with_retry

    db, _ = paths
    held = writer_fence.acquire(db)
    try:
        with pytest.raises(RuntimeError, match="another broker owns"):
            run_migrations_with_retry(f"sqlite:///{db}")
    finally:
        held.close()


def test_alias_engine_checks_its_own_path(paths, monkeypatch):
    from omnigent.db.utils import _create_engine

    db, _ = paths
    alias = db.parent / "alias.db"
    os.link(db, alias)
    monkeypatch.setattr(writer_fence, "_holders", [])
    primary = _create_engine(f"sqlite:///{db}")
    secondary = _create_engine(f"sqlite:///{alias}")
    alias.unlink()
    alias.touch()
    monkeypatch.setattr(
        writer_fence.os, "_exit", lambda code: (_ for _ in ()).throw(SystemExit(code))
    )
    with pytest.raises(SystemExit):
        secondary.connect()
    primary.dispose()
    secondary.dispose()
    writer_fence._holders[0].close()


def test_deleted_database_is_not_recreated_before_connect(paths, monkeypatch):
    from omnigent.db.utils import _create_engine

    db, _ = paths
    monkeypatch.setattr(writer_fence, "_holders", [])
    engine = _create_engine(f"sqlite:///{db}")
    db.unlink()
    monkeypatch.setattr(
        writer_fence.os, "_exit", lambda code: (_ for _ in ()).throw(SystemExit(code))
    )
    with pytest.raises(SystemExit):
        engine.connect()
    assert not db.exists()
    engine.dispose()
    writer_fence._holders[0].close()


def test_default_lock_directory_ignores_xdg_and_empty_override(paths, monkeypatch, tmp_path):
    db, _ = paths
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv("OMNIGENT_LOCK_DIR")
    assert writer_fence._lock_dir(db) == home / ".local/state/omnigent/locks"
    monkeypatch.setenv("OMNIGENT_LOCK_DIR", "")
    assert writer_fence._lock_dir(db) == home / ".local/state/omnigent/locks"


def test_forbidden_lock_directory_is_not_created(paths, monkeypatch):
    db, _ = paths
    forbidden = db.parent / "missing" / "locks"
    monkeypatch.setenv("OMNIGENT_LOCK_DIR", str(forbidden))
    with pytest.raises(RuntimeError, match="inside"):
        writer_fence.acquire(db)
    assert not forbidden.parent.exists()


def test_sqlite_file_uri_is_fenced_but_memory_uri_is_not(paths, monkeypatch):
    from omnigent.db.utils import _create_engine

    db, _ = paths
    monkeypatch.setattr(writer_fence, "_holders", [])
    engine = _create_engine(f"sqlite:///file:{db}?uri=true")
    assert writer_fence._holders[0].path == db
    with engine.connect() as conn:
        assert conn.exec_driver_sql("select 1").scalar() == 1
    assert writer_fence.sqlite_path("sqlite:///file:memdb?mode=memory&uri=true") is None
    engine.dispose()
    writer_fence._holders[0].close()


def test_token_is_available_for_second_database(paths, monkeypatch):
    first, locks = paths
    second = first.parent / "second.db"
    second.touch()
    initial = writer_fence.acquire(second)
    initial.close()
    stat = second.stat()
    switch = os.open(locks / f"omg-{stat.st_dev}-{stat.st_ino}.switch", os.O_RDWR)
    monkeypatch.setattr(writer_fence, "_holders", [])
    try:
        os.write(switch, b"token")
        fcntl.flock(switch, fcntl.LOCK_EX | fcntl.LOCK_NB)
        one = writer_fence.hold_for_process(f"sqlite:///{first}", token="token")
        two = writer_fence.hold_for_process(f"sqlite:///{second}", token="token")
        assert one and two
        one.close()
        two.close()
    finally:
        os.close(switch)


def test_resume_finds_legacy_text_uuid(paths, monkeypatch):
    from omnigent import chat, resume_dispatch
    from omnigent.db.db_models import current_workspace_id

    db, _ = paths
    conversation_id = "00000000-0000-0000-0000-000000000001"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE conversations (workspace_id INTEGER, id TEXT)")
        conn.execute(
            "CREATE TABLE conversation_labels (workspace_id INTEGER, "
            "conversation_id TEXT, key TEXT, value TEXT)"
        )
        conn.execute(
            "INSERT INTO conversations VALUES (?, ?)", (current_workspace_id(), conversation_id)
        )
        conn.execute(
            "INSERT INTO conversation_labels VALUES (?, ?, ?, ?)",
            (
                current_workspace_id(),
                conversation_id,
                resume_dispatch._WRAPPER_LABEL_KEY,
                "legacy",
            ),
        )
    monkeypatch.setattr(chat, "_omnigent_persistent_dir", lambda: db.parent)
    assert resume_dispatch._read_wrapper_label_local(conv_id=conversation_id) == "legacy"


def _git_repo(path):
    path.mkdir(parents=True)
    git = ["git", "-C", str(path), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", path.name], check=True)
    return subprocess.run(
        [*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()


def _write_marker_text(paths, monkeypatch):
    db, locks = paths
    monkeypatch.setattr(writer_fence, "_holders", [])
    fence = writer_fence.hold_for_process(f"sqlite:///{db}", write_marker=True)
    assert fence is not None
    stat = db.stat()
    text = (locks / f"omg-{stat.st_dev}-{stat.st_ino}.rs-rollback").read_text()
    fence.close()
    return text


def test_rollback_marker_uses_package_repo_not_cwd_repo(paths, monkeypatch, tmp_path):
    # Catches a marker recording the HEAD of whatever repo the process cwd is in.
    from omnigent import update_check

    cwd_head = _git_repo(tmp_path / "other")
    package_head = _git_repo(tmp_path / "checkout")
    package_dir = tmp_path / "checkout" / "omnigent"
    package_dir.mkdir()
    monkeypatch.chdir(tmp_path / "other")
    real = update_check._read_package_checkout_sha
    monkeypatch.setattr(update_check, "_read_package_checkout_sha", lambda: real(package_dir))
    monkeypatch.setattr(update_check, "_read_build_info", lambda: (1.0, "stale"))

    text = _write_marker_text(paths, monkeypatch)

    assert text == f"rs-rollback-2 {package_head}\n"
    assert cwd_head != package_head


def test_rollback_marker_unknown_without_any_source(paths, monkeypatch):
    # Catches an empty or cwd-derived sha when no build info exists.
    from omnigent import update_check

    monkeypatch.setattr(update_check, "_read_package_checkout_sha", lambda: None)
    monkeypatch.setattr(update_check, "_read_build_info", lambda: None)
    monkeypatch.setattr(update_check, "_read_installed_wheel_info", lambda: None)

    assert _write_marker_text(paths, monkeypatch) == "rs-rollback-2 unknown\n"


def test_package_checkout_sha_ignores_enclosing_repo(tmp_path):
    # Catches a non-checkout package dir (e.g. site-packages) inside an unrelated repo.
    from omnigent import update_check

    _git_repo(tmp_path / "enclosing")
    package_dir = tmp_path / "enclosing" / "venv" / "omnigent"
    package_dir.mkdir(parents=True)

    assert update_check._read_package_checkout_sha(package_dir) is None
