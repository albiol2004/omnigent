"""Extended tests for database utilities (omnigent/db/utils.py).

Covers public utilities NOT already tested in test_utils.py:
- normalize_database_url
- engine caching (get_or_create_engine returns same engine for same URI)
- make_managed_session_maker (commit/rollback semantics)
- ID generators (generate_file_id, generate_conversation_id, generate_task_id,
  generate_item_id for all types)
- FTS helpers (ensure_fts_table, insert_fts, delete_fts_by_conversation)
- Timestamp helpers (now_epoch, now_epoch_us, utc_day)
- clear_engine_cache
"""

from __future__ import annotations

import re
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event, text

from omnigent.db.db_models import SqlUser
from omnigent.db.query_context import current_query_name, query_name_scope
from omnigent.db.utils import (
    _ITEM_TYPES,
    backfill_trigram_fts_batch,
    clear_engine_cache,
    delete_fts_by_conversation,
    ensure_fts_table,
    generate_conversation_id,
    generate_file_id,
    generate_item_id,
    generate_task_id,
    get_or_create_engine,
    insert_fts,
    make_managed_session_maker,
    make_named_managed_session_maker,
    normalize_database_url,
    now_epoch,
    now_epoch_us,
    trigram_backfill_pending,
    trigram_index_ready,
    utc_day,
)

# ── normalize_database_url ────────────────────────────


class TestNormalizeDatabaseUrl:
    def test_postgres_prefix(self) -> None:
        url = "postgres://user:pass@host/db"
        assert normalize_database_url(url) == "postgresql+psycopg://user:pass@host/db"

    def test_postgresql_prefix(self) -> None:
        url = "postgresql://user:pass@host/db"
        assert normalize_database_url(url) == "postgresql+psycopg://user:pass@host/db"

    def test_cockroachdb_prefix(self) -> None:
        url = "cockroachdb://user:pass@host/db"
        assert normalize_database_url(url) == "cockroachdb+psycopg://user:pass@host/db"

    def test_cockroachdb_psycopg_passthrough(self) -> None:
        url = "cockroachdb+psycopg://user:pass@host/db"
        assert normalize_database_url(url) == url

    def test_sqlite_passthrough(self) -> None:
        url = "sqlite:///path/to/db.sqlite"
        assert normalize_database_url(url) == url

    def test_already_psycopg_passthrough(self) -> None:
        url = "postgresql+psycopg://user:pass@host/db"
        assert normalize_database_url(url) == url

    def test_empty_string(self) -> None:
        assert normalize_database_url("") == ""

    def test_mysql_passthrough(self) -> None:
        url = "mysql://user:pass@host/db"
        assert normalize_database_url(url) == url


# ── Engine caching ────────────────────────────────────


class TestEngineCaching:
    @pytest.fixture(autouse=True)
    def _clean_cache(self) -> Iterator[None]:
        clear_engine_cache()
        yield
        clear_engine_cache()

    def test_same_uri_returns_same_engine(self, tmp_path: Path) -> None:
        db_path = tmp_path / "cache_test.db"
        uri = f"sqlite:///{db_path}"
        e1 = get_or_create_engine(uri)
        e2 = get_or_create_engine(uri)
        assert e1 is e2

    def test_different_uri_returns_different_engine(self, tmp_path: Path) -> None:
        uri1 = f"sqlite:///{tmp_path / 'a.db'}"
        uri2 = f"sqlite:///{tmp_path / 'b.db'}"
        e1 = get_or_create_engine(uri1)
        e2 = get_or_create_engine(uri2)
        assert e1 is not e2

    def test_clear_engine_cache_removes_engines(self, tmp_path: Path) -> None:
        uri = f"sqlite:///{tmp_path / 'clear.db'}"
        e1 = get_or_create_engine(uri)
        clear_engine_cache()
        e2 = get_or_create_engine(uri)
        assert e1 is not e2


# ── make_managed_session_maker ────────────────────────


class TestManagedSessionMaker:
    def test_auto_commit_on_success(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        managed = make_managed_session_maker(engine)

        with managed() as session:
            session.add(SqlUser(id="commit_test", is_admin=False))

        # Data should be visible in a new session
        with managed() as session:
            loaded = session.get(SqlUser, (0, "commit_test"))
            assert loaded is not None

    def test_auto_rollback_on_exception(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        managed = make_managed_session_maker(engine)

        with pytest.raises(ValueError):
            with managed() as session:
                session.add(SqlUser(id="rollback_test", is_admin=False))
                raise ValueError("simulated error")

        # Data should NOT be visible
        with managed() as session:
            loaded = session.get(SqlUser, (0, "rollback_test"))
            assert loaded is None

    def test_sqlite_foreign_keys_enabled(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        if engine.dialect.name != "sqlite":
            pytest.skip("PRAGMA foreign_keys is SQLite-only")
        managed = make_managed_session_maker(engine)

        with managed() as session:
            result = session.execute(text("PRAGMA foreign_keys")).scalar()
            assert result == 1

    def test_immediate_mode(self, db_uri: str) -> None:
        """immediate=True should not raise and still commit."""
        engine = get_or_create_engine(db_uri)
        managed = make_managed_session_maker(engine, immediate=True)

        with managed() as session:
            session.add(SqlUser(id="immediate_test", is_admin=False))

        with managed() as session:
            loaded = session.get(SqlUser, (0, "immediate_test"))
            assert loaded is not None

    def test_named_session_covers_implicit_flush_and_commit(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        managed = make_named_managed_session_maker(
            engine,
            query_name_prefix="omnigent.test_store",
        )
        observed_names: list[str | None] = []

        def capture_name(
            _connection: object,
            _cursor: object,
            statement: str,
            _parameters: object,
            _context: object,
            _executemany: bool,
        ) -> None:
            if statement.lstrip().upper().startswith("INSERT"):
                observed_names.append(current_query_name())

        event.listen(engine, "before_cursor_execute", capture_name)
        try:
            with managed("insert_user") as session:
                session.add(SqlUser(id="named_session_test", is_admin=False))
        finally:
            event.remove(engine, "before_cursor_execute", capture_name)

        assert observed_names == ["omnigent.test_store.insert_user"]
        assert current_query_name() is None

    def test_nested_query_name_overrides_and_restores_session_name(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        managed = make_named_managed_session_maker(
            engine,
            query_name_prefix="omnigent.test_store",
        )

        with managed("outer_operation") as session:
            assert current_query_name() == "omnigent.test_store.outer_operation"
            with query_name_scope("omnigent.test_store.inner_query"):
                session.execute(text("SELECT 1"))
                assert current_query_name() == "omnigent.test_store.inner_query"
            assert current_query_name() == "omnigent.test_store.outer_operation"

        assert current_query_name() is None

    def test_named_session_rejects_empty_names(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        with pytest.raises(ValueError, match="query_name_prefix must not be empty"):
            make_named_managed_session_maker(engine, query_name_prefix=" ")

        managed = make_named_managed_session_maker(
            engine,
            query_name_prefix="omnigent.test_store",
        )
        with pytest.raises(ValueError, match="query_name must not be empty"):
            with managed(" "):
                raise AssertionError("empty query name entered its session")


# ── ID generators ─────────────────────────────────────


class TestIdGenerators:
    def test_generate_file_id_format(self) -> None:
        fid = generate_file_id()
        assert re.fullmatch(r"[0-9a-f]{32}", fid)

    def test_generate_conversation_id_format(self) -> None:
        cid = generate_conversation_id()
        assert re.fullmatch(r"[0-9a-f]{32}", cid)

    def test_generate_task_id_format(self) -> None:
        # response ids stay prefixed: the column is a polymorphic harness token,
        # not a bare uuid, so it is not narrowed to Uuid16.
        tid = generate_task_id()
        assert re.fullmatch(r"resp_[0-9a-f]{32}", tid)

    def test_generate_item_id_all_types(self) -> None:
        for item_type in _ITEM_TYPES:
            item_id = generate_item_id(item_type)
            assert re.fullmatch(r"[0-9a-f]{32}", item_id), f"{item_type} -> {item_id}"

    def test_generate_item_id_unknown_type_raises(self) -> None:
        with pytest.raises(ValueError, match="unknown item type"):
            generate_item_id("nonexistent_type")

    def test_ids_are_unique(self) -> None:
        ids = {generate_file_id() for _ in range(100)}
        assert len(ids) == 100


# ── FTS helpers ───────────────────────────────────────


class TestFtsHelpers:
    def test_ensure_fts_table_idempotent(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        # Should not raise when called twice
        ensure_fts_table(engine)
        ensure_fts_table(engine)

    def test_insert_and_search_fts(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        if engine.dialect.name != "sqlite":
            pytest.skip("FTS5 virtual table is SQLite-only; no-op on other backends")
        ensure_fts_table(engine)
        managed = make_managed_session_maker(engine)

        with managed() as session:
            insert_fts(
                session,
                "9980c8a9248139f14f4165e5d53088aa",
                "8e32600337d08f59ad381caf96a90659",
                "hello world",
            )
            insert_fts(
                session,
                "0fd4e86b2daa009cd9929641dbd7dab6",
                "8e32600337d08f59ad381caf96a90659",
                "goodbye world",
            )

        with managed() as session:
            rows = session.execute(
                text(
                    "SELECT item_id FROM conversation_items_fts "
                    "WHERE conversation_items_fts MATCH 'hello'"
                )
            ).fetchall()
            assert len(rows) == 1
            assert rows[0][0] == "9980c8a9248139f14f4165e5d53088aa"

    def test_delete_fts_by_conversation(self, db_uri: str) -> None:
        engine = get_or_create_engine(db_uri)
        if engine.dialect.name != "sqlite":
            pytest.skip("FTS5 virtual table is SQLite-only; no-op on other backends")
        ensure_fts_table(engine)
        managed = make_managed_session_maker(engine)

        with managed() as session:
            insert_fts(
                session,
                "83cd574b729d39c61cf72d568188531a",
                "553a265445caf1cdb034abe0b449485d",
                "searchable text",
            )
            insert_fts(
                session,
                "0917d69fc9d16f420210e37ed3ef5f31",
                "aacdf565fffe01a05b5f40d6c4ac83d7",
                "also searchable",
            )
            # A stale sidecar row (an older binary reused this rowid) claims the
            # bystander's FTS row for the deleted conversation; it must survive.
            session.execute(
                text(
                    "UPDATE conversation_items_fts_rowids "
                    "SET conversation_id = '553a265445caf1cdb034abe0b449485d' "
                    "WHERE fts_rowid = (SELECT rowid FROM conversation_items_fts "
                    "WHERE item_id = '0917d69fc9d16f420210e37ed3ef5f31')"
                )
            )

        fts_statements: list[tuple[str, Any]] = []

        def capture(_conn, _cursor, statement, parameters, _context, _many) -> None:
            if statement.startswith("DELETE FROM conversation_items_fts "):
                fts_statements.append((statement, parameters))

        event.listen(engine, "before_cursor_execute", capture)
        try:
            with managed() as session:
                delete_fts_by_conversation(session, "553a265445caf1cdb034abe0b449485d")
        finally:
            event.remove(engine, "before_cursor_execute", capture)

        # FTS5 reports every access as "SCAN ... VIRTUAL TABLE INDEX n:<idxStr>";
        # an empty idxStr means no rowid/MATCH constraint, i.e. a full-table scan.
        assert len(fts_statements) == 1
        statement, parameters = fts_statements[0]
        with engine.connect() as conn:
            plan = conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {statement}", parameters).fetchall()
        fts_steps = [row[3] for row in plan if "conversation_items_fts VIRTUAL TABLE" in row[3]]
        assert fts_steps
        assert all(not re.search(r"INDEX \d+:$", step) for step in fts_steps), plan

        with managed() as session:
            deleted = session.execute(
                text(
                    "SELECT item_id FROM conversation_items_fts"
                    " WHERE conversation_id = '553a265445caf1cdb034abe0b449485d'"
                )
            ).fetchall()
            assert len(deleted) == 0

            kept = session.execute(
                text(
                    "SELECT item_id FROM conversation_items_fts "
                    "WHERE conversation_id = 'aacdf565fffe01a05b5f40d6c4ac83d7'"
                )
            ).fetchall()
            assert len(kept) == 1

    def test_ensure_fts_table_indexes_rows_written_before_the_rowid_table(
        self, db_uri: str
    ) -> None:
        """Catches an upgrade that skips the backfill: deleted text would stay searchable."""
        engine = get_or_create_engine(db_uri)
        if engine.dialect.name != "sqlite":
            pytest.skip("FTS5 virtual table is SQLite-only; no-op on other backends")
        ensure_fts_table(engine)
        with engine.begin() as conn:  # a database indexed before the rowid table existed
            conn.execute(text("DROP TABLE conversation_items_fts_rowids"))
            conn.execute(
                text(
                    "INSERT INTO conversation_items_fts (item_id, conversation_id, search_text) "
                    "VALUES ('a1', 'c1', 'old text'), ('a2', 'c2', 'old text')"
                )
            )
        ensure_fts_table(engine)
        managed = make_managed_session_maker(engine)
        with managed() as session:
            delete_fts_by_conversation(session, "c1")
        with engine.connect() as conn:
            remaining = conn.execute(
                text("SELECT item_id FROM conversation_items_fts WHERE search_text MATCH 'old'")
            ).fetchall()
        assert [row[0] for row in remaining] == ["a2"]

    def test_trigram_backfill_is_batched_resumable_and_gates_search(
        self, db_uri: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """
        An upgraded database backfills the trigram index in small batches.

        Catches a backfill that runs inline over a large table (startup stall),
        loses its place after a restart, or reports ready before the last batch
        (partial index silently dropping search hits).
        """
        engine = get_or_create_engine(db_uri)
        if engine.dialect.name != "sqlite":
            pytest.skip("FTS5 virtual table is SQLite-only; no-op on other backends")
        ensure_fts_table(engine)
        with engine.begin() as conn:  # a database indexed before the trigram table existed
            conn.execute(text("DROP TABLE conversation_items_fts_trigram"))
            conn.execute(text("DROP TABLE conversation_items_fts_trigram_state"))
            conn.execute(
                text(
                    "INSERT INTO conversation_items_fts (item_id, conversation_id, search_text) "
                    "VALUES ('a1', 'c1', 'alpha one'), ('a2', 'c1', 'beta two'), "
                    "('a3', 'c2', 'gamma three')"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO conversation_items_fts_rowids (fts_rowid, conversation_id) "
                    "SELECT rowid, conversation_id FROM conversation_items_fts"
                )
            )
        # Large databases are handed to a background thread, never run inline.
        started: list[Any] = []

        class _RecordingThread:
            def __init__(self, *, target: Any, args: Any, name: str, daemon: bool) -> None:
                started.append((target, args))

            def start(self) -> None:
                pass

        monkeypatch.setattr("omnigent.db.utils.TRIGRAM_INLINE_BACKFILL_MAX_ROWID", 0)
        monkeypatch.setattr("omnigent.db.utils.threading.Thread", _RecordingThread)
        ensure_fts_table(engine)
        assert len(started) == 1
        assert trigram_backfill_pending(engine)

        def ready() -> bool:
            with make_managed_session_maker(engine)() as session:
                return trigram_index_ready(session)

        assert not ready()
        assert backfill_trigram_fts_batch(engine, batch_rows=2) is True  # 2 of 3 rows
        assert not ready()
        # A writer lands mid-backfill; it must be indexed without a rowid clash.
        with make_managed_session_maker(engine)() as session:
            insert_fts(session, "a4", "c3", "delta four")
        assert backfill_trigram_fts_batch(engine, batch_rows=2) is False
        assert ready() and not trigram_backfill_pending(engine)
        for word, expected in [("lph", 1), ("delta", 1), ("a t", 2), ("zzz", 0)]:
            with engine.connect() as conn:
                count = conn.execute(
                    text(
                        "SELECT count(*) FROM conversation_items_fts_trigram "
                        "WHERE conversation_items_fts_trigram MATCH :q"
                    ),
                    {"q": f'"{word}"'},
                ).scalar_one()
            assert count == expected, word


# ── Timestamp helpers ─────────────────────────────────


class TestTimestampHelpers:
    def test_now_epoch_is_close_to_time(self) -> None:
        before = int(time.time())
        result = now_epoch()
        after = int(time.time())
        assert before <= result <= after

    def test_now_epoch_us_is_microseconds(self) -> None:
        result = now_epoch_us()
        # Should be roughly time.time() * 1_000_000
        expected = int(time.time() * 1_000_000)
        assert abs(result - expected) < 1_000_000  # within 1 second

    def test_now_epoch_us_is_monotonically_increasing(self) -> None:
        """Two consecutive calls should produce non-decreasing values."""
        a = now_epoch_us()
        b = now_epoch_us()
        assert b >= a

    def test_utc_day_known_value(self) -> None:
        # 2026-06-16 00:00:00 UTC = 1781568000
        assert utc_day(1781568000) == "2026-06-16"

    def test_utc_day_midnight_boundary(self) -> None:
        # 1 second before midnight vs midnight
        day_before = utc_day(1781568000 - 1)
        day_at = utc_day(1781568000)
        assert day_before == "2026-06-15"
        assert day_at == "2026-06-16"

    def test_utc_day_format(self) -> None:
        result = utc_day(now_epoch())
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", result)
