"""ROUTE-C binds read-back receipts and commit sessions, preserving schema history."""

from __future__ import annotations

import importlib.util
import os
import shutil
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

from sutradhara.catalog.session import session_scope
from sutradhara.grpc import servicer as servicer_module
from sutradhara.grpc import store
from sutradhara.grpc.servicer import IntakeServicer
from tests.test_grpc_readback import make_rig as make_rig
from tests.test_pre_archive_handover_schema import (
    _adopt_seed,
    _alembic,
    _snapshot,
    _upgrade,
)

OLD = "u2r157_mvp_restore"
NEW = "f9b1c3d5e7a0"
DIAGNOSTIC = "cannot downgrade receive readback origin: fixity_origin=receive_readback is in use"


def test_t1_bound_receipt(make_rig):
    """The receipt records the identity of the renamed file and this server run."""
    rig = make_rig()
    rig.upload("nested/clip.mov", b"verified bytes")
    named = os.lstat(rig.intake_dir / "data/nested/clip.mov")
    line = rig.ledger()[0]
    assert line["ino"] == named.st_ino
    assert line["mtime_ns"] == named.st_mtime_ns
    assert line["server_session"] == rig.service.server_session
    assert len(line["server_session"]) == 32
    assert line["readback_sha256"] == line["server_sha256"]


@pytest.mark.parametrize("earlier", [False, True], ids=["first-upload", "earlier-receipt"])
def test_t2_post_rename_identity_refusal(make_rig, monkeypatch, caplog, earlier):
    """Refusing the new name never receipts or removes it, including on re-upload."""
    rig = make_rig()
    relpath, payload = "clip.mov", b"replacement bytes"
    if earlier:
        rig.upload(relpath, b"original bytes")
        original_inode = (rig.intake_dir / "data" / relpath).stat().st_ino
    before = rig.ledger_lines()
    destination = rig.intake_dir / "data" / relpath
    real_lstat = os.lstat

    def changed_number(path, *args, **kwargs):
        value = real_lstat(path, *args, **kwargs)
        if Path(path) == destination:
            return SimpleNamespace(
                st_mode=value.st_mode,
                st_dev=value.st_dev,
                st_ino=value.st_ino + 1,
                st_size=value.st_size,
                st_mtime_ns=value.st_mtime_ns,
            )
        return value

    with monkeypatch.context() as patch:
        patch.setattr(servicer_module.os, "lstat", changed_number)
        rig.upload(relpath, payload)
    assert rig.ledger_lines() == before, "identity refusal must not append a line"
    assert destination.read_bytes() == payload, "the renamed file must remain"
    assert rig.intake_id in caplog.text
    assert relpath in caplog.text
    if earlier:
        assert destination.stat().st_ino != original_inode
        assert rig.listed() == [relpath]
    else:
        response = rig.commit({relpath: payload})
        assert list(response.reupload_relpaths) == [relpath]


def test_t3_commit_session_transaction_and_replay(make_rig, monkeypatch):
    """A failed commit rolls back the id; a replay by another instance preserves it."""
    rig = make_rig()
    files = {"clip.mov": b"video"}
    rig.upload("clip.mov", files["clip.mov"])
    assert rig.row().commit_session is None

    def fail(*args, **kwargs):
        raise RuntimeError("digest transaction failed")

    with monkeypatch.context() as patch:
        patch.setattr(store, "set_committed_digest", fail)
        with pytest.raises(RuntimeError, match="digest transaction failed"):
            rig.commit(files)
    assert rig.row().commit_session is None
    assert rig.row().state == "streaming"
    assert rig.commit(files).status == "verifying"
    first = rig.row().commit_session
    assert first == rig.service.server_session
    second = IntakeServicer(rig.service.config)
    assert second.server_session != first
    assert rig.commit(files, service=second).status == "verifying"
    assert rig.row().commit_session == first
    with pytest.raises(KeyError), session_scope(rig.engine) as session:
        store.set_commit_session(session, "absent", second.server_session)


def _migration():
    path = (
        Path(__file__).resolve().parents[1]
        / "alembic/versions/f9b1c3d5e7a0_receive_readback_origin.py"
    )
    spec = importlib.util.spec_from_file_location("readback_migration", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def historical(tmp_path_factory):
    db = tmp_path_factory.mktemp("readback-schema") / "old.db"
    _upgrade(db, OLD)
    _adopt_seed(db)
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE intake SET fixity_origin='landed_read' WHERE intake_id='delivery'")
        for name, state, digest in [
            ("delivery", "committed", "a" * 64),
            ("unfinished", "streaming", None),
        ]:
            conn.execute(
                "INSERT INTO grpc_intake (intake_id, operator, device_id, state, manifest_digest, idempotency_key, source_plan_digest, artifactclass, source_kind, landing_root, created_at, updated_at, committed_file_count, readback_file_count) VALUES (?, 'op', 'device', ?, ?, ?, 'plan', 'seg-original', 'card', '/landing', '2026-12-01', '2026-12-01', 1, 1)",
                (name, state, digest, name),
            )
    return db


def _direct(db, direction, *, initially_on=True, listener=None):
    """Exercise the migration on one connection and verify its transaction cleanup."""
    engine = sa.create_engine(f"sqlite:///{db}")
    statements = []
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql(
                "PRAGMA foreign_keys=ON" if initially_on else "PRAGMA foreign_keys=OFF"
            )
            conn.commit()
            sa.event.listen(
                conn,
                "before_cursor_execute",
                lambda c, cur, sql, p, ctx, many: statements.append(sql),
            )
            if listener is not None:
                sa.event.listen(conn, "after_cursor_execute", listener)
            try:
                with Operations.context(MigrationContext.configure(conn)):
                    getattr(_migration(), direction)()
            finally:
                assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == int(initially_on)
                assert conn.exec_driver_sql("PRAGMA foreign_key_check").fetchall() == []
                assert not conn.connection.driver_connection.in_transaction
    finally:
        engine.dispose()
    return statements


def _rows(db, columns=None):
    """Snapshot every table, retaining old columns across additive schema changes."""
    with sqlite3.connect(db) as conn:
        if columns is None:
            tables = [
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name != 'alembic_version'"
                )
            ]
            columns = {t: [r[1] for r in conn.execute(f'PRAGMA table_info("{t}")')] for t in tables}
        return columns, {
            t: list(conn.execute(f'SELECT {", ".join(names)} FROM "{t}" ORDER BY rowid'))
            for t, names in columns.items()
        }


def _assert_shape(db, *, new):
    engine = sa.create_engine(f"sqlite:///{db}")
    try:
        inspector = sa.inspect(engine)
        checks = {c["name"]: c["sqltext"] for c in inspector.get_check_constraints("intake")}
        origins = (
            "'landed_read', 'legacy_unknown', 'receive_readback'"
            if new
            else "'landed_read', 'legacy_unknown'"
        )
        assert checks["ck_intake_fixity_origin"] == f"fixity_origin IN ({origins})"
        columns = {c["name"]: c for c in inspector.get_columns("grpc_intake")}
        if new:
            assert str(columns["commit_session"]["type"]) == "VARCHAR(32)"
            assert columns["commit_session"]["nullable"] is True
            assert columns["commit_session"]["default"] is None
        else:
            assert "commit_session" not in columns
    finally:
        engine.dispose()


@pytest.mark.parametrize("initially_on", [True, False], ids=["fk-on", "fk-off"])
def test_t4_migration_preserves_rows_and_children(tmp_path, historical, initially_on):
    db = tmp_path / "graph.db"
    shutil.copyfile(historical, db)
    columns, before = _rows(db)
    statements = _direct(db, "upgrade", initially_on=initially_on)
    assert statements.index("BEGIN IMMEDIATE") < statements.index("COMMIT")
    assert _rows(db, columns)[1] == before
    _assert_shape(db, new=True)
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT commit_session FROM grpc_intake").fetchall() == [
            (None,),
            (None,),
        ]
        for value in ("landed_read", "legacy_unknown", "receive_readback"):
            conn.execute("UPDATE intake SET fixity_origin=? WHERE intake_id='delivery'", (value,))
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE intake SET fixity_origin='forged'")
        conn.execute("UPDATE intake SET fixity_origin='landed_read' WHERE intake_id='delivery'")
        conn.execute("UPDATE grpc_intake SET commit_session=?", ("b" * 32,))
    _direct(db, "downgrade", initially_on=initially_on)
    _assert_shape(db, new=False)
    assert _rows(db, columns)[1] == before


def test_t4_downgrade_refuses_used_origin(tmp_path, historical):
    db = tmp_path / "refuse.db"
    shutil.copyfile(historical, db)
    _upgrade(db, NEW)
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE intake SET fixity_origin='receive_readback'")
    before = _snapshot(db)
    result = _alembic(db, "downgrade", OLD)
    assert DIAGNOSTIC in result.stderr
    assert result.returncode != 0
    assert _snapshot(db) == before


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_t4_already_applied_signature_commits(tmp_path, historical, direction):
    db = tmp_path / "applied.db"
    shutil.copyfile(historical, db)
    if direction == "upgrade":
        _direct(db, "upgrade")
    before = _snapshot(db)
    statements = _direct(db, direction)
    assert statements.index("COMMIT") < statements.index("PRAGMA foreign_keys=ON")
    assert not any(sql.startswith(("CREATE ", "ALTER ", "DROP ")) for sql in statements)
    assert _snapshot(db) == before


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
@pytest.mark.parametrize(
    "shape",
    [
        "column-only",
        "check-only",
        "session-type",
        "session-null",
        "session-default",
        "source-type",
        "source-null",
        "source-default",
        "source-check",
        "origin-type",
        "origin-null",
        "origin-default",
        "origin-check",
    ],
)
def test_t4_mixed_signature_refuses(tmp_path, historical, direction, shape):
    db = tmp_path / "mixed.db"
    shutil.copyfile(historical, db)
    _direct(db, "upgrade")
    table = "grpc_intake" if shape.startswith("session-") or shape == "check-only" else "intake"
    with sqlite3.connect(db) as conn:
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name=?", (table,)).fetchone()[0]
        changes = {
            "column-only": ("'legacy_unknown', 'receive_readback'", "'legacy_unknown'"),
            "check-only": (", commit_session VARCHAR(32)", ""),
            "session-type": ("commit_session VARCHAR(32)", "commit_session VARCHAR(31)"),
            "session-null": ("commit_session VARCHAR(32)", "commit_session VARCHAR(32) NOT NULL"),
            "session-default": (
                "commit_session VARCHAR(32)",
                "commit_session VARCHAR(32) DEFAULT 'x'",
            ),
            "source-type": ("source_kind VARCHAR(32)", "source_kind VARCHAR(31)"),
            "source-null": ("source_kind VARCHAR(32) NOT NULL", "source_kind VARCHAR(32)"),
            "source-default": ("source_kind VARCHAR(32)", "source_kind VARCHAR(32) DEFAULT 'card'"),
            "source-check": ("'other', 'share'", "'other'"),
            "origin-type": ("fixity_origin VARCHAR(32)", "fixity_origin VARCHAR(31)"),
            "origin-null": (
                "fixity_origin VARCHAR(32) DEFAULT 'legacy_unknown' NOT NULL",
                "fixity_origin VARCHAR(32) DEFAULT 'legacy_unknown'",
            ),
            "origin-default": ("DEFAULT 'legacy_unknown'", "DEFAULT 'landed_read'"),
            "origin-check": ("'legacy_unknown', 'receive_readback'", "'legacy_unknown', 'forged'"),
        }
        old, new = changes[shape]
        assert old in sql
        sql = sql.replace(old, new)
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute("BEGIN IMMEDIATE")
        cols = [
            r[1]
            for r in conn.execute(f"PRAGMA table_info({table})")
            if not (shape == "check-only" and r[1] == "commit_session")
        ]
        if shape == "session-null":
            conn.execute("UPDATE grpc_intake SET commit_session='x'")
        # SQLite ALTER ADD may leave the original table name quoted or bare.
        prefix = sql[: sql.index("(")]
        conn.execute(sql.replace(prefix, 'CREATE TABLE "mixed_table" ', 1))
        conn.execute(
            f'INSERT INTO mixed_table ({", ".join(cols)}) SELECT {", ".join(cols)} FROM "{table}"'
        )
        conn.execute(f'DROP TABLE "{table}"')
        conn.execute(f'ALTER TABLE mixed_table RENAME TO "{table}"')
    before = _snapshot(db)
    with pytest.raises(RuntimeError, match="mixed or unknown schema signature"):
        _direct(db, direction)
    assert _snapshot(db) == before


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_t4_non_sqlite_refuses_before_sql(monkeypatch, direction):
    module = _migration()
    calls = []
    bind = SimpleNamespace(
        dialect=SimpleNamespace(name="postgresql"), exec_driver_sql=lambda sql: calls.append(sql)
    )
    monkeypatch.setattr(module.op, "get_bind", lambda: bind)
    with pytest.raises(RuntimeError, match="requires SQLite"):
        getattr(module, direction)()
    assert calls == []


@pytest.mark.parametrize("initially_on", [True, False])
@pytest.mark.parametrize(
    "boundary", ["PRAGMA foreign_keys=OFF", "BEGIN IMMEDIATE", "grpc-column", "COMMIT"]
)
def test_t4_transaction_cleanup(tmp_path, historical, initially_on, boundary):
    db = tmp_path / "cleanup.db"
    shutil.copyfile(historical, db)
    before = _snapshot(db)
    injected = RuntimeError("injected migration failure")
    seen = []

    def interrupt(conn, cursor, sql, p, ctx, many):
        seen.append(sql)
        if sql == boundary or (
            boundary == "grpc-column"
            and sql.startswith("ALTER TABLE grpc_intake ADD COLUMN commit_session")
        ):
            raise injected

    with pytest.raises(RuntimeError) as caught:
        _direct(db, "upgrade", initially_on=initially_on, listener=interrupt)
    assert caught.value is injected
    if boundary != "COMMIT":
        assert _snapshot(db) == before
    else:
        assert "ROLLBACK" not in seen
        _assert_shape(db, new=True)
        # The DDL is complete while the revision stamp is still old. A real
        # Alembic replay must take the already-applied arm and finish the stamp.
        _upgrade(db, NEW)
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (NEW,)
