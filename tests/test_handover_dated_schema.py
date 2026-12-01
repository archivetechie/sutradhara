"""The schema of dated backup-done folders: one start time and one relocation event.

A populated catalogue at the revision below is upgraded by the real Alembic
command line; the texts compared here are literals of this file, independent of
both the model and the migration's constants.
"""

from __future__ import annotations

import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql, sqlite

from sutradhara.catalog.models import Base
from sutradhara.catalog.session import create_all, make_engine

ROOT = Path(__file__).resolve().parents[1]
OLD_HEAD = "e8f0a2b4c6d9"
NEW_HEAD = "f9a1b3c5d7e0"
COLUMN = "receive_started_at"
RELOCATED = "handover_relocated"
OLD_CHECKS = {
    "ck_retention_event_action": "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'batch_invoked', 'batch_refused', 'grace_overridden', 'abandoned', 'correction_recorded', 'offsite_confirmed', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')",
    "ck_retention_event_subject": "(subject_type = 'intake' AND intake_id IS NOT NULL AND intake_id = subject_id AND action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', 'correction_recorded', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')) OR (subject_type = 'media' AND intake_id IS NULL AND action IN ('offsite_confirmed', 'correction_recorded')) OR (subject_type = 'batch' AND intake_id IS NULL AND action IN ('batch_invoked', 'batch_refused', 'grace_overridden')) OR (subject_type = 'receipt' AND intake_id IS NULL AND action = 'correction_recorded')",
}
NEW_CHECKS = {
    "ck_retention_event_action": "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'batch_invoked', 'batch_refused', 'grace_overridden', 'abandoned', 'correction_recorded', 'offsite_confirmed', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted', 'handover_relocated')",
    "ck_retention_event_subject": "(subject_type = 'intake' AND intake_id IS NOT NULL AND intake_id = subject_id AND action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', 'correction_recorded', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted', 'handover_relocated')) OR (subject_type = 'media' AND intake_id IS NULL AND action IN ('offsite_confirmed', 'correction_recorded')) OR (subject_type = 'batch' AND intake_id IS NULL AND action IN ('batch_invoked', 'batch_refused', 'grace_overridden')) OR (subject_type = 'receipt' AND intake_id IS NULL AND action = 'correction_recorded')",
}
ONCE = "action IN ('release_attempted', 'cloud_blob_deleted', 'released', 'purge_attempted', 'staging_tombstoned', 'staging_deleted', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')"
INDEX = "uq_retention_event_action_operation_once"
DIAGNOSTIC = "cannot downgrade dated hand-over folders: data uses the new contract"
TABLES = ("intake", "logical_asset", "ingest_item", "artifactclass_policy", "retention_event")


def _alembic(db: Path, command: str, revision: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(ROOT / "alembic.ini"), command, revision],
        cwd=ROOT,
        env={**os.environ, "SUTRADHARA_DB_URL": f"sqlite:///{db}"},
        text=True,
        capture_output=True,
        timeout=60,
    )


def _upgrade(db: Path, revision: str = NEW_HEAD) -> None:
    result = _alembic(db, "upgrade", revision)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.fixture(scope="module")
def historical(tmp_path_factory: pytest.TempPathFactory) -> Path:
    db = tmp_path_factory.mktemp("dated-historical") / "base.db"
    _upgrade(db, OLD_HEAD)
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (OLD_HEAD,)
    return db


def _event(
    conn: sqlite3.Connection,
    action: str,
    event_id: int,
    *,
    subject: str = "intake",
    operation: str | None = None,
    intake_id: str = "delivery",
) -> None:
    conn.execute(
        "INSERT INTO retention_event (event_id, intake_id, subject_type, subject_id, action, operation_id, actor, at, detail) VALUES (?, ?, ?, ?, ?, ?, 'operator', '2026-12-01', '{}')",
        (
            event_id,
            intake_id if subject == "intake" else None,
            subject,
            intake_id if subject == "intake" else f"{subject}-subject",
            action,
            str(event_id) if operation is None else operation,
        ),
    )


def _seed(db: Path) -> None:
    """Two deliveries, one handed over flat, with events of every subject type."""
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute(
            "INSERT INTO artifactclass_policy (artifactclass, ruleset, expect, target_bytes, max_age_seconds, restore_preference, min_copies, min_impl_families, staging_config, hdcache_config, updated_at, handover_team_root, handover_name_rule) VALUES ('seg-original', 'keep-all', 'messy', 1000, 3600, '[]', 1, 1, '{}', '{}', '2026-12-01', '/team', 'label-or-id')"
        )
        for intake_id, state in (("delivery", "handed_over"), ("20261201-ops-pending", "held")):
            conn.execute(
                "INSERT INTO intake (intake_id, operator, source_kind, artifactclass, status, created_at, updated_at, retention_state, handover_team_root, skipped_count) VALUES (?, 'operator', 'card', 'seg-original', 'registered', '2026-12-01 06:00:00.000000', '2026-12-01 06:00:00.000000', ?, '/team', 0)",
                (intake_id, state),
            )
        conn.execute(
            "INSERT INTO logical_asset (content_sha256, size_bytes, first_seen_at, validity) VALUES (?, 7, '2026-12-01', 'ok')",
            (b"x" * 32,),
        )
        conn.execute(
            "INSERT INTO ingest_item (id, intake_id, logical_asset_hash, as_received_path, virtual_path, size_bytes, artifactclass, metadata, created_at) VALUES (101, 'delivery', ?, 'clip.mov', 'clip.mov', 7, 'seg-original', '{}', '2026-12-01')",
            (b"x" * 32,),
        )
        _event(conn, "handover_attempted", 201, operation="handover:delivery")
        _event(conn, "staging_handed_over", 202, operation="handover:delivery")
        _event(conn, "staging_purge_held", 203, intake_id="20261201-ops-pending")
        _event(conn, "offsite_confirmed", 204, subject="media")
        _event(conn, "batch_invoked", 205, subject="batch")
        _event(conn, "correction_recorded", 206, subject="receipt")


def _rows(db: Path) -> dict[str, tuple[tuple[str, ...], tuple[tuple[object, ...], ...]]]:
    """Every row of the seeded tables under the column names the database has now."""
    with sqlite3.connect(db) as conn:
        found = {}
        for table in TABLES:
            columns = tuple(row[1] for row in conn.execute(f"PRAGMA table_info({table})"))
            found[table] = (
                columns,
                tuple(conn.execute(f"SELECT {', '.join(columns)} FROM {table} ORDER BY rowid")),
            )
        return found


def _snapshot(db: Path) -> tuple[object, ...]:
    with sqlite3.connect(db) as conn:
        schema = tuple(
            conn.execute(
                "SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
            )
        )
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        rows = tuple(
            (table, tuple(conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')))
            for table in tables
        )
    return schema, rows


def _database_checks(db: Path) -> dict[str, str]:
    engine = sa.create_engine(f"sqlite:///{db}")
    try:
        return {
            check["name"]: check["sqltext"]
            for check in sa.inspect(engine).get_check_constraints("retention_event")
        }
    finally:
        engine.dispose()


def _once_predicate(db: Path) -> str:
    with sqlite3.connect(db) as conn:
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name=?", (INDEX,)).fetchone()[0]
    return str(sql.split(" WHERE ")[1])


def _contract(db: Path) -> None:
    engine = sa.create_engine(f"sqlite:///{db}")
    try:
        column = {c["name"]: c for c in sa.inspect(engine).get_columns("intake")}[COLUMN]
    finally:
        engine.dispose()
    assert str(column["type"]) == "DATETIME"
    assert column["nullable"] is True
    assert column["default"] is None
    mapped = Base.metadata.tables["intake"].c[COLUMN]
    assert isinstance(mapped.type, sa.DateTime)
    assert mapped.type.timezone is True
    assert mapped.nullable is True
    assert mapped.default is None
    assert mapped.server_default is None
    assert mapped.onupdate is None
    actual = _database_checks(db)
    mapped_checks = {
        c.name: str(c.sqltext)
        for c in Base.metadata.tables["retention_event"].constraints
        if isinstance(c, sa.CheckConstraint)
    }
    for name, sql in NEW_CHECKS.items():
        assert actual[name] == sql
        assert mapped_checks[name] == sql
    assert _once_predicate(db) == ONCE
    index = next(i for i in Base.metadata.tables["retention_event"].indexes if i.name == INDEX)
    assert index.unique
    assert [c.name for c in index.columns] == ["action", "operation_id"]
    for dialect in (sqlite.dialect(), postgresql.dialect()):
        where = index.dialect_options[dialect.name]["where"]
        compiled = str(
            where.compile(dialect=dialect, compile_kwargs={"literal_binds": True})
        ).replace("retention_event.", "")
        assert compiled == ONCE


@pytest.fixture(params=["metadata", "migration"])
def database(request: pytest.FixtureRequest, tmp_path: Path, historical: Path) -> Path:
    db = tmp_path / "contract.db"
    if request.param == "metadata":
        engine = make_engine(f"sqlite:///{db}")
        create_all(engine)
        engine.dispose()
        _seed(db)
    else:
        shutil.copyfile(historical, db)
        _seed(db)
        _upgrade(db)
    return db


def test_upgrade_keeps_every_row(tmp_path: Path, historical: Path) -> None:
    db = tmp_path / "populated.db"
    shutil.copyfile(historical, db)
    _seed(db)
    before = _rows(db)
    assert COLUMN not in before["intake"][0]
    assert _database_checks(db) == {**_database_checks(db), **OLD_CHECKS}
    with sqlite3.connect(db) as conn:
        unrelated = dict(
            conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='index' AND name != ?", (INDEX,)
            )
        )
        intake_page = conn.execute(
            "SELECT rootpage FROM sqlite_master WHERE name='intake'"
        ).fetchone()
    _upgrade(db)
    after = _rows(db)
    for table, (columns, rows) in before.items():
        with sqlite3.connect(db) as conn:
            kept = tuple(conn.execute(f"SELECT {', '.join(columns)} FROM {table} ORDER BY rowid"))
        assert kept == rows, f"{table} lost or changed a row"
        assert len(after[table][1]) == len(rows)
    assert after["intake"][0] == (*before["intake"][0], COLUMN), "the column is added last"
    with sqlite3.connect(db) as conn:
        assert conn.execute(f"SELECT {COLUMN} FROM intake").fetchall() == [(None,), (None,)]
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (NEW_HEAD,)
        assert (
            conn.execute("SELECT rootpage FROM sqlite_master WHERE name='intake'").fetchone()
            == intake_page
        ), "the intake table was rebuilt"
        assert (
            dict(
                conn.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type='index' AND name != ?",
                    (INDEX,),
                )
            )
            == unrelated
        )
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()
    _contract(db)


def test_contract_on_both_routes(database: Path) -> None:
    _contract(database)


def test_column_takes_a_time_and_null(database: Path) -> None:
    with sqlite3.connect(database) as conn:
        assert conn.execute(
            f"SELECT {COLUMN} FROM intake WHERE intake_id='delivery'"
        ).fetchone() == (None,)
        conn.execute(
            f"UPDATE intake SET {COLUMN}='2026-12-01 06:00:00.000000' WHERE intake_id='delivery'"
        )
        conn.execute(f"UPDATE intake SET {COLUMN}=NULL WHERE intake_id='delivery'")
        # An insert that names no start stores none: the column has no default.
        conn.execute(
            "INSERT INTO intake (intake_id, operator, source_kind, artifactclass, status, created_at, updated_at) VALUES ('new', 'op', 'card', 'seg-original', 'registered', '2026-12-01', '2026-12-01')"
        )
        assert conn.execute(f"SELECT {COLUMN} FROM intake WHERE intake_id='new'").fetchone() == (
            None,
        )


def test_relocation_accepted_for_an_intake_outside_the_once_index(database: Path) -> None:
    with sqlite3.connect(database) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        _event(conn, RELOCATED, 301, operation="handover-relocate:delivery:one")
        # Not in the once-index: the same action and operation id may be recorded again.
        _event(conn, RELOCATED, 302, operation="handover-relocate:delivery:one")
        assert conn.execute(
            "SELECT count(*) FROM retention_event WHERE action=?", (RELOCATED,)
        ).fetchone() == (2,)
        # The index still holds the actions it held: a second completion is refused.
        with pytest.raises(sqlite3.IntegrityError):
            _event(conn, "staging_handed_over", 303, operation="handover:delivery")


@pytest.mark.parametrize("subject", ["media", "batch", "receipt"])
def test_relocation_refused_for_another_subject(database: Path, subject: str) -> None:
    with sqlite3.connect(database) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            _event(conn, RELOCATED, 301, subject=subject)
        with pytest.raises(sqlite3.IntegrityError):
            # An intake subject whose intake is not its subject id.
            conn.execute(
                "INSERT INTO retention_event (event_id, intake_id, subject_type, subject_id, action, operation_id, actor, at, detail) VALUES (302, 'delivery', 'intake', 'another', ?, 'op', 'operator', '2026-12-01', '{}')",
                (RELOCATED,),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE retention_event SET action='invented' WHERE event_id=201")


@pytest.mark.parametrize("case", ["clean", "start", "relocated"])
def test_downgrade_guard_and_clean_round_trip(tmp_path: Path, historical: Path, case: str) -> None:
    db = tmp_path / "downgrade.db"
    shutil.copyfile(historical, db)
    _seed(db)
    base_rows = _rows(db)
    _upgrade(db)
    with sqlite3.connect(db) as conn:
        if case == "start":
            conn.execute(
                f"UPDATE intake SET {COLUMN}='2026-12-01 06:00:00.000000' WHERE intake_id='delivery'"
            )
        elif case == "relocated":
            _event(conn, RELOCATED, 301)
    before = _snapshot(db)
    result = _alembic(db, "downgrade", OLD_HEAD)
    if case != "clean":
        assert result.returncode != 0, "the downgrade accepted data of the new contract"
        assert result.stderr.splitlines()[-1] == f"RuntimeError: {DIAGNOSTIC}"
        assert _snapshot(db) == before, "a refused downgrade changed the schema or a row"
        return
    assert result.returncode == 0, result.stderr
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (OLD_HEAD,)
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()
    assert _rows(db) == base_rows, "a row did not round-trip"
    checks = _database_checks(db)
    for name, sql in OLD_CHECKS.items():
        assert checks[name] == sql
    assert _once_predicate(db) == ONCE
    with sqlite3.connect(db) as conn, pytest.raises(sqlite3.IntegrityError):
        _event(conn, RELOCATED, 301)
    _upgrade(db)
    _contract(db)
    assert {table: rows for table, (_, rows) in _rows(db).items()} == {
        table: tuple((*row, None) if table == "intake" else row for row in rows)
        for table, (_, rows) in base_rows.items()
    }
