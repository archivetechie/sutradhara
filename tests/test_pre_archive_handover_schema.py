"""Contract parity and evidence preservation for the pre-archive handover schema."""

from __future__ import annotations

import importlib.util
import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects import postgresql, sqlite

from sutradhara.catalog.models import Base
from sutradhara.catalog.session import create_all, make_engine
from sutradhara.catalog.types import RetentionState

ROOT = Path(__file__).resolve().parents[1]
OLD_HEAD = "b5d7f9a1c3e6"
NEW_HEAD = "c6d8e0f2a4b7"
STATES = ("handed_over", "handover_unresolved")
ACTIONS = (
    "handover_attempted",
    "staging_handed_over",
    "handover_unresolved",
    "handover_resolved",
    "skipped_entries_accepted",
)
COLUMNS = {
    "intake": {"skipped_count": "INTEGER", "handover_team_root": "TEXT"},
    "artifactclass_policy": {
        "handover_team_root": "VARCHAR(2048)",
        "handover_name_rule": "VARCHAR(32)",
    },
}
# Literal contract texts, independent of both metadata and migration constants.
CHECKS = {
    "intake": {
        "ck_intake_retention_state": "retention_state IN ('held', 'released', 'tombstoned', 'abandoned', 'purged', 'handed_over', 'handover_unresolved')",
        "ck_intake_skipped_count": "skipped_count >= 0",
    },
    "artifactclass_policy": {
        "ck_artifactclass_policy_handover_pair": "(handover_team_root IS NULL AND handover_name_rule IS NULL) OR (handover_team_root IS NOT NULL AND handover_name_rule IS NOT NULL)",
        "ck_artifactclass_policy_handover_name": "handover_name_rule IS NULL OR handover_name_rule = 'label-or-id'",
    },
    "retention_event": {
        "ck_retention_event_action": "action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'batch_invoked', 'batch_refused', 'grace_overridden', 'abandoned', 'correction_recorded', 'offsite_confirmed', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')",
        "ck_retention_event_subject": "(subject_type = 'intake' AND intake_id IS NOT NULL AND intake_id = subject_id AND action IN ('released', 'cloud_blob_deleted', 'staging_deleted', 'release_attempted', 'purge_attempted', 'staging_tombstoned', 'staging_purge_held', 'abandoned', 'correction_recorded', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')) OR (subject_type = 'media' AND intake_id IS NULL AND action IN ('offsite_confirmed', 'correction_recorded')) OR (subject_type = 'batch' AND intake_id IS NULL AND action IN ('batch_invoked', 'batch_refused', 'grace_overridden')) OR (subject_type = 'receipt' AND intake_id IS NULL AND action = 'correction_recorded')",
    },
}
# The model follows the head: C0's text plus 'handover_relocated' in both
# intake-action lists (HANDOVER-DATED-1). A database at C0's revision keeps C0's.
_RELOCATED = ("'skipped_entries_accepted')", "'skipped_entries_accepted', 'handover_relocated')")
HEAD_CHECKS = {
    **CHECKS,
    "retention_event": {
        name: sql.replace(*_RELOCATED) for name, sql in CHECKS["retention_event"].items()
    },
}
assert all(
    sql.count("'handover_relocated'") == 1 for sql in HEAD_CHECKS["retention_event"].values()
)
ONCE = "action IN ('release_attempted', 'cloud_blob_deleted', 'released', 'purge_attempted', 'staging_tombstoned', 'staging_deleted', 'handover_attempted', 'staging_handed_over', 'handover_unresolved', 'handover_resolved', 'skipped_entries_accepted')"
INDEX = "uq_retention_event_action_operation_once"
DIAGNOSTIC = "cannot downgrade pre-archive handover: data uses the new contract"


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
    db = tmp_path_factory.mktemp("historical") / "base.db"
    pilot = os.environ.get("PAB_C0_PILOT")
    if pilot is None:
        _upgrade(db, OLD_HEAD)
    else:
        shutil.copyfile(pilot, db)
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (OLD_HEAD,)
    return db


def _seed(db: Path, *, receipt: bool = False) -> None:
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute(
            "INSERT INTO intake (intake_id, operator, source_kind, artifactclass, status, created_at, updated_at) VALUES ('delivery', 'operator', 'card', 'seg-original', 'registered', '2026-11-24', '2026-11-24')"
        )
        conn.execute(
            "INSERT INTO logical_asset (content_sha256, size_bytes, first_seen_at, validity) VALUES (?, 7, '2026-11-24', 'ok')",
            (b"x" * 32,),
        )
        conn.execute(
            "INSERT INTO ingest_item (id, intake_id, logical_asset_hash, as_received_path, virtual_path, size_bytes, artifactclass, metadata, created_at) VALUES (101, 'delivery', ?, 'clip.mov', 'clip.mov', 7, 'seg-original', '{}', '2026-11-24')",
            (b"x" * 32,),
        )
        conn.execute(
            "INSERT INTO artifactclass_policy (artifactclass, ruleset, expect, target_bytes, max_age_seconds, restore_preference, min_copies, min_impl_families, staging_config, hdcache_config, updated_at) VALUES ('seg-original', 'keep-all', 'messy', 1000, 3600, '[]', 1, 1, '{}', '{}', '2026-11-24')"
        )
        _event(conn, "correction_recorded", 201, receipt=receipt)


def _event(
    conn: sqlite3.Connection,
    action: str,
    event_id: int,
    *,
    operation: str | None = None,
    receipt: bool = False,
) -> None:
    conn.execute(
        "INSERT INTO retention_event (event_id, intake_id, subject_type, subject_id, action, operation_id, actor, at, detail) VALUES (?, ?, ?, ?, ?, ?, 'operator', '2026-11-24', '{}')",
        (
            event_id,
            None if receipt else "delivery",
            "receipt" if receipt else "intake",
            "old-receipt" if receipt else "delivery",
            action,
            str(event_id) if operation is None else operation,
        ),
    )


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


def _contract(db: Path, *, at_head: bool = False) -> None:
    """``at_head``: the database was made from the model, not migrated to C0's revision."""
    engine = sa.create_engine(f"sqlite:///{db}")
    try:
        inspector = sa.inspect(engine)
        for table, columns in COLUMNS.items():
            actual = {column["name"]: column for column in inspector.get_columns(table)}
            assert columns.keys() <= actual.keys(), f"missing {table} columns"
            for name, kind in columns.items():
                assert str(actual[name]["type"]) == kind
                assert actual[name]["nullable"] is True
                assert actual[name]["default"] is None
                mapped = Base.metadata.tables[table].c[name]
                assert mapped.nullable is True
                assert str(mapped.type) == kind
                assert mapped.default is None
                assert mapped.server_default is None
        for table, expected in CHECKS.items():
            actual_checks = {
                c["name"]: c["sqltext"] for c in inspector.get_check_constraints(table)
            }
            mapped_checks = {
                c.name: str(c.sqltext)
                for c in Base.metadata.tables[table].constraints
                if isinstance(c, sa.CheckConstraint)
            }
            for name, sql in expected.items():
                head_sql = HEAD_CHECKS[table][name]
                assert actual_checks[name] == (head_sql if at_head else sql)
                assert mapped_checks[name] == head_sql
        with sqlite3.connect(db) as conn:
            sql = conn.execute("SELECT sql FROM sqlite_master WHERE name=?", (INDEX,)).fetchone()[0]
            assert sql.split(" WHERE ")[1] == ONCE
        index = next(i for i in Base.metadata.tables["retention_event"].indexes if i.name == INDEX)
        assert index.unique
        assert [c.name for c in index.columns] == ["action", "operation_id"]
        for dialect in (sqlite.dialect(), postgresql.dialect()):
            where = index.dialect_options[dialect.name]["where"]
            actual_sql = str(
                where.compile(dialect=dialect, compile_kwargs={"literal_binds": True})
            ).replace("retention_event.", "")
            assert actual_sql == ONCE
    finally:
        engine.dispose()


@pytest.fixture(params=["metadata", "migration"])
def database(request: pytest.FixtureRequest, tmp_path: Path, historical: Path) -> Path:
    db = tmp_path / "contract.db"
    if request.param == "metadata":
        engine = make_engine(f"sqlite:///{db}")
        create_all(engine)
        engine.dispose()
        # Metadata inspection must reach the nullable/default assertions even
        # when a mutant would reject an old-column row during fixture seeding.
        if request.node.originalname != "test_contract_metadata":
            _seed(db)
    else:
        shutil.copyfile(historical, db)
        _seed(db)
        _upgrade(db)
    return db


def test_upgrade_populated_base(tmp_path: Path, historical: Path) -> None:
    db = tmp_path / "populated.db"
    shutil.copyfile(historical, db)
    _seed(db)
    with sqlite3.connect(db) as conn:
        before = {
            table: (
                tuple(r[1] for r in conn.execute(f"PRAGMA table_info({table})")),
                tuple(conn.execute(f"SELECT * FROM {table}")),
            )
            for table in ("intake", "ingest_item", "artifactclass_policy", "retention_event")
        }
        unrelated = {
            name: sql
            for name, sql in conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='index' AND name != ?", (INDEX,)
            )
        }
    _upgrade(db)
    with sqlite3.connect(db) as conn:
        assert {"skipped_count", "handover_team_root"} <= {
            row[1] for row in conn.execute("PRAGMA table_info(intake)")
        }
        for table, (columns, rows) in before.items():
            assert tuple(conn.execute(f"SELECT {', '.join(columns)} FROM {table}")) == rows
        assert conn.execute("SELECT skipped_count, handover_team_root FROM intake").fetchone() == (
            None,
            None,
        )
        assert conn.execute(
            "SELECT handover_team_root, handover_name_rule FROM artifactclass_policy"
        ).fetchone() == (None, None)
        assert {
            name: sql
            for name, sql in conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='index' AND name != ?", (INDEX,)
            )
        } == unrelated
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()
        for state in STATES:
            conn.execute("UPDATE intake SET retention_state=?", (state,))
        for number, action in enumerate(ACTIONS, 300):
            _event(conn, action, number)
    _contract(db)


def test_upgrade_fk_on_entry_preserves_ids(tmp_path: Path, historical: Path) -> None:
    db = tmp_path / "fk.db"
    shutil.copyfile(historical, db)
    _seed(db, receipt=True)
    spec = importlib.util.spec_from_file_location(
        "handover_migration", ROOT / "alembic/versions/c6d8e0f2a4b7_pre_archive_handover.py"
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    engine = sa.create_engine(f"sqlite:///{db}")
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("PRAGMA foreign_keys=ON")
            assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
            conn.commit()
            ctx = MigrationContext.configure(conn)
            with Operations.context(ctx):
                module.upgrade()
            assert conn.exec_driver_sql("SELECT intake_id FROM intake").fetchall() == [
                ("delivery",)
            ]
            assert conn.exec_driver_sql("SELECT id FROM ingest_item").fetchall() == [(101,)]
            assert conn.exec_driver_sql("SELECT event_id FROM retention_event").fetchall() == [
                (201,)
            ]
            assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
            assert conn.exec_driver_sql("PRAGMA foreign_key_check").fetchall() == []
    finally:
        engine.dispose()


def test_contract_metadata(database: Path, request: pytest.FixtureRequest) -> None:
    _contract(database, at_head=request.node.callspec.params["database"] == "metadata")


def test_retention_state_enum() -> None:
    assert RetentionState.HANDED_OVER.value == "handed_over"
    assert RetentionState.HANDOVER_UNRESOLVED.value == "handover_unresolved"


@pytest.mark.parametrize(
    "value", [*(f"state:{s}" for s in STATES), *(f"action:{a}" for a in ACTIONS)]
)
def test_new_state_action_acceptance(database: Path, value: str) -> None:
    kind, value = value.split(":")
    with sqlite3.connect(database) as conn:
        if kind == "state":
            # Use INSERT, with only old columns, for the independent base proof.
            conn.execute(
                "INSERT INTO intake (intake_id, operator, source_kind, artifactclass, status, created_at, updated_at, retention_state) VALUES ('new', 'op', 'card', 'seg-original', 'registered', '2026-11-24', '2026-11-24', ?)",
                (value,),
            )
        else:
            _event(conn, value, 302)


@pytest.mark.parametrize(
    "case",
    [
        "state",
        "count",
        "pair-root",
        "pair-name",
        "name",
        "subject",
        "action",
        "supersession",
        "values",
        *ACTIONS,
    ],
)
def test_contract_constraints(database: Path, case: str) -> None:
    with sqlite3.connect(database) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        if case == "values":
            for count in (None, 0, 4):
                conn.execute(
                    "UPDATE intake SET skipped_count=?, handover_team_root='/obligation'", (count,)
                )
                assert conn.execute(
                    "SELECT skipped_count, handover_team_root FROM intake"
                ).fetchone() == (count, "/obligation")
            assert conn.execute(
                "SELECT handover_team_root, handover_name_rule FROM artifactclass_policy"
            ).fetchone() == (None, None)
            return
        if case in ACTIONS:
            _event(conn, case, 301, operation="same")
            with pytest.raises(sqlite3.IntegrityError):
                _event(conn, case, 302, operation="same")
            return
        statements = {
            "state": "UPDATE intake SET retention_state='invented'",
            "count": "UPDATE intake SET skipped_count=-1",
            "pair-root": "UPDATE artifactclass_policy SET handover_team_root='/team'",
            "pair-name": "UPDATE artifactclass_policy SET handover_name_rule='label-or-id'",
            "name": "UPDATE artifactclass_policy SET handover_team_root='/team', handover_name_rule='invented'",
            "subject": "UPDATE retention_event SET subject_type='media', action='handover_attempted'",
            "action": "UPDATE retention_event SET action='invented'",
            "supersession": "UPDATE retention_event SET supersedes_source='retention_event', supersedes_event_id=201, action='handover_attempted'",
        }
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(statements[case])


@pytest.mark.parametrize(
    "case",
    [
        "null",
        "zero",
        *(f"state:{s}" for s in STATES),
        *(f"action:{a}" for a in ACTIONS),
        "positive",
        "policy-only",
        "obligation-only",
    ],
)
def test_downgrade_guard_and_clean_roundtrip(tmp_path: Path, historical: Path, case: str) -> None:
    db = tmp_path / "downgrade.db"
    shutil.copyfile(historical, db)
    _seed(db)
    _upgrade(db)
    with sqlite3.connect(db) as conn:
        if case.startswith("state:"):
            conn.execute("UPDATE intake SET retention_state=?", (case.split(":")[1],))
        elif case.startswith("action:"):
            _event(conn, case.split(":")[1], 301)
        elif case in ("zero", "positive"):
            conn.execute("UPDATE intake SET skipped_count=?", (0 if case == "zero" else 2,))
        elif case == "policy-only":
            conn.execute(
                "UPDATE artifactclass_policy SET handover_team_root='/team', handover_name_rule='label-or-id'"
            )
        elif case == "obligation-only":
            conn.execute("UPDATE intake SET handover_team_root='/original-team'")
            conn.execute(
                "UPDATE artifactclass_policy SET handover_team_root=NULL, handover_name_rule=NULL"
            )
    before = _snapshot(db)
    result = _alembic(db, "downgrade", OLD_HEAD)
    if case in ("null", "zero"):
        assert result.returncode == 0, result.stderr
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (OLD_HEAD,)
            assert not (
                COLUMNS["intake"].keys() & {r[1] for r in conn.execute("PRAGMA table_info(intake)")}
            )
            assert conn.execute("SELECT id FROM ingest_item").fetchall() == [(101,)]
        _upgrade(db)
        _contract(db)
    else:
        assert result.returncode != 0, "downgrade accepted used handover data"
        assert result.stderr.splitlines()[-1] == f"RuntimeError: {DIAGNOSTIC}"
        assert _snapshot(db) == before


def _instrumented_upgrade(
    db: Path, *, fk_on: bool, writer: bool, command: str = "upgrade"
) -> subprocess.CompletedProcess[str]:
    """Run the real Alembic CLI with a second writer at the table-copy boundary."""
    script = r"""
import runpy
import sqlite3
import sys
from sqlalchemy import Engine, event

config, database, entry_fk, try_writer, command = sys.argv[1:]
entry_fk = int(entry_fk)
writer_attempted = False

@event.listens_for(Engine, "connect")
def entry(dbapi, record):
    dbapi.execute(f"PRAGMA foreign_keys={entry_fk}")
    assert dbapi.execute("PRAGMA foreign_keys").fetchone()[0] == entry_fk
    print(f"ENTRY_FK={entry_fk}", flush=True)

@event.listens_for(Engine, "checkin")
def leaving(dbapi, record):
    if dbapi is not None:
        print(f"EXIT_FK={dbapi.execute('PRAGMA foreign_keys').fetchone()[0]}", flush=True)

@event.listens_for(Engine, "after_cursor_execute")
def copied(connection, cursor, statement, parameters, context, executemany):
    global writer_attempted
    normalized = " ".join(statement.replace('"', '').upper().split())
    boundary = "INSERT INTO _ALEMBIC_TMP_INTAKE " if command == "upgrade" else "SELECT 1 FROM INTAKE WHERE RETENTION_STATE IN "
    if try_writer != "1" or writer_attempted or not normalized.startswith(boundary):
        return
    writer_attempted = True
    # The migration has copied intake but has not dropped its old table yet.
    # This separate connection must either retain its committed row or fail busy.
    with sqlite3.connect(database, timeout=0.05) as second:
        second.execute("PRAGMA foreign_keys=ON")
        try:
            if command == "upgrade":
                second.execute("INSERT INTO intake (intake_id, operator, source_kind, artifactclass, status, created_at, updated_at) VALUES ('concurrent', 'second-writer', 'card', 'seg-original', 'registered', '2026-11-24', '2026-11-24')")
            else:
                second.execute("UPDATE intake SET handover_team_root='/concurrent-obligation'")
            second.commit()
        except sqlite3.OperationalError as exc:
            assert "locked" in str(exc), str(exc)
            second.rollback()
            print("WRITER=busy", flush=True)
        else:
            print("WRITER=committed", flush=True)

sys.argv = ["alembic", "-c", config, command, "c6d8e0f2a4b7" if command == "upgrade" else "b5d7f9a1c3e6"]
runpy.run_module("alembic", run_name="__main__")
"""
    return subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(ROOT / "alembic.ini"),
            str(db),
            str(int(fk_on)),
            str(int(writer)),
            command,
        ],
        cwd=ROOT,
        env={**os.environ, "SUTRADHARA_DB_URL": f"sqlite:///{db}"},
        text=True,
        capture_output=True,
        timeout=60,
    )


@pytest.mark.parametrize("fk_on", [False, True], ids=["fk-off", "fk-on"])
def test_upgrade_preserves_concurrent_commit(tmp_path: Path, historical: Path, fk_on: bool) -> None:
    db = tmp_path / "concurrent.db"
    shutil.copyfile(historical, db)
    _seed(db)
    result = _instrumented_upgrade(db, fk_on=fk_on, writer=True)
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"ENTRY_FK={int(fk_on)}" in result.stdout
    assert f"EXIT_FK={int(fk_on)}" in result.stdout
    assert ("WRITER=committed" in result.stdout) != ("WRITER=busy" in result.stdout)
    with sqlite3.connect(db) as conn:
        ids = {row[0] for row in conn.execute("SELECT intake_id FROM intake")}
        committed = (
            {"delivery", "concurrent"} if "WRITER=committed" in result.stdout else {"delivery"}
        )
        assert committed <= ids, "upgrade lost a committed intake row"
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (NEW_HEAD,)
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()
        if "WRITER=busy" in result.stdout:
            assert "concurrent" not in ids
            # The refused writer can commit once the migration releases its lock.
            conn.execute(
                "INSERT INTO intake (intake_id, operator, source_kind, artifactclass, status, created_at, updated_at) VALUES ('concurrent', 'retry-writer', 'card', 'seg-original', 'registered', '2026-11-24', '2026-11-24')"
            )
    with sqlite3.connect(db) as conn:
        assert conn.execute(
            "SELECT intake_id FROM intake WHERE intake_id='concurrent'"
        ).fetchone() == ("concurrent",)


@pytest.mark.parametrize("fk_on", [False, True], ids=["fk-off", "fk-on"])
def test_upgrade_fk_violation_rolls_back(tmp_path: Path, historical: Path, fk_on: bool) -> None:
    db = tmp_path / "violation.db"
    shutil.copyfile(historical, db)
    _seed(db)
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute("UPDATE ingest_item SET intake_id='nonexistent'")
        assert conn.execute("PRAGMA foreign_key_check").fetchall()
    before = _snapshot(db)
    result = _instrumented_upgrade(db, fk_on=fk_on, writer=False)
    assert result.returncode != 0
    assert (
        result.stderr.splitlines()[-1]
        == "RuntimeError: pre-archive handover migration left foreign key violations"
    )
    assert f"ENTRY_FK={int(fk_on)}" in result.stdout
    assert f"EXIT_FK={int(fk_on)}" in result.stdout
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (OLD_HEAD,)
    assert _snapshot(db) == before, "failed upgrade changed schema or data"


@pytest.mark.parametrize("fk_on", [False, True], ids=["fk-off", "fk-on"])
def test_downgrade_guard_serializes_obligation(
    tmp_path: Path, historical: Path, fk_on: bool
) -> None:
    db = tmp_path / "guard-race.db"
    shutil.copyfile(historical, db)
    _seed(db)
    _upgrade(db)
    result = _instrumented_upgrade(db, fk_on=fk_on, writer=True, command="downgrade")
    assert f"ENTRY_FK={int(fk_on)}" in result.stdout
    assert f"EXIT_FK={int(fk_on)}" in result.stdout
    if "WRITER=committed" in result.stdout:
        assert result.returncode != 0, "downgrade lost a concurrently committed obligation"
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT handover_team_root FROM intake").fetchone() == (
                "/concurrent-obligation",
            )
    else:
        assert "WRITER=busy" in result.stdout
        assert result.returncode == 0, result.stdout + result.stderr
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (OLD_HEAD,)
            assert conn.execute("SELECT intake_id FROM intake").fetchall() == [("delivery",)]


@pytest.mark.parametrize(
    "boundary",
    ["PRAGMA foreign_keys=OFF", "BEGIN IMMEDIATE", "COMMIT"],
    ids=["off", "begin", "commit"],
)
def test_migration_exception_cleanup(tmp_path: Path, historical: Path, boundary: str) -> None:
    db = tmp_path / "exception.db"
    shutil.copyfile(historical, db)
    _seed(db)
    before = _snapshot(db)
    spec = importlib.util.spec_from_file_location(
        "handover_exception_migration",
        ROOT / "alembic/versions/c6d8e0f2a4b7_pre_archive_handover.py",
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    injected = RuntimeError("injected immediately after " + boundary)
    fired = False
    rollbacks: list[str] = []
    engine = sa.create_engine(f"sqlite:///{db}")
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("PRAGMA foreign_keys=ON")
            assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
            conn.commit()

            def record(connection, cursor, statement, parameters, context, executemany):
                if statement == "ROLLBACK":
                    rollbacks.append(statement)

            def interrupt(connection, cursor, statement, parameters, context, executemany):
                nonlocal fired
                if not fired and statement == boundary:
                    fired = True
                    raise injected

            sa.event.listen(conn, "before_cursor_execute", record)
            sa.event.listen(conn, "after_cursor_execute", interrupt)
            caught = None
            try:
                with Operations.context(MigrationContext.configure(conn)):
                    module.upgrade()
            except BaseException as exc:
                caught = exc
            assert fired
            if boundary == "COMMIT":
                assert caught is injected, "post-COMMIT exception was masked"
                assert rollbacks == [], "rollback attempted after successful COMMIT"
            else:
                assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1, (
                    "exception left foreign keys disabled"
                )
                assert caught is injected
                assert _snapshot(db) == before, "pre-DDL exception changed schema or data"
                assert rollbacks == (["ROLLBACK"] if boundary == "BEGIN IMMEDIATE" else [])
            assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
            assert not conn.connection.driver_connection.in_transaction
    finally:
        engine.dispose()


# ADOPT-1 keeps C0's helpers/default revisions intact: every call below names
# the source and target revision explicitly.
_ADOPT_OLD = "d7e9f1a3b5c8"
_ADOPT_NEW = "e8f0a2b4c6d9"
_ADOPT_TABLES = (
    "intake",
    "ingest_item",
    "asset_derivation",
    "arrangement",
    "arrangement_member",
    "submission",
    "submission_member",
    "retention_event",
)


def _adopt_module():
    spec = importlib.util.spec_from_file_location(
        "adopt_migration", ROOT / "alembic/versions/e8f0a2b4c6d9_intake_share_fixity.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def adopt_historical(tmp_path_factory):
    db = tmp_path_factory.mktemp("adopt-schema") / "old.db"
    _upgrade(db, _ADOPT_OLD)
    return db


def _adopt_seed(db, *, cascade=False):
    """Both direct intake links and every descendant carry stable, checked ids."""
    _seed(db, receipt=cascade)
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute(
            "INSERT INTO intake (intake_id, operator, source_kind, artifactclass, status, created_at, updated_at) VALUES ('prior', 'old', 'drive', 'seg-original', 'registered', '2026-11-23', '2026-11-23')"
        )
        conn.execute(
            "INSERT INTO ingest_item (id, intake_id, logical_asset_hash, as_received_path, virtual_path, size_bytes, artifactclass, metadata, created_at, prior_intake_id) VALUES (102, 'delivery', ?, 'proxy.mov', 'proxy.mov', 7, 'seg-original', '{}', '2026-11-24', ?)",
            (b"x" * 32, None if cascade else "prior"),
        )
        conn.execute(
            "INSERT INTO asset_derivation (id, derived_item_id, source_item_id, kind, created_at) VALUES (301, 102, 101, 'preview', '2026-11-24')"
        )
        conn.execute(
            "INSERT INTO arrangement (id, label, intake_id, artifactclass, status, created_at, updated_at) VALUES (401, 'arranged', 'delivery', 'seg-original', 'submitted', '2026-11-24', '2026-11-24')"
        )
        conn.execute(
            "INSERT INTO arrangement_member (id, arrangement_id, ingest_item_id, member_path, excluded, created_at, updated_at) VALUES (501, 401, 101, 'clip.mov', 0, '2026-11-24', '2026-11-24')"
        )
        conn.execute(
            "INSERT INTO submission (id, arrangement_id, artifactclass, source_map_path, manifest_digest, member_count, status, submitted_by, submitted_at) VALUES ('submission', 401, 'seg-original', 'map', 'abc', 1, 'pending_archive', 'op', '2026-11-24')"
        )
        conn.execute("UPDATE arrangement SET submission_id='submission' WHERE id=401")
        conn.execute(
            "INSERT INTO submission_member (id, submission_id, ingest_item_id, archive_path, source_path, sha256, size_bytes, ord) VALUES (601, 'submission', 101, 'clip.mov', 'source', ?, 7, 0)",
            (b"x" * 32,),
        )


def _adopt_rows(db, columns=None):
    with sqlite3.connect(db) as conn:
        if columns is None:
            columns = {
                table: [
                    r[1]
                    for r in conn.execute(f"PRAGMA table_info({table})")
                    if r[1] != "fixity_origin"
                ]
                for table in _ADOPT_TABLES
            }
        rows = {
            table: list(conn.execute(f"SELECT {', '.join(names)} FROM {table} ORDER BY rowid"))
            for table, names in columns.items()
        }
        return columns, rows


def _adopt_direct(db, direction, *, listener=None, initially_on=True):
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
                    getattr(_adopt_module(), direction)()
            finally:
                assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar() == int(initially_on)
                assert conn.exec_driver_sql("PRAGMA foreign_key_check").fetchall() == []
                assert not conn.connection.driver_connection.in_transaction
    finally:
        engine.dispose()
    return statements


@pytest.mark.parametrize("direct", [False, True], ids=["alembic", "operations-fk-on"])
@pytest.mark.parametrize("cascade", [False, True], ids=["full-graph", "cascade-only"])
def test_adopt_migration_preserves_graph(tmp_path, adopt_historical, direct, cascade):
    db = tmp_path / "graph.db"
    shutil.copyfile(adopt_historical, db)
    _adopt_seed(db, cascade=cascade)
    columns, before = _adopt_rows(db)
    if direct:
        _adopt_direct(db, "upgrade")
    else:
        _upgrade(db, _ADOPT_NEW)
    after = _adopt_rows(db, columns)[1]
    # This assertion must kill omission of FK OFF with the cascade-only seed.
    assert [row[0] for row in after["ingest_item"]] == [101, 102], "lost ingest_item ids"
    assert after == before
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT fixity_origin FROM intake ORDER BY intake_id").fetchall() == [
            ("legacy_unknown",),
            ("legacy_unknown",),
        ]
        conn.execute("UPDATE intake SET fixity_origin='landed_read' WHERE intake_id='delivery'")
    if direct:
        _adopt_direct(db, "downgrade")
    else:
        result = _alembic(db, "downgrade", _ADOPT_OLD)
        assert result.returncode == 0, result.stderr
    assert _adopt_rows(db, columns)[1] == before
    with sqlite3.connect(db) as conn:
        assert "fixity_origin" not in {r[1] for r in conn.execute("PRAGMA table_info(intake)")}
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
@pytest.mark.parametrize("boundary", ["PRAGMA foreign_keys=OFF", "BEGIN IMMEDIATE", "COMMIT"])
@pytest.mark.parametrize("initially_on", [True, False], ids=["fk-on", "fk-off"])
def test_adopt_migration_exception_cleanup(
    tmp_path, adopt_historical, direction, boundary, initially_on
):
    db = tmp_path / "exception.db"
    shutil.copyfile(adopt_historical, db)
    _adopt_seed(db)
    if direction == "downgrade":
        _upgrade(db, _ADOPT_NEW)
    before = _snapshot(db)
    columns, rows = _adopt_rows(db)
    injected = RuntimeError("adopt injected after " + boundary)
    observed = []

    def interrupt(c, cur, sql, p, ctx, many):
        observed.append(sql)
        if sql == boundary:
            raise injected

    with pytest.raises(RuntimeError) as caught:
        _adopt_direct(db, direction, listener=interrupt, initially_on=initially_on)
    assert caught.value is injected
    assert boundary in observed
    if boundary != "COMMIT":
        assert _snapshot(db) == before
        assert ("ROLLBACK" in observed) == (boundary == "BEGIN IMMEDIATE")
    else:
        assert "ROLLBACK" not in observed
        assert _adopt_rows(db, columns)[1] == rows
        with sqlite3.connect(db) as conn:
            assert (
                "fixity_origin" in {r[1] for r in conn.execute("PRAGMA table_info(intake)")}
            ) == (direction == "upgrade")
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (
                (_ADOPT_OLD if direction == "upgrade" else _ADOPT_NEW),
            )


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_adopt_migration_real_stamp_recovery(tmp_path, adopt_historical, monkeypatch, direction):
    """Real Alembic reruns finish the stamp after a committed-but-interrupted DDL."""
    from alembic import command
    from alembic.config import Config

    db = tmp_path / "stamp.db"
    shutil.copyfile(adopt_historical, db)
    _adopt_seed(db)
    if direction == "downgrade":
        _upgrade(db, _ADOPT_NEW)
    monkeypatch.setenv("SUTRADHARA_DB_URL", f"sqlite:///{db}")
    target = _ADOPT_NEW if direction == "upgrade" else _ADOPT_OLD
    config = Config()
    config.set_main_option("script_location", str(ROOT / "alembic"))
    injected = RuntimeError("post commit pre stamp")
    fired = False
    statements = []

    def on_connect(conn, record):
        conn.execute("PRAGMA foreign_keys=ON")

    def interrupt(conn, cursor, sql, p, ctx, many):
        nonlocal fired
        statements.append(sql)
        if sql == "COMMIT" and not fired:
            fired = True
            raise injected

    sa.event.listen(sa.engine.Engine, "connect", on_connect)
    sa.event.listen(sa.engine.Engine, "after_cursor_execute", interrupt)
    try:
        with pytest.raises(RuntimeError) as caught:
            getattr(command, direction)(config, target)
        assert caught.value is injected
        assert fired
        assert "ROLLBACK" not in statements
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (
                (_ADOPT_OLD if direction == "upgrade" else _ADOPT_NEW),
            )
            if direction == "upgrade":
                conn.execute(
                    "UPDATE intake SET fixity_origin='landed_read' WHERE intake_id='delivery'"
                )
        before = _adopt_rows(db)
        statements.clear()
        getattr(command, direction)(config, target)
        assert not any(sql.startswith(("CREATE ", "ALTER ", "DROP ")) for sql in statements)
        assert _adopt_rows(db) == before
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == (target,)
            if direction == "upgrade":
                assert conn.execute(
                    "SELECT fixity_origin FROM intake WHERE intake_id='delivery'"
                ).fetchone() == ("landed_read",)
        # Direct no-op arm proves explicit COMMIT, before FK restoration, and
        # that enforcement really returned ON on the same connection.
        direct = _adopt_direct(db, direction)
        assert direct.index("COMMIT") < direct.index("PRAGMA foreign_keys=ON")
        assert not any(sql.startswith(("CREATE ", "ALTER ", "DROP ")) for sql in direct)
    finally:
        sa.event.remove(sa.engine.Engine, "after_cursor_execute", interrupt)
        sa.event.remove(sa.engine.Engine, "connect", on_connect)


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
@pytest.mark.parametrize(
    "shape",
    [
        "column-only",
        "check-only",
        "source-type",
        "source-null",
        "source-default",
        "origin-type",
        "origin-null",
        "origin-default",
        "origin-check-missing",
        "origin-check-wrong",
    ],
)
def test_adopt_migration_refuses_mixed_signature(tmp_path, adopt_historical, direction, shape):
    db = tmp_path / "mixed.db"
    shutil.copyfile(adopt_historical, db)
    _adopt_seed(db)
    _upgrade(db, _ADOPT_NEW)
    # Fixture-only schema surgery: keep data and stamp, vary exactly one fact.
    with sqlite3.connect(db) as conn:
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name='intake'").fetchone()[0]
        changes = {
            "column-only": ("'other', 'share'", "'other'"),
            "check-only": ("fixity_origin VARCHAR(32) DEFAULT 'legacy_unknown' NOT NULL,", ""),
            "source-type": ("source_kind VARCHAR(32)", "source_kind VARCHAR(31)"),
            "source-null": ("source_kind VARCHAR(32) NOT NULL", "source_kind VARCHAR(32)"),
            "source-default": ("source_kind VARCHAR(32)", "source_kind VARCHAR(32) DEFAULT 'card'"),
            "origin-type": ("fixity_origin VARCHAR(32)", "fixity_origin VARCHAR(31)"),
            "origin-null": (
                "fixity_origin VARCHAR(32) DEFAULT 'legacy_unknown' NOT NULL",
                "fixity_origin VARCHAR(32) DEFAULT 'legacy_unknown'",
            ),
            "origin-default": ("DEFAULT 'legacy_unknown'", "DEFAULT 'landed_read'"),
            "origin-check-missing": (
                ", \n\tCONSTRAINT ck_intake_fixity_origin CHECK (fixity_origin IN ('landed_read', 'legacy_unknown'))",
                "",
            ),
            "origin-check-wrong": (
                "fixity_origin IN ('landed_read', 'legacy_unknown')",
                "fixity_origin IN ('landed_read', 'legacy_unknown', 'forged')",
            ),
        }
        old, new = changes[shape]
        assert old in sql
        sql = sql.replace(old, new)
        if shape == "check-only":
            sql = sql.replace(
                ", \n\tCONSTRAINT ck_intake_fixity_origin CHECK (fixity_origin IN ('landed_read', 'legacy_unknown'))",
                "",
            )
        # Rebuild the fixture instead of corrupting SQLite record layouts.
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute("BEGIN IMMEDIATE")
        cols = [
            r[1]
            for r in conn.execute("PRAGMA table_info(intake)")
            if not (shape == "check-only" and r[1] == "fixity_origin")
        ]
        conn.execute(sql.replace('CREATE TABLE "intake"', 'CREATE TABLE "mixed_intake"', 1))
        conn.execute(
            f"INSERT INTO mixed_intake ({', '.join(cols)}) SELECT {', '.join(cols)} FROM intake"
        )
        conn.execute("DROP TABLE intake")
        conn.execute("ALTER TABLE mixed_intake RENAME TO intake")
    before = _snapshot(db)
    with pytest.raises(RuntimeError, match="mixed or unknown schema signature"):
        _adopt_direct(db, direction)
    assert _snapshot(db) == before


def test_adopt_migration_share_downgrade_refuses(tmp_path, adopt_historical):
    db = tmp_path / "share.db"
    shutil.copyfile(adopt_historical, db)
    _adopt_seed(db)
    _upgrade(db, _ADOPT_NEW)
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE intake SET source_kind='share'")
    before = _snapshot(db)
    result = _alembic(db, "downgrade", _ADOPT_OLD)
    assert result.returncode != 0
    assert "source_kind=share is in use" in result.stderr
    assert _snapshot(db) == before


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_adopt_migration_non_sqlite_refuses_before_sql(monkeypatch, direction):
    from types import SimpleNamespace

    module = _adopt_module()
    calls = []

    class Bind:
        dialect = SimpleNamespace(name="postgresql")

        def exec_driver_sql(self, *args):
            calls.append(args)
            raise AssertionError("SQL before dialect refusal")

    from contextlib import nullcontext

    monkeypatch.setattr(module.op, "get_bind", lambda: Bind())
    monkeypatch.setattr(
        module.op, "get_context", lambda: SimpleNamespace(autocommit_block=nullcontext)
    )
    with pytest.raises(RuntimeError, match="requires SQLite"):
        getattr(module, direction)()
    assert calls == []
