"""NAMES-2 T1: the class rename ``a2c4e6f8b0d1`` on a populated catalogue.

The catalogue is seeded with the shapes of the live one: the class under its
old name on every table that names a class, a second class beside it, and
every record the rename must leave as it is. The revision is then run as the
installer runs it, by ``python -m alembic``.

Seed inserts were captured from the BASE catalogue, so later ORM columns cannot
leak into setup for this historical schema. The post-upgrade ORM read stays live.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from sutradhara import archive_sweeper
from sutradhara.bundle_group import fingerprint_basis
from sutradhara.catalog.models import ArtifactClassPolicyRecord
from sutradhara.catalog.session import make_engine, session_scope

BASE = "f9a1b3c5d7e0"
REVISION = "a2c4e6f8b0d1"
OLD = "seg-original"
NEW = "pre-archive-backup"
OTHER = "other-class"
REPO_ROOT = Path(__file__).resolve().parents[1]

# Rows 1-14 of the order's table: every table with an ``artifactclass`` column.
CLASS_TABLES = (
    "intake",
    "ingest_item",
    "arrangement",
    "submission",
    "virtual_arrangement_member",
    "virtual_arrangement_history",
    "artifactclass_pool",
    "artifactclass_policy",
    "bundle_member",
    "staging_transform",
    "exclusion_record",
    "grpc_intake",
    "cache_entry",
    "restore_request_item",
)

# The order's "left" rows: (table, column) pairs that hold an old name, or a
# value derived from one, and must come through the rename byte for byte.
LEFT_COLUMNS = (
    ("artifactclass_policy", "policy_source"),
    ("artifactclass_policy", "policy_sha256"),
    ("artifactclass_policy", "restore_preference"),
    ("artifactclass_policy", "bundle_group"),
    ("bundle", "bundle_group"),
    ("bundle", "group_basis"),
    ("bundle_member", "member_path"),
    ("bundle_copy_write_attempt", "member_layout"),
    ("pool", "id"),
    ("artifactclass_pool", "pool_id"),
    ("copy", "pool_id"),
    ("asset_locator", "pool_id"),
    ("copy", "native_locator"),
    ("copy", "native_locator_key"),
    ("verify_receipt", "execution_id"),
    ("retention_event", "detail"),
    ("intake", "release_policy_fingerprint"),
    ("job", "params"),
    ("idempotency_record", "request_hash"),
    ("restore_request", "idempotency_body_hash"),
    ("backend", "name"),
)

Dump = dict[str, list[dict[str, Any]]]


def _sha(name: str) -> bytes:
    return hashlib.sha256(name.encode()).digest()


def _alembic(db: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["SUTRADHARA_DB_URL"] = f"sqlite:///{db.as_posix()}"
    return subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )


def _write(db: Path, sql: str) -> None:
    """Replay captured inserts and leave the catalogue as a single closed file."""

    with closing(sqlite3.connect(db)) as conn:
        # Dump order can put a child before its parent; check keys after upgrade.
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.executescript(sql)
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")


def _dump(db: Path) -> Dump:
    """Every table's rows, in rowid order, as the stored values."""

    with closing(sqlite3.connect(db)) as conn:
        conn.row_factory = sqlite3.Row
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        return {
            table: [dict(row) for row in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')]
            for table in tables
        }


def _sql_text(db: Path) -> list[str]:
    with closing(sqlite3.connect(db)) as conn:
        return list(conn.iterdump())


def _version(db: Path) -> str:
    with closing(sqlite3.connect(db)) as conn:
        return str(conn.execute("SELECT version_num FROM alembic_version").fetchone()[0])


def _renamed_json(text: str | None, rename: Callable[[Any], bool]) -> str | None:
    """Re-serialise a stored JSON document only when ``rename`` changed it."""

    if text is None:
        return None
    document = json.loads(text)
    return json.dumps(document) if rename(document) else text


def _mapped(before: Dump, source: str, target: str, version: str) -> Dump:
    """The order's table, rows 1-17, applied to a dump; nothing else changes."""

    after = copy.deepcopy(before)
    for table in CLASS_TABLES:
        for row in after[table]:
            if row["artifactclass"] == source:
                row["artifactclass"] = target

    def detail(document: Any) -> bool:
        if isinstance(document, dict) and document.get("artifactclass") == source:
            document["artifactclass"] = target
            return True
        return False

    def review_summary(document: Any) -> bool:
        changed = False
        if isinstance(document, dict):
            for member in document.get("quarantined_members", []):
                if member.get("artifactclass") == source:
                    member["artifactclass"] = target
                    changed = True
        return changed

    for row in after["exclusion_record"]:
        row["detail"] = _renamed_json(row["detail"], detail)
    for row in after["bundle"]:
        row["review_summary"] = _renamed_json(row["review_summary"], review_summary)
    for row in after["cache_entry"]:
        key = row["group_key"]
        if key is not None and key.startswith(f"{source}:"):
            row["group_key"] = f"{target}:" + key[len(source) + 1 :]
    after["alembic_version"] = [{"version_num": version}]
    return after


@pytest.fixture(scope="module")
def seeded_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    db = tmp_path_factory.mktemp("class-rename") / "catalog.db"
    result = _alembic(db, "upgrade", BASE)
    assert result.returncode == 0, result.stderr
    _write(db, (REPO_ROOT / "tests/fixtures/class_rename_seed.sql").read_text())
    return db


@pytest.fixture
def catalogue(tmp_path: Path, seeded_template: Path) -> Path:
    db = tmp_path / "catalog.db"
    shutil.copyfile(seeded_template, db)
    return db


def _column(dump: Dump, table: str, column: str) -> list[Any]:
    return [row[column] for row in dump[table]]


def test_upgrade_renames_the_class_and_downgrade_restores_it(
    catalogue: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = _dump(catalogue)
    for table in CLASS_TABLES:
        classes = _column(before, table, "artifactclass")
        assert OLD in classes, table
        assert OTHER in classes, table

    result = _alembic(catalogue, "upgrade", REVISION)
    assert result.returncode == 0, result.stderr
    after = _dump(catalogue)

    # (i) rows 1-17: every old name is the new one; the second class is untouched.
    for table in CLASS_TABLES:
        classes = _column(after, table, "artifactclass")
        was = _column(before, table, "artifactclass")
        assert OLD not in classes, table
        assert classes.count(NEW) == was.count(OLD), table
        assert classes.count(OTHER) == was.count(OTHER), table
    details = [json.loads(text) for text in _column(after, "exclusion_record", "detail")]
    assert [detail["artifactclass"] for detail in details] == [NEW, OTHER]
    assert all(detail["funnel"] == {"artifactclass": OLD} for detail in details)
    summaries = [json.loads(text) for text in _column(after, "bundle", "review_summary")]
    assert [
        [member["artifactclass"] for member in summary["quarantined_members"]]
        for summary in summaries
    ] == [[NEW, "third"], [OTHER, "third"]]
    assert _column(after, "cache_entry", "group_key") == [
        f"{NEW}:2026-11-30",
        f"{OTHER}:2026-11-30",
        f"{OLD}s:2026-11-30",
    ]

    # (ii) the whole catalogue is the before dump with only rows 1-17 mapped.
    assert after == _mapped(before, OLD, NEW, REVISION)

    # (iii) each "left" row is byte-identical, and still names what it named.
    for table, column in LEFT_COLUMNS:
        assert _column(after, table, column) == _column(before, table, column), (table, column)
    assert _column(after, "pool", "id") == ["seg-tape", "other-tape"]
    assert _column(after, "backend", "name") == ["seg-rem"]
    assert _column(after, "artifactclass_policy", "restore_preference")[0] == '["seg-tape"]'
    assert f".{OLD}-0a1b2c3d" in _column(after, "bundle_member", "member_path")[1]
    assert OLD in _column(after, "job", "params")[0]
    assert OLD in _column(after, "verify_receipt", "execution_id")[0]
    assert OLD in _column(after, "retention_event", "detail")[0]

    # (iv) the migrated catalogue is whole: the policy projection still derives,
    # with no drift reported, and no foreign key dangles.
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        archive_sweeper,
        "emit_structured_event",
        lambda event, **fields: events.append((event, fields)),
    )
    engine = make_engine(f"sqlite:///{catalogue.as_posix()}")
    try:
        with session_scope(engine) as session:
            live = archive_sweeper.live_group_fingerprints(session)
            projected = {
                record.artifactclass: record.bundle_group
                for record in session.scalars(select(ArtifactClassPolicyRecord))
            }
    finally:
        engine.dispose()
    assert projected == {
        NEW: fingerprint_basis([{"pool": "seg-tape", "representation": "rem-object-v1"}]),
        OTHER: fingerprint_basis([{"pool": "other-tape", "representation": "rem-object-v1"}]),
    }
    assert live == set(projected.values())
    assert events == []
    with closing(sqlite3.connect(catalogue)) as conn:
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    # (vi) the downgrade restores the catalogue as it was.
    result = _alembic(catalogue, "downgrade", BASE)
    assert result.returncode == 0, result.stderr
    assert _dump(catalogue) == before


RUN = "sutra retention handover run"
ACCEPT = "sutra retention handover accept-skipped <id> --reason <text>"
RESOLVE = "sutra retention handover resolve <id> --moved-by-team --reason <text>"

REFUSALS = [
    pytest.param(
        """INSERT INTO "artifactclass_policy" VALUES('pre-archive-backup','seg-keep-all.rules','messy',1024,3600,'[]',3,2,'{}','{}',NULL,NULL,'2026-12-02 15:49:54.844182',NULL,NULL,NULL);""",
        ["artifactclass_policy.artifactclass", repr(NEW), "never merges"],
        id="a-class-column",
    ),
    pytest.param(
        """INSERT INTO "cache_entry" VALUES(X'73D11D7D74C322FF28FBE91C1C0EA883EF99E59D62F4B546373ED874D5DE78D5','other-class',NULL,'pre-archive-backup:2026-12-01','disk-1','other/new-group',10,'filling','raw-bytes',NULL,NULL,1,'2026-12-02 15:49:55.006294',NULL,NULL,NULL,NULL,NULL);
INSERT INTO "logical_asset" VALUES(X'73D11D7D74C322FF28FBE91C1C0EA883EF99E59D62F4B546373ED874D5DE78D5',10,'2026-12-02 15:49:55.005294',NULL,NULL,NULL,'unvalidated',NULL,NULL,NULL,NULL);""",
        ["cache_entry.group_key", _sha("new-group-asset").hex(), "never merges"],
        id="a-group-key",
    ),
    pytest.param(
        """INSERT INTO "intake" VALUES('in-flight','ada','share',NULL,'seg-original',NULL,NULL,'registered','2026-12-02 15:49:55.200819','2026-12-02 15:49:55.200823',NULL,NULL,NULL,NULL,'released','2026-11-30 09:00:00.000000',NULL,NULL,NULL,'v1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff',NULL,NULL,NULL,NULL,'legacy_unknown',NULL);""",
        ["'released'", "in-flight", RUN, ACCEPT],
        id="b-released-by-intake",
    ),
    pytest.param(
        """INSERT INTO "ingest_item" VALUES(9,'in-flight',X'8579D33BC92546A81C07E13F98F5EFD5534A8800FA17B59551676FC47ABD1B6D','clips/late.mov','clips/late.mov',NULL,NULL,10,'seg-original','{}','2026-12-02 15:49:55.359029','legacy_unknown',NULL,NULL,NULL,NULL);
INSERT INTO "intake" VALUES('in-flight','ada','share',NULL,'other-class',NULL,NULL,'registered','2026-12-02 15:49:55.357760','2026-12-02 15:49:55.357763',NULL,NULL,NULL,NULL,'released','2026-11-30 09:00:00.000000',NULL,NULL,NULL,'v1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff',NULL,NULL,NULL,NULL,'legacy_unknown',NULL);""",
        ["'released'", "in-flight", RUN, ACCEPT],
        id="b-released-by-item",
    ),
    pytest.param(
        """INSERT INTO "intake" VALUES('in-flight','ada','share',NULL,'seg-original',NULL,NULL,'registered','2026-12-02 15:49:55.566343','2026-12-02 15:49:55.566346',NULL,NULL,NULL,NULL,'handover_unresolved','2026-11-30 09:00:00.000000',NULL,NULL,NULL,'v1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff',NULL,NULL,NULL,NULL,'legacy_unknown',NULL);""",
        ["'handover_unresolved'", "in-flight", RESOLVE],
        id="b-unresolved-by-intake",
    ),
    pytest.param(
        """INSERT INTO "ingest_item" VALUES(9,'in-flight',X'8579D33BC92546A81C07E13F98F5EFD5534A8800FA17B59551676FC47ABD1B6D','clips/late.mov','clips/late.mov',NULL,NULL,10,'seg-original','{}','2026-12-02 15:49:55.770869','legacy_unknown',NULL,NULL,NULL,NULL);
INSERT INTO "intake" VALUES('in-flight','ada','share',NULL,'other-class',NULL,NULL,'registered','2026-12-02 15:49:55.769132','2026-12-02 15:49:55.769136',NULL,NULL,NULL,NULL,'handover_unresolved','2026-11-30 09:00:00.000000',NULL,NULL,NULL,'v1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff',NULL,NULL,NULL,NULL,'legacy_unknown',NULL);""",
        ["'handover_unresolved'", "in-flight", RESOLVE],
        id="b-unresolved-by-item",
    ),
    pytest.param(
        """INSERT INTO "job" VALUES(4242,'hdcache_fill','{"artifactclass": "seg-original"}','[]','[]','pending','{}',0,NULL,'2026-12-02 15:49:55.890319',NULL,NULL,'2026-12-02 15:49:55.890316',0,NULL,NULL,NULL,0,0);""",
        ["job", "4242", "finish or cancel"],
        id="c-pending-job",
    ),
    pytest.param(
        """INSERT INTO "job" VALUES(4242,'hdcache_fill','{"artifactclass": "seg-original"}','[]','[]','queued','{}',0,NULL,'2026-12-02 15:49:56.029001',NULL,NULL,'2026-12-02 15:49:56.028998',0,NULL,NULL,NULL,0,0);""",
        ["job", "4242", "finish or cancel"],
        id="c-queued-job",
    ),
    pytest.param(
        """INSERT INTO "job" VALUES(4242,'hdcache_fill','{"artifactclass": "other-class", "group_key": "seg-original:2026-11-30"}','[]','[]','running','{}',0,NULL,'2026-12-02 15:49:56.191106',NULL,NULL,'2026-12-02 15:49:56.191102',0,NULL,NULL,NULL,0,0);""",
        ["job", "4242", "finish or cancel"],
        id="c-running-job-by-group-key",
    ),
    pytest.param(
        """INSERT INTO "grpc_intake" VALUES('in-flight','ada','device-1','streaming',NULL,'in-flight-key','0000000000000000000000000000000000000000000000000000000000000000','seg-original','card',NULL,NULL,'/landing','2026-12-02 15:49:56.334395','2026-12-02 15:49:56.334400',NULL,NULL,NULL);""",
        ["receive", "in-flight", "commit or abort"],
        id="d-streaming",
    ),
    pytest.param(
        """INSERT INTO "grpc_intake" VALUES('in-flight','ada','device-1','committing',NULL,'in-flight-key','0000000000000000000000000000000000000000000000000000000000000000','seg-original','card',NULL,NULL,'/landing','2026-12-02 15:49:56.525806','2026-12-02 15:49:56.525811',NULL,NULL,NULL);""",
        ["receive", "in-flight", "commit or abort"],
        id="d-committing",
    ),
]


@pytest.mark.parametrize(("change", "named"), REFUSALS)
def test_upgrade_refuses_and_changes_nothing(
    catalogue: Path, change: str, named: list[str]
) -> None:
    """(v) each precondition refuses, naming the rows and the remedy."""

    _write(catalogue, change)
    before = _sql_text(catalogue)

    result = _alembic(catalogue, "upgrade", REVISION)

    assert result.returncode != 0
    assert "RuntimeError" in result.stderr
    assert "nothing was changed" in result.stderr
    for text in named:
        assert text in result.stderr
    assert _sql_text(catalogue) == before
    assert _version(catalogue) == BASE


def test_downgrade_refuses_under_the_mirrored_precondition(catalogue: Path) -> None:
    result = _alembic(catalogue, "upgrade", REVISION)
    assert result.returncode == 0, result.stderr

    _write(
        catalogue,
        """INSERT INTO "intake" VALUES('named-old-again','ada','share',NULL,'seg-original',NULL,NULL,'registered','2026-12-02 15:49:57.371451','2026-12-02 15:49:57.371455',NULL,NULL,NULL,NULL,'held','2026-11-30 09:00:00.000000',NULL,NULL,NULL,'v1:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff',NULL,NULL,NULL,NULL,'legacy_unknown',NULL);""",
    )
    before = _sql_text(catalogue)

    result = _alembic(catalogue, "downgrade", BASE)

    assert result.returncode != 0
    assert "intake.artifactclass" in result.stderr
    assert "named-old-again" in result.stderr
    assert _sql_text(catalogue) == before
    assert _version(catalogue) == REVISION
