"""NAMES-2 T1: the class rename ``a2c4e6f8b0d1`` on a populated catalogue.

The catalogue is seeded with the shapes of the live one: the class under its
old name on every table that names a class, a second class beside it, and
every record the rename must leave as it is. The revision is then run as the
installer runs it, by ``python -m alembic``.
"""

from __future__ import annotations

import copy
import datetime as dt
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
from sqlalchemy.orm import Session

from sutradhara import archive_sweeper
from sutradhara.api.store import IdempotencyRecord
from sutradhara.bundle_group import (
    BASIS_SOURCE_DERIVED,
    compute_bundle_group,
    fingerprint_basis,
    group_basis_document,
)
from sutradhara.catalog.models import (
    Arrangement,
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    AssetLocator,
    Backend,
    Bundle,
    BundleCopyWriteAttempt,
    BundleMember,
    Copy,
    ExclusionRecord,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    RetentionEvent,
    StagingTransform,
    Submission,
    VerifyReceipt,
    VirtualArrangement,
    VirtualArrangementHistory,
    VirtualArrangementMember,
)
from sutradhara.catalog.session import make_engine, session_scope
from sutradhara.grpc.store import GrpcIntake
from sutradhara.hdcache.models import CacheDisk, CacheEntry, RestoreRequest, RestoreRequestItem
from sutradhara.jobs.models import Job

BASE = "f9a1b3c5d7e0"
REVISION = "a2c4e6f8b0d1"
OLD = "seg-original"
NEW = "pre-archive-backup"
OTHER = "other-class"
REPO_ROOT = Path(__file__).resolve().parents[1]
NOW = dt.datetime(2026, 11, 30, 9, 0, tzinfo=dt.UTC)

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


def _write(db: Path, change: Callable[[Session], None]) -> None:
    """Apply one ORM change and leave the catalogue as a single closed file."""

    engine = make_engine(f"sqlite:///{db.as_posix()}")
    try:
        with session_scope(engine) as session:
            change(session)
    finally:
        engine.dispose()
    with closing(sqlite3.connect(db)) as conn:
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


def _seed_class(session: Session, backend: Backend, disk: CacheDisk, name: str, tag: str) -> None:
    """Seed one class on every table that names a class, and its surroundings."""

    pool_id = "seg-tape" if name == OLD else f"{tag}-tape"
    assets = [_sha(f"{tag}-asset-{index}") for index in range(4)]
    session.add_all(LogicalAsset(content_sha256=digest, size_bytes=10) for digest in assets)
    session.add(Pool(id=pool_id, backend_id=backend.id, representation="rem-object-v1"))
    session.flush()
    session.add(ArtifactClassPool(artifactclass=name, pool_id=pool_id, role="plain", active=True))
    session.flush()
    fingerprint, basis = compute_bundle_group(session, name)
    session.add(
        ArtifactClassPolicyRecord(
            artifactclass=name,
            ruleset="seg-keep-all.rules",
            expect="messy",
            bundle_group=fingerprint,
            target_bytes=32 * 1024**3,
            max_age_seconds=172800,
            restore_preference=[pool_id],
            min_copies=1,
            min_impl_families=1,
            policy_source=f"/etc/sutradhara/policies/{name}.toml",
            policy_sha256=hashlib.sha256(f"policy of {name}".encode()).hexdigest(),
        )
    )

    handed, held = f"{tag}-handed-over", f"{tag}-held"
    session.add_all(
        [
            Intake(
                intake_id=handed,
                operator="ada",
                source_kind="share",
                artifactclass=name,
                status="registered",
                retention_state="handed_over",
                released_at=NOW,
                release_policy_fingerprint="v1:" + hashlib.sha256(name.encode()).hexdigest(),
            ),
            Intake(
                intake_id=held,
                operator="ada",
                source_kind="share",
                artifactclass=name,
                status="registered",
                retention_state="held",
            ),
        ]
    )
    session.flush()
    session.add(
        RetentionEvent(
            intake_id=handed,
            subject_type="intake",
            subject_id=handed,
            action="release_attempted",
            operation_id=f"release-{tag}",
            actor="ada",
            detail={"artifactclass": name, "pool": pool_id},
        )
    )
    for index, digest in enumerate(assets):
        session.add(
            IngestItem(
                intake_id=handed if index < 2 else held,
                logical_asset_hash=digest,
                as_received_path=f"clips/{index}.mov",
                virtual_path=f"clips/{index}.mov",
                size_bytes=10,
                artifactclass=name,
            )
        )

    bundle_id = f"{tag}-bundle"
    rung_path = f"{assets[1].hex()}.{name}-0a1b2c3d"
    session.add(
        Bundle(
            id=bundle_id,
            bundle_group=fingerprint,
            group_basis=group_basis_document(
                basis,
                basis_source=BASIS_SOURCE_DERIVED,
                target_bytes=32 * 1024**3,
                max_age_seconds=172800,
            ),
            status="sealed",
            total_bytes=20,
            member_count=2,
            sealed_at=NOW,
            review_summary={
                "quarantined_members": [
                    {"member_path": "clips/odd.mov", "artifactclass": name, "reason": "unreadable"},
                    {"member_path": "clips/else.mov", "artifactclass": "third", "reason": OLD},
                ]
            },
        )
    )
    session.flush()
    members = [
        BundleMember(
            bundle_id=bundle_id,
            logical_asset_hash=digest,
            artifactclass=name,
            member_path=path,
            size_bytes=10,
            file_sha256=digest,
        )
        for digest, path in ((assets[0], "clips/0.mov"), (assets[1], rung_path))
    ]
    session.add_all(members)
    locator = {"pool_id": pool_id, "object_id": f"{tag}-object", "tape_file_number": 1}
    copy_row = Copy(
        bundle_id=bundle_id,
        backend_id=backend.id,
        pool_id=pool_id,
        native_locator=locator,
        native_locator_key=f"{pool_id}/{tag}-object",
        integrity_hash=_sha(f"{tag}-object"),
        source="ingest",
    )
    session.add(copy_row)
    session.flush()
    session.add_all(
        AssetLocator(
            logical_asset_hash=member.logical_asset_hash,
            pool_id=pool_id,
            copy_id=copy_row.id,
            bundle_id=bundle_id,
            native_locator={**locator, "member_path": member.member_path},
            member_path=member.member_path,
            representation="rem-object-v1",
        )
        for member in members
    )
    session.add(
        BundleCopyWriteAttempt(
            bundle_id=bundle_id,
            pool_id=pool_id,
            backend_id=backend.id,
            generation=0,
            object_name=f"{bundle_id}.rem-object",
            digest_algorithm="sha256",
            digest=_sha(f"{tag}-object"),
            size_bytes=20,
            member_layout=[{"member_path": member.member_path} for member in members],
            issued_by="flusher",
            issued_at=NOW,
        )
    )
    session.add(
        VerifyReceipt(
            copy_id=copy_row.id,
            backend_id=backend.id,
            expected_digest=_sha(f"{tag}-object"),
            measured_digest=_sha(f"{tag}-object"),
            backend_ok=True,
            source="fanout",
            execution_id=f"fanout:{name}:{bundle_id}",
            producer_process="worker",
        )
    )
    session.add(
        GrpcIntake(
            intake_id=f"{tag}-received",
            operator="ada",
            device_id="device-1",
            state="committed",
            idempotency_key=f"{tag}-key",
            source_plan_digest="0" * 64,
            artifactclass=name,
            source_kind="card",
            landing_root="/landing",
        )
    )
    session.add(
        Job(
            kind="hdcache_fill",
            params={"artifactclass": name, "group_key": f"{name}:2026-11-30"},
            status="succeeded",
        )
    )

    arrangement = Arrangement(label=f"{tag} cut", intake_id=held, artifactclass=name)
    session.add(arrangement)
    session.flush()
    session.add(
        Submission(
            id=f"{tag}-submission",
            arrangement_id=arrangement.id,
            artifactclass=name,
            source_map_path=f"/maps/{tag}.json",
            manifest_digest="1" * 64,
            member_count=1,
            submitted_by="ada",
        )
    )
    virtual = VirtualArrangement(name=f"{tag} view", created_by="ada")
    session.add(virtual)
    session.flush()
    virtual_member = VirtualArrangementMember(
        va_id=virtual.id,
        logical_asset_hash=assets[0],
        artifactclass=name,
        path="view/0.mov",
        added_by="ada",
    )
    session.add(virtual_member)
    session.flush()
    session.add(
        VirtualArrangementHistory(
            va_id=virtual.id,
            va_member_id=virtual_member.id,
            logical_asset_hash=assets[0],
            artifactclass=name,
            old_path="view/0.mov",
            new_path="view/first.mov",
            actor="ada",
        )
    )
    session.add(
        StagingTransform(
            bundle_member_id=members[0].id,
            bundle_id=bundle_id,
            logical_asset_hash=assets[0],
            artifactclass=name,
            step_order=0,
            kind="compress",
            reversible=True,
            original_member_path="clips/0.mov",
            stored_member_path="clips/0.mov.zst",
            original_size_bytes=10,
            stored_size_bytes=8,
            original_sha256=assets[0],
            stored_sha256=_sha(f"{tag}-stored"),
        )
    )
    session.add(
        ExclusionRecord(
            bundle_id=bundle_id,
            artifactclass=name,
            reason="junk-cluster",
            # Only the top-level key is the class; the nested values stay.
            detail={
                "scan_root": f"/landing/{OLD}",
                "artifactclass": name,
                "prefix": "tmp/",
                "samples": [f"tmp/{OLD}.tmp"],
                "funnel": {"artifactclass": OLD},
            },
        )
    )
    session.add(
        CacheEntry(
            content_sha256=assets[0],
            artifactclass=name,
            group_key=f"{name}:2026-11-30",
            disk_id=disk.disk_id,
            relpath=f"{tag}/0",
            size_bytes=10,
        )
    )
    request = RestoreRequest(
        id=f"{tag}-restore",
        identity="ada",
        destination_id="edit-bay",
        idempotency_key=f"{tag}-restore-key",
        idempotency_body_hash=hashlib.sha256(f"restore {name}".encode()).hexdigest(),
    )
    session.add(request)
    session.flush()
    session.add(
        RestoreRequestItem(request_id=request.id, content_sha256=assets[0], artifactclass=name)
    )
    session.add(
        IdempotencyRecord(
            operator_username="ada",
            endpoint="receive",
            idempotency_key=f"{tag}-receive-key",
            request_hash=hashlib.sha256(f"receive {name}".encode()).hexdigest(),
            status="completed",
        )
    )


def _seed(session: Session) -> None:
    backend = Backend(name="seg-rem", kind="rem_tape", tier="self_describing")
    disk = CacheDisk(disk_id="disk-1", serial="S1", fs_uuid="uuid-1", mount="/cache/disk-1")
    session.add_all([backend, disk])
    session.flush()
    _seed_class(session, backend, disk, OLD, "old")
    _seed_class(session, backend, disk, OTHER, "other")
    # A group key that only resembles the old prefix is not the class's.
    lookalike = _sha("lookalike-asset")
    session.add(LogicalAsset(content_sha256=lookalike, size_bytes=10))
    session.flush()
    session.add(
        CacheEntry(
            content_sha256=lookalike,
            artifactclass=OTHER,
            group_key=f"{OLD}s:2026-11-30",
            disk_id=disk.disk_id,
            relpath="other/lookalike",
            size_bytes=10,
        )
    )


@pytest.fixture(scope="module")
def seeded_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    db = tmp_path_factory.mktemp("class-rename") / "catalog.db"
    result = _alembic(db, "upgrade", BASE)
    assert result.returncode == 0, result.stderr
    _write(db, _seed)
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


def _intake(intake_id: str, artifactclass: str, state: str) -> Intake:
    return Intake(
        intake_id=intake_id,
        operator="ada",
        source_kind="share",
        artifactclass=artifactclass,
        status="registered",
        retention_state=state,
        released_at=NOW,
        release_policy_fingerprint="v1:" + "f" * 64,
    )


def _fingerprinted_intake(state: str, *, by_item: bool) -> Callable[[Session], None]:
    def change(session: Session) -> None:
        session.add(_intake("in-flight", OTHER if by_item else OLD, state))
        session.flush()
        if by_item:
            session.add(
                IngestItem(
                    intake_id="in-flight",
                    logical_asset_hash=_sha("old-asset-0"),
                    as_received_path="clips/late.mov",
                    virtual_path="clips/late.mov",
                    size_bytes=10,
                    artifactclass=OLD,
                )
            )

    return change


def _live_job(status: str, params: dict[str, Any]) -> Callable[[Session], None]:
    def change(session: Session) -> None:
        session.add(Job(id=4242, kind="hdcache_fill", params=params, status=status))

    return change


def _receive(state: str) -> Callable[[Session], None]:
    def change(session: Session) -> None:
        session.add(
            GrpcIntake(
                intake_id="in-flight",
                operator="ada",
                device_id="device-1",
                state=state,
                idempotency_key="in-flight-key",
                source_plan_digest="0" * 64,
                artifactclass=OLD,
                source_kind="card",
                landing_root="/landing",
            )
        )

    return change


def _class_already_named(session: Session) -> None:
    session.add(
        ArtifactClassPolicyRecord(
            artifactclass=NEW,
            ruleset="seg-keep-all.rules",
            expect="messy",
            target_bytes=1024,
            max_age_seconds=3600,
            restore_preference=[],
        )
    )


def _group_key_already_named(session: Session) -> None:
    digest = _sha("new-group-asset")
    session.add(LogicalAsset(content_sha256=digest, size_bytes=10))
    session.flush()
    session.add(
        CacheEntry(
            content_sha256=digest,
            artifactclass=OTHER,
            group_key=f"{NEW}:2026-12-01",
            disk_id="disk-1",
            relpath="other/new-group",
            size_bytes=10,
        )
    )


RUN = "sutra retention handover run"
ACCEPT = "sutra retention handover accept-skipped <id> --reason <text>"
RESOLVE = "sutra retention handover resolve <id> --moved-by-team --reason <text>"

REFUSALS = [
    pytest.param(
        _class_already_named,
        ["artifactclass_policy.artifactclass", repr(NEW), "never merges"],
        id="a-class-column",
    ),
    pytest.param(
        _group_key_already_named,
        ["cache_entry.group_key", _sha("new-group-asset").hex(), "never merges"],
        id="a-group-key",
    ),
    pytest.param(
        _fingerprinted_intake("released", by_item=False),
        ["'released'", "in-flight", RUN, ACCEPT],
        id="b-released-by-intake",
    ),
    pytest.param(
        _fingerprinted_intake("released", by_item=True),
        ["'released'", "in-flight", RUN, ACCEPT],
        id="b-released-by-item",
    ),
    pytest.param(
        _fingerprinted_intake("handover_unresolved", by_item=False),
        ["'handover_unresolved'", "in-flight", RESOLVE],
        id="b-unresolved-by-intake",
    ),
    pytest.param(
        _fingerprinted_intake("handover_unresolved", by_item=True),
        ["'handover_unresolved'", "in-flight", RESOLVE],
        id="b-unresolved-by-item",
    ),
    pytest.param(
        _live_job("pending", {"artifactclass": OLD}),
        ["job", "4242", "finish or cancel"],
        id="c-pending-job",
    ),
    pytest.param(
        _live_job("queued", {"artifactclass": OLD}),
        ["job", "4242", "finish or cancel"],
        id="c-queued-job",
    ),
    pytest.param(
        _live_job("running", {"artifactclass": OTHER, "group_key": f"{OLD}:2026-11-30"}),
        ["job", "4242", "finish or cancel"],
        id="c-running-job-by-group-key",
    ),
    pytest.param(
        _receive("streaming"),
        ["receive", "in-flight", "commit or abort"],
        id="d-streaming",
    ),
    pytest.param(
        _receive("committing"),
        ["receive", "in-flight", "commit or abort"],
        id="d-committing",
    ),
]


@pytest.mark.parametrize(("change", "named"), REFUSALS)
def test_upgrade_refuses_and_changes_nothing(
    catalogue: Path, change: Callable[[Session], None], named: list[str]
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

    def old_name_back(session: Session) -> None:
        session.add(_intake("named-old-again", OLD, "held"))

    _write(catalogue, old_name_back)
    before = _sql_text(catalogue)

    result = _alembic(catalogue, "downgrade", BASE)

    assert result.returncode != 0
    assert "intake.artifactclass" in result.stderr
    assert "named-old-again" in result.stderr
    assert _sql_text(catalogue) == before
    assert _version(catalogue) == REVISION
