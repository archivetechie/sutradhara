"""Occurrence identity, copy qualification, stored names and set-based queries."""

from __future__ import annotations

import datetime as dt
import hashlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event, select
from sqlalchemy.orm import Session

from sutradhara import archive_enqueue, occurrence
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    AssetDerivation,
    AssetLocator,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    VerifyReceipt,
)
from sutradhara.catalog.session import create_all, locator_key, make_engine
from sutradhara.catalog.types import CopyHealth, CopySource, IntakeSourceKind, IntakeStatus
from sutradhara.occurrence import CoverageCount, obligated_member_name
from tests.bundle_group_helpers import bundle_kwargs
from tests.test_retention import _add_pool


@pytest.fixture
def session() -> Iterator[Session]:
    engine = make_engine("sqlite:///:memory:")
    create_all(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def _intake(session: Session, identifier: str = "delivery") -> Intake:
    row = Intake(
        intake_id=identifier,
        operator="test",
        source_kind=IntakeSourceKind.CARD,
        artifactclass="original",
        status=IntakeStatus.REGISTERED,
        handover_team_root="/team",
        skipped_count=0,
    )
    session.add(row)
    session.flush()
    return row


def _item(
    session: Session,
    intake: Intake,
    name: str,
    *,
    size: int = 10,
    digest: bytes | None = None,
    artifactclass: str = "original",
    metadata: dict[str, Any] | None = None,
) -> IngestItem:
    digest = digest or hashlib.sha256(name.encode()).digest()
    if session.get(LogicalAsset, digest) is None:
        session.add(LogicalAsset(content_sha256=digest, size_bytes=size))
        session.flush()
    item = IngestItem(
        intake_id=intake.intake_id,
        logical_asset_hash=digest,
        artifactclass=artifactclass,
        as_received_path=name,
        virtual_path=name,
        size_bytes=size,
        item_metadata=metadata or {},
    )
    session.add(item)
    session.flush()
    return item


def _member(
    session: Session,
    item: IngestItem,
    *,
    status: str = "sealed",
    quarantine: bool = False,
    name: str | None = None,
    artifactclass: str | None = None,
    digest: bytes | None = None,
) -> BundleMember:
    identifier = f"bundle-{item.id}-{len(session.new)}-{session.query(Bundle).count()}"
    name = name or obligated_member_name(item.intake_id, item.as_received_path)
    artifactclass = artifactclass or item.artifactclass
    bundle = Bundle(
        id=identifier,
        **bundle_kwargs(seed=identifier),
        status=status,
        review_summary={
            "quarantined_members": [{"member_path": name, "artifactclass": artifactclass}]
            if quarantine
            else []
        },
    )
    member = BundleMember(
        bundle_id=identifier,
        logical_asset_hash=digest or item.logical_asset_hash,
        artifactclass=artifactclass,
        member_path=name,
        size_bytes=item.size_bytes,
        file_sha256=digest or item.logical_asset_hash,
    )
    session.add(bundle)
    session.flush()
    session.add(member)
    session.flush()
    return member


def _copy(session: Session, member: BundleMember, pool: Any) -> Copy:
    locator = {"object": f"{member.bundle_id}-{pool.id}"}
    digest = hashlib.sha256(member.bundle_id.encode()).digest()
    copy = Copy(
        bundle_id=member.bundle_id,
        backend_id=pool.backend_id,
        pool_id=pool.id,
        native_locator=locator,
        native_locator_key=locator_key(locator),
        integrity_hash=digest,
        health=CopyHealth.OK,
        last_measured_digest=digest,
        last_measured_at=dt.datetime.now(dt.UTC),
        source=CopySource.INGEST,
    )
    session.add(copy)
    session.flush()
    session.add(
        AssetLocator(
            logical_asset_hash=member.logical_asset_hash,
            pool_id=pool.id,
            copy_id=copy.id,
            bundle_id=member.bundle_id,
            native_locator=locator,
            member_path=member.member_path,
            representation="raw-bytes",
        )
    )
    session.flush()
    return copy


def _receipt(
    session: Session,
    copy: Copy,
    at: dt.datetime,
    *,
    source: str = "fanout",
    measured: bool = True,
    failed: bool = False,
    **overrides: Any,
) -> None:
    receipt = VerifyReceipt(
        copy_id=copy.id,
        backend_id=copy.backend_id,
        expected_digest=copy.integrity_hash,
        measured_digest=copy.integrity_hash if measured else None,
        backend_ok=not failed,
        failure_kind="read-error" if failed else None,
        source=source,
        execution_id=f"{source}-{at.isoformat()}",
        producer_process="test",
        at=at,
    )
    for field, value in overrides.items():
        setattr(receipt, field, value)
    session.add(receipt)
    session.flush()


def test_buckets(session: Session) -> None:
    intake = _intake(session)
    pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
    items = [_item(session, intake, str(i), size=i + 1) for i in range(8)]
    _member(session, items[1])
    held = _member(session, items[2], status="held")
    _copy(session, held, pools[0])
    _copy(session, held, pools[1])
    _member(session, items[3], status="aborted")
    _member(session, items[4], status="held", quarantine=True)
    # Even an additional fully verified member cannot override quarantine.
    quarantine_copy = _member(session, items[4])
    verified = _member(session, items[5])
    for pool in pools:
        _copy(session, quarantine_copy, pool)
        _copy(session, verified, pool)
    _copy(session, _member(session, items[6]), pools[0])
    session.add(
        AssetDerivation(derived_item_id=items[7].id, source_item_id=items[0].id, kind="preview")
    )
    session.flush()
    result = occurrence.occurrence_coverage(session, intake)
    assert result.quarantined == CoverageCount(1, 5)
    assert result.verified == CoverageCount(1, 6)
    assert result.not_enqueued == CoverageCount(2, 5)
    assert result.enqueued == CoverageCount(3, 12)
    assert result.total == CoverageCount(7, 28)
    # Measured copies in both required pools verify nothing from a void or an
    # aborted bundle. Each status has its own delivery, so each is pinned alone.
    for status in ("void", "aborted"):
        other = _intake(session, status)
        dead = _member(session, _item(session, other, "clip.mov"), status=status)
        for pool in pools:
            _copy(session, dead, pool)
        assert occurrence.occurrence_coverage(session, other).verified == CoverageCount(0, 0), (
            status
        )
        assert occurrence._covering_copy_ids(session, other) == (), status
        if status == "void":
            # X1: a member of a void bundle is not enqueued either.
            assert occurrence.occurrence_coverage(session, other).not_enqueued == CoverageCount(
                1, 10
            )


def test_another_deliverys_copy_never_verifies(session: Session) -> None:
    pool = _add_pool(session, artifactclass="original", pool_id="a")
    a, b = _intake(session, "a"), _intake(session, "b")
    original = _item(session, a, "clip.mov")
    twin = _item(session, b, "clip.mov")
    _copy(session, _member(session, original), pool)
    assert occurrence.occurrence_coverage(session, b).verified.files == 0
    assert occurrence._covering_copy_ids(session, b) == ()
    _copy(session, _member(session, twin, artifactclass="another"), pool)
    assert occurrence.occurrence_coverage(session, b).verified.files == 0
    other = _item(session, a, "different.mov")
    _copy(session, _member(session, twin, digest=other.logical_asset_hash), pool)
    assert occurrence.occurrence_coverage(session, b).verified.files == 0
    assert occurrence.occurrence_coverage(session, a).verified.files == 1


def test_copy_qualification(session: Session) -> None:
    intake = _intake(session)
    pool = _add_pool(session, artifactclass="original", pool_id="a")
    other_pool = _add_pool(session, artifactclass="unrelated", pool_id="b")
    item = _item(session, intake, "clip.mov")
    member = _member(session, item)
    copy = _copy(session, member, pool)
    copy.last_measured_at = copy.last_measured_digest = None
    session.flush()
    assert occurrence.occurrence_coverage(session, intake).verified.files == 0, "unmeasured"
    copy.last_measured_at = dt.datetime.now(dt.UTC)
    copy.last_measured_digest = copy.integrity_hash
    for field, value in (
        ("health", CopyHealth.SUSPECT),
        ("deleted_at", dt.datetime.now(dt.UTC)),
        ("pool_id", other_pool.id),
        ("backend_id", other_pool.backend_id),
    ):
        before = getattr(copy, field)
        setattr(copy, field, value)
        session.flush()
        assert occurrence.occurrence_coverage(session, intake).verified.files == 0, field
        setattr(copy, field, before)
    session.flush()
    assert occurrence.occurrence_coverage(session, intake).verified.files == 1
    assert occurrence._covering_copy_ids(session, intake) == (copy.id,)
    # The locator, not only its copy, must name the required pool.
    locator = session.scalar(select(AssetLocator).where(AssetLocator.copy_id == copy.id))
    assert locator is not None
    locator.pool_id = other_pool.id
    session.flush()
    assert occurrence.occurrence_coverage(session, intake).verified.files == 0, "locator pool"
    locator.pool_id = pool.id
    # The copy must be a copy of the bundle its locator names.
    elsewhere = Bundle(id="elsewhere", **bundle_kwargs(seed="elsewhere"), status="sealed")
    session.add(elsewhere)
    session.flush()
    copy.bundle_id = elsewhere.id
    session.flush()
    assert occurrence.occurrence_coverage(session, intake).verified.files == 0, "copy bundle"
    copy.bundle_id = member.bundle_id
    session.flush()
    assert occurrence.occurrence_coverage(session, intake).verified.files == 1
    membership = session.scalar(select(ArtifactClassPool).where(ArtifactClassPool.pool_id == "a"))
    assert membership is not None
    membership.active = False
    session.flush()
    assert occurrence.occurrence_coverage(session, intake).verified.files == 0, "empty pools"
    assert occurrence.preview_deadline(session, intake) is None


def test_stored_name_matches_enqueue(
    session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    intake = _intake(session)
    root = tmp_path / "delivery" / "data"
    root.mkdir(parents=True)
    intake.manifest_path = str(root.parent / "manifest-sha256.txt")
    session.add(
        ArtifactClassPolicyRecord(
            artifactclass="original",
            ruleset="keep-all",
            expect="messy",
            target_bytes=1000,
            max_age_seconds=3600,
            restore_preference=[],
            min_copies=1,
            min_impl_families=1,
        )
    )
    items = []
    for name, stored in (("plain.mov", None), ("received.mov", "stored.mov"), ("empty.mov", "")):
        source = root / name
        source.write_bytes(b"x")
        metadata: dict[str, Any] = {"source_path": str(source), "payload_root": str(root)}
        if stored is not None:
            metadata["stored_member_path"] = stored
        items.append(_item(session, intake, name, metadata=metadata))
    captured = {}

    def capture(_session: Session, **kwargs: Any) -> None:
        captured.update({item.ingest_item_id: item.stored_archive_path for item in kwargs["items"]})

    monkeypatch.setattr(archive_enqueue, "scan_enqueue_batch", capture)
    archive_enqueue.enqueue_intake_batch(session, intake_id=intake.intake_id)
    names = dict(session.execute(select(IngestItem.id, occurrence._stored_name())).all())
    for item in items:
        assert names[item.id] == captured[item.id], item.as_received_path
    assert names[items[1].id] == "delivery/data/stored.mov"


def test_obligated_member_name_across_catalogue_and_enqueue(
    session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQL, direct enqueue and held selection agree on every registered spelling."""
    intake = _intake(session)
    root = tmp_path / intake.intake_id / "data"
    intake.manifest_path = str(root.parent / "manifest-sha256.txt")
    session.add(
        ArtifactClassPolicyRecord(
            artifactclass="original",
            ruleset="keep-all",
            expect="messy",
            target_bytes=1000,
            max_age_seconds=3600,
            restore_preference=[],
            min_copies=1,
            min_impl_families=1,
        )
    )
    items = []
    for received, stored, expected in (
        ("plain.mov", None, "plain.mov"),
        ("DCIM/100MSDCF/DSC09226.JPG", None, "DCIM/100MSDCF/DSC09226.JPG"),
        ("Café/über.mov", None, "Café/über.mov"),
        (r"a\\b/x\xff.mov", None, r"a\\b/x\xff.mov"),
        ("received.mov", "stored/renamed.mov", "stored/renamed.mov"),
        ("empty.mov", "", "empty.mov"),
    ):
        source = root / received
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(received.encode())
        metadata = {"source_path": str(source), "payload_root": str(root)}
        if stored is not None:
            metadata["stored_member_path"] = stored
        items.append(
            (
                _item(session, intake, received, size=source.stat().st_size, metadata=metadata),
                expected,
            )
        )

    names = dict(session.execute(select(IngestItem.id, occurrence._stored_name())).all())
    for item, expected in items:
        assert names[item.id] == obligated_member_name(intake.intake_id, expected)
        assert names[item.id] == f"{intake.intake_id}/data/{expected}"

    captured = {}

    def capture(_session: Session, **kwargs: Any) -> None:
        captured.update({item.ingest_item_id: item.stored_archive_path for item in kwargs["items"]})

    monkeypatch.setattr(archive_enqueue, "scan_enqueue_batch", capture)
    archive_enqueue.enqueue_intake_batch(session, intake_id=intake.intake_id)
    assert captured == names

    members = []
    for item, _ in items:
        member = _member(session, item, name=names[item.id])
        member.source_metadata = {"ingest_item_id": item.id}
        members.append(member)
    session.flush()
    assert archive_enqueue._held_delivery_selection(session) == []
    session.delete(members[0])
    session.flush()
    assert archive_enqueue._held_delivery_selection(session) == ["delivery"]


def test_old_shape_copy_does_not_cover_original(session: Session) -> None:
    """A verified copy counts once its member has the obligated name."""
    intake = _intake(session)
    pool = _add_pool(session, artifactclass="original", pool_id="a")
    item = _item(session, intake, "x.mov")
    _copy(session, _member(session, item, name="delivery/x.mov"), pool)
    coverage = occurrence.occurrence_coverage(session, intake)
    assert coverage.verified.files == 0
    assert coverage.not_enqueued.files == 1
    _copy(session, _member(session, item, name=obligated_member_name("delivery", "x.mov")), pool)
    coverage = occurrence.occurrence_coverage(session, intake)
    assert coverage.verified.files == 1
    assert coverage.total.files == 1


def test_set_based() -> None:
    measured = []
    for size in (10, 1000):
        engine = make_engine("sqlite:///:memory:")
        create_all(engine)
        with Session(engine) as session:
            intake = _intake(session)
            _add_pool(session, artifactclass="original", pool_id="a")
            for i in range(size):
                _item(session, intake, str(i))
            counts = []
            statements = []

            def count(
                _conn: Any,
                _cursor: Any,
                statement: str,
                *_args: Any,
                statements: list[str] = statements,
            ) -> None:
                statements.append(statement)

            event.listen(engine, "before_cursor_execute", count)
            try:
                for call in (
                    occurrence.occurrence_coverage,
                    occurrence._covering_copy_ids,
                    occurrence.preview_deadline,
                    occurrence.coverage_times,
                ):
                    statements.clear()
                    call(session, intake)
                    counts.append(len(statements))
            finally:
                event.remove(engine, "before_cursor_execute", count)
            measured.append(counts)
        engine.dispose()
    assert measured[0] == measured[1]
    assert all(count > 0 for count in measured[0])


def test_holds_and_refusals(session: Session) -> None:
    intake = _intake(session)
    assert occurrence.occurrence_coverage_holds(session, intake) == []
    assert occurrence.preview_deadline(session, intake) is None
    _item(session, intake, "missing")
    quarantined = _item(session, intake, "quarantined")
    _member(session, quarantined, status="held", quarantine=True)
    assert occurrence.occurrence_coverage_holds(session, intake) == [
        "occurrence-not-on-tape:2",
        "occurrence-quarantined:1",
    ]
    intake.handover_team_root = None
    for call in (
        occurrence.occurrence_coverage,
        occurrence.occurrence_coverage_holds,
        occurrence.preview_deadline,
    ):
        with pytest.raises(ValueError, match="handover obligation"):
            call(session, intake)


def test_deadline_first_clean_receipt(session: Session) -> None:
    from sutradhara.backend.port import VerifyResult
    from sutradhara.evidence_recorder import record_unmeasured_promotion

    intake = _intake(session)
    pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
    item = _item(session, intake, "clip.mov")
    member = _member(session, item)
    copies = [_copy(session, member, pool) for pool in pools]
    t0 = dt.datetime(2026, 11, 20, tzinfo=dt.UTC)
    t1 = t0 + dt.timedelta(hours=2)
    for copy, at in zip(copies, (t0, t1), strict=True):
        _receipt(session, copy, at)
    expected = t1 + dt.timedelta(hours=24)
    assert occurrence.preview_deadline(session, intake) == expected
    assert occurrence.preview_deadline(session, intake).tzinfo == dt.UTC
    _receipt(session, copies[1], t1 + dt.timedelta(hours=5), source="restore")
    assert occurrence.preview_deadline(session, intake) == expected, "restore receipt"
    _receipt(session, copies[1], t1 + dt.timedelta(hours=6), source="scrub", measured=False)
    assert occurrence.preview_deadline(session, intake) == expected, "scrub receipt"
    _receipt(session, copies[1], t0 - dt.timedelta(hours=1), failed=True)
    assert occurrence.preview_deadline(session, intake) == expected, "failed receipt"
    _receipt(session, copies[1], t1 + dt.timedelta(hours=7), source="verify-job", measured=False)
    assert occurrence.preview_deadline(session, intake) == expected, "unmeasured receipt"
    # Before pool b's clean receipt at t1, three receipts on the same copy each
    # fail exactly one clean-receipt condition; none becomes its first receipt.
    for minutes, (condition, fields) in enumerate(
        (
            ("digest", {"measured_digest": hashlib.sha256(b"another").digest()}),
            ("backend_ok", {"backend_ok": False}),
            ("failure_kind", {"failure_kind": "read-error"}),
        ),
        start=1,
    ):
        _receipt(session, copies[1], t1 - dt.timedelta(minutes=minutes), **fields)
        assert occurrence.preview_deadline(session, intake) == expected, condition
    missing = _item(session, intake, "uncovered")
    assert occurrence.preview_deadline(session, intake) is None
    session.delete(missing)
    session.flush()
    record_unmeasured_promotion(
        session,
        copies[1],
        VerifyResult(ok=True, measured=False),
        source="verify-job",
        execution_id="promotion",
    )
    assert occurrence.preview_deadline(session, intake) is None


def test_only_a_sealed_bundle_covers(session: Session) -> None:
    """H16: a copy measured before its bundle seals covers nothing."""
    pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
    for status in ("open", "flushing", "sealed"):
        intake = _intake(session, status)
        member = _member(session, _item(session, intake, "clip.mov"), status=status)
        copies = [_copy(session, member, pool) for pool in pools]
        coverage = occurrence.occurrence_coverage(session, intake)
        if status == "sealed":
            assert coverage.verified == CoverageCount(1, 10)
            assert occurrence._covering_copy_ids(session, intake) == tuple(c.id for c in copies)
            continue
        assert coverage.verified == CoverageCount(0, 0), status
        assert occurrence._covering_copy_ids(session, intake) == (), status
        assert coverage.enqueued == CoverageCount(1, 10), status


def test_receipt_rows(session: Session) -> None:
    """H11's query: one row per original, bound to its lowest covering copy."""
    intake = _intake(session)
    # Pool b is added first, so a file covered in both has its lower copy id there.
    b = _add_pool(session, artifactclass="original", pool_id="b")
    a = _add_pool(session, artifactclass="original", pool_id="a")
    plain = _item(session, intake, "b-plain.mov", size=3)
    stored = _item(
        session, intake, "a-received.mov", size=4, metadata={"stored_member_path": "kept/s.mov"}
    )
    uncovered = _item(session, intake, "c-uncovered.mov", size=5)
    derived = _item(session, intake, "d-derived.jpg", size=6)
    session.add(
        AssetDerivation(derived_item_id=derived.id, source_item_id=plain.id, kind="preview")
    )
    plain_member = _member(session, plain)
    low = _copy(session, plain_member, b)
    high = _copy(session, plain_member, a)
    low.native_locator = {**low.native_locator, "tape_uuid": "tape-b"}
    # Covered in one required pool only: still a row, for the rows are not a gate.
    stored_member = _member(session, stored, name="delivery/data/kept/s.mov")
    only = _copy(session, stored_member, a)
    _copy(session, _member(session, derived), a)
    session.flush()
    assert low.id < high.id
    rows = occurrence._receipt_rows(session, intake)
    by_path = {row.as_received_path: row for row in rows}
    assert by_path["b-plain.mov"].copy_id == low.id, "lowest covering copy id"
    assert [row.as_received_path for row in rows] == [
        "a-received.mov",
        "b-plain.mov",
        "c-uncovered.mov",
    ]
    assert [tuple(row) for row in rows] == [
        (
            "a-received.mov",
            "delivery/data/kept/s.mov",
            stored.logical_asset_hash,
            4,
            only.id,
            stored_member.bundle_id,
            only.native_locator,
        ),
        (
            "b-plain.mov",
            "delivery/data/b-plain.mov",
            plain.logical_asset_hash,
            3,
            low.id,
            plain_member.bundle_id,
            {"object": f"{plain_member.bundle_id}-b", "tape_uuid": "tape-b"},
        ),
        (
            "c-uncovered.mov",
            "delivery/data/c-uncovered.mov",
            uncovered.logical_asset_hash,
            5,
            None,
            None,
            None,
        ),
    ]
    # A covering copy that stops qualifying leaves the other pool's copy.
    low.health = CopyHealth.SUSPECT
    session.flush()
    assert {r.as_received_path: r.copy_id for r in occurrence._receipt_rows(session, intake)}[
        "b-plain.mov"
    ] == high.id


def test_covering_copy_figures(session: Session) -> None:
    """FR2 T8b: each covering copy with three figures of the originals it covers."""
    intake = _intake(session)
    pool = _add_pool(session, artifactclass="original", pool_id="a")
    x, y, z = (_item(session, intake, name) for name in ("x.mov", "y.mov", "z.mov"))
    # Ids on both sides of the modulus, so that the remainders are not the ids.
    x.id, y.id, z.id = 7, 46337 + 3, 2 * 46337 + 11
    session.flush()
    first = _member(session, x)
    both = _copy(session, first, pool)
    # The same copy covers y too: a member of its bundle and a locator on it.
    name = obligated_member_name(y.intake_id, y.as_received_path)
    session.add(
        BundleMember(
            bundle_id=first.bundle_id,
            logical_asset_hash=y.logical_asset_hash,
            artifactclass=y.artifactclass,
            member_path=name,
            size_bytes=y.size_bytes,
            file_sha256=y.logical_asset_hash,
        )
    )
    session.add(
        AssetLocator(
            logical_asset_hash=y.logical_asset_hash,
            pool_id=pool.id,
            copy_id=both.id,
            bundle_id=first.bundle_id,
            native_locator=both.native_locator,
            member_path=name,
            representation="raw-bytes",
        )
    )
    one = _copy(session, _member(session, z), pool)
    session.flush()
    assert both.id < one.id

    def figures(*ids: int) -> tuple[int, int, int]:
        return len(ids), sum(ids), sum((number % 46337) ** 2 for number in ids)

    assert occurrence._covering_copy_figures(session, intake) == (
        (both.id, *figures(x.id, y.id)),
        (one.id, *figures(z.id)),
    ), "the figures"
    assert figures(x.id, y.id) == (2, 46347, 49 + 9)
    assert occurrence._covering_copy_ids(session, intake) == (both.id, one.id)


def test_coverage_times(session: Session) -> None:
    """Independent pair completeness and minima, including a backend-rejected digest."""
    from sutradhara.occurrence import CoverageTimes, coverage_times

    base = dt.datetime(2026, 12, 1, tzinfo=dt.UTC)
    t = [base + dt.timedelta(hours=i) for i in range(12)]
    intake = _intake(session)
    pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
    assert coverage_times(session, intake) == CoverageTimes(None, None)
    items = [_item(session, intake, name) for name in ("a.mov", "b.mov")]
    members = [_member(session, item) for item in items]
    for i, member in enumerate(members):
        for j, pool in enumerate(pools):
            copy = _copy(session, member, pool)
            copy.first_observed_at = t[3] if (i, j) == (1, 1) else t[1]
            if (i, j) == (1, 1):
                _receipt(session, copy, t[4], backend_ok=False)
                _receipt(session, copy, t[6])
                _receipt(session, copy, t[8], source="restore")
                _receipt(session, copy, t[9], source="scrub", measured=False)
                # A second locator covers this very same original/pool pair.
                later = _copy(session, _member(session, items[1]), pool)
                later.first_observed_at = t[9]
                _receipt(session, later, t[10])
            else:
                _receipt(session, copy, t[2])
    session.flush()
    result = coverage_times(session, intake)
    assert result.checked_at == t[6]
    assert result.written_at == t[3]
    uncovered = _item(session, intake, "uncovered.mov")
    assert coverage_times(session, intake) == CoverageTimes(None, None)
    member = _member(session, uncovered)
    for i, pool in enumerate(pools):
        copy = _copy(session, member, pool)
        copy.first_observed_at = t[4]
        if i == 0:
            _receipt(session, copy, t[5])
    session.flush()
    result = coverage_times(session, intake)
    assert result.written_at == t[4]
    assert result.checked_at is None
    no_pools = _intake(session, "no-pools")
    _item(session, no_pools, "orphan.mov", artifactclass="unconfigured")
    assert coverage_times(session, no_pools) == CoverageTimes(None, None)
    no_pools.handover_team_root = None
    with pytest.raises(ValueError, match="requires a handover obligation"):
        coverage_times(session, no_pools)
