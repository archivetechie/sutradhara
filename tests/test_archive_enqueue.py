"""Enqueue-batch scanning: per-(class, tree root) scans, verdicts, routing.

Every test names the failure it guards. The batch scan closes the P1 gate
condition C4: scanning under ONE representative class's ruleset — or against
a single file's basename — is a preservation-correctness inversion, and both
shapes are pinned here as regressions.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from functools import partial
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, select

from sutradhara.archive_enqueue import (
    ArchiveEnqueueError,
    BatchScanHeld,
    EnqueueItem,
    enqueue_intake_batch,
    scan_enqueue_batch,
)
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    Backend,
    Bundle,
    BundleMember,
    ExclusionRecord,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
)
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.catalog.types import BackendKind, BackendTier, IntakeSourceKind, IntakeStatus
from sutradhara.occurrence import obligated_member_name
from sutradhara.sealing.port import Representation


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


def _digest(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def _install_pool(s) -> None:
    backend = Backend(
        name="rem",
        kind=BackendKind.REM_TAPE,
        tier=BackendTier.SELF_DESCRIBING,
    )
    s.add(backend)
    s.flush()
    s.add(
        Pool(
            id="shared-pool",
            backend_id=backend.id,
            representation=Representation.REM_OBJECT_V1.value,
        )
    )
    s.flush()


def _install_class(
    s,
    artifactclass: str,
    *,
    ruleset: str,
    expect: str = "messy",
    target_bytes: int = 1 << 30,
) -> ArtifactClassPolicyRecord:
    policy = ArtifactClassPolicyRecord(
        artifactclass=artifactclass,
        ruleset=ruleset,
        expect=expect,
        target_bytes=target_bytes,
        max_age_seconds=3600,
        restore_preference=["shared-pool"],
    )
    s.add(policy)
    s.add(ArtifactClassPool(artifactclass=artifactclass, pool_id="shared-pool", active=True))
    s.flush()
    return policy


def _write_tree(root: Path, files: dict[str, bytes]) -> dict[str, Path]:
    paths: dict[str, Path] = {}
    for rel, data in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        paths[rel] = path
    return paths


class _ScanBoundary:
    """Mocked ``run_rem_archive_scan`` process boundary."""

    def __init__(self, reports: dict[str | None, dict[str, Any]] | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.reports = reports or {}

    def __call__(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        ruleset = kwargs.get("ruleset")
        key = None if ruleset is None else str(ruleset)
        return self.reports.get(key, {"clusters": [], "exclusions": []})


def test_batch_scans_the_tree_root_never_single_files(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Guards the round-4 inversion: rules match paths relative to the scan
    root, so a per-file scan sees only basenames and path-scoped exclusion
    rules silently stop firing. The batch must hand rem the TREE ROOT, once."""
    root = tmp_path / "data"
    files = {
        "day-1/a.bin": b"alpha",
        "day-1/b.bin": b"beta",
        "day-2/c.bin": b"gamma",
    }
    paths = _write_tree(root, files)
    scan = _ScanBoundary()
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", scan)

    with session_scope(engine) as s:
        _install_pool(s)
        policy = _install_class(s, "photos", ruleset="rules-photos.toml")
        items = [
            EnqueueItem(
                logical_asset_hash=_digest(data),
                source_path=paths[rel],
                member_path=rel,
            )
            for rel, data in files.items()
        ]
        result = scan_enqueue_batch(
            s,
            artifactclass="photos",
            policy=policy,
            scan_root=root,
            items=items,
            staging_root=tmp_path / "stage",
        )
        assert len(result.enqueued) == 3

    # One scan for the whole batch, over the root — not one per file.
    assert len(scan.calls) == 1
    assert scan.calls[0]["inputs"] == [root]
    assert str(scan.calls[0]["ruleset"]) == "rules-photos.toml"


def test_each_class_scans_under_its_own_ruleset(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Guards the C4 hazard: a multi-class batch scanned under ONE
    representative class's ruleset. Each (class, root) pair gets its own
    scan invocation with its own ruleset."""
    root = tmp_path / "data"
    paths = _write_tree(root, {"a.jpg": b"photo-bytes", "a.wav": b"audio-bytes"})
    scan = _ScanBoundary()
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", scan)

    with session_scope(engine) as s:
        _install_pool(s)
        photo_policy = _install_class(s, "photos", ruleset="rules-photos.toml")
        audio_policy = _install_class(s, "audio", ruleset="rules-audio.toml")
        for policy, rel, data in (
            (photo_policy, "a.jpg", b"photo-bytes"),
            (audio_policy, "a.wav", b"audio-bytes"),
        ):
            scan_enqueue_batch(
                s,
                artifactclass=policy.artifactclass,
                policy=policy,
                scan_root=root,
                items=[
                    EnqueueItem(
                        logical_asset_hash=_digest(data),
                        source_path=paths[rel],
                        member_path=rel,
                    )
                ],
                staging_root=tmp_path / "stage",
            )

    invocations = {str(call["ruleset"]) for call in scan.calls}
    assert invocations == {"rules-photos.toml", "rules-audio.toml"}
    assert all(call["inputs"] == [root] for call in scan.calls)


def test_path_scoped_exclusion_rule_fires_for_batch_scanned_tree(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The round-4 inversion case, pinned: a path-scoped exclusion cluster
    ("tmp/") reported for the scanned tree keeps its members OUT of the
    accumulator, exactly as the pre-change flush-time scan excluded them."""
    root = tmp_path / "data"
    files = {
        "tmp/scratch.bin": b"scratch",
        "keep/a.bin": b"keeper",
    }
    paths = _write_tree(root, files)
    scan = _ScanBoundary(
        reports={
            "rules-photos.toml": {
                "clusters": [],
                "exclusions": [
                    {
                        "prefix": "tmp/",
                        "reason": "exclude-rule",
                        "count": 1,
                        "bytes_total": 7,
                        "samples": ["tmp/scratch.bin"],
                    }
                ],
            }
        }
    )
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", scan)

    with session_scope(engine) as s:
        _install_pool(s)
        policy = _install_class(s, "photos", ruleset="rules-photos.toml")
        items = [
            EnqueueItem(
                logical_asset_hash=_digest(data),
                source_path=paths[rel],
                member_path=rel,
            )
            for rel, data in files.items()
        ]
        result = scan_enqueue_batch(
            s,
            artifactclass="photos",
            policy=policy,
            scan_root=root,
            items=items,
            staging_root=tmp_path / "stage",
        )
        assert [member.member_path for member in result.enqueued] == ["keep/a.bin"]
        assert result.excluded_prefixes == ("tmp/",)
        member_paths = set(s.scalars(select(BundleMember.member_path)))
        assert member_paths == {"keep/a.bin"}


def test_cluster_exclusion_rows_carry_null_hash_prefix_and_scan_identity(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cluster exclusions arrive as prefix clusters with no digests and a
    never-ingested file has no LogicalAsset row: the recorded row must carry
    a NULL hash, the prefix, and the (class, root) scan identity — and a
    re-run of the same batch must not duplicate it."""
    root = tmp_path / "data"
    files = {"tmp/junk.bin": b"junk", "keep/a.bin": b"keeper"}
    paths = _write_tree(root, files)
    scan = _ScanBoundary(
        reports={
            "rules-photos.toml": {
                "clusters": [],
                "exclusions": [
                    {
                        "prefix": "tmp/",
                        "reason": "exclude-rule",
                        "count": 1,
                        "bytes_total": 4,
                        "samples": ["tmp/junk.bin"],
                    }
                ],
            }
        }
    )
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", scan)

    with session_scope(engine) as s:
        _install_pool(s)
        policy = _install_class(s, "photos", ruleset="rules-photos.toml")
        items = [
            EnqueueItem(
                logical_asset_hash=_digest(data),
                source_path=paths[rel],
                member_path=rel,
            )
            for rel, data in files.items()
        ]
        for _ in range(2):  # second run must be idempotent on the cluster row
            scan_enqueue_batch(
                s,
                artifactclass="photos",
                policy=policy,
                scan_root=root,
                items=items,
                staging_root=tmp_path / "stage",
            )
        rows = list(s.scalars(select(ExclusionRecord)))
        assert len(rows) == 1
        [row] = rows
        assert row.logical_asset_hash is None
        assert row.path == "tmp/"
        assert row.artifactclass == "photos"
        assert row.reason == "exclude-rule"
        assert row.ruleset_name == "rules-photos.toml"
        assert row.detail is not None
        assert row.detail["scan_root"] == str(root)
        assert row.detail["prefix"] == "tmp/"


def test_blob_verdict_recorded_and_routed_off_the_accumulator(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blob verdict must be durably recorded and its subtree withheld from
    the group accumulator (routed to the funnel path); silently bundling a
    blob-verdict subtree would re-open rule-driven blob-wrapping for group
    flushes, which is out of scope by design."""
    root = tmp_path / "data"
    files = {"proj.fcpbundle/inner.bin": b"opaque", "keep/a.bin": b"keeper"}
    paths = _write_tree(root, files)
    scan = _ScanBoundary(
        reports={
            "rules-photos.toml": {
                "clusters": [
                    {
                        "prefix": "proj.fcpbundle/",
                        "reason": "blob-rule",
                        "count": 1,
                        "bytes_total": 6,
                        "samples": ["proj.fcpbundle/inner.bin"],
                    }
                ],
                "exclusions": [],
            }
        }
    )
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", scan)
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "sutradhara.archive_enqueue.emit_structured_event",
        lambda name, **fields: events.append((name, fields)),
    )

    with session_scope(engine) as s:
        _install_pool(s)
        policy = _install_class(s, "photos", ruleset="rules-photos.toml")
        items = [
            EnqueueItem(
                logical_asset_hash=_digest(data),
                source_path=paths[rel],
                member_path=rel,
            )
            for rel, data in files.items()
        ]
        result = scan_enqueue_batch(
            s,
            artifactclass="photos",
            policy=policy,
            scan_root=root,
            items=items,
            staging_root=tmp_path / "stage",
        )
        assert [member.member_path for member in result.enqueued] == ["keep/a.bin"]
        assert result.blob_prefixes == ("proj.fcpbundle/",)
        [row] = list(s.scalars(select(ExclusionRecord)))
        assert row.reason == "blob-rule"
        assert row.logical_asset_hash is None
        assert row.detail is not None
        assert row.detail["routed_to"] == "cloud-blob"
    assert [name for name, _ in events] == ["enqueue_blob_routed"]


def test_compliant_expect_batch_refuses_on_deviations_touching_nothing(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Migrated flush-time hold gate: a compliant-expect class whose scan
    reports deviations must refuse the batch BEFORE anything lands — holding
    the shared group accumulator would gate other classes' durability on one
    class's review latency."""
    root = tmp_path / "data"
    paths = _write_tree(root, {"a.bin": b"alpha"})
    scan = _ScanBoundary(
        reports={
            "rules-photos.toml": {
                "clusters": [
                    {
                        "prefix": "a.bin",
                        "reason": "unsupported-entry",
                        "count": 1,
                        "bytes_total": 5,
                        "samples": ["a.bin"],
                    }
                ],
                "exclusions": [],
            }
        }
    )
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", scan)

    with session_scope(engine) as s:
        _install_pool(s)
        policy = _install_class(s, "photos", ruleset="rules-photos.toml", expect="compliant")
        with pytest.raises(BatchScanHeld) as held:
            scan_enqueue_batch(
                s,
                artifactclass="photos",
                policy=policy,
                scan_root=root,
                items=[
                    EnqueueItem(
                        logical_asset_hash=_digest(b"alpha"),
                        source_path=paths["a.bin"],
                        member_path="a.bin",
                    )
                ],
                staging_root=tmp_path / "stage",
            )
        assert held.value.summary["clusters"][0]["reason"] == "unsupported-entry"
        assert list(s.scalars(select(Bundle))) == []
        assert list(s.scalars(select(BundleMember))) == []
        assert list(s.scalars(select(ExclusionRecord))) == []


def test_intake_batch_enqueue_over_fixture_tree(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The intake side had no batch enqueue at all (the CLI was
    file-at-a-time). The new batch anchors on (IngestItem.artifactclass,
    Intake.manifest_path.parent/'data'), scans once per class over that
    root, and preserves tree-relative member paths."""
    intake_root = tmp_path / "intake-1"
    data_root = intake_root / "data"
    files = {
        "day-1/a.jpg": b"photo-a",
        "day-1/b.jpg": b"photo-b",
        "audio/a.wav": b"audio-a",
    }
    _write_tree(data_root, files)
    (intake_root / "manifest-sha256.txt").write_text("stub\n")
    scan = _ScanBoundary()
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", scan)

    with session_scope(engine) as s:
        _install_pool(s)
        _install_class(s, "photos", ruleset="rules-photos.toml")
        _install_class(s, "audio", ruleset="rules-audio.toml")
        intake = Intake(
            intake_id="intake-1",
            operator="op",
            source_kind=IntakeSourceKind.CARD,
            artifactclass="photos",
            manifest_path=str(intake_root / "manifest-sha256.txt"),
            status=IntakeStatus.REGISTERED,
        )
        s.add(intake)
        for data in files.values():
            digest = _digest(data)
            if s.get(LogicalAsset, digest) is None:
                s.add(LogicalAsset(content_sha256=digest, size_bytes=len(data)))
        s.flush()
        for rel, data in files.items():
            s.add(
                IngestItem(
                    intake_id="intake-1",
                    logical_asset_hash=_digest(data),
                    as_received_path=rel,
                    virtual_path=rel,
                    size_bytes=len(data),
                    artifactclass="audio" if rel.startswith("audio/") else "photos",
                )
            )
        s.flush()

        results = enqueue_intake_batch(s, intake_id="intake-1")

        assert [result.artifactclass for result in results] == ["audio", "photos"]
        by_class = {result.artifactclass: result for result in results}
        assert {m.member_path for m in by_class["photos"].enqueued} == {
            "day-1/a.jpg",
            "day-1/b.jpg",
        }
        assert {m.member_path for m in by_class["audio"].enqueued} == {"audio/a.wav"}
        # Members of one class share one accumulator bundle.
        photo_bundles = {m.bundle_id for m in by_class["photos"].enqueued}
        assert len(photo_bundles) == 1
        members = list(s.scalars(select(BundleMember)))
        assert {m.member_path for m in members} == set(files)

    # One scan per (class, root): two classes, three files, two invocations,
    # each over the intake data root.
    assert len(scan.calls) == 2
    assert {str(call["ruleset"]) for call in scan.calls} == {
        "rules-photos.toml",
        "rules-audio.toml",
    }
    assert all(call["inputs"] == [data_root.resolve()] for call in scan.calls)


def test_intake_batch_requires_registered_intake_with_manifest(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """The scan-root anchor is the manifest's data dir; an unregistered or
    manifest-less intake must refuse loudly instead of guessing a root."""
    with session_scope(engine) as s:
        s.add(
            Intake(
                intake_id="intake-x",
                operator="op",
                source_kind=IntakeSourceKind.CARD,
                artifactclass="photos",
                manifest_path=None,
                status=IntakeStatus.REGISTERED,
            )
        )
        s.flush()
        with pytest.raises(ArchiveEnqueueError, match="manifest_path"):
            enqueue_intake_batch(s, intake_id="intake-x")
        with pytest.raises(ArchiveEnqueueError, match="no intake"):
            enqueue_intake_batch(s, intake_id="missing")


def _c2_register_bag(engine, root, files, *, obligated=True, artifactclass="photos"):
    """Register actual physical names through receive's canonical BagIt writer."""
    import datetime as dt
    import json

    from sutradhara.intake import register_intake
    from sutradhara_receive import bag_info_metadata, hash_payload_tree, write_bagit_files

    _write_tree(root / "data", files)
    (root / "intake.json").write_text(
        json.dumps({"intake_id": root.name, "operator": "C2", "source_kind": "card"})
    )
    receipts = hash_payload_tree(root / "data")
    write_bagit_files(
        root,
        entries={entry.relpath: entry.sha256_hex for entry in receipts},
        metadata=bag_info_metadata(
            intake_id=root.name,
            source_kind="card",
            operator="C2",
            source_ref=None,
            artifactclass=artifactclass,
            label=root.name,
            started_at=dt.datetime(2026, 11, 24, tzinfo=dt.UTC),
            file_count=len(receipts),
            total_bytes=sum(entry.size_bytes for entry in receipts),
            skipped_count=0,
        ),
    )
    with session_scope(engine) as session:
        outcome = register_intake(session, root, cloud_backend_name="none")
        assert outcome.status == "registered", outcome
        intake = session.get(Intake, root.name)
        intake.handover_team_root = "/team" if obligated else None
    return receipts


def _c2_cli_catalog(tmp_path, monkeypatch, *, target=200):
    """Provide a durable isolated catalogue and a dedicated hand-over pool."""
    eng = make_engine(f"sqlite:///{tmp_path / 'c2.db'}")
    create_all(eng)
    with session_scope(eng) as session:
        _install_pool(session)
        policy = _install_class(session, "photos", ruleset="", target_bytes=target)
        policy.handover_team_root = "/team"
        policy.handover_name_rule = "label-or-id"
    monkeypatch.setattr("sutradhara.cli.archive.make_engine", lambda: eng)
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", _ScanBoundary())
    return eng


_C2_TAG_FILES = ("bag-info.txt", "bagit.txt", "manifest-sha256.txt", "tagmanifest-sha256.txt")


def _c2_tag_names(*identifiers):
    """The tag members each obligated delivery gains beside its originals."""
    return {f"{identifier}/{name}" for identifier in identifiers for name in _C2_TAG_FILES}


def _c2_tag_bytes(root):
    """The bytes a delivery's tag set adds to each bundle that holds it."""
    return sum((root / name).stat().st_size for name in _C2_TAG_FILES)


def _c2_direct_row_tags(root, entries):
    """Give a directly inserted obligated delivery real tag files; return its manifest digest."""
    import datetime as dt

    from sutradhara_receive import bag_info_metadata, write_bagit_files

    write_bagit_files(
        root,
        entries=entries,
        metadata=bag_info_metadata(
            intake_id=root.name,
            source_kind="card",
            operator="C2",
            source_ref=None,
            artifactclass="photos",
            label=root.name,
            started_at=dt.datetime(2026, 11, 24, tzinfo=dt.UTC),
            file_count=len(entries),
            total_bytes=0,
            skipped_count=0,
        ),
    )
    return hashlib.sha256((root / "manifest-sha256.txt").read_bytes()).hexdigest()


def test_cap_8000_splits_a_large_delivery_across_batches(tmp_path, monkeypatch):
    """The held pass rolls at 8,000 total members, including early chunk tags.

    Each resulting batch also keeps the delivery's complete BagIt tag set,
    including the batch whose archive_id marks it closed to further data.
    """
    from sutradhara import archive_bundle, archive_sweeper
    from sutradhara.archive_enqueue import enqueue_held_deliveries

    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=1 << 30)
    identifier = "cap-8000"
    files = {f"{index:05d}.bin": bytes([index % 256]) for index in range(8_001)}
    try:
        _c2_register_bag(eng, tmp_path / identifier, files)
        with session_scope(eng) as session:
            assert session.get(Intake, identifier).retention_state == "held"
            assert enqueue_held_deliveries(session) == [identifier]

        with session_scope(eng) as session:
            by_bundle: dict[str, set[str]] = {}
            for bundle_id, name in session.execute(
                select(BundleMember.bundle_id, BundleMember.member_path)
            ):
                by_bundle.setdefault(bundle_id, set()).add(name)
            data_names = {obligated_member_name(identifier, name) for name in files}
            data_counts = {
                bundle_id: len(names & data_names)
                for bundle_id, names in by_bundle.items()
                if names & data_names
            }
            assert len(data_counts) == 2, data_counts
            first = next(
                bundle_id
                for bundle_id, names in by_bundle.items()
                if obligated_member_name(identifier, "00000.bin") in names
            )
            last_name = obligated_member_name(identifier, "08000.bin")
            second = next(bundle_id for bundle_id, names in by_bundle.items() if last_name in names)
            assert data_counts[first] == 7_996
            assert data_counts[second] == 5
            assert max(data_counts.values()) <= 8_000
            totals = dict(session.execute(select(Bundle.id, Bundle.member_count)).all())
            assert totals[first] == archive_bundle.BUNDLE_MEMBER_LIMIT
            assert totals[second] == 9
            marks = dict(session.execute(select(Bundle.id, Bundle.archive_id)).all())
            assert marks[first] is not None
            assert marks[second] is None
            tags = _c2_tag_names(identifier)
            assert set(by_bundle) == {first, second}
            last_names = {
                obligated_member_name(identifier, f"{index:05d}.bin")
                for index in range(7_996, 8_001)
            }
            assert by_bundle[first] == (data_names - last_names) | tags
            assert by_bundle[second] == last_names | tags
            assert archive_bundle.BUNDLE_MEMBER_LIMIT == archive_sweeper.BUNDLE_MEMBER_LIMIT == 8000
    finally:
        eng.dispose()


def test_old_shape_member_is_reenqueued(tmp_path, monkeypatch):
    """A held original with only its former name still needs its canonical member."""
    from sutradhara.archive_enqueue import _held_delivery_selection, enqueue_held_deliveries

    eng = _c2_cli_catalog(tmp_path, monkeypatch)
    _c2_register_bag(eng, tmp_path / "olddel", {"a.bin": b"alpha"})
    with session_scope(eng) as session:
        enqueue_intake_batch(session, intake_id="olddel")
        member = session.scalars(
            select(BundleMember).where(
                BundleMember.member_path == obligated_member_name("olddel", "a.bin")
            )
        ).one()
        old_id, old_bundle = member.id, member.bundle_id
        member.member_path = "olddel/a.bin"
        member.source_metadata = {
            **member.source_metadata,
            "stored_member_path": member.member_path,
        }
    with session_scope(eng) as session:
        assert _held_delivery_selection(session) == ["olddel"]
        assert enqueue_held_deliveries(session) == ["olddel"]
    with session_scope(eng) as session:
        names = set(session.scalars(select(BundleMember.member_path)))
        assert names == {
            "olddel/a.bin",
            obligated_member_name("olddel", "a.bin"),
            *_c2_tag_names("olddel"),
        }
        old = session.get(BundleMember, old_id)
        assert old is not None
        assert (old.id, old.member_path, old.bundle_id) == (old_id, "olddel/a.bin", old_bundle)
    eng.dispose()


def test_payload_tag_name_stays_under_data(tmp_path, monkeypatch):
    """A payload bag-info.txt occupies a different path from the package tag."""
    eng = _c2_cli_catalog(tmp_path, monkeypatch)
    _c2_register_bag(eng, tmp_path / "bagdel", {"bag-info.txt": b"payload", "x/y.bin": b"y"})
    with session_scope(eng) as session:
        enqueue_intake_batch(session, intake_id="bagdel")
        names = sorted(session.scalars(select(BundleMember.member_path)))
        assert names == sorted(
            ["bagdel/data/bag-info.txt", "bagdel/data/x/y.bin", *_c2_tag_names("bagdel")]
        )
        assert all(name.startswith("bagdel/data/") for name in names if "/data/" in name)
    eng.dispose()


@pytest.mark.parametrize("phase", ["initial", "display"])
def test_fr3_scan_root_eio_stops_held_pass(tmp_path, monkeypatch, phase):
    """A one-shot scan-root lstat EIO escapes before a later delivery is visited."""
    import errno
    import os

    import sutradhara.archive_enqueue as enqueue

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    for identifier in ("a-first", "z-next"):
        _c2_register_bag(engine, tmp_path / identifier, {"member.bin": b"payload"})
    alias = tmp_path / "scan-alias"
    alias.symlink_to(tmp_path / "a-first", target_is_directory=True)
    with session_scope(engine) as session:
        manifest_parent = alias if phase == "initial" else alias / "missing"
        session.get(Intake, "a-first").manifest_path = str(manifest_parent / "manifest-sha256.txt")
    failure = OSError(errno.EIO, "one-shot scan lstat EIO", str(alias))
    actual_lstat, actual_enqueue = os.lstat, enqueue.enqueue_intake_batch
    faults, visits, resolutions = [], [], []

    def injected(path, *args, **kwargs):
        if os.fspath(path) == str(alias):
            resolutions.append(path)
            if len(resolutions) == (1 if phase == "initial" else 2):
                faults.append(path)
                raise failure
        return actual_lstat(path, *args, **kwargs)

    def visit(session, **kwargs):
        visits.append(kwargs["intake_id"])
        # A real pending change proves rollback of the failed visit.
        session.get(Intake, kwargs["intake_id"]).operator = "must-roll-back"
        return actual_enqueue(session, **kwargs)

    monkeypatch.setattr(os, "lstat", injected)
    monkeypatch.setattr(enqueue, "enqueue_intake_batch", visit)
    caught = None
    with session_scope(engine) as session:
        try:
            enqueue.enqueue_held_deliveries(session)
        except Exception as exc:
            caught = exc
    assert caught is failure
    assert len(faults) == 1
    assert visits == ["a-first"]
    with session_scope(engine) as session:
        assert list(session.scalars(select(BundleMember))) == []
        assert session.get(Intake, "a-first").operator == "C2"
        assert session.get(Intake, "a-first").retention_state == "held"
    engine.dispose()


@pytest.mark.parametrize(
    "kind", ["missing", "parent-file", "root-file", "dangling", "dangling-parent"]
)
def test_fr3_scan_root_missing_display(tmp_path, monkeypatch, kind):
    """Strict root failures keep the existing full resolved missing-root diagnostic."""
    import sutradhara.archive_enqueue as enqueue

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    _c2_register_bag(engine, tmp_path / "missing-root", {"member": b"payload"})
    target = tmp_path / "target"
    target.mkdir()
    alias = tmp_path / "alias"
    alias_target = target / "gone" if kind.startswith("dangling") else target
    alias.symlink_to(alias_target, target_is_directory=True)
    manifest_parent = (
        alias / ".." / "unavailable" if kind == "dangling-parent" else alias / "unavailable"
    )
    display_parent = target if kind == "dangling-parent" else alias_target
    if kind == "parent-file":
        (target / "unavailable").write_bytes(b"file")
    elif kind == "root-file":
        (target / "unavailable").mkdir()
        (target / "unavailable" / "data").write_bytes(b"file")
    with session_scope(engine) as session:
        session.get(Intake, "missing-root").manifest_path = str(manifest_parent / "manifest")
        with pytest.raises(ArchiveEnqueueError) as caught:
            enqueue.enqueue_intake_batch(session, intake_id="missing-root")
        assert str(caught.value) == (
            f"intake 'missing-root' scan root is missing: {display_parent / 'unavailable' / 'data'}"
        )
        assert list(session.scalars(select(BundleMember))) == []
    engine.dispose()


def test_fr3_recorded_alias_with_target_source(tmp_path, monkeypatch):
    """A source using the resolved target spelling keeps the earlier rule suffix."""
    import sutradhara.archive_enqueue as enqueue

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    for identifier in ("a-first", "z-next"):
        _c2_register_bag(engine, tmp_path / identifier, {"epub.css": b"styles"})
    alias = tmp_path / "alias"
    alias.symlink_to(tmp_path / "a-first" / "data", target_is_directory=True)
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem).where(IngestItem.intake_id == "a-first")).one()
        source = item.item_metadata["source_path"]
        item.item_metadata = {**item.item_metadata, "payload_root": str(alias)}
    paths = []
    original = enqueue._scan_rule_paths

    def capture(*args, **kwargs):
        result = original(*args, **kwargs)
        paths.extend(result.values())
        return result

    monkeypatch.setattr(enqueue, "_scan_rule_paths", capture)
    with session_scope(engine) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["a-first", "z-next"]
    assert paths == ["epub.css", "epub.css"]
    with session_scope(engine) as session:
        rows = {row.member_path: row for row in session.scalars(select(BundleMember))}
        assert set(rows) == {
            "a-first/data/epub.css",
            "z-next/data/epub.css",
            *_c2_tag_names("a-first", "z-next"),
        }
        assert rows["a-first/data/epub.css"].source_path == source
    engine.dispose()


@pytest.mark.parametrize("traversal", [False, True])
def test_fr3_relative_recorded_root_map(tmp_path, monkeypatch, traversal):
    """Relative roots become absolute without collapsing a symlink followed by '..'."""
    import sutradhara.archive_enqueue as enqueue
    from sutradhara.archive_fanout import _member_inputs_for_flush, _render_flush_map

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    bag = tmp_path / "physical" / "relative"
    _c2_register_bag(engine, bag, {"epub.css": b"styles"})
    (tmp_path / "physical" / "branch").mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(
        tmp_path / "physical" / "branch" if traversal else bag,
        target_is_directory=True,
    )
    raw_root = "alias/../relative/data" if traversal else "alias/data"
    monkeypatch.chdir(tmp_path)
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        item.item_metadata = {
            **item.item_metadata,
            "payload_root": raw_root,
            "source_path": "epub.css",
        }
        enqueue.enqueue_intake_batch(session, intake_id="relative")
    with session_scope(engine) as session:
        row = session.scalars(
            select(BundleMember).where(BundleMember.member_path == "relative/data/epub.css")
        ).one()
        assert Path(row.source_path).is_absolute()
        assert row.source_path == str(tmp_path / raw_root / "epub.css")
        assert Path(row.source_path).resolve(strict=True) == bag / "data" / "epub.css"
        rendered = _render_flush_map(session, _member_inputs_for_flush(session, [row]))
        columns = rendered.splitlines()[1].split("\t")
        assert columns[0] == "relative/data/epub.css"
        assert Path(columns[1]).is_absolute()
        assert columns[1] == row.source_path
        assert Path(columns[1]).read_bytes() == b"styles"
    engine.dispose()


def test_fr3_absolute_source_field_rejects_cwd_control(tmp_path, monkeypatch):
    """Absolutizing relative fields must not introduce an unvalidated REM control."""
    import sutradhara.archive_enqueue as enqueue

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    bag = tmp_path / "relative"
    _c2_register_bag(engine, bag, {"epub.css": b"styles"})
    cwd = tmp_path / "bad\ncwd"
    cwd.mkdir()
    (cwd / "alias").symlink_to(bag, target_is_directory=True)
    monkeypatch.chdir(cwd)
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        item.item_metadata = {
            **item.item_metadata,
            "payload_root": "alias/data",
            "source_path": "epub.css",
        }
    with (
        session_scope(engine) as session,
        pytest.raises(ArchiveEnqueueError, match="REM-unrepresentable"),
    ):
        enqueue.enqueue_held_deliveries(session)
    with session_scope(engine) as session:
        assert list(session.scalars(select(BundleMember))) == []
    engine.dispose()


@pytest.mark.parametrize("source_form", ["absolute", "relative"])
def test_fr2_recorded_alias_held_rule_path(tmp_path, monkeypatch, source_form):
    """A held original keeps its recorded lexical spelling through a symlink root."""
    import sutradhara.archive_enqueue as enqueue

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    physical = "folder/cafe\u0301\\name.bin"
    _c2_register_bag(engine, tmp_path / "alias-bag", {physical: b"payload"})
    root = tmp_path / "alias-bag" / "data"
    alias = tmp_path / "recorded-alias"
    alias.symlink_to(root, target_is_directory=True)
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        item.item_metadata = {
            **item.item_metadata,
            "payload_root": str(alias),
            "source_path": str(alias / physical) if source_form == "absolute" else physical,
        }
    paths = []
    actual = enqueue._scan_rule_paths

    def capture(*args, **kwargs):
        result = actual(*args, **kwargs)
        paths.extend(result.values())
        return result

    monkeypatch.setattr(enqueue, "_scan_rule_paths", capture)
    with session_scope(engine) as session:
        assert enqueue.enqueue_held_deliveries(session) == ["alias-bag"]
    assert paths == [physical]
    with session_scope(engine) as session:
        member = session.scalars(
            select(BundleMember).where(
                BundleMember.member_path == "alias-bag/data/folder/caf\u00e9\\\\name.bin"
            )
        ).one()
        assert member.source_path == str(alias / physical)
        assert member.member_path == "alias-bag/data/folder/caf\u00e9\\\\name.bin"
    engine.dispose()


@pytest.mark.parametrize("failure_at", ["root", "source"])
def test_fr2_recorded_source_lstat_eio(tmp_path, monkeypatch, failure_at):
    """Strict recorded-root/source resolution propagates the filesystem's EIO unchanged."""
    import errno
    import os

    from sutradhara.archive_enqueue import enqueue_held_deliveries

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    _c2_register_bag(engine, tmp_path / "io-bag", {"member.bin": b"payload"})
    root = tmp_path / "io-bag" / "data"
    # Keep the scan-root checks healthy; fault only the recorded alias or source.
    alias = tmp_path / "recorded-alias"
    alias.symlink_to(root, target_is_directory=True)
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        item.item_metadata = {
            **item.item_metadata,
            "payload_root": str(alias),
            "source_path": str(alias / "member.bin"),
        }
    fault_path = alias if failure_at == "root" else root / "member.bin"
    failure = OSError(errno.EIO, "injected lstat EIO", str(fault_path))
    calls = []
    actual = os.lstat

    def injected(path, *args, **kwargs):
        if os.fspath(path) == str(fault_path):
            calls.append(path)
            raise failure
        return actual(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", injected)
    with session_scope(engine) as session:
        with pytest.raises(OSError, match="injected lstat EIO") as caught:
            enqueue_held_deliveries(session)
        assert caught.value is failure
    assert calls
    with session_scope(engine) as session:
        assert list(session.scalars(select(BundleMember))) == []
    engine.dispose()


def test_c2_rollover_sparse_cli(tmp_path, monkeypatch):
    """One TiB of registered sparse facts rolls five times without opening payloads."""
    import builtins
    import datetime as dt
    import io
    import os
    from types import SimpleNamespace

    from click.testing import CliRunner

    from sutradhara.archive_fanout import RemArchiveBuilder
    from sutradhara.cli.main import cli
    from tests.test_archive_flush_map import _WriteBackend

    gib = 1 << 30
    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=200 * gib)
    root = tmp_path / "sparse"
    data = root / "data"
    data.mkdir(parents=True)
    payloads = {f"{index:03d}.bin": 10 * gib for index in range(102)}
    payloads["zzz-tail.bin"] = 4 * gib
    manifest_digest = _c2_direct_row_tags(
        root, {name: _digest(name.encode()).hex() for name in payloads}
    )
    tag_bytes = _c2_tag_bytes(root)
    with session_scope(eng) as session:
        session.add(
            Intake(
                intake_id="sparse",
                artifactclass="photos",
                operator="C2",
                source_kind=IntakeSourceKind.CARD,
                status=IntakeStatus.REGISTERED,
                handover_team_root="/team",
                manifest_path=str(root / "manifest-sha256.txt"),
                manifest_digest=manifest_digest,
            )
        )
        session.flush()
        for name, size in payloads.items():
            path = data / name
            with path.open("wb") as stream:
                stream.truncate(size)
            digest = _digest(name.encode())
            session.add(LogicalAsset(content_sha256=digest, size_bytes=size))
            session.flush()
            session.add(
                IngestItem(
                    intake_id="sparse",
                    artifactclass="photos",
                    logical_asset_hash=digest,
                    as_received_path=name,
                    virtual_path=name,
                    size_bytes=size,
                    item_metadata={
                        "stored_member_path": name,
                        "source_path": str(path),
                        "payload_root": str(data),
                    },
                )
            )
    sparse_paths = {str(data / name) for name in payloads}

    def guard_open(original):
        def guarded(path, *args, **kwargs):
            if not isinstance(path, int) and os.fspath(path) in sparse_paths:
                raise AssertionError(f"sparse payload opened: {path}")
            return original(path, *args, **kwargs)

        return guarded

    monkeypatch.setattr(builtins, "open", guard_open(builtins.open))
    monkeypatch.setattr(io, "open", guard_open(io.open))
    monkeypatch.setattr(os, "open", guard_open(os.open))
    enqueued = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "sparse"])
    assert enqueued.exit_code == 0, enqueued.output or repr(enqueued.exception)
    with session_scope(eng) as session:
        bundles = list(session.scalars(select(Bundle)))
        marks = {
            bundle.id: bundle.archive_id for bundle in bundles if bundle.archive_id is not None
        }
        assert len(marks) == 5
        assert len(bundles) == 6
        tail = next(bundle for bundle in bundles if bundle.archive_id is None)
        tail_id = tail.id
        assert (tail.total_bytes, tail.member_count) == (24 * gib + tag_bytes, 3 + 4)
        assert sum(bundle.total_bytes for bundle in bundles) == (1 << 40) + 6 * tag_bytes
        for bundle in bundles:
            bundle.opened_at = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)

    observed = {}

    class BeforeWrite(RemArchiveBuilder):
        def build(self, **kwargs):
            identifier = kwargs["bundle"].id
            with session_scope(eng) as other:
                observed[identifier] = {
                    row.id: row.archive_id
                    for row in other.scalars(select(Bundle))
                    if row.archive_id is not None
                }
            raise RuntimeError("sparse build boundary before writing")

    backend = _WriteBackend()
    monkeypatch.setattr("sutradhara.cli.archive.RemArchiveBuilder", lambda *args: BeforeWrite())
    monkeypatch.setattr("sutradhara.backend.factory.backend_from_row", lambda row: backend)
    monkeypatch.setattr(
        "sutradhara.archive_fanout.os.statvfs",
        lambda path: SimpleNamespace(f_bavail=1 << 50, f_frsize=1),
    )
    swept = CliRunner().invoke(cli, ["archive", "bundle", "sweep"])
    assert swept.exit_code != 0
    assert len(observed) == 6
    assert observed[tail_id] == {**marks, tail_id: f"archive-{tail_id}"}
    assert backend._counter == 0
    with session_scope(eng) as session:
        assert {
            row.id: row.archive_id
            for row in session.scalars(select(Bundle))
            if row.archive_id is not None
        } == marks
        assert session.get(Bundle, tail_id).archive_id is None
    eng.dispose()


def test_c2_rollover_size_cli(tmp_path, monkeypatch):
    """102 ten-byte originals and a four-byte tail roll five actual accumulators."""
    from click.testing import CliRunner

    from sutradhara.cli.main import cli
    from sutradhara.rem_archive_cli import resolve_rem_bin

    rem_bin = resolve_rem_bin()

    eng = _c2_cli_catalog(tmp_path, monkeypatch)
    files = {f"{index:03d}.bin": bytes([index]) * 10 for index in range(102)}
    files["zzz-tail.bin"] = b"tail"
    _c2_register_bag(eng, tmp_path / "tiny", files)
    result = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "tiny"])
    assert result.exit_code == 0, result.output or repr(result.exception)
    with session_scope(eng) as session:
        bundles = list(session.scalars(select(Bundle)))
        assert sum(row.archive_id is not None for row in bundles) == 5
        assert len(bundles) == 6
        tail = next(row for row in bundles if row.archive_id is None)
        tag_bytes = _c2_tag_bytes(tmp_path / "tiny")
        assert (tail.total_bytes, tail.member_count) == (24 + tag_bytes, 3 + 4)
        assert sorted(row.total_bytes for row in bundles if row.archive_id) == [200 + tag_bytes] * 5
        original_tail_id = tail.id
    _c2_register_bag(eng, tmp_path / "oversized", {"big.bin": b"B" * 250})
    large = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "oversized"])
    assert large.exit_code == 0, large.output or repr(large.exception)
    with session_scope(eng) as session:
        assert session.get(Bundle, original_tail_id).total_bytes == 24 + tag_bytes
        large_member = session.scalar(
            select(BundleMember).where(BundleMember.member_path == "oversized/data/big.bin")
        )
        alone = session.get(Bundle, large_member.bundle_id)
        assert alone.archive_id == f"archive-{alone.id}"
        assert alone.member_count == 1 + 4

    # A higher live target changes routing and the next accumulator, not the
    # opening witness of the current 200-byte accumulator.
    with session_scope(eng) as session:
        session.get(ArtifactClassPolicyRecord, "photos").target_bytes = 500
    _c2_register_bag(eng, tmp_path / "raised", {"cross.bin": b"C" * 190, "next.bin": b"N" * 5})
    raised = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "raised"])
    assert raised.exit_code == 0, raised.output or repr(raised.exception)
    with session_scope(eng) as session:
        tail = session.get(Bundle, original_tail_id)
        assert (tail.total_bytes, tail.target_bytes) == (
            214 + tag_bytes + _c2_tag_bytes(tmp_path / "raised"),
            200,
        )
        assert tail.archive_id == f"archive-{tail.id}"
        next_member = session.scalar(
            select(BundleMember).where(BundleMember.member_path == "raised/data/next.bin")
        )
        next_bundle = session.get(Bundle, next_member.bundle_id)
        assert next_bundle.target_bytes == 500
        assert next_bundle.archive_id is None

    from sutradhara.archive_bundle import BundleStateError, enqueue_artifact

    # A populated rolled explicit ID cannot adopt a different oversized file.
    with session_scope(eng) as session:
        source = tmp_path / "another-big"
        source.write_bytes(b"X" * 600)
        digest = _digest(source.read_bytes())
        session.add(LogicalAsset(content_sha256=digest, size_bytes=600))
        session.flush()
        with pytest.raises(BundleStateError, match="already marked"):
            enqueue_artifact(
                session,
                artifactclass="photos",
                policy=session.get(ArtifactClassPolicyRecord, "photos"),
                source_path=source,
                logical_asset_hash=digest,
                bundle_id=original_tail_id,
            )
    # Independent sessions retain a pre-roll ORM object, then the append
    # boundary must refresh and refuse it after a different writer rolls.
    from sqlalchemy.orm import Session

    from sutradhara.archive_bundle import _append

    with Session(eng) as stale:
        old = stale.get(Bundle, next_member.bundle_id)
        with session_scope(eng) as writer:
            current = writer.get(Bundle, old.id)
            current.archive_id = f"archive-{current.id}"
        with pytest.raises(BundleStateError, match="already marked"):
            _append(
                stale,
                bundle=old,
                artifactclass="photos",
                logical_asset_hash=digest,
                member_path="stale",
                source_path=str(source),
                size_bytes=600,
                file_sha256=digest,
                source=source,
                metadata={},
            )
        stale.rollback()
    with session_scope(eng) as session:
        policy = session.get(ArtifactClassPolicyRecord, "photos")
        sample = session.get(Bundle, original_tail_id)
        from tests.bundle_group_helpers import bundle_kwargs

        session.add(
            Bundle(
                id="empty-funnel",
                archive_id="archive-empty-funnel",
                status="open",
                **bundle_kwargs(
                    basis=sample.group_basis["basis"], target_bytes=500, max_age_seconds=3600
                ),
            )
        )
        session.flush()
        adopted, member, created = enqueue_artifact(
            session,
            artifactclass="photos",
            policy=policy,
            source_path=source,
            logical_asset_hash=digest,
            bundle_id="empty-funnel",
        )
        assert created
        assert adopted.id == "empty-funnel"
        again, same_member, created = enqueue_artifact(
            session,
            artifactclass="photos",
            policy=policy,
            source_path=source,
            logical_asset_hash=digest,
            bundle_id="empty-funnel",
        )
        assert not created
        assert same_member.id == member.id
        assert again.member_count == 1
        # An exact logical identity is insufficient if the staged file facts
        # differ: a rolled funnel must not grow through the tagging ladder.
        with pytest.raises(BundleStateError, match="already marked"):
            enqueue_artifact(
                session,
                artifactclass="photos",
                policy=policy,
                source_path=source,
                logical_asset_hash=digest,
                bundle_id="empty-funnel",
                file_sha256=b"Z" * 32,
                size_bytes=600,
            )
        _install_class(session, "mixed", ruleset="", target_bytes=500)
        backend_id = session.scalar(select(Backend.id))
        session.add(Pool(id="ordinary-pool", backend_id=backend_id, representation="rem-object-v1"))
        ordinary = _install_class(session, "ordinary-control", ruleset="", target_bytes=100)
        placement = session.scalar(
            select(ArtifactClassPool).where(ArtifactClassPool.artifactclass == "ordinary-control")
        )
        placement.pool_id = "ordinary-pool"
        ordinary.restore_preference = ["ordinary-pool"]
    _c2_register_bag(
        eng, tmp_path / "mixed", {"mix": b"mixed"}, obligated=False, artifactclass="mixed"
    )
    refused = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "mixed"])
    assert isinstance(refused.exception, BundleStateError)
    _c2_register_bag(
        eng,
        tmp_path / "ordinary-control",
        {f"{i}.bin": bytes([i]) * 60 for i in range(3)},
        obligated=False,
        artifactclass="ordinary-control",
    )
    ordinary_result = CliRunner().invoke(
        cli, ["archive", "bundle", "enqueue-intake", "ordinary-control"]
    )
    assert ordinary_result.exit_code == 0, ordinary_result.output or repr(ordinary_result.exception)
    with session_scope(eng) as session:
        ordinary_member = session.scalar(
            select(BundleMember).where(BundleMember.artifactclass == "ordinary-control")
        )
        ordinary_bundle = session.get(Bundle, ordinary_member.bundle_id)
        assert ordinary_bundle.archive_id is None
        assert ordinary_bundle.total_bytes == 180
        assert ordinary_bundle.member_count == 3
        bundle_ids = list(session.scalars(select(Bundle.id).where(Bundle.status == "open")))
    from tests.test_archive_flush_map import _WriteBackend

    backend = _WriteBackend()
    monkeypatch.setattr("sutradhara.cli.archive.backend_from_row", lambda row: backend)
    for identifier in bundle_ids:
        built = CliRunner().invoke(
            cli, ["archive", "bundle", "flush", identifier, "--rem-bin", rem_bin]
        )
        assert built.exit_code == 0, built.output or repr(built.exception)
    eng.dispose()


def test_c2_delivery_names_resume_cli(tmp_path, monkeypatch):
    """Receive refuses unsafe names; accepted NFD and direct bags keep archive contracts."""
    from click.testing import CliRunner

    from sutradhara.archive_fanout import _customer_manifest_members
    from sutradhara.archive_restore import (
        RemArchiveExtractor,
        resolve_member_asset_hash,
        restore_asset,
    )
    from sutradhara.cli.main import cli
    from sutradhara.rem_archive_cli import resolve_rem_bin
    from sutradhara_receive import ReceiveError, receive_source
    from tests.test_archive_flush_map import _WriteBackend

    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    rem_bin = resolve_rem_bin()
    files = {"nested/plain.bin": b"plain", "other.bin": b"other"}
    root = tmp_path / "names"
    receipts = _c2_register_bag(eng, root, files)
    result = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "names"])
    assert result.exit_code == 0, result.output or repr(result.exception)
    with session_scope(eng) as session:
        rows = list(session.scalars(select(BundleMember)))
        assert {row.member_path for row in rows} == {
            *(f"names/data/{r.relpath}" for r in receipts),
            *_c2_tag_names("names"),
        }
        originals = {item.id: item for item in session.scalars(select(IngestItem))}
        for row in rows:
            if "/data/" not in row.member_path:
                continue
            metadata = row.source_metadata
            original = originals[metadata["ingest_item_id"]]
            assert metadata["as_received_path"] == original.as_received_path
            assert metadata["stored_member_path"] == row.member_path
            assert metadata["received_member_path"] == original.item_metadata["stored_member_path"]
            assert metadata["logical_path"] == original.as_received_path
            assert Path(row.source_path) == Path(original.item_metadata["source_path"])
    awkward = {
        "cafe\u0301.bin": b"nfd",
        "nested/plain.bin": b"different",
    }
    refused_source = tmp_path / "refused-source"
    refused_source.mkdir()
    (refused_source / "back\\slash.bin").write_bytes(b"back")
    refused_landing = tmp_path / "refused-landing"
    with pytest.raises(ReceiveError) as caught:
        receive_source(
            refused_source, landing=refused_landing, source_kind="card", operator="op"
        )
    assert str(caught.value) == (
        r'cannot receive "back\\slash.bin": the name "back\\slash.bin" '
        r'contains "\", which Windows does not allow in a name'
    )
    assert not refused_landing.exists()
    assert (refused_source / "back\\slash.bin").read_bytes() == b"back"
    awkward_receipts = _c2_register_bag(eng, tmp_path / "awkward", awkward)
    result = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "awkward"])
    assert result.exit_code == 0, result.output or repr(result.exception)
    backend = _WriteBackend()
    monkeypatch.setattr("sutradhara.cli.archive.backend_from_row", lambda row: backend)
    with session_scope(eng) as session:
        bundle_ids = list(session.scalars(select(Bundle.id)))
        backend_id = session.scalar(select(Backend.id))
        assert {row.member_path for row in session.scalars(select(BundleMember))} == {
            *(f"names/data/{entry.relpath}" for entry in receipts),
            *(f"awkward/data/{entry.relpath}" for entry in awkward_receipts),
            *_c2_tag_names("names", "awkward"),
        }
    for identifier in bundle_ids:
        built = CliRunner().invoke(
            cli, ["archive", "bundle", "flush", identifier, "--rem-bin", rem_bin]
        )
        assert built.exit_code == 0, built.output or repr(built.exception)
    with session_scope(eng) as session:
        expected = {
            **{f"names/data/{r.relpath}": r.source_path.read_bytes() for r in receipts},
            **{f"awkward/data/{r.relpath}": r.source_path.read_bytes() for r in awkward_receipts},
            # Each tag member is the held file of the same name, byte for byte.
            **{name: (tmp_path / name).read_bytes() for name in _c2_tag_names("names", "awkward")},
        }
        restored_names = set()
        for bundle in session.scalars(select(Bundle)):
            for index, entry in enumerate(_customer_manifest_members(bundle)):
                name = entry["stored_member_name"]
                digest = resolve_member_asset_hash(
                    session, artifactclass="photos", member_name=name
                )
                destination = tmp_path / f"restored-{index}"
                restore_asset(
                    session,
                    asset_hash=digest,
                    artifactclass="photos",
                    destination=destination,
                    backends={backend_id: backend},
                    extractor=RemArchiveExtractor(rem_bin),
                )
                assert destination.read_bytes() == expected[name]
                restored_names.add(name)
        assert restored_names == set(expected)
    retry = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "names"])
    assert retry.exit_code == 0, retry.output or repr(retry.exception)
    with session_scope(eng) as session:
        assert len(list(session.scalars(select(Bundle)))) == len(bundle_ids)
        assert len(list(session.scalars(select(BundleMember)))) == len(receipts) + len(
            awkward_receipts
        ) + len(_c2_tag_names("names", "awkward"))
        missing = session.scalar(
            select(BundleMember).where(BundleMember.member_path == "names/data/nested/plain.bin")
        )
        session.delete(missing)
    with session_scope(eng) as session:
        resumed = enqueue_intake_batch(session, intake_id="names")
        assert [member.member_path for batch in resumed for member in batch.enqueued] == [
            "names/data/nested/plain.bin"
        ]
        present = session.scalar(
            select(BundleMember).where(BundleMember.member_path == "names/data/other.bin")
        )
        assert present.bundle_id in bundle_ids
        replaced = session.scalar(
            select(BundleMember).where(BundleMember.member_path == "names/data/nested/plain.bin")
        )
        resumed_bundle_id = replaced.bundle_id
        session.get(Bundle, resumed_bundle_id).status = "held"
    with session_scope(eng) as session:
        assert enqueue_intake_batch(session, intake_id="names") == []
        session.get(Bundle, resumed_bundle_id).status = "void"
    with session_scope(eng) as session:
        resumed = enqueue_intake_batch(session, intake_id="names")
        assert [member.member_path for batch in resumed for member in batch.enqueued] == [
            "names/data/nested/plain.bin"
        ]
        assert resumed[0].enqueued[0].bundle_id != resumed_bundle_id
        session.get(Bundle, resumed[0].enqueued[0].bundle_id).status = "sealed"

    from sutradhara.archive_bundle import MemberNamingError
    from sutradhara.archive_enqueue import enqueue_held_deliveries

    _c2_register_bag(eng, tmp_path / "conflict-only", {"same": b"same"})
    with session_scope(eng) as session:
        enqueue_intake_batch(session, intake_id="conflict-only")
        original = session.scalar(
            select(BundleMember).where(BundleMember.member_path == "conflict-only/data/same")
        )
        original_bundle = session.get(Bundle, original.bundle_id)
        original_bundle.status = "sealed"
        original_bundle_id = original_bundle.id
        conflict = Bundle(
            id="conflicting-bundle",
            status="held",
            archive_id="archive-conflicting-bundle",
            bundle_group=original_bundle.bundle_group,
            group_basis=original_bundle.group_basis,
            target_bytes=original_bundle.target_bytes,
            max_age_seconds=original_bundle.max_age_seconds,
        )
        session.add(conflict)
        session.flush()
        conflicting = BundleMember(
            bundle_id=conflict.id,
            artifactclass=original.artifactclass,
            member_path=original.member_path,
            logical_asset_hash=original.logical_asset_hash,
            file_sha256=original.file_sha256,
            size_bytes=original.size_bytes,
            source_path=original.source_path,
            source_metadata={**original.source_metadata, "ingest_item_id": 999999},
        )
        session.add(conflicting)
    for sole in (False, True):
        with session_scope(eng) as session:
            session.get(Bundle, original_bundle_id).status = "void" if sole else "sealed"
        for call in (
            lambda session: enqueue_intake_batch(session, intake_id="conflict-only"),
            enqueue_held_deliveries,
        ):
            with (
                session_scope(eng) as session,
                pytest.raises(
                    ArchiveEnqueueError if call is enqueue_held_deliveries else MemberNamingError,
                    match="conflicting original",
                ),
            ):
                call(session)
    with session_scope(eng) as session:
        session.get(Bundle, original_bundle_id).status = "sealed"
        conflicting = session.scalar(
            select(BundleMember).where(BundleMember.bundle_id == "conflicting-bundle")
        )
        original = session.scalar(
            select(BundleMember).where(BundleMember.bundle_id == original_bundle_id)
        )
        conflicting.source_metadata = dict(original.source_metadata)
        conflicting.file_sha256 = b"Z" * 32
    for call in (
        lambda session: enqueue_intake_batch(session, intake_id="conflict-only"),
        enqueue_held_deliveries,
    ):
        with (
            session_scope(eng) as session,
            pytest.raises(
                ArchiveEnqueueError if call is enqueue_held_deliveries else MemberNamingError,
                match="conflicting original",
            ),
        ):
            call(session)
    with session_scope(eng) as session:
        session.delete(session.get(Bundle, "conflicting-bundle"))

    # The obligation survives clearing policy; opting in a policy never
    # retroactively prefixes an ordinary registered delivery.
    _c2_register_bag(eng, tmp_path / "ordinary-name", {"ordinary": b"ordinary"}, obligated=False)
    with session_scope(eng) as session:
        enqueue_intake_batch(session, intake_id="ordinary-name")
        assert session.scalar(select(BundleMember.id).where(BundleMember.member_path == "ordinary"))
        policy = session.get(ArtifactClassPolicyRecord, "photos")
        policy.handover_team_root = None
        policy.handover_name_rule = None
    _c2_register_bag(eng, tmp_path / "obligation-survives", {"original": b"survives"})
    with session_scope(eng) as session:
        enqueue_intake_batch(session, intake_id="obligation-survives")
        assert session.scalar(
            select(BundleMember.id).where(
                BundleMember.member_path == "obligation-survives/data/original"
            )
        )

    from sutradhara.artifactclass_policy import CompressionStagingPolicy, StagingPolicy

    _c2_register_bag(eng, tmp_path / "transform-refused", {"clip.bin": b"transform" * 10})
    with session_scope(eng) as session:
        policy = session.get(ArtifactClassPolicyRecord, "photos")
        policy.staging_config = StagingPolicy(
            compression=CompressionStagingPolicy(
                codec="zstd", level=3, globs=("*.bin",), min_bytes=1
            )
        ).to_json()
        with pytest.raises(ArchiveEnqueueError, match="cannot use staging transforms"):
            enqueue_intake_batch(session, intake_id="transform-refused")
        policy.staging_config = StagingPolicy().to_json()

    # Package registration preserves the original/library and tar names;
    # only the archive name is prefixed.
    from sutradhara.intake import register_intake
    from sutradhara_receive import receive_source

    package_source = tmp_path / "package-source"
    _write_tree(package_source, {"A001.fcpbundle/Event/clip.mov": b"clip"})
    received = receive_source(
        package_source,
        landing=tmp_path / "packages",
        source_kind="card",
        operator="C2",
        artifactclass="photos",
    )
    with session_scope(eng) as session:
        outcome = register_intake(session, received.intake_dir, cloud_backend_name="none")
        assert outcome.status == "registered"
        intake = session.get(Intake, outcome.intake_id)
        intake.handover_team_root = "/team"
        enqueue_intake_batch(session, intake_id=intake.intake_id)
        member = session.scalar(
            select(BundleMember).where(
                BundleMember.member_path == f"{intake.intake_id}/data/A001.fcpbundle.tar"
            )
        )
        assert member.source_metadata["as_received_path"] == "A001.fcpbundle"
        assert member.source_metadata["received_member_path"] == "A001.fcpbundle.tar"

    from sutradhara.catalog.models import AssetDerivation

    _c2_register_bag(eng, tmp_path / "derived", {"original": b"source", "output": b"derived"})
    with session_scope(eng) as session:
        items = {
            row.as_received_path: row
            for row in session.scalars(select(IngestItem).where(IngestItem.intake_id == "derived"))
        }
        session.add(
            AssetDerivation(
                source_item_id=items["original"].id, derived_item_id=items["output"].id, kind="test"
            )
        )
        enqueue_intake_batch(session, intake_id="derived")
        assert session.scalar(
            select(BundleMember.id).where(BundleMember.member_path == "derived/data/original")
        )
        assert (
            session.scalar(
                select(BundleMember.id).where(BundleMember.member_path == "derived/data/output")
            )
            is None
        )

    _c2_register_bag(eng, tmp_path / "escaping", {"a-valid": b"valid", "z-escape": b"escape"})
    (tmp_path / "outside").write_bytes(b"escape")
    with session_scope(eng) as session:
        item = session.scalar(
            select(IngestItem).where(
                IngestItem.intake_id == "escaping", IngestItem.as_received_path == "z-escape"
            )
        )
        item.item_metadata = {**item.item_metadata, "source_path": str(tmp_path / "outside")}
        with pytest.raises(ArchiveEnqueueError, match="escapes"):
            enqueue_intake_batch(session, intake_id="escaping")
        assert not list(
            session.scalars(select(BundleMember).where(BundleMember.member_path.like("escaping/%")))
        )

    import sutradhara.archive_bundle as bundle_module

    _c2_register_bag(eng, tmp_path / "collision", {"same": b"co-resident"})
    original_resolve = bundle_module._resolve_member_name
    raced = []

    def racing_resolve(session, **kwargs):
        if kwargs["requested"] == "collision/data/same" and not raced:
            raced.append(True)
            session.add(
                BundleMember(
                    bundle_id=kwargs["bundle_id"],
                    artifactclass="other-class",
                    member_path=kwargs["requested"],
                    logical_asset_hash=kwargs["logical_asset_hash"],
                    file_sha256=kwargs["file_sha256"],
                    size_bytes=11,
                )
            )
            session.flush()
            return kwargs["requested"], None, None
        return original_resolve(session, **kwargs)

    with monkeypatch.context() as race:
        race.setattr(bundle_module, "_resolve_member_name", racing_resolve)
        with (
            session_scope(eng) as session,
            pytest.raises(MemberNamingError, match="co-resident"),
        ):
            enqueue_intake_batch(session, intake_id="collision")
    assert raced == [True]

    # Every physical field is validated before scanning/appending the first
    # otherwise-valid original in the same delivery.
    import sutradhara.archive_enqueue as enqueue_module

    real_stage = enqueue_module.stage_and_enqueue_artifact
    appended = []

    def track_stage(*args, **kwargs):
        appended.append(kwargs["source_path"])
        return real_stage(*args, **kwargs)

    monkeypatch.setattr(enqueue_module, "stage_and_enqueue_artifact", track_stage)
    for index, control in enumerate(("\t", "\n", "\x7f", "\u0085")):
        identifier = f"controls-{index}"
        if control != "\u0085":
            source = tmp_path / identifier
            source.mkdir()
            (source / "a-valid").write_bytes(b"valid")
            (source / f"z{control}bad").write_bytes(b"bad")
            landing = tmp_path / f"{identifier}-landing"
            with pytest.raises(ReceiveError) as caught:
                receive_source(source, landing=landing, source_kind="card", operator="op")
            name = f"z\\x{ord(control):02x}bad"
            assert str(caught.value) == (
                f'cannot receive "{name}": the name "{name}" '
                "contains a control character, which Windows does not allow in a name"
            )
            assert not landing.exists()
            assert (source / f"z{control}bad").read_bytes() == b"bad"
            assert appended == []
            continue
        _c2_register_bag(
            eng, tmp_path / identifier, {"a-valid": b"valid", f"z{control}bad": b"bad"}
        )
        with session_scope(eng) as session:
            with pytest.raises(ArchiveEnqueueError, match="REM-unrepresentable"):
                enqueue_intake_batch(session, intake_id=identifier)
            assert session.get(Intake, identifier).retention_state == "held"
        assert appended == []
    eng.dispose()


def test_c2_enqueue_held_selection_lock(tmp_path, monkeypatch):
    """The CLI locks the whole pass; the set selector visits only missing originals."""
    import fcntl
    import multiprocessing

    from click.testing import CliRunner
    from sqlalchemy import event

    import sutradhara.archive_enqueue as enqueue_module
    import sutradhara.cli.archive as archive_cli
    from sutradhara.catalog.types import RetentionState
    from sutradhara.cli.main import cli

    lookup = CliRunner().invoke(cli, ["archive", "enqueue-held", "--help"])
    assert lookup.exit_code == 0, lookup.output or repr(lookup.exception)
    eng = _c2_cli_catalog(tmp_path, monkeypatch)
    lockfile = tmp_path / "run" / "enqueue-held.lock"
    original_path = Path
    monkeypatch.setattr(
        archive_cli,
        "Path",
        lambda value: (
            lockfile if str(value) == "/run/sutradhara/enqueue-held.lock" else original_path(value)
        ),
    )
    for identifier in (
        "z-held",
        "a-held",
        "m-released-during-pass",
        "complete",
        "released",
        "unregistered",
        "ordinary",
        "derived-only",
    ):
        _c2_register_bag(
            eng,
            tmp_path / identifier,
            {"same.bin": b"same bytes"},
            obligated=identifier != "ordinary",
        )
    with session_scope(eng) as session:
        enqueue_intake_batch(session, intake_id="complete")
        session.get(Intake, "released").retention_state = RetentionState.RELEASED
        session.get(Intake, "unregistered").status = IntakeStatus.RECEIVING
        from sutradhara.catalog.models import AssetDerivation

        source = session.scalar(select(IngestItem).where(IngestItem.intake_id == "complete"))
        derived = session.scalar(select(IngestItem).where(IngestItem.intake_id == "derived-only"))
        session.add(
            AssetDerivation(source_item_id=source.id, derived_item_id=derived.id, kind="test")
        )

    visited = []
    real_enqueue = enqueue_module.enqueue_intake_batch
    selected_ids = []
    real_refresh = enqueue_module._refresh_delivery
    real_selection = enqueue_module._held_delivery_selection

    def selection(session):
        identifiers = real_selection(session)
        selected_ids.append(identifiers)
        return identifiers

    monkeypatch.setattr(enqueue_module, "_held_delivery_selection", selection)

    def visit(session, **kwargs):
        visited.append(kwargs["intake_id"])
        if kwargs["intake_id"] == "a-held":
            session.get(Intake, "m-released-during-pass").retention_state = RetentionState.RELEASED
        return real_enqueue(session, **kwargs)

    monkeypatch.setattr(enqueue_module, "enqueue_intake_batch", visit)
    statements = []

    def trace(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(eng, "before_cursor_execute", trace)
    result = CliRunner().invoke(cli, ["archive", "enqueue-held"])
    assert result.exit_code == 0, result.output or repr(result.exception)
    assert selected_ids == [["a-held", "m-released-during-pass", "z-held"]]
    assert visited == ["a-held", "z-held"]
    assert result.output.splitlines() == visited
    occupant_queries = [sql for sql in statements if "AS occupants" in sql]
    assert len(occupant_queries) == 3  # selection, then one fresh check per visited delivery
    assert all("json_each" in sql and "LEFT OUTER JOIN" in sql for sql in occupant_queries)
    assert all("SELECT DISTINCT" in sql and "EXISTS" not in sql for sql in occupant_queries)
    visited.clear()
    with session_scope(eng) as session:
        assert enqueue_module.enqueue_held_deliveries(session) == []
    assert visited == []
    event.remove(eng, "before_cursor_execute", trace)

    # Independent process/open-file-description: a collision must not enter
    # the helper, and release must retain the inode for the next pass.
    context = multiprocessing.get_context("fork")
    ready, release = context.Event(), context.Event()

    def holder():
        with lockfile.open("a+") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            ready.set()
            if not release.wait(10):
                raise RuntimeError("C2 lock watchdog")

    child = context.Process(target=holder)
    child.start()
    try:
        assert ready.wait(5)
        inode = lockfile.stat().st_ino
        calls = []
        real_held = archive_cli.enqueue_held_deliveries

        def held(session):
            calls.append(True)
            return real_held(session)

        monkeypatch.setattr(archive_cli, "enqueue_held_deliveries", held)
        collision = CliRunner().invoke(cli, ["archive", "enqueue-held"])
        assert collision.exit_code == 0
        assert collision.output.splitlines() == [
            "skipped: a window or another enqueue-held pass holds the lock"
        ]
        assert calls == []
    finally:
        release.set()
        child.join(5)
        if child.is_alive():
            child.kill()
            child.join(5)
    assert child.exitcode == 0
    unlocked = CliRunner().invoke(cli, ["archive", "enqueue-held"])
    assert unlocked.exit_code == 0
    assert calls == [True]
    assert lockfile.stat().st_ino == inode

    # One committed delivery survives failure after the next delivery's first
    # append; fresh sessions see neither that second member nor its bundle.
    for identifier in ("b-new", "c-new"):
        _c2_register_bag(eng, tmp_path / identifier, {"one": b"one", "two": b"two"})
    real_stage = enqueue_module.stage_and_enqueue_artifact

    def fail_second(*args, **kwargs):
        result = real_stage(*args, **kwargs)
        if "c-new" in str(kwargs["source_path"]):
            raise RuntimeError("second delivery after append")
        return result

    monkeypatch.setattr(enqueue_module, "stage_and_enqueue_artifact", fail_second)
    with (
        session_scope(eng) as session,
        pytest.raises(RuntimeError, match="second delivery after append"),
    ):
        enqueue_module.enqueue_held_deliveries(session)
    with session_scope(eng) as session:
        names = {row.member_path for row in session.scalars(select(BundleMember))}
        assert {"b-new/data/one", "b-new/data/two"} <= names
        assert not any(name.startswith("c-new/") for name in names)
        session.get(Intake, "c-new").status = IntakeStatus.RECEIVING
    monkeypatch.setattr(enqueue_module, "stage_and_enqueue_artifact", real_stage)

    import threading

    _c2_register_bag(
        eng, tmp_path / "race", {f"{index:03d}": bytes([index]) * 10 for index in range(103)}
    )
    selected, direct_finished = threading.Event(), threading.Event()
    errors = []

    def race_refresh(session, identifier):
        if (
            identifier == "race"
            and threading.current_thread().name == "C2-held"
            and not selected.is_set()
        ):
            selected.set()
            if not direct_finished.wait(60):
                raise RuntimeError("C2 enqueue race watchdog")
        return real_refresh(session, identifier)

    def held_race():
        try:
            with session_scope(eng) as session:
                enqueue_module.enqueue_held_deliveries(session)
        except BaseException as exc:
            errors.append(exc)

    monkeypatch.setattr(enqueue_module, "_refresh_delivery", race_refresh)
    thread = threading.Thread(target=held_race, name="C2-held")
    thread.start()
    try:
        assert selected.wait(60)
        direct = CliRunner().invoke(cli, ["archive", "bundle", "enqueue-intake", "race"])
        assert direct.exit_code == 0, direct.output or repr(direct.exception)
    finally:
        direct_finished.set()
        thread.join(60)
    assert not thread.is_alive()
    assert errors == []
    with session_scope(eng) as session:
        members = list(
            session.scalars(select(BundleMember).where(BundleMember.member_path.like("race/%")))
        )
        originals = [member for member in members if "/data/" in member.member_path]
        assert len(originals) == 103
        assert len({member.member_path for member in originals}) == 103
        assert len({member.bundle_id for member in originals}) >= 6
        # Beside them, the delivery's tag set once in each bundle that holds an original.
        assert len(members) == 103 + 4 * len({member.bundle_id for member in originals})
        assert {member.member_path for member in members if member not in originals} == (
            _c2_tag_names("race")
        )
        assert enqueue_module.enqueue_held_deliveries(session) == []
    eng.dispose()


def test_fr1_physical_rule_paths(tmp_path, monkeypatch):
    """Real REM's physical rule prefixes suppress the matching obligated originals."""
    from sutradhara.archive_enqueue import enqueue_intake_batch
    from sutradhara.rem_archive_cli import run_rem_archive_scan

    eng = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    files = {
        "cafe\u0301/excluded/a.bin": b"excluded nfd",
        "packed/cafe\u0301/blob/b.bin": b"blob nfd",
        "slash\\name/excluded/a.bin": b"excluded slash",
        "packed/slash\\name/blob/b.bin": b"blob slash",
        "cafe\u0301/keep.bin": b"keep nfd",
        "slash\\name/keep.bin": b"keep slash",
    }
    receipts = _c2_register_bag(eng, tmp_path / "rules", files)
    rules = tmp_path / "rules.rem"
    rules.write_text("exclude **/excluded/**\nblob **/blob/\n")
    monkeypatch.setattr("sutradhara.archive_enqueue.run_rem_archive_scan", run_rem_archive_scan)
    with session_scope(eng) as session:
        policy = session.get(ArtifactClassPolicyRecord, "photos")
        policy.ruleset = str(rules)
        result = enqueue_intake_batch(session, intake_id="rules")
        rows = list(session.scalars(select(ExclusionRecord)))
        assert {(row.path, row.reason) for row in rows} == {
            ("cafe\u0301/excluded", "exclude-rule"),
            ("slash\\name/excluded", "exclude-rule"),
            ("packed/cafe\u0301", "blob-rule"),
            ("packed/slash\\name", "blob-rule"),
        }
        assert all(
            row.detail["routed_to"] == "cloud-blob" for row in rows if row.reason == "blob-rule"
        )
        expected = {
            "rules/data/" + entry.relpath
            for entry in receipts
            if entry.relpath.endswith("/keep.bin")
        }
        assert {row.member_path for row in session.scalars(select(BundleMember))} == (
            expected | _c2_tag_names("rules")
        )
        assert {member.member_path for batch in result for member in batch.enqueued} == expected
    eng.dispose()


def _fr1_seed_completed(session, root, count, *, missing=False):
    """Bulk catalogue fixture; the completed case needs no payload files."""
    from sqlalchemy import insert

    from tests.bundle_group_helpers import bundle_kwargs

    digest = _digest(b"x")
    session.add(LogicalAsset(content_sha256=digest, size_bytes=1))
    # Only the missing case enqueues, and an enqueue archives the delivery's tag files.
    manifest_digest = _c2_direct_row_tags(root, {"source": digest.hex()}) if missing else None
    session.add(
        Intake(
            intake_id="completed",
            operator="FR1",
            source_kind=IntakeSourceKind.CARD,
            artifactclass="photos",
            status=IntakeStatus.REGISTERED,
            manifest_path=str(root / "manifest-sha256.txt"),
            manifest_digest=manifest_digest,
            handover_team_root="/team",
        )
    )
    session.add(
        Bundle(
            id="occupied",
            status="sealed",
            member_count=count - int(missing),
            total_bytes=count - int(missing),
            **bundle_kwargs(seed="occupied"),
        )
    )
    session.flush()
    session.execute(
        insert(IngestItem),
        [
            dict(
                id=i,
                intake_id="completed",
                artifactclass="photos",
                logical_asset_hash=digest,
                as_received_path=f"member-{i}",
                virtual_path=f"member-{i}",
                size_bytes=1,
                item_metadata={
                    "stored_member_path": f"member-{i}",
                    "source_path": str(root / "data" / "source"),
                    "payload_root": str(root / "data"),
                },
            )
            for i in range(1, count + 1)
        ],
    )
    session.execute(
        insert(BundleMember),
        [
            dict(
                bundle_id="occupied",
                artifactclass="photos",
                logical_asset_hash=digest,
                file_sha256=digest,
                size_bytes=1,
                member_path=obligated_member_name("completed", f"member-{i}"),
                source_path=str(root / "data" / "source"),
                source_metadata={"ingest_item_id": i},
            )
            for i in range(1, count + 1 - int(missing))
        ],
    )


@pytest.mark.parametrize("missing", [False, True])
def test_fr1_held_work_counts(tmp_path, monkeypatch, missing):
    """Doubling catalogue sizes bounds SQLite work, including a selected fresh recheck."""
    from sutradhara.archive_enqueue import enqueue_held_deliveries

    work = []
    for count in (256, 512, 1024):
        directory = tmp_path / str(count)
        directory.mkdir()
        engine = _c2_cli_catalog(directory, monkeypatch, target=100000)
        root = directory / "completed"
        if missing:
            (root / "data").mkdir(parents=True)
            (root / "data" / "source").write_bytes(b"x")
        with session_scope(engine) as session:
            _fr1_seed_completed(session, root, count, missing=missing)
        instructions = [0]

        def progress(instructions=instructions):
            instructions[0] += 100
            return 0

        with session_scope(engine) as session:
            dbapi = session.connection().connection.driver_connection
            dbapi.set_progress_handler(progress, 100)
            try:
                assert enqueue_held_deliveries(session) == (["completed"] if missing else [])
            finally:
                dbapi.set_progress_handler(None, 0)
        work.append(instructions[0])
        engine.dispose()
    print(f"SQLite work missing={missing}: {work}")
    assert all(larger < smaller * 2.7 for smaller, larger in pairwise(work))


def _fr1_malformed_delivery(engine, tmp_path, *, identifier, duplicate=False):
    """Make an occupied historical delivery whose persisted identity is malformed."""
    _c2_register_bag(engine, tmp_path / "historical", {"same.bin": b"same"})
    with session_scope(engine) as session:
        enqueue_intake_batch(session, intake_id="historical")
        old = session.get(Intake, "historical")
        session.add(
            Intake(
                intake_id=identifier,
                operator=old.operator,
                source_kind=old.source_kind,
                artifactclass=old.artifactclass,
                status=old.status,
                manifest_path=old.manifest_path,
                manifest_digest=old.manifest_digest,
                handover_team_root=old.handover_team_root,
            )
        )
        session.flush()
        item = session.scalars(select(IngestItem).where(IngestItem.intake_id == "historical")).one()
        item.intake_id = identifier
        member = session.scalars(
            select(BundleMember).where(
                BundleMember.member_path == obligated_member_name("historical", "same.bin")
            )
        ).one()
        member.member_path = obligated_member_name(identifier, "same.bin")
        member.source_metadata = {
            **member.source_metadata,
            "stored_member_path": member.member_path,
        }
        if duplicate:
            session.add(
                IngestItem(
                    intake_id=identifier,
                    artifactclass=item.artifactclass,
                    logical_asset_hash=item.logical_asset_hash,
                    as_received_path="other.bin",
                    virtual_path="other.bin",
                    size_bytes=item.size_bytes,
                    item_metadata=dict(item.item_metadata),
                )
            )
        session.flush()
        return member.id


@pytest.mark.parametrize(
    "identifier",
    [
        "",
        ".",
        "..",
        "m/bad",
        "m\\bad",
        "m-cafe\u0301",
        r"m\x00",
        r"m\xff",
        r"m\x2f",
        r"\x2e",
        r"m\x61",
    ],
)
@pytest.mark.parametrize("route", ["direct", "held"])
def test_fr1_invalid_delivery_id(tmp_path, monkeypatch, identifier, route):
    """Malformed occupied deliveries must reach the fresh refusal, never disappear as complete."""
    from sutradhara.archive_enqueue import enqueue_held_deliveries

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    member_id = _fr1_malformed_delivery(engine, tmp_path, identifier=identifier)
    enqueue = (
        partial(enqueue_intake_batch, intake_id=identifier)
        if route == "direct"
        else enqueue_held_deliveries
    )
    with (
        session_scope(engine) as session,
        pytest.raises(ArchiveEnqueueError, match="invalid obligated intake id"),
    ):
        enqueue(session)
    with session_scope(engine) as session:
        rows = list(session.scalars(select(BundleMember)))
        assert [row.id for row in rows if "/data/" in row.member_path] == [member_id]
        assert {row.member_path for row in rows if row.id != member_id} == (
            _c2_tag_names("historical")
        )
        assert session.get(Intake, identifier).retention_state == "held"
    engine.dispose()


@pytest.mark.parametrize("duplicate", [False, True])
@pytest.mark.parametrize("route", ["direct", "held"])
def test_fr1_malformed_delivery_atomicity(tmp_path, monkeypatch, duplicate, route):
    """Malformed selection is lexical; a failing visit leaves the earlier delivery durable."""
    from sutradhara.archive_bundle import MemberNamingError
    from sutradhara.archive_enqueue import enqueue_held_deliveries

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    identifier = "m-duplicate" if duplicate else "m/bad"
    member_id = _fr1_malformed_delivery(
        engine, tmp_path, identifier=identifier, duplicate=duplicate
    )
    _c2_register_bag(engine, tmp_path / "a-first", {"one": b"first"})
    _c2_register_bag(engine, tmp_path / "z-last", {"one": b"last"})
    enqueue = (
        partial(enqueue_intake_batch, intake_id=identifier)
        if route == "direct"
        else enqueue_held_deliveries
    )
    with (
        session_scope(engine) as session,
        pytest.raises(
            MemberNamingError if duplicate and route == "direct" else ArchiveEnqueueError
        ),
    ):
        enqueue(session)
    with session_scope(engine) as session:
        members = list(session.scalars(select(BundleMember)))
        assert {m.member_path for m in members} == {
            f"{identifier}/data/same.bin",
            *_c2_tag_names("historical"),
            *(["a-first/data/one", "z-last/data/one"] if route == "held" else []),
            *(_c2_tag_names("a-first", "z-last") if route == "held" else []),
        }
        assert session.get(BundleMember, member_id) is not None
        assert session.get(Intake, identifier).retention_state == "held"
    engine.dispose()


def test_fr1_ordinary_direct_keeps_derived(tmp_path, monkeypatch):
    """Direct enqueue's legacy selection includes derived rows without a persisted obligation."""
    from sutradhara.catalog.models import AssetDerivation

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    _c2_register_bag(
        engine,
        tmp_path / "ordinary-derived",
        {"original": b"source", "derived": b"result"},
        obligated=False,
    )
    with session_scope(engine) as session:
        items = {item.as_received_path: item for item in session.scalars(select(IngestItem))}
        session.add(
            AssetDerivation(
                source_item_id=items["original"].id,
                derived_item_id=items["derived"].id,
                kind="test",
            )
        )
        enqueue_intake_batch(session, intake_id="ordinary-derived")
        assert {member.member_path for member in session.scalars(select(BundleMember))} == {
            "original",
            "derived",
        }
    engine.dispose()


def test_fr1_generic_cli_naming_error(tmp_path, monkeypatch):
    """The generic CLI translates MemberNamingError into an operator error."""
    from click.testing import CliRunner

    from sutradhara.archive_bundle import MemberNamingError
    from sutradhara.cli.main import cli

    engine = _c2_cli_catalog(tmp_path, monkeypatch)
    source = tmp_path / "source.bin"
    source.write_bytes(b"bytes")

    def refuse(*args, **kwargs):
        raise MemberNamingError("FR1 naming refusal")

    monkeypatch.setattr("sutradhara.cli.archive.scan_enqueue_batch", refuse)
    result = CliRunner().invoke(
        cli,
        [
            "archive",
            "bundle",
            "enqueue",
            "photos",
            _digest(b"bytes").hex(),
            str(source),
            "--scan-root",
            str(tmp_path),
        ],
    )
    assert result.output == "Error: FR1 naming refusal\n"
    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    engine.dispose()


@pytest.mark.parametrize("identifier", ["m\nbad", "m\x85bad"])
def test_fr1_control_id_selected_for_refusal(tmp_path, monkeypatch, identifier):
    """A complete occupant cannot hide an obligated ID with a Unicode control."""
    from sutradhara.archive_enqueue import enqueue_held_deliveries

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    _fr1_malformed_delivery(engine, tmp_path, identifier=identifier)
    with (
        session_scope(engine) as session,
        pytest.raises(ArchiveEnqueueError, match="invalid obligated intake id"),
    ):
        enqueue_held_deliveries(session)
    engine.dispose()


@pytest.mark.parametrize("obligated", [False, True])
def test_fr1_delivery_id_compatibility(tmp_path, monkeypatch, obligated):
    """Canonical literal backslashes remain unchanged; ordinary IDs retain generic semantics."""
    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    identifier = r"m\\name" if obligated else "ordinary/id"
    member_id = _fr1_malformed_delivery(engine, tmp_path, identifier=identifier)
    with session_scope(engine) as session:
        if not obligated:
            session.get(Intake, identifier).handover_team_root = None
        result = enqueue_intake_batch(session, intake_id=identifier)
        assert {member.member_path for batch in result for member in batch.enqueued} == (
            set() if obligated else {"same.bin"}
        )
        assert session.get(BundleMember, member_id).member_path == f"{identifier}/data/same.bin"
    engine.dispose()


@pytest.mark.parametrize("fault", ["duplicate", "share", "conformance"])
def test_fr2_held_pass_refusals(tmp_path, monkeypatch, fault):
    """Deterministic refusals aggregate after later commits; share faults stop immediately."""
    from click.testing import CliRunner

    import sutradhara.archive_enqueue as enqueue_module
    import sutradhara.cli.archive as archive_cli
    from sutradhara.cli.main import cli
    from sutradhara.share_probe import ShareTransientError

    engine = _c2_cli_catalog(tmp_path, monkeypatch, target=10000)
    if fault == "duplicate":
        occupant = _fr1_malformed_delivery(engine, tmp_path, identifier="a-first", duplicate=True)
    else:
        occupant = None
        _c2_register_bag(engine, tmp_path / "a-first", {"one": b"first"})
    for identifier in ("b-second", "c-third"):
        _c2_register_bag(engine, tmp_path / identifier, {"one": identifier.encode()})
    real_enqueue = enqueue_module.enqueue_intake_batch
    visits = []

    def visit(session, **kwargs):
        identifier = kwargs["intake_id"]
        visits.append(identifier)
        if fault == "share" and identifier == "b-second":
            raise ShareTransientError("injected share fault")
        if fault == "conformance" and identifier == "a-first":
            raise BatchScanHeld({"clusters": [{"prefix": "bad", "reason": "fixture-deviation"}]})
        return real_enqueue(session, **kwargs)

    monkeypatch.setattr(enqueue_module, "enqueue_intake_batch", visit)
    original_path = Path
    monkeypatch.setattr(
        archive_cli,
        "Path",
        lambda value: (
            tmp_path / "pass.lock"
            if str(value) == "/run/sutradhara/enqueue-held.lock"
            else original_path(value)
        ),
    )
    result = CliRunner().invoke(cli, ["archive", "enqueue-held"])
    with session_scope(engine) as session:
        names = {row.member_path for row in session.scalars(select(BundleMember))}
        if fault == "share":
            assert names == {"a-first/data/one", *_c2_tag_names("a-first")}
            assert visits == ["a-first", "b-second"]
            assert isinstance(result.exception, ShareTransientError)
        else:
            assert {"b-second/data/one", "c-third/data/one"} <= names
            assert visits == ["a-first", "b-second", "c-third"]
            assert "a-first" in result.output
            assert (
                "duplicate original" if fault == "duplicate" else "fixture-deviation"
            ) in result.output
            assert session.get(Intake, "a-first").retention_state == "held"
            if occupant is not None:
                assert names == {
                    "a-first/data/same.bin",
                    "b-second/data/one",
                    "c-third/data/one",
                    *_c2_tag_names("historical", "b-second", "c-third"),
                }
                assert session.get(BundleMember, occupant).member_path == "a-first/data/same.bin"
    assert result.exit_code != 0
    engine.dispose()
